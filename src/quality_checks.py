import argparse
import json
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from checks_common import CheckResult
from config import (
    ALERT_AMOUNT_ABS,
    BRONZE_EVENTS_PATH,
    BRONZE_QUARANTINE_PATH,
    GOLD_ALERTS_PATH,
    GOLD_METRICS_PATH,
    SILVER_EVENTS_PATH,
    USER_VELOCITY_THRESHOLD,
    build_spark_session,
)

VALID_ALERT_REASONS = ("HIGH_Z_SCORE_SPIKE", "AMOUNT_THRESHOLD_BREACH", "USER_SPEND_VELOCITY")

BRONZE_REQUIRED_COLS = {
    "event_id",
    "user_id",
    "event_ts",
    "event_type",
    "category",
    "amount",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "ingest_ts",
}
SILVER_REQUIRED_COLS = {
    "event_id",
    "user_id",
    "event_ts",
    "event_date",
    "event_type",
    "category",
    "amount",
    "ingest_ts",
}
GOLD_METRICS_REQUIRED_COLS = {
    "event_date",
    "window_start",
    "window_end",
    "category",
    "event_count",
    "total_amount",
    "avg_amount",
    "max_amount",
    "updated_at",
}
GOLD_ALERTS_REQUIRED_COLS = {
    "event_id",
    "event_ts",
    "event_date",
    "user_id",
    "category",
    "amount",
    "z_score",
    "user_spend_window",
    "alert_reason",
    "updated_at",
}


def _load_delta_if_exists(spark: SparkSession, path: str) -> DataFrame | None:
    if DeltaTable.isDeltaTable(spark, path):
        return spark.read.format("delta").load(path)
    return None


def _check_schema(results: list[CheckResult], layer: str, df: DataFrame, required: set[str]) -> bool:
    missing = sorted(required - set(df.columns))
    ok = len(missing) == 0
    results.append(
        CheckResult(
            layer=layer,
            check_name="required_columns_present",
            passed=ok,
            observed="all present" if ok else f"missing={missing}",
            expected="0 missing columns",
        )
    )
    return ok


def _check_nulls(results: list[CheckResult], layer: str, df: DataFrame, cols: list[str]) -> None:
    cond = None
    for c in cols:
        expr = F.col(c).isNull()
        cond = expr if cond is None else (cond | expr)
    null_rows = df.filter(cond).count()
    results.append(
        CheckResult(
            layer=layer,
            check_name="no_null_critical_fields",
            passed=null_rows == 0,
            observed=f"{null_rows} rows with nulls",
            expected="0 rows",
        )
    )


def _check_freshness(
    results: list[CheckResult],
    layer: str,
    df: DataFrame,
    ts_col: str,
    max_staleness_minutes: float,
) -> None:
    max_epoch = df.agg(F.max(F.unix_timestamp(ts_col))).collect()[0][0]
    if max_epoch is None:
        results.append(
            CheckResult(
                layer=layer,
                check_name="freshness_sla",
                passed=False,
                observed="no timestamps",
                expected=f"age <= {max_staleness_minutes}m",
            )
        )
        return

    max_ts = datetime.fromtimestamp(max_epoch, tz=timezone.utc)
    age_minutes = (datetime.now(timezone.utc) - max_ts).total_seconds() / 60.0
    results.append(
        CheckResult(
            layer=layer,
            check_name="freshness_sla",
            passed=age_minutes <= max_staleness_minutes,
            observed=f"{age_minutes:.2f}m old (latest={max_ts.isoformat()})",
            expected=f"<= {max_staleness_minutes:.2f}m",
        )
    )


def run_checks(
    max_quarantine_pct: float,
    max_watermark_drop_pct: float,
    max_staleness_minutes: float | None,
    paths: dict[str, str] | None = None,
    spark: SparkSession | None = None,
    alert_amount_abs: float = ALERT_AMOUNT_ABS,
    velocity_threshold: float = USER_VELOCITY_THRESHOLD,
) -> list[CheckResult]:
    paths = paths or {
        "bronze": BRONZE_EVENTS_PATH,
        "quarantine": BRONZE_QUARANTINE_PATH,
        "silver": SILVER_EVENTS_PATH,
        "metrics": GOLD_METRICS_PATH,
        "alerts": GOLD_ALERTS_PATH,
    }
    owns_spark = spark is None
    spark = spark or build_spark_session("LakehouseDataQualityChecks")
    results: list[CheckResult] = []

    try:
        bronze_df = _load_delta_if_exists(spark, paths["bronze"])
        quarantine_df = _load_delta_if_exists(spark, paths["quarantine"])
        silver_df = _load_delta_if_exists(spark, paths["silver"])
        gold_metrics_df = _load_delta_if_exists(spark, paths["metrics"])
        gold_alerts_df = _load_delta_if_exists(spark, paths["alerts"])

        bronze_count = 0
        bronze_distinct_ids = 0
        quarantine_count = quarantine_df.count() if quarantine_df is not None else 0
        silver_count = 0
        gold_event_sum = 0

        # --- BRONZE ---
        if bronze_df is None:
            results.append(CheckResult("bronze", "table_exists", False, "missing", "Delta table present"))
        else:
            bronze_count = bronze_df.count()
            results.append(CheckResult("bronze", "non_empty", bronze_count > 0, f"{bronze_count:,} rows", "> 0 rows"))
            if _check_schema(results, "bronze", bronze_df, BRONZE_REQUIRED_COLS) and bronze_count > 0:
                _check_nulls(results, "bronze", bronze_df, ["event_id", "user_id", "event_ts", "amount"])
                bronze_distinct_ids = bronze_df.select("event_id").distinct().count()

                total_ingested = bronze_count + quarantine_count
                quarantine_pct = (quarantine_count / total_ingested * 100.0) if total_ingested > 0 else 0.0
                results.append(
                    CheckResult(
                        layer="bronze",
                        check_name="quarantine_rate",
                        passed=quarantine_pct <= max_quarantine_pct,
                        observed=f"{quarantine_pct:.2f}% ({quarantine_count:,}/{total_ingested:,})",
                        expected=f"<= {max_quarantine_pct:.2f}%",
                    )
                )
                if max_staleness_minutes is not None:
                    _check_freshness(results, "bronze", bronze_df, "ingest_ts", max_staleness_minutes)

        # --- SILVER ---
        if silver_df is None:
            results.append(CheckResult("silver", "table_exists", False, "missing", "Delta table present"))
        else:
            silver_count = silver_df.count()
            results.append(CheckResult("silver", "non_empty", silver_count > 0, f"{silver_count:,} rows", "> 0 rows"))
            if _check_schema(results, "silver", silver_df, SILVER_REQUIRED_COLS) and silver_count > 0:
                _check_nulls(
                    results,
                    "silver",
                    silver_df,
                    ["event_id", "user_id", "event_ts", "event_date", "event_type", "category", "amount"],
                )

                dup_ids = silver_count - silver_df.select("event_id").distinct().count()
                results.append(
                    CheckResult("silver", "unique_event_id", dup_ids == 0, f"{dup_ids:,} duplicates", "0 duplicates")
                )

                bad_amounts = silver_df.filter(F.col("amount") <= 0).count()
                results.append(
                    CheckResult("silver", "positive_amount", bad_amounts == 0, f"{bad_amounts:,} rows <= 0", "0 rows")
                )

                bad_domains = silver_df.filter((F.trim("event_type") == "") | (F.trim("category") == "")).count()
                results.append(
                    CheckResult(
                        layer="silver",
                        check_name="valid_domain_values",
                        passed=bad_domains == 0,
                        observed=f"{bad_domains:,} invalid rows",
                        expected="0 rows",
                    )
                )
                if max_staleness_minutes is not None:
                    _check_freshness(results, "silver", silver_df, "ingest_ts", max_staleness_minutes)

        # --- GOLD METRICS ---
        if gold_metrics_df is None:
            results.append(CheckResult("gold_metrics", "table_exists", False, "missing", "Delta table present"))
        else:
            gm_count = gold_metrics_df.count()
            results.append(
                CheckResult("gold_metrics", "non_empty", gm_count > 0, f"{gm_count:,} windows", "> 0 windows")
            )
            if _check_schema(results, "gold_metrics", gold_metrics_df, GOLD_METRICS_REQUIRED_COLS) and gm_count > 0:
                _check_nulls(
                    results,
                    "gold_metrics",
                    gold_metrics_df,
                    ["event_date", "window_start", "window_end", "category", "event_count", "total_amount"],
                )

                dup_windows = (
                    gm_count - gold_metrics_df.select("window_start", "window_end", "category").distinct().count()
                )
                results.append(
                    CheckResult(
                        "gold_metrics", "unique_window_category", dup_windows == 0, f"{dup_windows:,} dupes", "0 dupes"
                    )
                )

                bad_metrics = gold_metrics_df.filter(
                    (F.col("event_count") <= 0)
                    | (F.col("total_amount") < 0)
                    | (F.col("window_end") <= F.col("window_start"))
                    | (F.col("max_amount") < F.col("avg_amount"))
                ).count()
                results.append(
                    CheckResult(
                        "gold_metrics",
                        "metric_invariants",
                        bad_metrics == 0,
                        f"{bad_metrics:,} invalid windows",
                        "0 invalid windows",
                    )
                )

                gold_event_sum = int(gold_metrics_df.agg(F.coalesce(F.sum("event_count"), F.lit(0))).collect()[0][0])
                if max_staleness_minutes is not None:
                    _check_freshness(results, "gold_metrics", gold_metrics_df, "updated_at", max_staleness_minutes)

        # --- GOLD ALERTS (may legitimately have 0 rows if no spikes occurred) ---
        if gold_alerts_df is None:
            results.append(CheckResult("gold_alerts", "table_exists", False, "missing", "Delta table present"))
        else:
            ga_count = gold_alerts_df.count()
            if _check_schema(results, "gold_alerts", gold_alerts_df, GOLD_ALERTS_REQUIRED_COLS):
                dup_alerts = ga_count - gold_alerts_df.select("event_id", "alert_reason").distinct().count()
                results.append(
                    CheckResult("gold_alerts", "unique_alert_key", dup_alerts == 0, f"{dup_alerts:,} dupes", "0 dupes")
                )

                bad_alerts = gold_alerts_df.filter(
                    ~F.col("alert_reason").isin(*VALID_ALERT_REASONS)
                    | ((F.col("alert_reason") == "HIGH_Z_SCORE_SPIKE") & ~(F.col("z_score") > 0))
                    | ((F.col("alert_reason") == "AMOUNT_THRESHOLD_BREACH") & ~(F.col("amount") >= alert_amount_abs))
                    | (
                        (F.col("alert_reason") == "USER_SPEND_VELOCITY")
                        & ~(F.col("user_spend_window") >= velocity_threshold)
                    )
                ).count()
                results.append(
                    CheckResult(
                        layer="gold_alerts",
                        check_name="valid_alert_rules",
                        passed=bad_alerts == 0,
                        observed=f"{bad_alerts:,} invalid alerts ({ga_count:,} total)",
                        expected="0 invalid alerts",
                    )
                )

        # --- CROSS-LAYER RECONCILIATION ---
        if bronze_distinct_ids > 0 and silver_count > 0:
            dropped = bronze_distinct_ids - silver_count
            drop_pct = (dropped / bronze_distinct_ids) * 100.0
            ok = (silver_count <= bronze_distinct_ids) and (drop_pct <= max_watermark_drop_pct)
            results.append(
                CheckResult(
                    layer="reconciliation",
                    check_name="bronze_to_silver_counts",
                    passed=ok,
                    observed=(
                        f"silver={silver_count:,} / bronze_distinct={bronze_distinct_ids:,} (drop={drop_pct:.2f}%)"
                    ),
                    expected=f"silver <= bronze_distinct and drop <= {max_watermark_drop_pct:.2f}%",
                )
            )

        if silver_count > 0 and gold_event_sum > 0:
            dropped = silver_count - gold_event_sum
            drop_pct = (dropped / silver_count) * 100.0
            ok = (gold_event_sum <= silver_count) and (drop_pct <= max_watermark_drop_pct)
            results.append(
                CheckResult(
                    layer="reconciliation",
                    check_name="silver_to_gold_counts",
                    passed=ok,
                    observed=f"gold_sum={gold_event_sum:,} / silver={silver_count:,} (drop={drop_pct:.2f}%)",
                    expected=f"gold_sum <= silver and drop <= {max_watermark_drop_pct:.2f}%",
                )
            )

    finally:
        if owns_spark:
            spark.stop()

    return results


def print_summary(results: list[CheckResult]) -> None:
    print("\n=== Lakehouse Data Quality Report ===")
    print(f"{'STATUS':<6} | {'LAYER':<14} | {'CHECK':<26} | {'OBSERVED':<48} | EXPECTED")
    print("-" * 125)
    for r in results:
        status = "PASS" if r.passed else "FAIL"
        print(f"{status:<6} | {r.layer:<14} | {r.check_name:<26} | {r.observed:<48} | {r.expected}")

    passed = sum(1 for r in results if r.passed)
    failed = len(results) - passed
    print("-" * 125)
    print(f"Total: {len(results)} | Passed: {passed} | Failed: {failed}\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run automated data quality checks across Bronze, Silver, and Gold")
    parser.add_argument("--max-quarantine-pct", type=float, default=5.0)
    parser.add_argument("--max-watermark-drop-pct", type=float, default=10.0)
    parser.add_argument(
        "--max-staleness-minutes",
        type=float,
        default=None,
        help="Optional freshness SLA in minutes (omit for historical test runs)",
    )
    parser.add_argument("--report-path", type=str, default=None, help="Optional path to save JSON report")
    args = parser.parse_args()

    results = run_checks(
        max_quarantine_pct=args.max_quarantine_pct,
        max_watermark_drop_pct=args.max_watermark_drop_pct,
        max_staleness_minutes=args.max_staleness_minutes,
    )
    print_summary(results)

    if args.report_path:
        out = Path(args.report_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "passed": all(r.passed for r in results),
            "checks": [asdict(r) for r in results],
        }
        out.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(f"Saved JSON report to {out}")

    sys.exit(0 if all(r.passed for r in results) else 1)


if __name__ == "__main__":
    main()
