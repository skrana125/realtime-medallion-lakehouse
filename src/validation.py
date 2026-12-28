"""Mode-specific validation of a finished (or running) pipeline.

Every mode first runs the generic medallion checks (quality_checks.run_checks: schema, nulls, duplicates,
Bronze -> Silver -> Gold reconciliation) on ITS OWN tables, then adds checks that only make sense for how
that data entered the system:

  synthetic : exact reconciliation against the producer's manifest + alert precision/recall vs ground truth
  upload    : exact reconciliation against what the uploaded files should produce
  live      : every event must be a real Wikimedia event (id format, plausible time, real wiki names)
"""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from checks_common import CheckResult
from quality_checks import run_checks

WIKI_EVENT_ID = r"^[a-z0-9_\-]+:\d+$"
WIKI_NAME = r"^[a-z0-9_\-]+$"


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _delta(spark: SparkSession, path: str):
    try:
        return spark.read.format("delta").load(path)
    except Exception:
        return None


def _result(layer: str, name: str, passed: bool, observed: str, expected: str) -> CheckResult:
    return CheckResult(layer=layer, check_name=name, passed=passed, observed=observed, expected=expected)


def validate_synthetic(spark: SparkSession, data_dir: Path, paths: dict[str, str]) -> list[CheckResult]:
    runs = _read_jsonl(data_dir / "ground_truth" / "manifest.jsonl")
    if not runs:
        return [_result("synthetic", "manifest_present", False, "no generator run recorded", "send data first")]
    expected = {k: sum(r[k] for r in runs) for k in ("sent", "malformed", "duplicate", "unique_valid", "spikes")}
    results: list[CheckResult] = []

    bronze = _delta(spark, paths["bronze"])
    quarantine = _delta(spark, paths["quarantine"])
    silver = _delta(spark, paths["silver"])
    if bronze is None or quarantine is None or silver is None:
        return [_result("synthetic", "tables_present", False, "pipeline tables missing", "start the pipeline")]

    ingested = bronze.count() + quarantine.count()
    results.append(
        _result(
            "synthetic",
            "bronze_received_everything_sent",
            ingested == expected["sent"],
            f"{ingested:,} ingested / {expected['sent']:,} sent",
            "equal (pipeline may still be catching up if lower)",
        )
    )
    quarantined = quarantine.count()
    results.append(
        _result(
            "synthetic",
            "quarantine_equals_injected_malformed",
            quarantined == expected["malformed"],
            f"{quarantined:,} quarantined / {expected['malformed']:,} malformed injected",
            "equal",
        )
    )
    silver_rows = silver.count()
    results.append(
        _result(
            "synthetic",
            "silver_equals_unique_valid_events",
            silver_rows == expected["unique_valid"],
            f"{silver_rows:,} silver rows / {expected['unique_valid']:,} unique valid events sent",
            f"equal ({expected['duplicate']:,} injected duplicates removed)",
        )
    )

    truth_path = data_dir / "ground_truth" / "spikes.jsonl"
    from evaluate_alerts import evaluate

    ev = evaluate(spark, truth_path, paths["silver"], paths["alerts"])
    if "error" in ev:
        results.append(_result("synthetic", "alert_evaluation", False, ev["error"], "ground truth present"))
    else:
        precision, recall = ev["precision"], ev["recall_separable_spikes"]
        results.append(
            _result(
                "synthetic",
                "alert_precision",
                precision is None or precision >= 0.9,
                "no amount alerts"
                if precision is None
                else f"{precision:.1%} ({ev['true_positives']}/{ev['amount_alerts']})",
                ">= 90% of flagged events are injected spikes",
            )
        )
        results.append(
            _result(
                "synthetic",
                "alert_recall_detectable_spikes",
                recall is None or recall >= 0.6,
                "no detectable spikes" if recall is None else f"{recall:.1%} of {ev['separable_spikes']} spikes > 200",
                ">= 60% (small spikes are indistinguishable from normal amounts)",
            )
        )
    return results


def validate_upload(spark: SparkSession, data_dir: Path, paths: dict[str, str]) -> list[CheckResult]:
    uploads = _read_jsonl(data_dir / "uploads" / "uploads.jsonl")
    if not uploads:
        return [_result("upload", "upload_recorded", False, "no file uploaded yet", "upload a file first")]
    sent = sum(u["sent"] for u in uploads)
    expected_quarantine = sum(u["expected_quarantined"] for u in uploads)
    ids_file = data_dir / "uploads" / "valid_ids.txt"
    expected_ids = set(ids_file.read_text(encoding="utf-8").split()) if ids_file.exists() else set()

    bronze = _delta(spark, paths["bronze"])
    quarantine = _delta(spark, paths["quarantine"])
    silver = _delta(spark, paths["silver"])
    if bronze is None or quarantine is None or silver is None:
        return [_result("upload", "tables_present", False, "pipeline tables missing", "start the pipeline")]

    results = [
        _result(
            "upload",
            "files_recorded",
            True,
            f"{len(uploads)} upload(s), {sent:,} rows sent in total",
            "informational",
        )
    ]
    ingested = bronze.count() + quarantine.count()
    results.append(
        _result(
            "upload",
            "bronze_received_every_row",
            ingested == sent,
            f"{ingested:,} ingested / {sent:,} rows sent",
            "equal (pipeline may still be catching up if lower)",
        )
    )
    quarantined = quarantine.count()
    results.append(
        _result(
            "upload",
            "invalid_rows_quarantined_exactly",
            quarantined == expected_quarantine,
            f"{quarantined:,} quarantined / {expected_quarantine:,} predicted invalid",
            "equal (pre-send validation matches the pipeline)",
        )
    )
    silver_ids = {r["event_id"] for r in silver.select("event_id").collect()}
    missing = expected_ids - silver_ids
    unexpected = silver_ids - expected_ids
    results.append(
        _result(
            "upload",
            "every_valid_row_reached_silver",
            not missing,
            f"{len(missing):,} valid rows missing from Silver ({len(silver_ids):,} present)",
            "0 missing",
        )
    )
    results.append(
        _result(
            "upload",
            "silver_has_only_uploaded_data",
            not unexpected,
            f"{len(unexpected):,} Silver event_ids that were never uploaded",
            "0 foreign rows",
        )
    )
    return results


def validate_live(spark: SparkSession, data_dir: Path, paths: dict[str, str]) -> list[CheckResult]:
    silver = _delta(spark, paths["silver"])
    if silver is None:
        return [_result("live", "tables_present", False, "no live data yet", "start the feed and the pipeline")]
    total = silver.count()
    if total == 0:
        return [_result("live", "non_empty", False, "0 rows", "> 0 rows")]

    bad_ids = silver.filter(~F.col("event_id").rlike(WIKI_EVENT_ID)).count()
    bad_wiki = silver.filter(~F.col("category").rlike(WIKI_NAME)).count()
    non_wiki_pair = silver.filter(F.split("event_id", ":").getItem(0) != F.col("category")).count()
    bad_type = silver.filter(~F.col("event_type").isin("edit", "new")).count()
    bad_device = silver.filter(~F.col("device_id").isin("bot", "human")).count()
    # Compare epoch seconds: collect() hands back naive local-time datetimes, which are easy to mislabel as UTC
    now = datetime.now(timezone.utc)
    lo_s, hi_s = silver.agg(F.min(F.unix_timestamp("event_ts")), F.max(F.unix_timestamp("event_ts"))).collect()[0]
    lo = datetime.fromtimestamp(lo_s, tz=timezone.utc)
    hi = datetime.fromtimestamp(hi_s, tz=timezone.utc)
    in_future = silver.filter(F.col("event_ts") > F.lit(now + timedelta(minutes=5))).count()
    age_min = (now - hi).total_seconds() / 60.0
    synthetic_leak = silver.filter(F.col("event_id").rlike(r"^[0-9a-f]{8}-[0-9a-f]{4}-")).count()
    distinct_wikis = silver.select("category").distinct().count()

    return [
        _result(
            "live", "event_ids_are_wikimedia_ids", bad_ids == 0, f"{bad_ids:,} / {total:,} not `<wiki>:<number>`", "0"
        ),
        _result("live", "id_prefix_matches_wiki", non_wiki_pair == 0, f"{non_wiki_pair:,} mismatches", "0"),
        _result("live", "wiki_names_valid", bad_wiki == 0, f"{bad_wiki:,} invalid wiki names", "0"),
        _result("live", "only_edit_and_new_events", bad_type == 0, f"{bad_type:,} other event types", "0"),
        _result("live", "device_is_bot_or_human", bad_device == 0, f"{bad_device:,} invalid", "0"),
        _result("live", "no_synthetic_ids_present", synthetic_leak == 0, f"{synthetic_leak:,} UUID-style ids", "0"),
        _result("live", "no_future_timestamps", in_future == 0, f"{in_future:,} events in the future", "0"),
        _result(
            "live",
            "feed_is_recent",
            age_min <= 24 * 60,
            f"newest event {age_min:.1f} min old; data spans {lo:%H:%M} to {hi:%H:%M} UTC; {distinct_wikis} wikis",
            "newest event within 24h",
        ),
    ]


def run_mode_validation(mode: str, spark: SparkSession | None = None) -> list[CheckResult]:
    """Generic medallion checks for the mode's own tables, then the mode-specific checks."""
    data_dir = config.mode_dir(mode)
    paths = config.table_paths(data_dir)
    thresholds = config.profile_thresholds(config.MODES[mode]["profile"])
    owns = spark is None
    spark = spark or config.build_spark_session("ModeValidation")
    try:
        results = run_checks(
            max_quarantine_pct=100.0 if mode == "upload" else 5.0,
            max_watermark_drop_pct=10.0,
            max_staleness_minutes=None,
            paths=paths,
            spark=spark,
            alert_amount_abs=thresholds["amount_abs"],
            velocity_threshold=thresholds["velocity_threshold"],
        )
        specific = {"synthetic": validate_synthetic, "upload": validate_upload, "live": validate_live}[mode]
        return results + specific(spark, data_dir, paths)
    finally:
        if owns:
            spark.stop()


def main() -> None:
    import argparse
    import sys

    parser = argparse.ArgumentParser(description="Validate one data mode's pipeline")
    parser.add_argument("--mode", choices=sorted(config.MODES), required=True)
    args = parser.parse_args()
    results = run_mode_validation(args.mode)
    for r in results:
        print(f"{'PASS' if r.passed else 'FAIL'} | {r.layer:<14} | {r.check_name:<36} | {r.observed} | {r.expected}")
    failed = sum(not r.passed for r in results)
    print(f"Total: {len(results)} | Failed: {failed}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
