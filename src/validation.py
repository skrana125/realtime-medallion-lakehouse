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


UUID_ID = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"  # the synthetic producer's bare uuid4 ids

# What a genuine event from each public feed looks like. The mappers in live_feeds.py must produce events that
# satisfy these rules (tests/test_live_feeds.py enforces that), and anything else in a live pipeline is a defect.
LIVE_RULES = {
    "coinbase": {
        "id": r"^[A-Z0-9]+-[A-Z0-9]+:\d+$",
        "category": r"^[A-Z0-9]+-[A-Z0-9]+$",
        "types": ["trade"],
        "devices": ["buy", "sell"],
        "amount_max": 1e8,
        "whole": False,
        "max_lag_min": 15,
        "consistency": ("category matches the id's product", "split(event_id, ':')[0] = category"),
    },
    "bluesky": {
        "id": r"^did:[a-z]+:[A-Za-z0-9._%-]+:[a-z0-9]+$",
        "category": r"^[a-z]{2,12}(-[a-z0-9]+)*$|^und$",
        "types": ["post", "reply"],
        "devices": None,
        "amount_max": 3000,
        "whole": True,
        "max_lag_min": 15,
        "consistency": ("user is the DID inside the id", "startswith(event_id, concat(user_id, ':'))"),
    },
    "wikimedia": {
        "id": r"^[a-z0-9_\-]+:\d+$",
        "category": r"^[a-z0-9_\-]+$",
        "types": ["edit", "new"],
        "devices": ["bot", "human"],
        "amount_max": 2.5e6,
        "whole": True,
        "max_lag_min": 15,
        "consistency": ("category matches the id's wiki", "split(event_id, ':')[0] = category"),
    },
    "flights": {
        "id": r"^~?[0-9a-f]{6}:\d+$",  # "~" marks a non-ICAO (TIS-B) address
        "category": r"^([A-D][0-7]|none)$",
        "types": ["position"],
        "devices": None,
        "amount_max": 1500,
        "whole": False,
        "max_lag_min": 15,
        "consistency": ("user is the aircraft hex in the id", "split(event_id, ':')[0] = user_id"),
    },
    "citibike": {
        "id": r"^[0-9a-zA-Z\-]+:\d+$",
        "category": r"^(small|medium|large|unknown)$",
        "types": ["status"],
        "devices": None,
        "amount_max": 500,
        "whole": True,
        "max_lag_min": 25,
        "consistency": ("user is the station id in the id", "startswith(event_id, concat(user_id, ':'))"),
    },
    "earthquakes": {
        "id": r"^[a-z]{2}[a-z0-9]+$",
        "category": r"^[a-z_]+$",
        "types": ["quake"],
        "devices": None,
        "amount_max": 10.0,
        "whole": False,
        "max_lag_min": 25 * 60,
        "consistency": ("id starts with the reporting network", "startswith(event_id, user_id)"),
    },
}


def validate_live(spark: SparkSession, data_dir: Path, paths: dict[str, str], source: str) -> list[CheckResult]:
    layer, rules = f"live:{source}", LIVE_RULES[source]
    silver = _delta(spark, paths["silver"])
    if silver is None:
        return [_result(layer, "tables_present", False, "no live data yet", "start the feed and the pipeline")]
    total = silver.count()
    if total == 0:
        return [_result(layer, "non_empty", False, "0 rows", "> 0 rows")]

    def count_bad(cond) -> int:
        return silver.filter(cond).count()

    bad_id = count_bad(~F.col("event_id").rlike(rules["id"]))
    bad_cat = count_bad(~F.col("category").rlike(rules["category"]))
    bad_type = count_bad(~F.col("event_type").isin(*rules["types"]))
    bad_consistency = count_bad(~F.expr(rules["consistency"][1]))
    bad_amount = count_bad((F.col("amount") <= 0) | (F.col("amount") > rules["amount_max"]))
    synthetic = count_bad(F.col("event_id").rlike(UUID_ID))
    now = datetime.now(timezone.utc)
    future = count_bad(F.col("event_ts") > F.lit(now + timedelta(minutes=5)))
    # Seconds between the real-world event and Bronze ingesting it; epoch math avoids local-time/UTC mix-ups
    lag = F.unix_timestamp("ingest_ts") - F.unix_timestamp("event_ts")
    lag_p95 = silver.agg(F.percentile_approx(lag, 0.95)).collect()[0][0] / 60.0
    categories = silver.select("category").distinct().count()

    results = [
        _result(layer, "event_ids_match_source_format", bad_id == 0, f"{bad_id:,} / {total:,} malformed ids", "0"),
        _result(layer, "category_values_valid", bad_cat == 0, f"{bad_cat:,} invalid ({categories} distinct)", "0"),
        _result(layer, "event_types_valid", bad_type == 0, f"{bad_type:,} not in {rules['types']}", "0"),
        _result(
            layer,
            "ids_consistent_with_fields",
            bad_consistency == 0,
            f"{bad_consistency:,} mismatches",
            rules["consistency"][0],
        ),
        _result(
            layer,
            "amount_in_plausible_range",
            bad_amount == 0,
            f"{bad_amount:,} outside (0, {rules['amount_max']:g}]",
            "0",
        ),
        _result(layer, "no_synthetic_ids_present", synthetic == 0, f"{synthetic:,} bare UUID ids", "0"),
        _result(layer, "no_future_timestamps", future == 0, f"{future:,} events in the future", "0"),
        _result(
            layer,
            "ingested_in_near_real_time",
            lag_p95 <= rules["max_lag_min"],
            f"p95 lag between event and ingestion {lag_p95:.1f} min",
            f"<= {rules['max_lag_min']} min",
        ),
    ]
    if rules["devices"]:
        bad_device = count_bad(~F.col("device_id").isin(*rules["devices"]))
        results.append(
            _result(layer, "device_values_valid", bad_device == 0, f"{bad_device:,} invalid", str(rules["devices"]))
        )
    if rules["whole"]:
        fractional = count_bad(F.col("amount") != F.floor("amount"))
        results.append(_result(layer, "amount_is_whole_number", fractional == 0, f"{fractional:,} fractional", "0"))
    return results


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
        group = config.MODES[mode]["group"]
        if group == "live":
            return results + validate_live(spark, data_dir, paths, config.MODES[mode]["source"])
        specific = {"synthetic": validate_synthetic, "upload": validate_upload}[group]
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
