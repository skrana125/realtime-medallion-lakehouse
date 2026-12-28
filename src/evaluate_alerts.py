"""Precision/recall of anomaly alerts against the spikes the producer injected (ground truth).

Usage: python src/evaluate_alerts.py [--truth-path PATH] [--report-path PATH]

Normal amounts are 5-120 and spikes are 8-15x of that (40-1800), so a spike below ~195 (mean + 4 std)
cannot be separated from normal traffic by a z-score rule. Recall is reported for all spikes and for
"separable" spikes (amount > 200). Only amount-based alerts (z-score / threshold) are scored; velocity
alerts describe a different anomaly (a user spending a lot) and are reported separately.
"""

import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

import config
from config import GOLD_ALERTS_PATH, GROUND_TRUTH_PATH, SILVER_EVENTS_PATH, build_spark_session

AMOUNT_REASONS = ("HIGH_Z_SCORE_SPIKE", "AMOUNT_THRESHOLD_BREACH")
# Normal amounts ~U(5,120): mean 62.5, std 33.2, so mean + 4 std (the z-score rule) is ~195
SEPARABLE_AMOUNT = 200.0


def evaluate(
    spark, truth_path: Path, silver_path: str = SILVER_EVENTS_PATH, alerts_path: str = GOLD_ALERTS_PATH
) -> dict:
    if not truth_path.exists():
        return {"error": f"No ground truth at {truth_path}: only synthetic producer runs record injected spikes."}
    truth = spark.read.json(str(truth_path)).select("event_id", F.col("amount").alias("truth_amount"))
    silver_ids = spark.read.format("delta").load(silver_path).select("event_id")
    # Only spikes that reached Silver can be detected (the rest were quarantined/dropped as malformed)
    truth = truth.join(silver_ids, "event_id", "left_semi").distinct()

    alerts = spark.read.format("delta").load(alerts_path)
    amount_alert_ids = alerts.filter(F.col("alert_reason").isin(*AMOUNT_REASONS)).select("event_id").distinct()

    flagged = amount_alert_ids.count()
    true_pos = amount_alert_ids.join(truth, "event_id", "left_semi").count()
    spikes = truth.count()
    separable = truth.filter(F.col("truth_amount") > SEPARABLE_AMOUNT)
    separable_total = separable.count()
    separable_hit = separable.join(amount_alert_ids, "event_id", "left_semi").count()
    velocity = alerts.filter(F.col("alert_reason") == "USER_SPEND_VELOCITY").select("event_id").distinct().count()

    def ratio(a: int, b: int) -> float | None:
        return round(a / b, 4) if b else None

    return {
        "injected_spikes_in_silver": spikes,
        "amount_alerts": flagged,
        "true_positives": true_pos,
        "precision": ratio(true_pos, flagged),
        "recall_all_spikes": ratio(true_pos, spikes),
        "separable_spikes": separable_total,
        "recall_separable_spikes": ratio(separable_hit, separable_total),
        "velocity_alerts": velocity,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate anomaly alerts against injected ground truth")
    parser.add_argument("--truth-path", default=str(GROUND_TRUTH_PATH))
    parser.add_argument("--report-path", default=None)
    args = parser.parse_args()

    config.setup_logging("evaluate")
    spark = build_spark_session("EvaluateAlerts")
    try:
        result = evaluate(spark, Path(args.truth_path))
    finally:
        spark.stop()
    print(json.dumps(result, indent=2))
    if args.report_path:
        Path(args.report_path).write_text(json.dumps(result, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
