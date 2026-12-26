"""Table maintenance, run on a schedule and decoupled from the streaming write path.

Compacting inside foreachBatch adds a latency spike to every Nth micro-batch and competes with the
stream for the same Spark resources. Run this script from cron / an orchestrator instead.
"""

import argparse
import logging

from delta.tables import DeltaTable

import config
from config import (
    BRONZE_EVENTS_PATH,
    BRONZE_QUARANTINE_PATH,
    GOLD_ALERTS_PATH,
    GOLD_METRICS_PATH,
    SILVER_EVENTS_PATH,
    build_spark_session,
)

log = logging.getLogger("maintenance")

TABLES = {
    "bronze_events": BRONZE_EVENTS_PATH,
    "bronze_quarantine": BRONZE_QUARANTINE_PATH,
    "silver_events": SILVER_EVENTS_PATH,
    "gold_metrics": GOLD_METRICS_PATH,
    "gold_alerts": GOLD_ALERTS_PATH,
}


def maintain(spark, retention_hours: int = 168, vacuum: bool = True) -> dict[str, dict]:
    """OPTIMIZE (incremental, liquid-clustered tables use ZCubes) then VACUUM every existing table."""
    report: dict[str, dict] = {}
    for name, path in TABLES.items():
        if not DeltaTable.isDeltaTable(spark, path):
            log.info(f"skip {name}: not a Delta table yet")
            continue
        table = DeltaTable.forPath(spark, path)
        metrics = table.optimize().executeCompaction().collect()[0]["metrics"]
        entry = {
            "files_added": metrics["numFilesAdded"],
            "files_removed": metrics["numFilesRemoved"],
        }
        if vacuum:
            table.vacuum(retention_hours)
            entry["vacuumed_retention_hours"] = retention_hours
        report[name] = entry
        log.info(f"maintained {name}: {entry}")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="OPTIMIZE + VACUUM all lakehouse Delta tables")
    parser.add_argument("--retention-hours", type=int, default=168, help="VACUUM retention (default 7 days)")
    parser.add_argument("--no-vacuum", action="store_true")
    args = parser.parse_args()

    config.setup_logging("maintenance")
    spark = build_spark_session("LakehouseMaintenance")
    try:
        maintain(spark, args.retention_hours, vacuum=not args.no_vacuum)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
