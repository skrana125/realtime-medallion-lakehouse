import json
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BinaryType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import bronze_stream
import gold_stream
import silver_stream
from config import build_spark_session


@pytest.fixture(scope="module")
def spark():
    session = build_spark_session("LakehouseUnitTests")
    yield session
    session.stop()


def test_bronze_routes_valid_and_quarantines_invalid(spark, tmp_path, monkeypatch):
    valid_path = str(tmp_path / "bronze" / "events")
    quarantine_path = str(tmp_path / "bronze" / "quarantine")
    monkeypatch.setattr(bronze_stream, "BRONZE_EVENTS_PATH", valid_path)
    monkeypatch.setattr(bronze_stream, "BRONZE_QUARANTINE_PATH", quarantine_path)

    schema = StructType(
        [
            StructField("topic", StringType(), False),
            StructField("partition", IntegerType(), False),
            StructField("offset", LongType(), False),
            StructField("timestamp", TimestampType(), False),
            StructField("value", BinaryType(), True),
        ]
    )

    now = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    valid_payload = json.dumps(
        {
            "event_id": "e1",
            "user_id": "user_1",
            "event_ts": now.isoformat(),
            "event_type": "purchase",
            "category": "electronics",
            "device_id": "dev_1",
            "amount": 49.99,
        }
    ).encode("utf-8")
    corrupt_json = b'{"event_id": "CORRUPT", "amount": "not_a_number"'
    missing_id = json.dumps(
        {
            "event_id": None,
            "user_id": "user_2",
            "event_ts": now.isoformat(),
            "event_type": "view",
            "category": "fashion",
            "device_id": "dev_2",
            "amount": 15.0,
        }
    ).encode("utf-8")

    df = spark.createDataFrame(
        [
            ("clickstream.transactions", 0, 1, now, valid_payload),
            ("clickstream.transactions", 0, 2, now, corrupt_json),
            ("clickstream.transactions", 0, 3, now, missing_id),
        ],
        schema=schema,
    )

    bronze_stream.route_bronze_batch(df, batch_id=0)

    valid_rows = spark.read.format("delta").load(valid_path).collect()
    bad_rows = spark.read.format("delta").load(quarantine_path).collect()

    assert len(valid_rows) == 1
    assert valid_rows[0]["event_id"] == "e1"
    assert valid_rows[0]["amount"] == 49.99

    assert len(bad_rows) == 2
    assert all(r["error_reason"] == "SCHEMA_OR_REQUIRED_FIELD_FAILURE" for r in bad_rows)


def test_silver_dedupes_and_merges_idempotently(spark, tmp_path, monkeypatch):
    silver_path = str(tmp_path / "silver" / "events")
    monkeypatch.setattr(silver_stream, "SILVER_EVENTS_PATH", silver_path)
    silver_stream.init_silver_table(spark)

    schema = StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("event_ts", TimestampType(), False),
            StructField("event_type", StringType(), False),
            StructField("category", StringType(), False),
            StructField("device_id", StringType(), True),
            StructField("amount", DoubleType(), False),
            StructField("ingest_ts", TimestampType(), False),
        ]
    )

    t0 = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 23, 10, 0, 5, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 23, 10, 0, 10, tzinfo=timezone.utc)

    # Batch 1: duplicate e1 inside the same micro-batch (latest ingest_ts wins)
    batch_1 = spark.createDataFrame(
        [
            ("e1", "u1", t0, "purchase", "grocery", "d1", 10.0, t0),
            ("e1", "u1", t0, "purchase", "grocery", "d1", 25.0, t1),
            ("e2", "u2", t0, "view", "travel", "d2", 50.0, t1),
        ],
        schema=schema,
    )
    silver_stream.upsert_silver_batch(batch_1, batch_id=0)

    rows_after_b1 = {r["event_id"]: r["amount"] for r in spark.read.format("delta").load(silver_path).collect()}
    assert len(rows_after_b1) == 2
    assert rows_after_b1["e1"] == 25.0

    # Batch 2: replayed e1 + new e3 (insert-only MERGE keeps original e1 intact)
    batch_2 = spark.createDataFrame(
        [
            ("e1", "u1", t0, "purchase", "grocery", "d1", 999.0, t2),
            ("e3", "u3", t1, "purchase", "gaming", "d3", 75.0, t2),
        ],
        schema=schema,
    )
    silver_stream.upsert_silver_batch(batch_2, batch_id=1)

    rows_after_b2 = {r["event_id"]: r["amount"] for r in spark.read.format("delta").load(silver_path).collect()}
    assert len(rows_after_b2) == 3
    assert rows_after_b2["e1"] == 25.0
    assert rows_after_b2["e3"] == 75.0


def test_gold_computes_metrics_and_flags_anomalies(spark, tmp_path, monkeypatch):
    metrics_path = str(tmp_path / "gold" / "category_metrics")
    alerts_path = str(tmp_path / "gold" / "anomaly_alerts")
    monkeypatch.setattr(gold_stream, "GOLD_METRICS_PATH", metrics_path)
    monkeypatch.setattr(gold_stream, "GOLD_ALERTS_PATH", alerts_path)
    gold_stream.init_gold_tables(spark)

    schema = StructType(
        [
            StructField("w_start", TimestampType(), False),
            StructField("w_end", TimestampType(), False),
            StructField("category", StringType(), False),
            StructField("event_count", LongType(), False),
            StructField("total_amount", DoubleType(), False),
            StructField("avg_amount", DoubleType(), False),
            StructField("max_amount", DoubleType(), False),
            StructField("stddev_amount", DoubleType(), True),
        ]
    )

    ws = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    we = datetime(2026, 12, 23, 10, 1, 0, tzinfo=timezone.utc)

    raw_batch = spark.createDataFrame(
        [
            # z_score = (40 - 20) / 5 = 4.0 -> HIGH_Z_SCORE_SPIKE
            (ws, we, "electronics", 10, 200.0, 20.0, 40.0, 5.0),
            # z_score = (600 - 200) / 150 = 2.67, max >= 500 -> AMOUNT_THRESHOLD_BREACH
            (ws, we, "travel", 8, 1600.0, 200.0, 600.0, 150.0),
            # z_score = 1.5, max < 500 -> normal (no alert)
            (ws, we, "grocery", 12, 300.0, 25.0, 40.0, 10.0),
            # stddev is NULL, max >= 500 -> still triggers AMOUNT_THRESHOLD_BREACH
            (ws, we, "gaming", 1, 600.0, 600.0, 600.0, None),
        ],
        schema=schema,
    ).select(
        F.struct(F.col("w_start").alias("start"), F.col("w_end").alias("end")).alias("window"),
        "category",
        "event_count",
        "total_amount",
        "avg_amount",
        "max_amount",
        "stddev_amount",
    )

    gold_stream.upsert_gold_batch(raw_batch, batch_id=1)

    metrics = {r["category"]: r for r in spark.read.format("delta").load(metrics_path).collect()}
    alerts = {r["category"]: r for r in spark.read.format("delta").load(alerts_path).collect()}

    assert len(metrics) == 4
    assert set(alerts.keys()) == {"electronics", "travel", "gaming"}
    assert alerts["electronics"]["alert_reason"] == "HIGH_Z_SCORE_SPIKE"
    assert alerts["electronics"]["z_score"] == 4.0
    assert alerts["travel"]["alert_reason"] == "AMOUNT_THRESHOLD_BREACH"
    assert alerts["travel"]["z_score"] == 2.67
    assert alerts["gaming"]["alert_reason"] == "AMOUNT_THRESHOLD_BREACH"
    assert alerts["gaming"]["z_score"] is None

    # Re-run with updated grocery window -> should update in place, not duplicate
    updated_grocery = spark.createDataFrame(
        [(ws, we, "grocery", 20, 500.0, 25.0, 45.0, 10.0)],
        schema=schema,
    ).select(
        F.struct(F.col("w_start").alias("start"), F.col("w_end").alias("end")).alias("window"),
        "category",
        "event_count",
        "total_amount",
        "avg_amount",
        "max_amount",
        "stddev_amount",
    )
    gold_stream.upsert_gold_batch(updated_grocery, batch_id=2)

    metrics_after = {r["category"]: r for r in spark.read.format("delta").load(metrics_path).collect()}
    assert len(metrics_after) == 4
    assert metrics_after["grocery"]["event_count"] == 20