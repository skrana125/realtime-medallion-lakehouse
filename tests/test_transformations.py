import json
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BinaryType,
    DateType,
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
    # Replaying the same micro-batch (e.g. after a crash before the checkpoint commit) must be a no-op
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


def _silver_schema():
    return StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("event_ts", TimestampType(), False),
            StructField("event_date", DateType(), False),
            StructField("event_type", StringType(), False),
            StructField("category", StringType(), False),
            StructField("device_id", StringType(), True),
            StructField("amount", DoubleType(), False),
            StructField("ingest_ts", TimestampType(), False),
        ]
    )


def _event(i, ts, user, category, amount):
    return (f"e{i}", user, ts, ts.date(), "purchase", category, "d1", amount, ts)


def test_detect_anomalies_compares_against_earlier_events(spark):
    t0 = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    # 40 normal grocery events (amount 20..30) from different users, then one spike
    history = [_event(i, t0 + timedelta(seconds=i), f"u{i}", "grocery", 20.0 + (i % 11)) for i in range(40)]
    spike = _event(100, t0 + timedelta(seconds=60), "spiker", "grocery", 400.0)
    # same-sized event in a category with too little history -> no z-score alert
    cold = _event(101, t0 + timedelta(seconds=61), "u_cold", "travel", 400.0)
    ordinary = _event(102, t0 + timedelta(seconds=62), "u_ok", "grocery", 25.0)

    context = spark.createDataFrame(history + [spike, cold, ordinary], schema=_silver_schema()).select(
        "event_id", "user_id", "event_ts", "category", "amount"
    )
    new_events = context.filter(F.col("event_id").isin("e100", "e101", "e102"))

    alerts = {
        (r["event_id"], r["alert_reason"]): r for r in gold_stream.detect_anomalies(context, new_events).collect()
    }

    assert ("e100", "HIGH_Z_SCORE_SPIKE") in alerts
    assert alerts[("e100", "HIGH_Z_SCORE_SPIKE")]["z_score"] > 4
    assert alerts[("e100", "HIGH_Z_SCORE_SPIKE")]["baseline_avg"] < 40  # baseline excludes the spike itself
    assert ("e101", "HIGH_Z_SCORE_SPIKE") not in alerts
    assert not any(eid == "e102" for eid, _ in alerts)


def test_detect_anomalies_flags_user_velocity_once(spark):
    t0 = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    rows = [_event(i, t0 + timedelta(seconds=30 * i), "big_spender", "fashion", 400.0) for i in range(6)]
    context = spark.createDataFrame(rows, schema=_silver_schema()).select(
        "event_id", "user_id", "event_ts", "category", "amount"
    )
    alerts = gold_stream.detect_anomalies(context, context, velocity_threshold=1000.0, amount_abs=10_000.0).collect()
    velocity = [r for r in alerts if r["alert_reason"] == "USER_SPEND_VELOCITY"]
    assert len(velocity) == 1  # fires only at the event that crosses the threshold
    assert velocity[0]["event_id"] == "e2"  # 400 + 400 + 400 = 1200 >= 1000
    assert velocity[0]["user_spend_window"] == 1200.0


def test_gold_batch_is_idempotent_and_refreshes_late_windows(spark, tmp_path, monkeypatch):
    silver_path = str(tmp_path / "silver")
    metrics_path = str(tmp_path / "gold" / "metrics")
    alerts_path = str(tmp_path / "gold" / "alerts")
    monkeypatch.setattr(silver_stream, "SILVER_EVENTS_PATH", silver_path)
    monkeypatch.setattr(gold_stream, "SILVER_EVENTS_PATH", silver_path)
    monkeypatch.setattr(gold_stream, "GOLD_METRICS_PATH", metrics_path)
    monkeypatch.setattr(gold_stream, "GOLD_ALERTS_PATH", alerts_path)
    silver_stream.init_silver_table(spark)
    gold_stream.init_gold_tables(spark)

    t0 = datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc)
    first = [_event(1, t0, "u1", "gaming", 700.0), _event(2, t0 + timedelta(seconds=5), "u2", "gaming", 30.0)]
    spark.createDataFrame(first, schema=_silver_schema()).write.format("delta").mode("append").save(silver_path)
    batch = spark.read.format("delta").load(silver_path)

    gold_stream.upsert_gold_batch(batch, batch_id=1)
    gold_stream.upsert_gold_batch(batch, batch_id=1)  # replay

    metrics = spark.read.format("delta").load(metrics_path).collect()
    assert len(metrics) == 1 and metrics[0]["event_count"] == 2
    alerts = spark.read.format("delta").load(alerts_path).collect()
    assert [(a["event_id"], a["alert_reason"]) for a in alerts] == [("e1", "AMOUNT_THRESHOLD_BREACH")]

    # A late event for the same minute refreshes that window in place
    late = [_event(3, t0 + timedelta(seconds=10), "u3", "gaming", 20.0)]
    spark.createDataFrame(late, schema=_silver_schema()).write.format("delta").mode("append").save(silver_path)
    gold_stream.upsert_gold_batch(spark.read.format("delta").load(silver_path).filter("event_id = 'e3'"), batch_id=2)
    metrics = spark.read.format("delta").load(metrics_path).collect()
    assert len(metrics) == 1 and metrics[0]["event_count"] == 3
