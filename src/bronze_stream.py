import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import config
from config import (
    BRONZE_EVENTS_PATH,
    BRONZE_QUARANTINE_PATH,
    CHECKPOINT_DIR,
    EVENT_SCHEMA,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    MAX_OFFSETS_PER_TRIGGER,
    TRIGGER_INTERVAL,
    build_spark_session,
    checkpoint_app_id,
)

log = logging.getLogger("bronze")

BRONZE_EVENTS_COLUMNS = [
    "event_id",
    "user_id",
    "event_ts",
    "event_type",
    "category",
    "device_id",
    "amount",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_ts",
    "ingest_ts",
    "raw_payload",
]


def _idempotent_append(df: DataFrame, path: str, app_id: str, batch_id: int) -> None:
    """Append with a Delta (txnAppId, txnVersion) pair so a replayed micro-batch is skipped, not duplicated."""
    (
        df.write.format("delta")
        .mode("append")
        .option("txnAppId", app_id)
        .option("txnVersion", batch_id)
        .option("mergeSchema", "true")
        .save(path)
    )


def route_bronze_batch(batch_df: DataFrame, batch_id: int, app_id: str = "bronze") -> None:
    if batch_df.isEmpty():
        return

    parsed = (
        batch_df.select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("value").cast("string").alias("raw_payload"),
            F.current_timestamp().alias("ingest_ts"),
        )
        .withColumn("parsed", F.from_json("raw_payload", EVENT_SCHEMA))
        .withColumn(
            "is_valid",
            F.col("parsed").isNotNull()
            & F.col("parsed.event_id").isNotNull()
            & F.col("parsed.user_id").isNotNull()
            & F.to_timestamp("parsed.event_ts").isNotNull()
            & F.col("parsed.event_type").isNotNull()
            & F.col("parsed.category").isNotNull()
            & F.col("parsed.amount").isNotNull()
            & (F.col("parsed.amount") > 0),
        )
        .persist()
    )

    try:
        valid_df = parsed.filter(F.col("is_valid")).select(
            "parsed.event_id",
            "parsed.user_id",
            F.to_timestamp("parsed.event_ts").alias("event_ts"),
            "parsed.event_type",
            "parsed.category",
            "parsed.device_id",
            "parsed.amount",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_ts",
            "ingest_ts",
            "raw_payload",
        )
        quarantine_df = parsed.filter(~F.col("is_valid")).select(
            "raw_payload",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_ts",
            "ingest_ts",
            F.lit("SCHEMA_OR_REQUIRED_FIELD_FAILURE").alias("error_reason"),
        )

        # Always write both tables (empty appends are cheap) so the txn version advances in lockstep
        _idempotent_append(valid_df, BRONZE_EVENTS_PATH, f"{app_id}-events", batch_id)
        _idempotent_append(quarantine_df, BRONZE_QUARANTINE_PATH, f"{app_id}-quarantine", batch_id)
        log.info("bronze batch written", extra={"batch_id": batch_id})
    finally:
        parsed.unpersist()


def start_bronze(spark: SparkSession, trigger_interval: str = TRIGGER_INTERVAL):
    config.ensure_topic(KAFKA_TOPIC)
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .load()
    )
    app_id = checkpoint_app_id("bronze")
    return (
        kafka_stream.writeStream.foreachBatch(lambda df, bid: route_bronze_batch(df, bid, app_id))
        .option("checkpointLocation", str(CHECKPOINT_DIR / "bronze"))
        .trigger(processingTime=trigger_interval)
        .start()
    )


def main() -> None:
    config.setup_logging("bronze")
    spark = build_spark_session("BronzeIngestionStream")
    query = start_bronze(spark)
    config.attach_progress_logger(spark, "bronze")
    config.run_until_stopped(spark, query)


if __name__ == "__main__":
    main()
