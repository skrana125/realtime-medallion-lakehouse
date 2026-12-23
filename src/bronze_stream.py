from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from config import (
    BRONZE_EVENTS_PATH,
    BRONZE_QUARANTINE_PATH,
    CHECKPOINT_DIR,
    EVENT_SCHEMA,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    TRIGGER_INTERVAL,
    build_spark_session,
)


def route_bronze_batch(batch_df: DataFrame, batch_id: int) -> None:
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
            & F.col("parsed.amount").isNotNull(),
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

        valid_count = valid_df.count()
        bad_count = quarantine_df.count()

        if valid_count > 0:
            valid_df.write.format("delta").mode("append").save(BRONZE_EVENTS_PATH)
        if bad_count > 0:
            quarantine_df.write.format("delta").mode("append").save(BRONZE_QUARANTINE_PATH)

        print(f"[Bronze batch {batch_id}] valid={valid_count}, quarantined={bad_count}")
    finally:
        parsed.unpersist()


def main() -> None:
    spark = build_spark_session("BronzeIngestionStream")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    query = (
        kafka_stream.writeStream.foreachBatch(route_bronze_batch)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "bronze"))
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
