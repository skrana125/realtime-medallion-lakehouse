import time

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config import (
    BRONZE_EVENTS_PATH,
    CHECKPOINT_DIR,
    SILVER_EVENTS_PATH,
    TRIGGER_INTERVAL,
    WATERMARK_DELAY,
    build_spark_session,
)


def init_silver_table(spark: SparkSession) -> None:
    (
        DeltaTable.createIfNotExists(spark)
        .location(SILVER_EVENTS_PATH)
        .addColumn("event_id", "STRING", nullable=False)
        .addColumn("user_id", "STRING", nullable=False)
        .addColumn("event_ts", "TIMESTAMP", nullable=False)
        .addColumn("event_date", "DATE", nullable=False)
        .addColumn("event_type", "STRING", nullable=False)
        .addColumn("category", "STRING", nullable=False)
        .addColumn("device_id", "STRING")
        .addColumn("amount", "DOUBLE", nullable=False)
        .addColumn("ingest_ts", "TIMESTAMP", nullable=False)
        .clusterBy("event_date", "category")
        .execute()
    )


def upsert_silver_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    # Deduplicate inside the micro-batch so Delta MERGE sees at most 1 row per event_id
    w = Window.partitionBy("event_id").orderBy(F.col("ingest_ts").desc())
    deduped = (
        batch_df.withColumn("event_date", F.to_date("event_ts"))
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "event_id",
            "user_id",
            "event_ts",
            "event_date",
            "event_type",
            "category",
            "device_id",
            "amount",
            "ingest_ts",
        )
    )

    silver_table = DeltaTable.forPath(batch_df.sparkSession, SILVER_EVENTS_PATH)
    # Insert-only MERGE keeps downstream streaming reads strictly append-compatible
    (
        silver_table.alias("target")
        .merge(deduped.alias("src"), "target.event_id = src.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"[Silver batch {batch_id}] new unique events in batch: {deduped.count()}")


def wait_for_delta_table(spark: SparkSession, path: str, poll_seconds: int = 5) -> None:
    """Block until the upstream Delta table exists and has a schema."""
    while True:
        try:
            if spark.read.format("delta").load(path).columns:
                return
        except Exception:
            pass
        print(f"Waiting for upstream Delta table at {path} ...", flush=True)
        time.sleep(poll_seconds)


def main() -> None:
    spark = build_spark_session("SilverCuratedStream")
    init_silver_table(spark)
    wait_for_delta_table(spark, BRONZE_EVENTS_PATH)

    bronze_stream = (
        spark.readStream.format("delta")
        .load(BRONZE_EVENTS_PATH)
        .withWatermark("event_ts", WATERMARK_DELAY)
        .dropDuplicates(["event_id", "event_ts"])
    )

    query = (
        bronze_stream.writeStream.foreachBatch(upsert_silver_batch)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "silver"))
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
