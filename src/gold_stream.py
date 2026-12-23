from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import (
    CHECKPOINT_DIR,
    GOLD_ALERTS_PATH,
    GOLD_METRICS_PATH,
    SILVER_EVENTS_PATH,
    TRIGGER_INTERVAL,
    WATERMARK_DELAY,
    build_spark_session,
)
from silver_stream import wait_for_delta_table


def init_gold_tables(spark: SparkSession) -> None:
    (
        DeltaTable.createIfNotExists(spark)
        .location(GOLD_METRICS_PATH)
        .addColumn("event_date", "DATE", nullable=False)
        .addColumn("window_start", "TIMESTAMP", nullable=False)
        .addColumn("window_end", "TIMESTAMP", nullable=False)
        .addColumn("category", "STRING", nullable=False)
        .addColumn("event_count", "BIGINT", nullable=False)
        .addColumn("total_amount", "DOUBLE", nullable=False)
        .addColumn("avg_amount", "DOUBLE", nullable=False)
        .addColumn("max_amount", "DOUBLE", nullable=False)
        .addColumn("stddev_amount", "DOUBLE")
        .addColumn("updated_at", "TIMESTAMP", nullable=False)
        .clusterBy("event_date", "category")
        .execute()
    )
    (
        DeltaTable.createIfNotExists(spark)
        .location(GOLD_ALERTS_PATH)
        .addColumn("event_date", "DATE", nullable=False)
        .addColumn("window_start", "TIMESTAMP", nullable=False)
        .addColumn("window_end", "TIMESTAMP", nullable=False)
        .addColumn("category", "STRING", nullable=False)
        .addColumn("event_count", "BIGINT", nullable=False)
        .addColumn("avg_amount", "DOUBLE", nullable=False)
        .addColumn("max_amount", "DOUBLE", nullable=False)
        .addColumn("z_score", "DOUBLE")
        .addColumn("alert_reason", "STRING", nullable=False)
        .addColumn("updated_at", "TIMESTAMP", nullable=False)
        .clusterBy("event_date", "category")
        .execute()
    )


def upsert_gold_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    metrics = (
        batch_df.select(
            F.to_date("window.start").alias("event_date"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "category",
            "event_count",
            F.round("total_amount", 2).alias("total_amount"),
            F.round("avg_amount", 2).alias("avg_amount"),
            F.round("max_amount", 2).alias("max_amount"),
            F.round("stddev_amount", 2).alias("stddev_amount"),
            F.current_timestamp().alias("updated_at"),
        )
        .persist()
    )

    try:
        spark = batch_df.sparkSession
        merge_cond = (
            "target.window_start = src.window_start "
            "AND target.window_end = src.window_end "
            "AND target.category = src.category"
        )

        metrics_table = DeltaTable.forPath(spark, GOLD_METRICS_PATH)
        (
            metrics_table.alias("target")
            .merge(metrics.alias("src"), merge_cond)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        # Flag statistical spikes (z-score >= 3.0) or high-amount bursts (>= 500)
        alerts = (
            metrics.withColumn(
                "z_score",
                F.when(
                    F.col("stddev_amount") > 0,
                    F.round((F.col("max_amount") - F.col("avg_amount")) / F.col("stddev_amount"), 2),
                ),
            )
            .filter((F.col("z_score") >= 3.0) | (F.col("max_amount") >= 500.0))
            .withColumn(
                "alert_reason",
                F.when(F.col("z_score") >= 3.0, F.lit("HIGH_Z_SCORE_SPIKE")).otherwise(
                    F.lit("AMOUNT_THRESHOLD_BREACH")
                ),
            )
            .select(
                "event_date",
                "window_start",
                "window_end",
                "category",
                "event_count",
                "avg_amount",
                "max_amount",
                "z_score",
                "alert_reason",
                "updated_at",
            )
        )

        alert_count = alerts.count()
        if alert_count > 0:
            alerts_table = DeltaTable.forPath(spark, GOLD_ALERTS_PATH)
            (
                alerts_table.alias("target")
                .merge(alerts.alias("src"), merge_cond)
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

        # Run incremental Liquid Clustering compaction every 10 batches
        if batch_id > 0 and batch_id % 10 == 0:
            metrics_table.optimize().executeCompaction()

        print(f"[Gold batch {batch_id}] windows={metrics.count()}, alerts={alert_count}")
    finally:
        metrics.unpersist()


def main() -> None:
    spark = build_spark_session("GoldAggregationAndAnomalyStream")
    init_gold_tables(spark)
    wait_for_delta_table(spark, SILVER_EVENTS_PATH)

    silver_stream = spark.readStream.format("delta").load(SILVER_EVENTS_PATH)

    windowed = (
        silver_stream.withWatermark("event_ts", WATERMARK_DELAY)
        .groupBy(F.window("event_ts", "1 minute"), "category")
        .agg(
            F.count("*").alias("event_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_amount"),
            F.max("amount").alias("max_amount"),
            F.stddev("amount").alias("stddev_amount"),
        )
    )

    query = (
        windowed.writeStream.outputMode("update")
        .foreachBatch(upsert_gold_batch)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "gold"))
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
