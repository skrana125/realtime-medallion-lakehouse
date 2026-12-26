import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

import config
from config import (
    ALERT_AMOUNT_ABS,
    ALERT_BASELINE_MINUTES,
    ALERT_MIN_BASELINE_EVENTS,
    ALERT_ZSCORE,
    GOLD_ALERTS_PATH,
    GOLD_CHECKPOINT,
    GOLD_METRICS_PATH,
    SILVER_EVENTS_PATH,
    TRIGGER_INTERVAL,
    USER_VELOCITY_THRESHOLD,
    USER_VELOCITY_WINDOW_SECONDS,
    build_spark_session,
)
from silver_stream import wait_for_delta_table

log = logging.getLogger("gold")

REASON_ZSCORE = "HIGH_Z_SCORE_SPIKE"
REASON_THRESHOLD = "AMOUNT_THRESHOLD_BREACH"
REASON_VELOCITY = "USER_SPEND_VELOCITY"

ALERT_COLUMNS = [
    "event_id",
    "event_ts",
    "event_date",
    "user_id",
    "category",
    "amount",
    "baseline_avg",
    "baseline_std",
    "z_score",
    "user_spend_window",
    "alert_reason",
    "updated_at",
]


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
        .addColumn("event_id", "STRING", nullable=False)
        .addColumn("event_ts", "TIMESTAMP", nullable=False)
        .addColumn("event_date", "DATE", nullable=False)
        .addColumn("user_id", "STRING", nullable=False)
        .addColumn("category", "STRING", nullable=False)
        .addColumn("amount", "DOUBLE", nullable=False)
        .addColumn("baseline_avg", "DOUBLE")
        .addColumn("baseline_std", "DOUBLE")
        .addColumn("z_score", "DOUBLE")
        .addColumn("user_spend_window", "DOUBLE")
        .addColumn("alert_reason", "STRING", nullable=False)
        .addColumn("updated_at", "TIMESTAMP", nullable=False)
        .clusterBy("event_date", "category")
        .execute()
    )


def compute_window_metrics(events: DataFrame) -> DataFrame:
    return (
        events.groupBy(F.window("event_ts", "1 minute").alias("w"), "category")
        .agg(
            F.count("*").alias("event_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_amount"),
            F.max("amount").alias("max_amount"),
            F.stddev("amount").alias("stddev_amount"),
        )
        .select(
            F.to_date("w.start").alias("event_date"),
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "category",
            "event_count",
            F.round("total_amount", 2).alias("total_amount"),
            F.round("avg_amount", 2).alias("avg_amount"),
            F.round("max_amount", 2).alias("max_amount"),
            F.round("stddev_amount", 2).alias("stddev_amount"),
            F.current_timestamp().alias("updated_at"),
        )
    )


def detect_anomalies(
    context: DataFrame,
    new_events: DataFrame,
    zscore: float = ALERT_ZSCORE,
    min_baseline: int = ALERT_MIN_BASELINE_EVENTS,
    amount_abs: float = ALERT_AMOUNT_ABS,
    baseline_minutes: int = ALERT_BASELINE_MINUTES,
    velocity_window_seconds: int = USER_VELOCITY_WINDOW_SECONDS,
    velocity_threshold: float = USER_VELOCITY_THRESHOLD,
) -> DataFrame:
    """Score `new_events` against statistics of EARLIER events only.

    `context` holds the history (up to `baseline_minutes` back) plus the new events. Each new
    event is compared with its category's baseline over the preceding window (excluding itself),
    so a spike can never hide inside its own average. Also flags the moment a user's trailing
    spend crosses `velocity_threshold`.
    """
    ts = F.unix_micros("event_ts")
    cat_w = Window.partitionBy("category").orderBy(ts).rangeBetween(-baseline_minutes * 60_000_000, -1)
    user_w = Window.partitionBy("user_id").orderBy(ts).rangeBetween(-velocity_window_seconds * 1_000_000, 0)

    scored = (
        context.withColumn("baseline_n", F.count("amount").over(cat_w))
        .withColumn("baseline_avg", F.avg("amount").over(cat_w))
        .withColumn("baseline_std", F.stddev("amount").over(cat_w))
        .withColumn("user_spend_window", F.sum("amount").over(user_w))
        .join(new_events.select("event_id"), "event_id", "left_semi")
        .withColumn(
            "z_score",
            F.when(F.col("baseline_std") > 0, (F.col("amount") - F.col("baseline_avg")) / F.col("baseline_std")),
        )
        .withColumn("updated_at", F.current_timestamp())
        .withColumn("event_date", F.to_date("event_ts"))
    )

    reasons = F.array(
        F.when((F.col("baseline_n") >= min_baseline) & (F.col("z_score") >= zscore), F.lit(REASON_ZSCORE)),
        F.when(F.col("amount") >= amount_abs, F.lit(REASON_THRESHOLD)),
        # Fire once, at the event where the user's trailing spend crosses the threshold
        F.when(
            (F.col("user_spend_window") >= velocity_threshold)
            & (F.col("user_spend_window") - F.col("amount") < velocity_threshold),
            F.lit(REASON_VELOCITY),
        ),
    )
    return (
        scored.withColumn("alert_reason", F.explode(F.filter(reasons, lambda r: r.isNotNull())))
        .withColumn("baseline_avg", F.round("baseline_avg", 2))
        .withColumn("baseline_std", F.round("baseline_std", 2))
        .withColumn("z_score", F.round("z_score", 2))
        .withColumn("user_spend_window", F.round("user_spend_window", 2))
        .select(*ALERT_COLUMNS)
    )


def upsert_gold_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Recompute everything the batch touches from Silver, then MERGE.

    Recompute-then-merge is idempotent: replaying a micro-batch after a crash rewrites identical
    rows, and late events simply refresh the windows they belong to.
    """
    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession
    new_events = batch_df.select("event_id", "event_ts").persist()
    try:
        bounds = new_events.agg(F.min("event_ts"), F.max("event_ts")).collect()[0]
        lo, hi = bounds[0], bounds[1]
        baseline_lo = F.lit(lo) - F.expr(
            f"INTERVAL {max(ALERT_BASELINE_MINUTES, USER_VELOCITY_WINDOW_SECONDS // 60 + 1)} MINUTES"
        )
        window_lo = F.date_trunc("minute", F.lit(lo))

        silver = spark.read.format("delta").load(SILVER_EVENTS_PATH)

        # Metrics: refresh every 1-minute window touched by this batch
        touched = (
            batch_df.groupBy(F.window("event_ts", "1 minute").alias("w"), "category")
            .count()
            .select(F.col("w.start").alias("window_start"), "category")
        )
        metrics = compute_window_metrics(
            silver.filter(
                (F.col("event_ts") >= window_lo) & (F.col("event_ts") < F.lit(hi) + F.expr("INTERVAL 1 MINUTES"))
            )
        )
        metrics = metrics.join(touched, ["window_start", "category"], "left_semi")
        (
            DeltaTable.forPath(spark, GOLD_METRICS_PATH)
            .alias("target")
            .merge(
                metrics.alias("src"),
                "target.window_start = src.window_start AND target.window_end = src.window_end "
                "AND target.category = src.category",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        # Alerts: score each new event against earlier history
        context = silver.filter(
            (F.col("event_date") >= F.to_date(baseline_lo))
            & (F.col("event_ts") >= baseline_lo)
            & (F.col("event_ts") <= F.lit(hi))
        ).select("event_id", "user_id", "event_ts", "category", "amount")
        alerts = detect_anomalies(context, new_events)
        (
            DeltaTable.forPath(spark, GOLD_ALERTS_PATH)
            .alias("target")
            .merge(
                alerts.alias("src"),
                "target.event_id = src.event_id AND target.alert_reason = src.alert_reason",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        log.info("gold batch merged", extra={"batch_id": batch_id})
    finally:
        new_events.unpersist()


def start_gold(spark: SparkSession, trigger_interval: str = TRIGGER_INTERVAL):
    init_gold_tables(spark)
    wait_for_delta_table(spark, SILVER_EVENTS_PATH)

    silver_stream = spark.readStream.format("delta").load(SILVER_EVENTS_PATH)
    return (
        silver_stream.writeStream.foreachBatch(upsert_gold_batch)
        .option("checkpointLocation", str(GOLD_CHECKPOINT))
        .trigger(processingTime=trigger_interval)
        .start()
    )


def main() -> None:
    config.setup_logging("gold")
    spark = build_spark_session("GoldAggregationAndAnomalyStream")
    query = start_gold(spark)
    config.attach_progress_logger(spark, "gold")
    config.run_until_stopped(spark, query)


if __name__ == "__main__":
    main()
