"""Fixed-burst benchmark: events/sec, micro-batch p95 latency, query latency before/after OPTIMIZE.

Runs in an isolated data dir and Kafka topic so it never touches the demo data.
Usage: python benchmarks/run_benchmark.py --events 50000
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN_ID = uuid.uuid4().hex[:6]
os.environ["LAKEHOUSE_DATA_DIR"] = str(ROOT / f"lakehouse_data_bench_{RUN_ID}")
os.environ["KAFKA_TOPIC"] = f"bench.{RUN_ID}"
sys.path.insert(0, str(ROOT / "src"))

import config  # noqa: E402
from bronze_stream import route_bronze_batch  # noqa: E402
from gold_stream import init_gold_tables, upsert_gold_batch  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from silver_stream import init_silver_table, upsert_silver_batch, wait_for_delta_table  # noqa: E402


def p95(values: list[float]) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1))))]


def time_query(spark, sql: str, runs: int = 5) -> float:
    spark.sql(sql).collect()  # warm-up
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        spark.sql(sql).collect()
        times.append((time.perf_counter() - t0) * 1000)
    return statistics.median(times)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=50000)
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--report", default=str(ROOT / "benchmarks" / "last_result.json"))
    args = ap.parse_args()

    spark = config.build_spark_session("Benchmark")
    init_silver_table(spark)
    init_gold_tables(spark)
    ckpt = config.CHECKPOINT_DIR

    start = time.perf_counter()
    prod = subprocess.run(
        [sys.executable, str(ROOT / "src" / "producer.py"), "--events", str(args.events), "--rate", "0"],
        capture_output=True, text=True, env=os.environ,
    )
    produce_s = time.perf_counter() - start
    print(prod.stdout.strip().splitlines()[-1] if prod.stdout.strip() else prod.stderr[-500:])
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 10000)
        .load()
    )
    bronze_q = (
        kafka_stream.writeStream.foreachBatch(route_bronze_batch)
        .option("checkpointLocation", str(ckpt / "bronze"))
        .trigger(processingTime="2 seconds")
        .start()
    )
    wait_for_delta_table(spark, config.BRONZE_EVENTS_PATH)
    silver_q = (
        spark.readStream.format("delta").load(config.BRONZE_EVENTS_PATH)
        .withWatermark("event_ts", config.WATERMARK_DELAY)
        .dropDuplicates(["event_id", "event_ts"])
        .writeStream.foreachBatch(upsert_silver_batch)
        .option("checkpointLocation", str(ckpt / "silver"))
        .trigger(processingTime="2 seconds")
        .start()
    )
    wait_for_delta_table(spark, config.SILVER_EVENTS_PATH)
    gold_q = (
        spark.readStream.format("delta").load(config.SILVER_EVENTS_PATH)
        .withWatermark("event_ts", config.WATERMARK_DELAY)
        .groupBy(F.window("event_ts", "1 minute"), "category")
        .agg(
            F.count("*").alias("event_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_amount"),
            F.max("amount").alias("max_amount"),
            F.stddev("amount").alias("stddev_amount"),
        )
        .writeStream.outputMode("update")
        .foreachBatch(upsert_gold_batch)
        .option("checkpointLocation", str(ckpt / "gold"))
        .trigger(processingTime="2 seconds")
        .start()
    )


    bronze_total = None
    deadline = time.time() + args.timeout
    last_silver, stable = -1, 0
    while time.time() < deadline:
        time.sleep(5)
        try:
            n = spark.read.format("delta").load(config.SILVER_EVENTS_PATH).count()
            b = spark.read.format("delta").load(config.BRONZE_EVENTS_PATH).count()
            q = spark.read.format("delta").load(config.BRONZE_QUARANTINE_PATH).count()
        except Exception:
            continue
        bronze_total = b + q
        print(f"  progress: bronze+quarantine={bronze_total:,} silver={n:,}", flush=True)
        if bronze_total >= args.events and n == last_silver:
            stable += 1
            if stable >= 3:
                break
        else:
            stable = 0
        last_silver = n
    end_to_end_s = time.perf_counter() - start

    durations = {}
    for name, q in (("bronze", bronze_q), ("silver", silver_q), ("gold", gold_q)):
        ms = [p["durationMs"]["triggerExecution"] for p in q.recentProgress if p.get("numInputRows", 0) > 0]
        # recentProgress keeps only the last 100 entries; that is enough for a burst of this size
        durations[name] = {"batches_sampled": len(ms), "p95_ms": round(p95(ms), 1) if ms else None}
    for q in (gold_q, silver_q, bronze_q):
        q.stop()

    silver_files_before = spark.sql(f"DESCRIBE DETAIL delta.`{config.SILVER_EVENTS_PATH}`").first()["numFiles"]
    cat = "gaming"
    queries = {
        "filter_category_date": (
            f"SELECT count(*), avg(amount) FROM delta.`{config.SILVER_EVENTS_PATH}` "
            f"WHERE category = '{cat}' AND event_date = current_date()"
        ),
        "group_by_category": (
            f"SELECT category, sum(amount) FROM delta.`{config.SILVER_EVENTS_PATH}` GROUP BY category"
        ),
    }
    before = {k: round(time_query(spark, v), 1) for k, v in queries.items()}
    spark.sql(f"OPTIMIZE delta.`{config.SILVER_EVENTS_PATH}`").collect()
    spark.sql(f"OPTIMIZE delta.`{config.GOLD_METRICS_PATH}`").collect()
    silver_files_after = spark.sql(f"DESCRIBE DETAIL delta.`{config.SILVER_EVENTS_PATH}`").first()["numFiles"]
    after = {k: round(time_query(spark, v), 1) for k, v in queries.items()}

    silver_rows = spark.read.format("delta").load(config.SILVER_EVENTS_PATH).count()
    result = {
        "events_sent": args.events,
        "producer_seconds": round(produce_s, 1),
        "end_to_end_seconds": round(end_to_end_s, 1),
        "end_to_end_events_per_sec": round(args.events / end_to_end_s, 1),
        "silver_rows": silver_rows,
        "microbatch_p95_ms": durations,
        "silver_files_before_optimize": silver_files_before,
        "silver_files_after_optimize": silver_files_after,
        "query_median_ms_before_optimize": before,
        "query_median_ms_after_optimize": after,
        "machine_note": f"{os.cpu_count()} logical CPUs, Spark local[*], Windows, single-node Kafka",
    }
    Path(args.report).write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
