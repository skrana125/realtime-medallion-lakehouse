"""Central configuration: paths, Kafka topics, Spark/Delta settings and streaming intervals."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
CHECKPOINT_DIR = DATA_DIR / "checkpoints"

BRONZE_PATH = DATA_DIR / "bronze_events"
BRONZE_QUARANTINE_PATH = DATA_DIR / "bronze_quarantine"
SILVER_PATH = DATA_DIR / "silver_events"
GOLD_ANOMALY_PATH = DATA_DIR / "gold_anomaly_alerts"

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "clickstream_transactions"

# Must match the PySpark version exactly (Scala 2.13 build).
SPARK_VERSION = "4.3.0"
KAFKA_CONNECTOR_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}"
DELTA_PACKAGE = "io.delta:delta-spark_2.13:4.5.0"

WATERMARK_DELAY = "10 minutes"
TRIGGER_INTERVAL = "5 seconds"
