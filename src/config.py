import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Paths (override via env vars later if needed)
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("LAKEHOUSE_DATA_DIR", BASE_DIR / "lakehouse_data"))
CHECKPOINT_DIR = DATA_DIR / "_checkpoints"

BRONZE_EVENTS_PATH = str(DATA_DIR / "bronze" / "events")
BRONZE_QUARANTINE_PATH = str(DATA_DIR / "bronze" / "quarantine")
SILVER_EVENTS_PATH = str(DATA_DIR / "silver" / "events")
GOLD_METRICS_PATH = str(DATA_DIR / "gold" / "category_metrics")
GOLD_ALERTS_PATH = str(DATA_DIR / "gold" / "anomaly_alerts")

# Kafka & Streaming settings
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "clickstream.transactions")
WATERMARK_DELAY = "2 minutes"
TRIGGER_INTERVAL = "5 seconds"

# Matching Maven coordinates for PySpark 4.3.0 + Scala 2.13 + Delta 4.5.0
SPARK_PACKAGES = (
    "io.delta:delta-spark_4.3_2.13:4.5.0,"
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("event_ts", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("category", StringType(), False),
        StructField("device_id", StringType(), True),
        StructField("amount", DoubleType(), False),
    ]
)


def _prepare_windows_env() -> dict:
    """Return extra Spark configs needed to run local Spark on Windows without a real Hadoop install."""
    java_home = os.environ.get("JAVA_HOME", "")
    if not java_home or not Path(java_home).exists():
        candidates = sorted(Path("C:/Program Files/Java").glob("jdk-*"), reverse=True)
        if candidates:
            os.environ["JAVA_HOME"] = str(candidates[0])
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    hadoop_home = BASE_DIR / ".tools" / "hadoop"
    if hadoop_home.exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["PATH"] = str(hadoop_home / "bin") + os.pathsep + os.environ.get("PATH", "")

    extra = {"spark.driver.host": "127.0.0.1", "spark.driver.bindAddress": "127.0.0.1"}
    winfs = BASE_DIR / ".tools" / "winfs" / "winfs.jar"
    if winfs.exists():
        extra.update(
            {
                "spark.driver.extraClassPath": str(winfs),
                "spark.hadoop.fs.file.impl": "devtools.WindowsLocalFileSystem",
                "spark.sql.streaming.checkpointFileManagerClass": (
                    "org.apache.spark.sql.execution.streaming.checkpointing."
                    "FileSystemBasedCheckpointFileManager"
                ),
            }
        )
    return extra


def build_spark_session(app_name: str) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    extra = _prepare_windows_env() if os.name == "nt" else {}
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.databricks.delta.legacy.allowAmbiguousPathsInCreateTable", "true")
    )
    for key, value in extra.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark




