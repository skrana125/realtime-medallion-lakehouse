import json
import logging
import os
import signal
import sys
import threading
import time
import uuid
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Paths and runtime settings are overridable via environment variables
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("LAKEHOUSE_DATA_DIR", BASE_DIR / "lakehouse_data"))
CHECKPOINT_DIR = DATA_DIR / "_checkpoints"
# v2 = stateless silver/gold designs; older stateful checkpoints are not compatible
SILVER_CHECKPOINT = CHECKPOINT_DIR / "silver_v2"
GOLD_CHECKPOINT = CHECKPOINT_DIR / "gold_v2"

BRONZE_EVENTS_PATH = str(DATA_DIR / "bronze" / "events")
BRONZE_QUARANTINE_PATH = str(DATA_DIR / "bronze" / "quarantine")
SILVER_EVENTS_PATH = str(DATA_DIR / "silver" / "events")
GOLD_METRICS_PATH = str(DATA_DIR / "gold" / "category_metrics")
GOLD_ALERTS_PATH = str(DATA_DIR / "gold" / "alerts")
GROUND_TRUTH_PATH = DATA_DIR / "ground_truth" / "spikes.jsonl"

# Kafka & Streaming settings
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "clickstream.transactions")
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "10 minutes")
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "5 seconds")
MAX_OFFSETS_PER_TRIGGER = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "10000"))

# Anomaly detection tuning (gold layer). A profile sets defaults for a data source; any individual
# ALERT_* / USER_VELOCITY_* environment variable still overrides it.
#   synthetic : amounts of 5-120 currency units (the built-in producer / typical transactions)
#   wikimedia : absolute byte change of live Wikipedia edits (median ~300, p99 ~8,000, heavy tailed)
ALERT_PROFILES = {
    "synthetic": {"amount_abs": 500, "velocity_threshold": 3000},
    "wikimedia": {"amount_abs": 20000, "velocity_threshold": 250000},
}
ALERT_PROFILE = os.environ.get("ALERT_PROFILE", "synthetic")
if ALERT_PROFILE not in ALERT_PROFILES:
    raise ValueError(f"ALERT_PROFILE must be one of {sorted(ALERT_PROFILES)}, got {ALERT_PROFILE!r}")
_profile = ALERT_PROFILES[ALERT_PROFILE]
ALERT_ZSCORE = float(os.environ.get("ALERT_ZSCORE", "4.0"))
ALERT_MIN_BASELINE_EVENTS = int(os.environ.get("ALERT_MIN_BASELINE_EVENTS", "30"))
ALERT_AMOUNT_ABS = float(os.environ.get("ALERT_AMOUNT_ABS", _profile["amount_abs"]))
ALERT_BASELINE_MINUTES = int(os.environ.get("ALERT_BASELINE_MINUTES", "30"))
USER_VELOCITY_WINDOW_SECONDS = int(os.environ.get("USER_VELOCITY_WINDOW_SECONDS", "300"))
USER_VELOCITY_THRESHOLD = float(os.environ.get("USER_VELOCITY_THRESHOLD", _profile["velocity_threshold"]))
# Matching Maven coordinates for PySpark 4.3.0 + Scala 2.13 + Delta 4.5.0
SPARK_PACKAGES = "io.delta:delta-spark_4.3_2.13:4.5.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"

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


def checkpoint_app_id(name: str) -> str:
    """Stable id for idempotent Delta writes, stored inside the checkpoint dir.

    Deleting a checkpoint deletes the id too, so a fresh checkpoint (batch ids restarting at 0)
    never collides with transaction versions recorded by an older run.
    """
    ckpt = CHECKPOINT_DIR / name
    ckpt.mkdir(parents=True, exist_ok=True)
    id_file = ckpt / "app_id"
    if not id_file.exists():
        id_file.write_text(uuid.uuid4().hex, encoding="utf-8")
    return f"{name}-{id_file.read_text(encoding='utf-8').strip()}"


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
                    "org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager"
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


class JsonFormatter(logging.Formatter):
    """One JSON object per line: timestamp, level, service plus any structured `extra` fields."""

    FIELDS = ("batch_id", "row_count", "duration_ms")

    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + "Z",
            "level": record.levelname,
            "service": self.service,
            "message": record.getMessage(),
        }
        for field in self.FIELDS:
            if hasattr(record, field):
                entry[field] = getattr(record, field)
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def setup_logging(service: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(os.environ.get("LOG_LEVEL", "INFO"))
    logging.getLogger("py4j").setLevel(logging.WARNING)


def attach_progress_logger(spark: SparkSession, service: str) -> None:
    """Log every micro-batch's throughput, duration and watermark via a StreamingQueryListener."""
    from pyspark.sql.streaming import StreamingQueryListener

    log = logging.getLogger(service)

    class _Listener(StreamingQueryListener):
        def onQueryStarted(self, event):
            log.info("query started")

        def onQueryProgress(self, event):
            p = event.progress
            log.info(
                "micro-batch progress "
                f"input_rps={p.inputRowsPerSecond} processed_rps={p.processedRowsPerSecond} "
                f"watermark={p.eventTime.get('watermark')}",
                extra={
                    "batch_id": p.batchId,
                    "row_count": p.numInputRows,
                    "duration_ms": p.batchDuration,
                },
            )

        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            log.info("query terminated")

    spark.streams.addListener(_Listener())


def run_until_stopped(spark: SparkSession, query) -> None:
    """Block until the query ends; SIGINT/SIGTERM stop it cleanly so the in-flight batch commits first."""
    stop = threading.Event()

    def _handler(signum, _frame):
        logging.getLogger("shutdown").info(f"signal {signum} received; stopping query")
        stop.set()

    signal.signal(signal.SIGINT, _handler)
    signal.signal(signal.SIGTERM, _handler)
    while query.isActive and not stop.is_set():
        query.awaitTermination(1)
    if query.isActive:
        query.stop()
    spark.stop()
