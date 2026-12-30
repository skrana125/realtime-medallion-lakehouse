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


def _load_dotenv(path: Path) -> None:
    """Read KEY=VALUE lines from .env without overriding variables that are already set."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, _, value = line.partition("=")
        value = value.strip().strip("\"'")
        if value:
            os.environ.setdefault(name.strip(), value)


_load_dotenv(BASE_DIR / ".env")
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

# Anomaly detection tuning (gold layer). A profile sets defaults for one data source; any individual
# ALERT_* / USER_VELOCITY_* environment variable still overrides it. "amount" means something different per
# source (currency, bytes, USD notional, characters, knots, bikes, magnitude), so each profile has its own scale.
#   velocity_threshold 1e12 = effectively off: a trailing 5-minute sum is not meaningful for that source.
_PROFILE_DEFAULTS = {"zscore": 4.0, "min_baseline": 30, "baseline_minutes": 30}
ALERT_PROFILES = {
    # amounts of 5-120 currency units (built-in producer / typical transactions)
    "synthetic": {"amount_abs": 500, "velocity_threshold": 3000},
    # absolute byte change of Wikipedia edits (median ~300, p99 ~8,000, heavy tailed)
    "wikimedia": {"amount_abs": 20000, "velocity_threshold": 250000},
    # trade notional in USD per product (median ~$10, p99 ~$6.5k, max seen ~$13k in a minute)
    "coinbase": {"amount_abs": 50000, "velocity_threshold": 2_000_000},
    # post length in characters (limit is 300 graphemes, so length alone is a weak signal); velocity = spammy accounts
    "bluesky": {"amount_abs": 310, "velocity_threshold": 3000},
    # ground speed in knots (airliners cruise 400-550, measured p99 530, max 539)
    "flights": {"amount_abs": 650, "velocity_threshold": 1e12},
    # bikes available at a station (median 11, p99 68, max 95 measured)
    "citibike": {"amount_abs": 150, "velocity_threshold": 1e12},
    # magnitude; quakes are sparse so the baseline is wider and needs fewer events
    "earthquakes": {
        "amount_abs": 5.0,
        "velocity_threshold": 1e12,
        "zscore": 3.0,
        "min_baseline": 10,
        "baseline_minutes": 360,
    },
}
ALERT_PROFILE = os.environ.get("ALERT_PROFILE", "synthetic")
if ALERT_PROFILE not in ALERT_PROFILES:
    raise ValueError(f"ALERT_PROFILE must be one of {sorted(ALERT_PROFILES)}, got {ALERT_PROFILE!r}")
_profile = {**_PROFILE_DEFAULTS, **ALERT_PROFILES[ALERT_PROFILE]}
ALERT_ZSCORE = float(os.environ.get("ALERT_ZSCORE", _profile["zscore"]))
ALERT_MIN_BASELINE_EVENTS = int(os.environ.get("ALERT_MIN_BASELINE_EVENTS", _profile["min_baseline"]))
ALERT_AMOUNT_ABS = float(os.environ.get("ALERT_AMOUNT_ABS", _profile["amount_abs"]))
ALERT_BASELINE_MINUTES = int(os.environ.get("ALERT_BASELINE_MINUTES", _profile["baseline_minutes"]))
USER_VELOCITY_WINDOW_SECONDS = int(os.environ.get("USER_VELOCITY_WINDOW_SECONDS", "300"))
USER_VELOCITY_THRESHOLD = float(os.environ.get("USER_VELOCITY_THRESHOLD", _profile["velocity_threshold"]))


def profile_thresholds(profile: str) -> dict[str, float]:
    """Alert thresholds for a profile; explicit ALERT_AMOUNT_ABS / USER_VELOCITY_THRESHOLD env vars still win."""
    base = ALERT_PROFILES[profile]
    return {
        "amount_abs": float(os.environ.get("ALERT_AMOUNT_ABS", base["amount_abs"])),
        "velocity_threshold": float(os.environ.get("USER_VELOCITY_THRESHOLD", base["velocity_threshold"])),
    }


# Live public sources. `option` is the single optional setting the UI offers for a source (passed to the bridge
# as --option); a `choices` list turns it into a dropdown.
LIVE_SOURCES = {
    "coinbase": {
        "label": "Coinbase Crypto Trades",
        "unit": "USD",
        "profile": "coinbase",
        "transport": "Push WebSocket (sub-second on matched trades)",
        "endpoint": "wss://ws-feed.exchange.coinbase.com (ticker channel)",
        "amount": "Trade notional in USD (price x last_size): whale trades spike",
        "mapping": "category = product (BTC-USD, ...), user = product + taker side, device = buy/sell",
        "option": {
            "label": "Products (comma separated)",
            "default": "BTC-USD,ETH-USD,SOL-USD,XRP-USD,DOGE-USD,ADA-USD,LTC-USD,AVAX-USD",
        },
    },
    "bluesky": {
        "label": "Bluesky Live Posts",
        "unit": "chars",
        "profile": "bluesky",
        "transport": "Push WebSocket (continuous firehose, ~20 posts/s)",
        "endpoint": "wss://jetstream2.us-east.bsky.network/subscribe (collection app.bsky.feed.post)",
        "amount": "Post length in characters. Length is a weak anomaly signal (limit is 300); "
        "the per-account velocity alert (characters in 5 minutes) is the useful one",
        "mapping": "category = post language, user = author DID, type = post / reply",
        "option": {"label": "Only this language (optional, e.g. en)", "default": ""},
    },
    "wikimedia": {
        "label": "Wikimedia Live Edits",
        "unit": "bytes",
        "profile": "wikimedia",
        "transport": "Push SSE (about 40 changes/s, about 40% are edits)",
        "endpoint": "https://stream.wikimedia.org/v2/stream/recentchange",
        "amount": "Byte-size change of the edit (|new - old|): mass deletions and bulk imports spike",
        "mapping": "category = wiki (enwiki, ...), user = editor, device = bot / human",
        "option": {"label": "Only this wiki (optional, e.g. enwiki)", "default": ""},
    },
    "flights": {
        "label": "Live Flights (adsb.fi)",
        "unit": "kn",
        "profile": "flights",
        "transport": "REST poll (every 10 s; adsb.fi allows about 1 request/s)",
        "endpoint": "https://opendata.adsb.fi/api/v3/lat/{lat}/lon/{lon}/dist/{dist}",
        "amount": "Aircraft ground speed in knots (aircraft that are stationary are skipped)",
        "mapping": "category = ADS-B emitter category (A3 = large airliner), user = aircraft hex, device = type code",
        "option": {"label": "Area: lat,lon,radius in nautical miles (max 250)", "default": "40.64,-73.78,250"},
    },
    "citibike": {
        "label": "NYC Citi Bike Stations",
        "unit": "bikes",
        "profile": "citibike",
        "transport": "REST poll (every 60 s, the feed's TTL)",
        "endpoint": "https://gbfs.citibikenyc.com/gbfs/en/station_status.json",
        "amount": "Bikes available at the station (stations reporting 0 bikes are skipped: amount must be > 0)",
        "mapping": "category = NYC region, user = station id; one event each time a station reports",
        "option": None,
    },
    "earthquakes": {
        "label": "USGS Live Earthquakes",
        "unit": "mag",
        "profile": "earthquakes",
        "transport": "REST poll (every 60 s; the feed updates every minute)",
        "endpoint": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{window}.geojson",
        "amount": "Earthquake magnitude (zero and negative magnitudes are skipped: amount must be > 0)",
        "mapping": "category = event type, user = reporting network, device = review status; "
        "the first-seen magnitude is kept",
        "option": {"label": "Feed window", "choices": ["all_hour", "all_day"], "default": "all_hour"},
    },
}

# Pipelines. Each one is a fully isolated pipeline (own Kafka topic, data folder, checkpoints and logs under
# DATA_DIR/modes/<key>), so synthetic, uploaded and every live source can never mix or contaminate each other's
# validation. The UI shows three groups: synthetic, upload and live (with a dropdown of live sources).
TOPIC_PREFIX = os.environ.get("LAKEHOUSE_TOPIC_PREFIX", "lakehouse")

MODES = {
    "synthetic": {
        "label": "Synthetic data generator",
        "group": "synthetic",
        "unit": "",
        "topic": f"{TOPIC_PREFIX}.synthetic",
        "profile": "synthetic",
        "blurb": "Generated transactions with deliberately injected faults (malformed, duplicate, late, spikes). "
        "Validated against the recorded ground truth: quality checks plus alert precision/recall.",
    },
    "upload": {
        "label": "Upload my own file",
        "group": "upload",
        "unit": "",
        "topic": f"{TOPIC_PREFIX}.upload",
        "profile": "synthetic",
        "blurb": "Your CSV / JSON / JSONL file. Validated before anything is sent (columns, types, "
        "timestamps, amounts) and reconciled against the pipeline afterwards.",
    },
}
for _key, _spec in LIVE_SOURCES.items():
    MODES[f"live_{_key}"] = {
        "label": _spec["label"],
        "group": "live",
        "source": _key,
        "unit": _spec["unit"],
        "topic": f"{TOPIC_PREFIX}.live.{_key}",
        "profile": _spec["profile"],
        "blurb": f"Real public data: {_spec['label']}. Only real events from this feed can reach this pipeline, "
        "and its validation verifies exactly that.",
    }

GROUPS = {
    "synthetic": "Synthetic data generator",
    "upload": "Upload my own file",
    "live": "Real-time public feed",
}


def mode_dir(mode: str) -> Path:
    return DATA_DIR / "modes" / mode


def table_paths(data_dir: Path) -> dict[str, str]:
    """Delta table locations for a data directory (same layout the streams use)."""
    return {
        "bronze": str(data_dir / "bronze" / "events"),
        "quarantine": str(data_dir / "bronze" / "quarantine"),
        "silver": str(data_dir / "silver" / "events"),
        "metrics": str(data_dir / "gold" / "category_metrics"),
        "alerts": str(data_dir / "gold" / "alerts"),
    }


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


def ensure_topic(topic: str, partitions: int = 3) -> None:
    """Create the Kafka topic if it does not exist yet, so Bronze can start before any data is sent."""
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    try:
        if topic not in set(admin.list_topics()):
            try:
                admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()
