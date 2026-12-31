"""Read-only data access and metric calculations for the dashboard (no Spark, no Streamlit).

Tables are read with delta-rs, which opens the Spark-written Delta tables directly. That keeps the dashboard
responsive (about a second for 500k rows, no JVM) and lets it auto-refresh without competing with the streams for
memory. Everything here is a pure function of table contents or file timestamps, so it is unit-testable.
"""

import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

LAYERS = ("bronze", "quarantine", "silver", "metrics", "alerts")
ALERT_REASONS = {
    "HIGH_Z_SCORE_SPIKE": "Statistical spike",
    "AMOUNT_THRESHOLD_BREACH": "Over absolute limit",
    "USER_SPEND_VELOCITY": "High user velocity",
}
# Severity, highest first. A statistical spike that is also over the absolute limit is the strongest signal.
SEVERITY_ORDER = ("high", "medium", "low")


@dataclass
class LayerCounts:
    bronze: int | None = None
    quarantine: int | None = None
    silver: int | None = None
    metrics: int | None = None
    alerts: int | None = None

    @property
    def has_data(self) -> bool:
        return any(v for v in (self.bronze, self.silver))


@dataclass
class Kpis:
    events_per_sec: float | None
    bronze_to_silver_lag: int | None
    silver_to_gold_lag: int | None
    quarantine_pct: float | None
    open_alerts: int | None
    last_event_age_s: float | None
    notes: list[str] = field(default_factory=list)


# delta-rs crashes the whole process (access violation in DeltaTable.__init__) when it is called from Streamlit script
# threads, which are created and destroyed on every rerun. Every call into it therefore runs on one long-lived worker
# thread; the calls are short, so waiting for it is barely noticeable.
_DELTA_WORKER = ThreadPoolExecutor(max_workers=1, thread_name_prefix="delta-rs")


def _on_delta_thread(fn):
    return _DELTA_WORKER.submit(fn).result()


def table_exists(path: str) -> bool:
    return (Path(path) / "_delta_log").exists()


def table_version(path: str) -> int | None:
    """Latest committed Delta version, from the log file names alone (cheap, used as a cache key)."""
    log = Path(path) / "_delta_log"
    if not log.exists():
        return None
    versions = [int(p.stem) for p in log.glob("*.json") if p.stem.isdigit()]
    return max(versions) if versions else None


def read_table(path: str, columns: list[str] | None = None, tail_rows: int | None = None) -> pa.Table | None:
    """Read a Delta table as an Arrow table, or None while it does not exist yet or is mid-write.

    `tail_rows` keeps only the newest rows (file order is write order for these append-style tables), so charts on a
    million-row table stay cheap.
    """
    if not table_exists(path):
        return None
    from deltalake import DeltaTable

    try:
        table = _on_delta_thread(lambda: DeltaTable(path).to_pyarrow_dataset().to_table(columns=columns))
    except Exception:  # a commit landing while we read; the next refresh will succeed
        return None
    if tail_rows is not None and table.num_rows > tail_rows:
        table = table.slice(table.num_rows - tail_rows)
    return table


def count_rows(path: str) -> int | None:
    """Row count from the Delta log statistics (milliseconds), not a data scan (over a second at 500k rows)."""
    if not table_exists(path):
        return None
    from deltalake import DeltaTable

    try:
        actions = _on_delta_thread(lambda: pa.table(DeltaTable(path).get_add_actions(flatten=True)))
        if actions.num_rows == 0:
            return 0
        return int(pc.sum(actions.column("num_records")).as_py() or 0)
    except Exception:
        return None


def layer_counts(paths: dict[str, str]) -> LayerCounts:
    return LayerCounts(**{layer: count_rows(paths[layer]) for layer in LAYERS})


def stream_source_offset(checkpoint_dir: Path, kind: str) -> int | None:
    """Latest source position a stream has planned: Kafka offsets summed over partitions, or Delta version."""
    offsets = checkpoint_dir / "offsets"
    if not offsets.exists():
        return None
    batches = sorted(int(p.name) for p in offsets.iterdir() if p.name.isdigit())
    if not batches:
        return None
    lines = (offsets / str(batches[-1])).read_text(encoding="utf-8").splitlines()
    try:
        source = json.loads(lines[-1])
    except (IndexError, json.JSONDecodeError):
        return None
    if kind == "kafka":
        return sum(sum(partitions.values()) for partitions in source.values())
    return int(source.get("reservoirVersion", 0))


def stream_lag(mode_dir: Path, paths: dict[str, str]) -> dict[str, int | None]:
    """Delta versions Silver and Gold still have to consume from their upstream table (0 = caught up)."""
    ckpt = mode_dir / "_checkpoints"
    out: dict[str, int | None] = {"bronze_to_silver": None, "silver_to_gold": None}
    for key, name, upstream in (
        ("bronze_to_silver", "silver_v2", paths["bronze"]),
        ("silver_to_gold", "gold_v2", paths["silver"]),
    ):
        consumed, latest = stream_source_offset(ckpt / name, "delta"), table_version(upstream)
        if consumed is not None and latest is not None:
            out[key] = max(latest - consumed, 0)
    return out


def newest_timestamp(path: str, column: str = "ingest_ts"):
    """Newest value of a timestamp column from the Delta log statistics alone (no data scan)."""
    if not table_exists(path):
        return None
    from deltalake import DeltaTable

    try:
        actions = _on_delta_thread(lambda: pa.table(DeltaTable(path).get_add_actions(flatten=True)))
        if actions.num_rows == 0:
            return None
        return pc.max(actions.column(f"max.{column}")).as_py()
    except Exception:
        return None


def read_recent(path: str, columns: list[str], minutes: int, ts_column: str = "ingest_ts") -> pa.Table | None:
    """Rows from the `minutes` before the table's newest row. The filter is pushed into the Parquet scan, so a
    30-minute window of a 500k-row table reads in about 50 ms instead of scanning everything."""
    newest = newest_timestamp(path, ts_column)
    if newest is None:
        return None
    import pyarrow.dataset as ds
    from deltalake import DeltaTable

    def scan() -> pa.Table:
        dataset = DeltaTable(path).to_pyarrow_dataset()
        cutoff = pa.scalar(newest - timedelta(minutes=minutes), type=dataset.schema.field(ts_column).type)
        return dataset.to_table(columns=columns, filter=ds.field(ts_column) >= cutoff)

    try:
        return _on_delta_thread(scan)
    except Exception:
        return None


def _naive_utc(values: pd.Series) -> pd.Series:
    """Timestamps as timezone-naive UTC, whichever of aware/naive they arrive as."""
    values = pd.to_datetime(values)
    return values.dt.tz_convert("UTC").dt.tz_localize(None) if values.dt.tz is not None else values


def throughput_series(silver: pa.Table | None, minutes: int = 30) -> pd.DataFrame:
    """Events per minute by ingest time over the last `minutes`; columns: minute, events."""
    if silver is None or silver.num_rows == 0 or "ingest_ts" not in silver.column_names:
        return pd.DataFrame({"minute": pd.to_datetime([]), "events": []})
    ts = _naive_utc(silver.column("ingest_ts").to_pandas())
    recent = ts[ts >= ts.max() - pd.Timedelta(minutes=minutes)].dt.floor("min")
    series = recent.value_counts().sort_index()
    return pd.DataFrame({"minute": series.index, "events": series.values})


def events_per_second(throughput: pd.DataFrame) -> float | None:
    """Rate over the last complete minutes (the newest minute is still filling, so it is excluded when possible)."""
    if throughput.empty:
        return None
    frame = throughput.iloc[:-1] if len(throughput) > 2 else throughput
    return float(frame["events"].tail(3).mean() / 60.0)


def alert_severity(reason: str, z_score: float | None, amount: float, threshold: float) -> str:
    """High: a statistical spike that is also past the absolute limit, or far past it. Medium: either rule alone."""
    z = z_score or 0.0
    if reason == "HIGH_Z_SCORE_SPIKE" and amount >= threshold:
        return "high"
    if reason == "AMOUNT_THRESHOLD_BREACH" and amount >= 2 * threshold:
        return "high"
    if reason == "HIGH_Z_SCORE_SPIKE" and z >= 8:
        return "high"
    if reason == "USER_SPEND_VELOCITY":
        return "low"
    return "medium"


def prepare_alerts(alerts: pa.Table | None, amount_threshold: float, limit: int = 2000) -> pd.DataFrame:
    """Newest alerts as a DataFrame with a severity and a readable reason label."""
    if alerts is None or alerts.num_rows == 0:
        return pd.DataFrame()
    df = alerts.to_pandas()
    df = df.sort_values("event_ts", ascending=False).head(limit).reset_index(drop=True)
    df["severity"] = [
        alert_severity(r, z if pd.notna(z) else None, a, amount_threshold)
        for r, z, a in zip(df["alert_reason"], df["z_score"], df["amount"], strict=True)
    ]
    df["reason"] = df["alert_reason"].map(ALERT_REASONS).fillna(df["alert_reason"])
    return df


def filter_alerts(
    df: pd.DataFrame,
    reasons: list[str] | None = None,
    categories: list[str] | None = None,
    severities: list[str] | None = None,
    window_minutes: int | None = None,
) -> pd.DataFrame:
    """Empty selections mean "all" (the dashboard's filter convention)."""
    if df.empty:
        return df
    out = df
    if reasons:
        out = out[out["alert_reason"].isin(reasons)]
    if categories:
        out = out[out["category"].isin(categories)]
    if severities:
        out = out[out["severity"].isin(severities)]
    if window_minutes:
        stamps = _naive_utc(df["event_ts"])
        out = out[_naive_utc(out["event_ts"]) >= stamps.max() - pd.Timedelta(minutes=window_minutes)]
    return out


def alerts_per_minute(df: pd.DataFrame, minutes: int = 60) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame({"minute": pd.to_datetime([]), "alerts": []})
    ts = _naive_utc(df["event_ts"])
    recent = ts[ts >= ts.max() - pd.Timedelta(minutes=minutes)].dt.floor("min")
    series = recent.value_counts().sort_index()
    return pd.DataFrame({"minute": series.index, "alerts": series.values})


def amount_histogram(amounts: pd.Series, bins: int = 40) -> pd.DataFrame:
    """Histogram on a log scale when amounts span orders of magnitude (bytes, USD), linear otherwise."""
    import numpy as np

    values = amounts.dropna()
    values = values[values > 0]
    if values.empty:
        return pd.DataFrame({"bin_start": [], "bin_end": [], "count": []})
    lo, hi = float(values.min()), float(values.max())
    if lo == hi:
        return pd.DataFrame({"bin_start": [lo], "bin_end": [hi], "count": [len(values)]})
    edges = np.geomspace(lo, hi, bins + 1) if hi / lo > 50 else np.linspace(lo, hi, bins + 1)
    counts, _ = np.histogram(values, bins=edges)
    return pd.DataFrame({"bin_start": edges[:-1], "bin_end": edges[1:], "count": counts})


def category_summary(metrics: pa.Table | None, minutes: int = 60) -> pd.DataFrame:
    """Per-category totals over the newest `minutes` of 1-minute windows."""
    if metrics is None or metrics.num_rows == 0:
        return pd.DataFrame(columns=["category", "events", "avg_amount", "max_amount"])
    df = metrics.to_pandas()
    starts = _naive_utc(df["window_start"])
    df = df[starts >= starts.max() - pd.Timedelta(minutes=minutes)]
    grouped = df.groupby("category").agg(
        events=("event_count", "sum"), total=("total_amount", "sum"), max_amount=("max_amount", "max")
    )
    grouped["avg_amount"] = (grouped["total"] / grouped["events"]).round(2)
    return grouped.drop(columns="total").reset_index().sort_values("events", ascending=False)


def freshness_seconds(newest) -> float | None:
    """Seconds since the newest event reached Bronze/Silver (`newest` is a datetime, aware or naive UTC)."""
    if newest is None:
        return None
    stamp = pd.Timestamp(newest)
    stamp = stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")
    return max(time.time() - stamp.timestamp(), 0.0)


STALE_AFTER_S = 180


def compute_kpis(
    counts: LayerCounts,
    lag: dict[str, int | None],
    throughput: pd.DataFrame,
    open_alerts: int | None,
    age_s: float | None,
) -> Kpis:
    quarantine_pct = None
    if counts.bronze is not None and counts.quarantine is not None and (counts.bronze + counts.quarantine) > 0:
        quarantine_pct = 100.0 * counts.quarantine / (counts.bronze + counts.quarantine)
    rate = events_per_second(throughput)
    if rate is not None and age_s is not None and age_s > STALE_AFTER_S:
        rate = 0.0
    return Kpis(
        events_per_sec=rate,
        bronze_to_silver_lag=lag.get("bronze_to_silver"),
        silver_to_gold_lag=lag.get("silver_to_gold"),
        quarantine_pct=quarantine_pct,
        open_alerts=open_alerts,
        last_event_age_s=age_s,
    )


@dataclass(frozen=True)
class Health:
    """One-line answer to "is it working?". level: ok | info | warning | error | idle."""

    level: str
    title: str
    detail: str


LAG_WARN_BATCHES = 10


def pipeline_health(
    *,
    kafka_ok: bool,
    running: int,
    total: int,
    has_data: bool,
    age_s: float | None,
    lag_total: int,
    expects_stream: bool,
) -> Health:
    """Summarise broker, processes, freshness and lag. `expects_stream` is True for live feeds, where silence is a
    problem; for generated or uploaded data the pipeline is quiet until the user sends something."""
    if not kafka_ok:
        return Health("error", "Kafka is offline", "The streams cannot read or write until the broker is reachable.")
    if running == 0:
        if has_data:
            return Health(
                "idle", "Pipeline stopped", f"Showing what it processed earlier. Last event {humanize_age(age_s)}."
            )
        return Health("idle", "Ready to start", "Press Start in the sidebar to begin.")
    if running < total:
        return Health(
            "warning",
            "Pipeline partly running",
            f"{running} of {total} processes are up. Press Start to launch the rest.",
        )
    if age_s is None:
        return Health("info", "Warming up", "Spark takes a minute or two before the first events show up.")
    if lag_total >= LAG_WARN_BATCHES:
        return Health("warning", "Falling behind", f"Silver or Gold is {lag_total} batches behind its input.")
    if age_s > STALE_AFTER_S:
        if expects_stream:
            return Health(
                "warning",
                "Feed has gone quiet",
                f"Last event {humanize_age(age_s)}. The source may be down or rate limited.",
            )
        return Health("info", "Waiting for events", f"Last event {humanize_age(age_s)}. Send more from Data input.")
    return Health("ok", "Healthy", "Events are flowing and every stage is keeping up.")


def humanize_age(seconds: float | None) -> str:
    if seconds is None:
        return "no data yet"
    if seconds < 90:
        return f"{seconds:.0f}s ago"
    if seconds < 5400:
        return f"{seconds / 60:.0f} min ago"
    return f"{seconds / 3600:.1f} h ago"


def group_validation(results: list) -> list[dict]:
    """Group check results by layer; layers with failures first, failed checks first inside each layer."""
    groups: dict[str, list] = {}
    for r in results:
        groups.setdefault(r.layer, []).append(r)
    ordered = []
    for layer, items in groups.items():
        failed = [r for r in items if not r.passed]
        ordered.append(
            {
                "layer": layer,
                "passed": len(items) - len(failed),
                "total": len(items),
                "failed": failed,
                "ok": [r for r in items if r.passed],
            }
        )
    return sorted(ordered, key=lambda g: (not g["failed"], g["layer"]))


def format_amount(value: float | None, unit: str = "") -> str:
    """Compact, unit-aware amount: '$12,400', '8,040 bytes', '4.5 mag', '463 kn'."""
    if value is None or pd.isna(value):
        return "n/a"
    if unit == "USD":
        return f"${value:,.2f}" if abs(value) < 100 else f"${value:,.0f}"
    text = f"{value:,.0f}" if float(value).is_integer() or abs(value) >= 100 else f"{value:,.2f}"
    return f"{text} {unit}".strip()


def explain_alert(row: dict, unit: str = "") -> str:
    """One plain-language line for an alert card: what fired and how far from normal it was."""
    amount = format_amount(row.get("amount"), unit)
    baseline = row.get("baseline_avg")
    reason = row.get("alert_reason")
    if reason == "HIGH_Z_SCORE_SPIKE" and baseline is not None and pd.notna(baseline) and row.get("z_score"):
        return (
            f"{amount} is {row['z_score']:.1f} standard deviations above the recent average of "
            f"{format_amount(baseline, unit)} for category {row.get('category', '')}."
        )
    if reason == "AMOUNT_THRESHOLD_BREACH":
        return f"{amount} is over the absolute limit for this feed."
    if reason == "USER_SPEND_VELOCITY":
        window = row.get("user_spend_window")
        return (
            f"This user's total reached {format_amount(window, unit)} within the 5-minute window "
            f"(this event: {amount})."
        )
    return f"{amount} flagged by {reason}."


def to_csv_bytes(df: pd.DataFrame) -> bytes:
    return df.to_csv(index=False).encode("utf-8")
