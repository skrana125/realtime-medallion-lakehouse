"""Load real data (CSV / JSON / JSONL) and publish it to the pipeline's Kafka topic.

The pipeline itself never needs to know whether events are synthetic or real: both arrive as the same
JSON on the same topic. This module turns an arbitrary table into that shape.

CLI: python src/ingest.py --file transactions.csv [--map amount=total_price --map user_id=customer]
"""

import argparse
import hashlib
import io
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pandas as pd

from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

REQUIRED_FIELDS = ("user_id", "amount")
OPTIONAL_FIELDS = ("event_id", "event_ts", "event_type", "category", "device_id")
ALL_FIELDS = REQUIRED_FIELDS + OPTIONAL_FIELDS

DEFAULTS = {"event_type": "purchase", "category": "uncategorized"}

# Lower-cased column names that are auto-matched to each pipeline field
ALIASES = {
    "event_id": ["event_id", "id", "transaction_id", "txn_id", "order_id", "tx_id"],
    "user_id": ["user_id", "userid", "user", "customer_id", "customer", "account_id", "client_id"],
    "event_ts": ["event_ts", "timestamp", "event_time", "datetime", "date", "created_at", "time", "ts"],
    "event_type": ["event_type", "type", "action", "event"],
    "category": ["category", "product_category", "department", "merchant_category", "segment"],
    "device_id": ["device_id", "device", "terminal_id"],
    "amount": ["amount", "price", "total", "total_price", "value", "revenue", "sales", "transaction_amount"],
}

SAMPLE_CSV = (
    "transaction_id,customer,timestamp,type,category,device,amount\n"
    "t-1001,alice,2026-12-20T10:15:00Z,purchase,electronics,dev_1,249.99\n"
    "t-1002,bob,2026-12-20T10:16:30Z,purchase,grocery,dev_2,36.40\n"
    "t-1003,alice,2026-12-20T10:17:10Z,refund,electronics,dev_1,19.00\n"
)


@dataclass
class IngestReport:
    rows: int = 0
    sendable: int = 0
    likely_quarantined: int = 0
    generated_ids: bool = False
    valid_ids: set[str] = field(default_factory=set)
    warnings: list[str] = field(default_factory=list)


def read_table(name: str, data: bytes) -> pd.DataFrame:
    """Parse CSV, JSON array or JSON-lines bytes into a DataFrame (format guessed from name, then content)."""
    text = data.decode("utf-8-sig", errors="replace").strip()
    if not text:
        raise ValueError("The file is empty.")
    lower = name.lower()
    looks_json = text[0] in "[{"
    if lower.endswith((".jsonl", ".ndjson")) or (looks_json and not lower.endswith(".csv")):
        if text[0] == "[":
            return pd.DataFrame(json.loads(text))
        rows = [json.loads(line) for line in text.splitlines() if line.strip()]
        return pd.DataFrame(rows)
    return pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False)


def suggest_mapping(columns: list[str]) -> dict[str, str | None]:
    """Best-effort match of source columns to pipeline fields (case-insensitive, first alias wins)."""
    by_lower = {c.lower().strip(): c for c in columns}
    mapping: dict[str, str | None] = {}
    used: set[str] = set()
    for fld in ALL_FIELDS:
        match = next((by_lower[a] for a in ALIASES[fld] if a in by_lower and by_lower[a] not in used), None)
        mapping[fld] = match
        if match:
            used.add(match)
    return mapping


def _clean(value):
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = str(value).strip()
    return text or None


def build_events(
    df: pd.DataFrame,
    mapping: dict[str, str | None],
    defaults: dict[str, str] | None = None,
    now: datetime | None = None,
) -> tuple[list[dict], IngestReport]:
    """Convert rows to pipeline events.

    Rows that cannot be valid (non-numeric amount, unparseable timestamp, missing user) are still sent
    with null/raw values on purpose: Bronze quarantines them, so nothing is silently discarded.
    Missing `event_id` becomes a hash of the row, so re-uploading the same file adds no duplicates.
    """
    missing = [f for f in REQUIRED_FIELDS if not mapping.get(f)]
    if missing:
        raise ValueError(f"Map a source column for: {', '.join(missing)}")

    defaults = {**DEFAULTS, **(defaults or {})}
    now = now or datetime.now(timezone.utc)
    report = IngestReport(rows=len(df))

    def col(fld: str) -> pd.Series | None:
        src = mapping.get(fld)
        return df[src] if src else None

    amount_raw = col("amount")
    amount = pd.to_numeric(amount_raw, errors="coerce")
    ts_series = col("event_ts")
    if ts_series is not None:
        if pd.api.types.is_numeric_dtype(ts_series) or ts_series.astype(str).str.fullmatch(r"\d{9,13}").all():
            numeric = pd.to_numeric(ts_series, errors="coerce")
            unit = "ms" if numeric.dropna().abs().median() > 1e11 else "s"
            ts = pd.to_datetime(numeric, unit=unit, utc=True, errors="coerce")
        else:
            ts = pd.to_datetime(ts_series, utc=True, errors="coerce", format="mixed")
    else:
        ts = None
        report.warnings.append("No timestamp column mapped: every event is stamped with the upload time.")

    if not mapping.get("event_id"):
        report.generated_ids = True
    for fld in ("event_type", "category"):
        if not mapping.get(fld):
            report.warnings.append(f"No `{fld}` column mapped: using `{defaults[fld]}` for every row.")

    events: list[dict] = []
    for i in range(len(df)):
        row_vals = {f: _clean(col(f).iloc[i]) if col(f) is not None else None for f in ALL_FIELDS}
        amt = None if pd.isna(amount.iloc[i]) else float(amount.iloc[i])
        if ts is None:
            event_ts = now.isoformat()
        else:
            parsed = ts.iloc[i]
            event_ts = None if pd.isna(parsed) else parsed.isoformat()
        event_id = row_vals["event_id"]
        if event_id is None:
            digest_src = json.dumps([_clean(v) for v in df.iloc[i].tolist()], default=str)
            event_id = "row-" + hashlib.sha1(digest_src.encode()).hexdigest()[:20]
        event = {
            "event_id": event_id,
            "user_id": row_vals["user_id"],
            "event_ts": event_ts,
            "event_type": (row_vals["event_type"] or defaults["event_type"]).lower(),
            "category": (row_vals["category"] or defaults["category"]).lower(),
            "device_id": row_vals["device_id"],
            "amount": amt,
        }
        if event["user_id"] is None or event["event_ts"] is None or amt is None or amt <= 0:
            report.likely_quarantined += 1
        else:
            report.valid_ids.add(event_id)
        events.append(event)

    report.sendable = len(events)
    return events, report


@dataclass
class Issue:
    level: str  # "error" blocks sending, "warning" does not
    message: str


MAX_UPLOAD_ROWS = 200_000
MAX_INVALID_SHARE = 0.5


def validate_upload(
    df: pd.DataFrame, mapping: dict[str, str | None], events: list[dict], report: IngestReport
) -> list[Issue]:
    """Checks run BEFORE anything is sent. Any `error` issue blocks the send button."""
    issues: list[Issue] = []
    if len(df) == 0:
        return [Issue("error", "The file has no data rows.")]
    if len(df) > MAX_UPLOAD_ROWS:
        issues.append(
            Issue("error", f"{len(df):,} rows exceeds the {MAX_UPLOAD_ROWS:,}-row upload limit; split the file.")
        )
    chosen = [c for c in mapping.values() if c]
    for dup in sorted({c for c in chosen if chosen.count(c) > 1}):
        issues.append(Issue("error", f"Column `{dup}` is mapped to more than one field."))

    amount = pd.to_numeric(df[mapping["amount"]], errors="coerce")
    numeric_share = float(amount.notna().mean())
    if numeric_share == 0:
        issues.append(Issue("error", f"`{mapping['amount']}` contains no numbers, so it cannot be the amount column."))
    elif numeric_share < 0.9:
        issues.append(Issue("warning", f"Only {numeric_share:.0%} of `{mapping['amount']}` is numeric."))
    non_positive = int((amount <= 0).sum())
    if non_positive:
        issues.append(Issue("warning", f"{non_positive:,} row(s) have an amount <= 0; the pipeline quarantines them."))
    invalid_share = report.likely_quarantined / report.sendable if report.sendable else 0.0
    if invalid_share > MAX_INVALID_SHARE:
        issues.append(
            Issue(
                "error",
                f"{report.likely_quarantined:,} of {report.sendable:,} rows ({invalid_share:.0%}) are invalid. "
                "This usually means a wrong column mapping.",
            )
        )
    elif report.likely_quarantined:
        issues.append(
            Issue("warning", f"{report.likely_quarantined:,} row(s) are invalid and will be quarantined, not dropped.")
        )
    if not report.valid_ids:
        issues.append(Issue("error", "No row in this file is valid with the current mapping."))

    ids = pd.Series([e["event_id"] for e in events])
    repeated = int(ids.duplicated().sum())
    if repeated:
        issues.append(Issue("warning", f"{repeated:,} repeated event_id value(s): Silver keeps one row per event_id."))

    now = datetime.now(timezone.utc)
    stamps = pd.to_datetime(pd.Series([e["event_ts"] for e in events]), utc=True, errors="coerce").dropna()
    if len(stamps):
        future = int((stamps > pd.Timestamp(now) + pd.Timedelta(days=1)).sum())
        if future:
            issues.append(Issue("warning", f"{future:,} timestamp(s) are more than a day in the future."))
        issues.append(
            Issue("info", f"Timestamps span {stamps.min():%Y-%m-%d %H:%M} to {stamps.max():%Y-%m-%d %H:%M} UTC.")
        )
    return issues


def write_upload_manifest(directory, filename: str, events: list[dict], report: IngestReport) -> None:
    """Record what an upload should produce, so the Validation tab can reconcile the pipeline against it."""
    from pathlib import Path

    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "uploads.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(
            json.dumps(
                {
                    "file": filename,
                    "sent": len(events),
                    "expected_quarantined": report.likely_quarantined,
                    "expected_unique_valid": len(report.valid_ids),
                    "at": datetime.now(timezone.utc).isoformat(),
                }
            )
            + "\n"
        )
    with (directory / "valid_ids.txt").open("a", encoding="utf-8") as fh:
        fh.writelines(f"{i}\n" for i in sorted(report.valid_ids))


def send_events(
    events: list[dict],
    topic: str = KAFKA_TOPIC,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    progress: Callable[[int, int], None] | None = None,
) -> int:
    from kafka import KafkaProducer

    import config

    config.ensure_topic(topic)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: (k or "").encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=20,
    )
    try:
        for n, event in enumerate(events, start=1):
            producer.send(topic, key=event.get("user_id") or "unknown", value=event)
            if progress and (n % 500 == 0 or n == len(events)):
                progress(n, len(events))
        producer.flush(60)
    finally:
        producer.close()
    return len(events)


def main() -> None:
    parser = argparse.ArgumentParser(description="Send a CSV/JSON/JSONL file of real events to Kafka")
    parser.add_argument("--file", required=True)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--map", action="append", default=[], metavar="FIELD=COLUMN", help="override auto-mapping")
    parser.add_argument("--dry-run", action="store_true", help="validate and print a summary only")
    args = parser.parse_args()

    with open(args.file, "rb") as fh:
        df = read_table(args.file, fh.read())
    mapping = suggest_mapping(list(df.columns))
    for item in args.map:
        fld, _, column = item.partition("=")
        if fld not in ALL_FIELDS or column not in df.columns:
            sys.exit(f"Bad --map {item!r}: fields are {ALL_FIELDS}; columns are {list(df.columns)}")
        mapping[fld] = column
    print("Column mapping:", json.dumps(mapping))

    events, report = build_events(df, mapping)
    print(f"{report.rows} rows, {report.likely_quarantined} will be quarantined by Bronze")
    for warning in report.warnings:
        print("warning:", warning)
    if not args.dry_run:
        sent = send_events(events, args.topic)
        print(f"Sent {sent} events to {args.topic}")


if __name__ == "__main__":
    main()
