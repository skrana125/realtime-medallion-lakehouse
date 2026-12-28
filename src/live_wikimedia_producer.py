"""Stream live Wikimedia edits (public, no API key) into the pipeline's Kafka topic.

Each edit becomes one pipeline event:
    event_id  = "<wiki>:<recentchange id>"   (stable, so reconnect replays are deduplicated by Silver)
    user_id   = editor name or IP
    category  = wiki (enwiki, dewiki, wikidatawiki, ...)
    event_type= edit | new
    amount    = absolute size change of the page in bytes (mass deletions / page blanking / bulk imports spike)
    device_id = bot | human

Only `edit` and `new` changes carry page sizes. `log`, `categorize` and zero-byte edits have no meaningful
amount, so they are skipped and counted.

Usage: python src/live_wikimedia_producer.py [--wiki enwiki] [--limit 1000] [--since 2026-12-28T06:00:00Z]
Pair it with ALERT_PROFILE=wikimedia for the streams (the default thresholds are tuned for 5-120 currency amounts).
"""

import argparse
import hashlib
import json
import time
from collections.abc import Iterable, Iterator
from datetime import datetime, timezone

import requests

import config
from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
DEFAULT_USER_AGENT = "RealtimeMedallionLakehouse/1.0 (https://github.com/skrana125/realtime-medallion-lakehouse)"
SIZED_TYPES = ("edit", "new")


def iter_sse(lines: Iterable[str]) -> Iterator[tuple[str | None, str]]:
    """Yield (event_id, data) for each dispatched Server-Sent Event; comments and heartbeats are ignored."""
    event_id: str | None = None
    data: list[str] = []
    for line in lines:
        if line == "":
            if data:
                yield event_id, "\n".join(data)
            data = []
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value[1:] if value.startswith(" ") else value
        if field == "data":
            data.append(value)
        elif field == "id":
            event_id = value


def map_change_to_event(change: dict) -> tuple[dict | None, str | None]:
    """Return (event, None) or (None, skip_reason)."""
    if (change.get("meta") or {}).get("domain") == "canary":
        return None, "canary"  # synthetic monitoring events Wikimedia injects on purpose
    if change.get("type") not in SIZED_TYPES:
        return None, "unsized_type"

    ts, user, wiki = change.get("timestamp"), change.get("user"), change.get("wiki")
    length = change.get("length") or {}
    if ts is None or not user or not wiki or length.get("new") is None:
        return None, "incomplete"

    delta = abs(int(length["new"]) - int(length.get("old") or 0))
    if delta == 0:
        return None, "zero_delta"

    rc_id = change.get("id")
    if rc_id is not None:
        event_id = f"{wiki}:{rc_id}"
    else:
        raw = f"{wiki}|{change.get('title', '')}|{user}|{ts}|{length}"
        event_id = f"{wiki}:{hashlib.sha256(raw.encode()).hexdigest()[:20]}"

    return {
        "event_id": event_id,
        "user_id": str(user),
        "event_ts": datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat(),
        "event_type": change["type"],
        "category": str(wiki),
        "device_id": "bot" if change.get("bot") else "human",
        "amount": float(delta),
    }, None


def connect(user_agent: str, last_event_id: str | None, since: str | None) -> requests.Response:
    headers = {"User-Agent": user_agent, "Accept": "text/event-stream"}
    params = {}
    if last_event_id:
        headers["Last-Event-ID"] = last_event_id  # resume exactly where the previous connection stopped
    elif since:
        params["since"] = since
    response = requests.get(STREAM_URL, headers=headers, params=params, stream=True, timeout=(10, 60))
    response.raise_for_status()
    response.encoding = "utf-8"
    return response


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream live Wikimedia recent changes into Kafka")
    parser.add_argument("--user-agent", default=DEFAULT_USER_AGENT, help="Wikimedia asks for a descriptive User-Agent")
    parser.add_argument("--since", default=None, help="Backfill start, ISO-8601 UTC (e.g. 2026-12-28T06:00:00Z)")
    parser.add_argument("--wiki", default=None, help="Only this wiki (e.g. enwiki)")
    parser.add_argument("--limit", type=int, default=0, help="Stop after N events sent (0 = run until stopped)")
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    args = parser.parse_args()

    from kafka import KafkaProducer

    config.ensure_topic(args.topic)
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=50,
    )

    last_event_id: str | None = None
    backoff = 2
    sent = 0
    skipped: dict[str, int] = {}
    start = time.perf_counter()

    try:
        while args.limit == 0 or sent < args.limit:
            try:
                print(f"Connecting to {STREAM_URL} (resume={'yes' if last_event_id else 'no'}) ...", flush=True)
                with connect(args.user_agent, last_event_id, args.since) as response:
                    for event_id, data in iter_sse(response.iter_lines(decode_unicode=True)):
                        if event_id:
                            last_event_id = event_id
                        try:
                            change = json.loads(data)
                        except json.JSONDecodeError:
                            skipped["bad_json"] = skipped.get("bad_json", 0) + 1
                            continue
                        if args.wiki and change.get("wiki") != args.wiki:
                            continue
                        event, reason = map_change_to_event(change)
                        if event is None:
                            skipped[reason] = skipped.get(reason, 0) + 1
                            continue
                        producer.send(args.topic, key=event["category"], value=event)
                        sent += 1
                        backoff = 2
                        if sent % 500 == 0:
                            rate = sent / max(time.perf_counter() - start, 1e-6)
                            print(f"Sent {sent:,} live events ({rate:.1f}/s) skipped={skipped}", flush=True)
                        if args.limit and sent >= args.limit:
                            break
            except KeyboardInterrupt:
                raise
            except (requests.RequestException, OSError) as exc:
                print(f"Stream interrupted ({exc}); reconnecting in {backoff}s ...", flush=True)
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)
    except KeyboardInterrupt:
        print("\nStopping live bridge ...")
    finally:
        producer.flush(15)
        elapsed = max(time.perf_counter() - start, 1e-6)
        print(f"Done. Sent {sent:,} live events in {elapsed:.1f}s skipped={skipped}", flush=True)


if __name__ == "__main__":
    main()
