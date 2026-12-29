"""Bridges that turn six public real-time feeds into pipeline events (no API keys).

Usage: python src/live_feeds.py --source coinbase|bluesky|wikimedia|flights|citibike|earthquakes
                                [--option VALUE] [--limit N] [--topic TOPIC]

Every source is a generator yielding `(event, skip_reason)` pairs. Mappers are pure functions (see the tests), so the
only network code is in the `stream_*` generators, which reconnect / retry with backoff on their own. Event ids are
stable per real-world event, so a reconnect that replays a few events is harmless: Silver dedups on `event_id`.

Pipeline event = event_id, user_id, event_ts (ISO UTC), event_type, category, device_id, amount (> 0).
A skip reason starting with "_" marks protocol noise (heartbeats, filters) and is not counted as a skip.
"""

import argparse
import json
import re
import time
from collections.abc import Callable, Iterator
from datetime import datetime, timezone

import requests

import config

UA = "RealtimeMedallionLakehouse/1.0 (https://github.com/skrana125/realtime-medallion-lakehouse)"
Result = tuple[dict | None, str | None]


class FatalFeedError(Exception):
    """Bad option or rejected subscription: retrying would never help."""


def _iso(epoch_seconds: float) -> str:
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).isoformat()


def _event(event_id, user_id, epoch_seconds, event_type, category, device_id, amount) -> dict:
    return {
        "event_id": str(event_id),
        "user_id": str(user_id),
        "event_ts": _iso(epoch_seconds),
        "event_type": event_type,
        "category": category,
        "device_id": device_id,
        "amount": float(amount),
    }


# ------------------------------------------------------------------------------------------------- mappers
def map_coinbase(msg: dict) -> Result:
    if msg.get("type") != "ticker":
        return None, "_protocol"
    try:
        notional = round(float(msg["price"]) * float(msg["last_size"]), 6)
        product, side, trade_id = msg["product_id"], msg["side"], msg["trade_id"]
        ts = datetime.fromisoformat(msg["time"].replace("Z", "+00:00")).timestamp()
    except (KeyError, TypeError, ValueError):
        return None, "incomplete"
    if notional <= 0:
        return None, "zero_size"
    # `side` is the taker side, so "<product>:<side>" is the aggressor flow used by the velocity alert
    return _event(f"{product}:{trade_id}", f"{product}:{side}", ts, "trade", product, side, notional), None


def map_bluesky(msg: dict, language: str | None = None) -> Result:
    commit = msg.get("commit") or {}
    if msg.get("kind") != "commit" or commit.get("operation") != "create":
        return None, "_protocol"
    if commit.get("collection") != "app.bsky.feed.post":
        return None, "_protocol"
    record = commit.get("record") or {}
    text = record.get("text") or ""
    did, rkey, time_us = msg.get("did"), commit.get("rkey"), msg.get("time_us")
    if not did or not rkey or not time_us:
        return None, "incomplete"
    if not text:
        return None, "empty_text"  # image-only posts have no length to measure
    langs = record.get("langs") or []
    lang = str(langs[0]).lower()[:12] if langs else "und"
    if not re.fullmatch(r"[a-z]{2,8}(-[a-z0-9]{1,8})*", lang):
        lang = "und"  # malformed language tags from clients must not create junk categories
    if language and lang.split("-")[0] != language.lower():
        return None, "_language_filter"
    kind = "reply" if record.get("reply") else "post"
    return _event(f"{did}:{rkey}", did, time_us / 1e6, kind, lang, None, len(text)), None


def map_flight(aircraft: dict, now_s: float, max_position_age_s: float = 60) -> Result:
    gs = aircraft.get("gs")
    if not isinstance(gs, (int, float)) or isinstance(gs, bool):
        return None, "no_speed"
    if gs <= 0:
        return None, "stationary"
    hex_id = str(aircraft.get("hex") or "").strip().lower()
    if not hex_id:
        return None, "incomplete"
    seen_pos = aircraft.get("seen_pos")
    seen_pos = float(seen_pos) if isinstance(seen_pos, (int, float)) else 0.0
    if seen_pos > max_position_age_s:
        return None, "stale_position"
    # The id uses the position time, so a poll that returns an unchanged position repeats the same id (deduped)
    position_s = int(now_s - seen_pos)
    category = str(aircraft.get("category") or "none")
    return _event(f"{hex_id}:{position_s}", hex_id, position_s, "position", category, aircraft.get("t"), gs), None


def capacity_band(capacity) -> str:
    if not isinstance(capacity, (int, float)) or capacity <= 0:
        return "unknown"
    return "small" if capacity <= 20 else "medium" if capacity <= 35 else "large"


def map_citibike(station: dict, info: dict, now_s: float, max_age_s: float = 1200) -> Result:
    if station.get("is_installed") != 1:
        return None, "not_installed"
    last = station.get("last_reported")
    if not isinstance(last, int) or last < 1_000_000_000:
        return None, "never_reported"
    if now_s - last > max_age_s:
        return None, "stale"
    bikes = station.get("num_bikes_available")
    if not isinstance(bikes, (int, float)) or bikes <= 0:
        return None, "no_bikes"
    sid = station.get("station_id")
    if not sid:
        return None, "incomplete"
    meta = info.get(sid) or {}
    # Bikes available scales with dock capacity, so the baseline is per capacity band, not per city
    return _event(
        f"{sid}:{last}", sid, last, "status", capacity_band(meta.get("capacity")), meta.get("region_id"), bikes
    ), None


def map_quake(feature: dict) -> Result:
    props = feature.get("properties") or {}
    quake_id, time_ms, mag = feature.get("id"), props.get("time"), props.get("mag")
    if quake_id is None or time_ms is None:
        return None, "incomplete"
    if not isinstance(mag, (int, float)) or mag <= 0:
        return None, "no_positive_magnitude"
    category = str(props.get("type") or "earthquake").replace(" ", "_")
    return _event(
        quake_id, props.get("net") or "unknown", time_ms / 1000, "quake", category, props.get("status"), mag
    ), None


# ------------------------------------------------------------------------------------------------- transports
def _backoff_sleep(name: str, exc: Exception, delay: float) -> float:
    print(f"{name}: {type(exc).__name__}: {str(exc)[:120]}; retrying in {delay:.0f}s", flush=True)
    time.sleep(delay)
    return min(delay * 2, 60)


def stream_coinbase(option: str) -> Iterator[Result]:
    from websockets.exceptions import WebSocketException
    from websockets.sync.client import connect

    products = [p.strip().upper() for p in option.split(",") if p.strip()]
    if not products:
        raise FatalFeedError("Give at least one product, e.g. BTC-USD,ETH-USD")
    delay = 2.0
    while True:
        try:
            with connect("wss://ws-feed.exchange.coinbase.com", open_timeout=15, max_size=2**22) as ws:
                ws.send(json.dumps({"type": "subscribe", "product_ids": products, "channels": ["ticker", "heartbeat"]}))
                print(f"coinbase: subscribed to {', '.join(products)}", flush=True)
                delay = 2.0
                while True:
                    msg = json.loads(ws.recv(timeout=30))  # a heartbeat arrives every second, so 30 s of silence = dead
                    if msg.get("type") == "error":
                        raise FatalFeedError(
                            f"Coinbase rejected the subscription: {msg.get('message')} {msg.get('reason', '')}"
                        )
                    yield map_coinbase(msg)
        except (OSError, TimeoutError, WebSocketException, json.JSONDecodeError) as exc:
            delay = _backoff_sleep("coinbase", exc, delay)


BLUESKY_HOSTS = [
    "jetstream2.us-east.bsky.network",
    "jetstream1.us-east.bsky.network",
    "jetstream2.us-west.bsky.network",
    "jetstream1.us-west.bsky.network",
]


def stream_bluesky(option: str) -> Iterator[Result]:
    from websockets.exceptions import WebSocketException
    from websockets.sync.client import connect

    cursor, attempt, delay = None, 0, 2.0
    while True:
        host = BLUESKY_HOSTS[attempt % len(BLUESKY_HOSTS)]
        url = f"wss://{host}/subscribe?wantedCollections=app.bsky.feed.post"
        if cursor:
            url += f"&cursor={cursor}"
        try:
            with connect(url, open_timeout=15, max_size=2**22) as ws:
                print(f"bluesky: connected to {host}", flush=True)
                delay = 2.0
                while True:
                    msg = json.loads(ws.recv(timeout=30))
                    if msg.get("time_us"):
                        cursor = int(msg["time_us"]) - 5_000_000  # resume with 5 s overlap; Silver dedups
                    yield map_bluesky(msg, option or None)
        except (OSError, TimeoutError, WebSocketException, json.JSONDecodeError) as exc:
            attempt += 1
            delay = _backoff_sleep("bluesky", exc, delay)


def stream_wikimedia(option: str) -> Iterator[Result]:
    from live_wikimedia_producer import connect, iter_sse, map_change_to_event

    last_id, delay = None, 2.0
    while True:
        try:
            with connect(UA, last_id, None) as response:
                print("wikimedia: connected", flush=True)
                delay = 2.0
                for event_id, data in iter_sse(response.iter_lines(decode_unicode=True)):
                    if event_id:
                        last_id = event_id
                    try:
                        change = json.loads(data)
                    except json.JSONDecodeError:
                        yield None, "bad_json"
                        continue
                    if option and change.get("wiki") != option:
                        yield None, "_wiki_filter"
                        continue
                    yield map_change_to_event(change)
        except (requests.RequestException, OSError) as exc:
            delay = _backoff_sleep("wikimedia", exc, delay)


def _get_json(url: str, params: dict | None = None) -> dict:
    response = requests.get(url, headers={"User-Agent": UA}, params=params, timeout=30)
    response.raise_for_status()
    return response.json()


def _poll(name: str, interval: float, fetch: Callable[[], Iterator[Result]]) -> Iterator[Result]:
    delay = interval
    while True:
        started = time.time()
        try:
            yield from fetch()
            delay = interval
        except (requests.RequestException, ValueError, KeyError) as exc:
            delay = _backoff_sleep(name, exc, max(delay, interval))
            continue
        time.sleep(max(1.0, interval - (time.time() - started)))


def parse_area(option: str) -> tuple[float, float, float]:
    try:
        lat, lon, dist = (float(x) for x in option.split(","))
    except ValueError as exc:
        raise FatalFeedError("Area must be 'lat,lon,radius', e.g. 40.64,-73.78,250") from exc
    if not (-90 <= lat <= 90 and -180 <= lon <= 180 and 1 <= dist <= 250):
        raise FatalFeedError("lat must be -90..90, lon -180..180 and radius 1..250 nautical miles")
    return lat, lon, dist


def stream_flights(option: str) -> Iterator[Result]:
    lat, lon, dist = parse_area(option)
    url = f"https://opendata.adsb.fi/api/v3/lat/{lat}/lon/{lon}/dist/{dist:g}"

    def fetch() -> Iterator[Result]:
        data = _get_json(url)
        now_s = data["now"] / 1000
        print(f"flights: {len(data.get('ac', []))} aircraft in range", flush=True)
        for aircraft in data.get("ac", []):
            yield map_flight(aircraft, now_s)

    yield from _poll("flights", 10, fetch)


def stream_citibike(option: str) -> Iterator[Result]:
    base = "https://gbfs.citibikenyc.com/gbfs/en"
    info: dict = {}
    info_loaded = 0.0
    last_seen: dict[str, int] = {}

    def fetch() -> Iterator[Result]:
        nonlocal info, info_loaded
        if time.time() - info_loaded > 3600:
            info = {s["station_id"]: s for s in _get_json(f"{base}/station_information.json")["data"]["stations"]}
            info_loaded = time.time()
        status = _get_json(f"{base}/station_status.json")
        now_s = status["last_updated"]
        for station in status["data"]["stations"]:
            sid, last = station.get("station_id"), station.get("last_reported")
            if last_seen.get(sid) == last:
                yield None, "unchanged"
                continue
            last_seen[sid] = last
            yield map_citibike(station, info, now_s)

    yield from _poll("citibike", 60, fetch)


def stream_earthquakes(option: str) -> Iterator[Result]:
    window = option or "all_day"
    if window not in ("all_hour", "all_day"):
        raise FatalFeedError("Feed window must be all_hour or all_day")
    url = f"https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{window}.geojson"
    seen: set[str] = set()

    def fetch() -> Iterator[Result]:
        for feature in _get_json(url)["features"]:
            quake_id = feature.get("id")
            if quake_id in seen:
                yield None, "revised_or_repeated"  # USGS re-publishes a quake whenever its details are updated
                continue
            seen.add(quake_id)
            yield map_quake(feature)

    yield from _poll("earthquakes", 60, fetch)


STREAMS = {
    "coinbase": stream_coinbase,
    "bluesky": stream_bluesky,
    "wikimedia": stream_wikimedia,
    "flights": stream_flights,
    "citibike": stream_citibike,
    "earthquakes": stream_earthquakes,
}


# ------------------------------------------------------------------------------------------------- runner
def run(source: str, option: str, limit: int, topic: str) -> tuple[int, dict]:
    from kafka import KafkaProducer

    config.ensure_topic(topic)
    producer = KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=50,
    )
    sent, skipped, started, last_report = 0, {}, time.perf_counter(), time.time()
    stream = STREAMS[source](option)
    try:
        for event, reason in stream:
            if event is None:
                if reason and not reason.startswith("_"):
                    skipped[reason] = skipped.get(reason, 0) + 1
                continue
            producer.send(topic, key=event["category"], value=event)
            sent += 1
            if sent % 500 == 0 or time.time() - last_report > 30:
                last_report = time.time()
                rate = sent / max(time.perf_counter() - started, 1e-6)
                print(f"{source}: sent {sent:,} ({rate:.1f}/s) skipped={skipped}", flush=True)
            if limit and sent >= limit:
                break
    except KeyboardInterrupt:
        print("\nStopping ...", flush=True)
    finally:
        stream.close()
        producer.flush(15)
        producer.close()
    return sent, skipped


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream a public real-time feed into the pipeline's Kafka topic")
    parser.add_argument("--source", required=True, choices=sorted(STREAMS))
    parser.add_argument("--option", default=None, help="source-specific setting (see the UI or config.LIVE_SOURCES)")
    parser.add_argument("--limit", type=int, default=0, help="stop after N events (0 = run until stopped)")
    parser.add_argument("--topic", default=config.KAFKA_TOPIC)
    args = parser.parse_args()

    spec_option = config.LIVE_SOURCES[args.source]["option"]
    option = args.option if args.option is not None else (spec_option or {}).get("default", "")
    started = time.perf_counter()
    try:
        sent, skipped = run(args.source, option, args.limit, args.topic)
    except FatalFeedError as exc:
        raise SystemExit(f"error: {exc}") from exc
    print(
        f"Done. Sent {sent:,} {args.source} events in {time.perf_counter() - started:.1f}s skipped={skipped}",
        flush=True,
    )


if __name__ == "__main__":
    main()
