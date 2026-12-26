import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from kafka import KafkaProducer

from config import DATA_DIR, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

CATEGORIES = ["electronics", "fashion", "grocery", "travel", "gaming"]
EVENT_TYPES = ["view", "add_to_cart", "purchase", "refund"]


def build_event(
    recent: list[tuple[str, str]],
    malformed: float = 0.02,
    duplicate: float = 0.03,
    late: float = 0.03,
    spike: float = 0.02,
) -> tuple[str, str, dict | None]:
    """Build one (key, json, spike_label) tuple; each fault type has its own probability.

    Duplicates are exact re-sends of an earlier (key, payload) pair, like a Kafka producer retry.
    `spike_label` is set only for newly generated spike events and is the ground truth used by
    the precision/recall evaluation.
    """
    now = datetime.now(timezone.utc)

    if random.random() < malformed:
        key = f"bad-{uuid.uuid4().hex[:8]}"
        return key, '{"event_id": "CORRUPT", "amount": "not_a_number"', None

    if recent and random.random() < duplicate:
        key, value = random.choice(recent)
        return key, value, None

    event_ts = now - timedelta(minutes=random.randint(3, 8)) if random.random() < late else now
    amount = round(random.uniform(5.0, 120.0), 2)
    is_spike = random.random() < spike
    if is_spike:
        amount = round(amount * random.uniform(8.0, 15.0), 2)

    payload = {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 2000)}",
        "event_ts": event_ts.isoformat(),
        "event_type": random.choice(EVENT_TYPES),
        "category": random.choice(CATEGORIES),
        "device_id": f"dev_{random.randint(1, 5000)}",
        "amount": amount,
    }
    value = json.dumps(payload)
    recent.append((payload["user_id"], value))
    if len(recent) > 500:
        recent.pop(0)

    label = {k: payload[k] for k in ("event_id", "user_id", "category", "amount")} if is_spike else None
    return payload["user_id"], value, label


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka clickstream/transaction producer")
    parser.add_argument("--events", type=int, default=10000, help="Total events (0 = infinite)")
    parser.add_argument("--rate", type=int, default=500, help="Target events/sec (0 = max speed)")
    parser.add_argument("--topic", type=str, default=KAFKA_TOPIC)
    parser.add_argument("--malformed", type=float, default=0.02, help="Malformed payload rate")
    parser.add_argument("--duplicate", type=float, default=0.03, help="Duplicate event_id rate")
    parser.add_argument("--late", type=float, default=0.03, help="Late-arriving event rate")
    parser.add_argument("--spike", type=float, default=0.02, help="Amount spike rate")
    parser.add_argument(
        "--truth-path",
        type=str,
        default=str(DATA_DIR / "ground_truth" / "spikes.jsonl"),
        help="JSONL file where injected spikes are recorded (ground truth for evaluation)",
    )
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=str.encode,
        value_serializer=str.encode,
        linger_ms=20,
    )
    recent: list[tuple[str, str]] = []
    truth_path = Path(args.truth_path)
    truth_path.parent.mkdir(parents=True, exist_ok=True)
    truth_file = truth_path.open("a", encoding="utf-8")
    sent = 0
    start = time.perf_counter()

    try:
        while args.events == 0 or sent < args.events:
            key, value, label = build_event(recent, args.malformed, args.duplicate, args.late, args.spike)
            producer.send(args.topic, key=key, value=value)
            if label is not None:
                truth_file.write(json.dumps(label) + "\n")
            sent += 1

            if sent % 1000 == 0:
                elapsed = time.perf_counter() - start
                print(f"Sent {sent} events ({sent / elapsed:,.0f} events/sec)", flush=True)

            if args.rate > 0:
                sleep_for = sent / args.rate - (time.perf_counter() - start)
                if sleep_for > 0:
                    time.sleep(sleep_for)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush(30)
        truth_file.close()
        elapsed = max(time.perf_counter() - start, 1e-6)
        print(f"Done. Total sent: {sent:,} in {elapsed:.2f}s ({sent / elapsed:,.0f} events/sec)", flush=True)


if __name__ == "__main__":
    main()
