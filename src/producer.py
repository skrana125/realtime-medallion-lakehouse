import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

CATEGORIES = ["electronics", "fashion", "grocery", "travel", "gaming"]
EVENT_TYPES = ["view", "add_to_cart", "purchase", "refund"]


def build_event(
    recent_ids: list[str],
    malformed: float = 0.02,
    duplicate: float = 0.03,
    late: float = 0.03,
    spike: float = 0.02,
) -> tuple[str, str]:
    """Build one (key, json) pair; each fault type is injected with its own probability."""
    now = datetime.now(timezone.utc)

    if random.random() < malformed:
        key = f"bad-{uuid.uuid4().hex[:8]}"
        return key, '{"event_id": "CORRUPT", "amount": "not_a_number"'

    if recent_ids and random.random() < duplicate:
        event_id = random.choice(recent_ids)
    else:
        event_id = str(uuid.uuid4())
        recent_ids.append(event_id)
        if len(recent_ids) > 500:
            recent_ids.pop(0)

    event_ts = now - timedelta(minutes=random.randint(3, 8)) if random.random() < late else now

    base_amount = round(random.uniform(5.0, 120.0), 2)
    amount = round(base_amount * random.uniform(8.0, 15.0), 2) if random.random() < spike else base_amount

    payload = {
        "event_id": event_id,
        "user_id": f"user_{random.randint(1, 2000)}",
        "event_ts": event_ts.isoformat(),
        "event_type": random.choice(EVENT_TYPES),
        "category": random.choice(CATEGORIES),
        "device_id": f"dev_{random.randint(1, 5000)}",
        "amount": amount,
    }
    return payload["user_id"], json.dumps(payload)


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka clickstream/transaction producer")
    parser.add_argument("--events", type=int, default=10000, help="Total events (0 = infinite)")
    parser.add_argument("--rate", type=int, default=500, help="Target events/sec (0 = max speed)")
    parser.add_argument("--topic", type=str, default=KAFKA_TOPIC)
    parser.add_argument("--malformed", type=float, default=0.02, help="Malformed payload rate")
    parser.add_argument("--duplicate", type=float, default=0.03, help="Duplicate event_id rate")
    parser.add_argument("--late", type=float, default=0.03, help="Late-arriving event rate")
    parser.add_argument("--spike", type=float, default=0.02, help="Amount spike rate")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=str.encode,
        value_serializer=str.encode,
        linger_ms=20,
    )
    recent_ids: list[str] = []
    sent = 0
    start = time.perf_counter()

    try:
        while args.events == 0 or sent < args.events:
            key, value = build_event(recent_ids, args.malformed, args.duplicate, args.late, args.spike)
            producer.send(args.topic, key=key, value=value)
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
        elapsed = max(time.perf_counter() - start, 1e-6)
        print(f"Done. Total sent: {sent:,} in {elapsed:.2f}s ({sent / elapsed:,.0f} events/sec)", flush=True)


if __name__ == "__main__":
    main()
