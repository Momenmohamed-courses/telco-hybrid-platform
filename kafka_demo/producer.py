"""Send fake live activity events to Kafka, keyed by customer_id."""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

from app.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, connect_db

EVENT_TYPES = ["usage", "support", "late_payment"]


def load_customer_ids() -> list[int]:
    """Read all known customer IDs, so events only use real customers."""
    connection = connect_db()
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT customer_id FROM raw.customers")
            return [row[0] for row in cursor.fetchall()]
    finally:
        connection.close()


def build_event(customer_id: int) -> dict:
    """Build one random event for this customer."""
    event_type = random.choice(EVENT_TYPES)
    is_usage = event_type == "usage"
    return {
        "event_id": f"evt-{uuid.uuid4()}",
        "customer_id": customer_id,
        "event_type": event_type,
        "usage_minutes": round(random.uniform(1, 60), 2) if is_usage else 0.0,
        "data_gb": round(random.uniform(0.01, 1.0), 3) if is_usage else 0.0,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def publish_events(count: int, customer_id: int | None, pause_seconds: float) -> None:
    """Send `count` events to Kafka. One customer if given, otherwise random customers."""
    customer_ids = [customer_id] if customer_id else load_customer_ids()
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: str(key).encode(),
        value_serializer=lambda value: json.dumps(value).encode(),
    )
    for _ in range(count):
        event = build_event(random.choice(customer_ids))
        producer.send(KAFKA_TOPIC, key=event["customer_id"], value=event)
        print(f"sent {event['event_type']} event for customer {event['customer_id']}")
        time.sleep(pause_seconds)
    producer.flush()
    producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Send fake live events to Kafka.")
    parser.add_argument("--count", type=int, default=10, help="how many events to send")
    parser.add_argument("--customer-id", type=int, help="send all events for this customer")
    parser.add_argument("--pause", type=float, default=1.0, help="seconds between events")
    args = parser.parse_args()
    publish_events(args.count, args.customer_id, args.pause)
