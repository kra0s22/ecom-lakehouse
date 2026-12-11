"""F7 - Order event producer -> Kafka (topic `orders`).

Simulates the real-time source. Emits N JSON events with a small delay and some
deliberately OUT-OF-ORDER events (event_time a few minutes earlier) so the
streaming job can show the difference between event time and processing time.

Usage (from a container with access to the `lakehouse-net` network):
    KAFKA_BOOTSTRAP=redpanda:29092 python stream_producer.py --count 50 --delay 0.2
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "orders")
PRODUCT_IDS = list(range(1, 21))


def make_event(seq: int, event_time: datetime) -> dict:
    """Build ONE order event.

    returns a dict with these keys (types in parentheses):
      event_id     (str)  -> f"{seq:06d}"
      event_time   (str)  -> event_time.isoformat()
      order_id     (int)  -> 1000 + seq
      customer_id  (int)  -> random between 1 and 20
      product_id   (int)  -> random from PRODUCT_IDS
      quantity     (int)  -> random between 1 and 5
      unit_price   (float)-> random between 5.0 and 100.0 rounded to 2 decimals
    """
    return {
        "event_id": f"{seq:06d}",  
        "event_time": event_time.isoformat(),
        "order_id": 1000 + seq,
        "customer_id": random.randint(1, 20),
        "product_id": random.choice(PRODUCT_IDS),
        "quantity": random.randint(1, 5),
        "unit_price": round(random.uniform(5.0, 100.0), 2),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Order producer -> Kafka (F7)")
    parser.add_argument("--count", type=int, default=50)
    parser.add_argument("--delay", type=float, default=0.2)
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    base = datetime.now(timezone.utc)
    for seq in range(args.count):
        # 1 de cada 5 eventos llega "tarde": su event_time es unos minutos
        #       EARLIER than the others (real out-of-order). The rest are on time.
        #       hint: event_time = base + timedelta(seconds=seq)  and for the
        #       tardios resta unos minutos.
        if seq % 5 == 0:
            event_time = base + timedelta(seconds=seq) - timedelta(minutes=random.randint(1, 5))
        else:
            event_time = base + timedelta(seconds=seq)
        event = make_event(seq, event_time)
        producer.send(TOPIC, event)
        time.sleep(args.delay)

    producer.flush()
    print(f"sent {args.count} events to '{TOPIC}' ({BOOTSTRAP})")


if __name__ == "__main__":
    main()
