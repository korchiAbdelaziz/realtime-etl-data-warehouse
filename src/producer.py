"""Kafka producer: publishes simulated multi-source events to a topic.

Requires the docker-compose stack (Kafka on localhost:9092).
Run:  python3 src/producer.py --events 500 --rate 20
"""
from __future__ import annotations

import argparse
import json
import time

from events import generate_events

TOPIC = "raw_business_events"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=500)
    parser.add_argument("--rate", type=float, default=20, help="events per second")
    parser.add_argument("--bootstrap", default="localhost:9092")
    args = parser.parse_args()

    from kafka import KafkaProducer  # kafka-python, only needed for the full stack

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
    )
    for event in generate_events(args.events, seed=int(time.time()) % 100000):
        # Key by customer so one customer's events keep their order per partition.
        producer.send(TOPIC, key=event["customer_id"] or "unknown", value=event)
        time.sleep(1 / args.rate)
    producer.flush()
    print(f"Published {args.events} events to {TOPIC}")


if __name__ == "__main__":
    main()
