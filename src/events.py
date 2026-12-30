"""Simulated events coming from different source systems.

In production these would arrive via Debezium CDC, webhooks or APIs.
Here we generate realistic, slightly dirty events so the cleaning layer
has real work to do: duplicate ids, missing fields, mixed casing,
negative amounts and inconsistent timestamps.
"""
from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta, timezone

SOURCES = ["web_store", "mobile_app", "pos_terminal", "crm"]
EVENT_TYPES = ["order_created", "payment_received", "refund_issued"]
CURRENCIES = ["MAD", "mad", "EUR", "USD"]


def generate_events(n: int = 50, seed: int = 42) -> list[dict]:
    rng = random.Random(seed)
    base = datetime.now(timezone.utc).replace(microsecond=0)
    events: list[dict] = []

    for i in range(n):
        event = {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "source": rng.choice(SOURCES),
            "event_type": rng.choice(EVENT_TYPES),
            "customer_id": f"CUST-{rng.randint(1000, 1015)}",
            "amount": round(rng.uniform(20, 1500), 2),
            "currency": rng.choice(CURRENCIES),
            "event_time": (base - timedelta(minutes=rng.randint(0, 120))).isoformat(),
        }
        # Inject realistic dirt (~15% of rows)
        roll = rng.random()
        if roll < 0.05:
            event["amount"] = -abs(event["amount"])          # invalid amount
        elif roll < 0.10:
            event["customer_id"] = None                       # missing key
        elif roll < 0.15 and events:
            event["event_id"] = events[-1]["event_id"]        # duplicate
        events.append(event)
    return events


if __name__ == "__main__":
    for e in generate_events(5):
        print(e)
