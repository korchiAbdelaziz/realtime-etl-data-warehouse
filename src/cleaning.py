"""Cleaning / transformation layer shared by the demo and the Spark job.

Rules:
- drop events without event_id or customer_id
- drop non-positive amounts (except refunds, stored as negative revenue)
- normalise currency to upper case, source/event_type to lower case
- parse event_time to an aware datetime, reject unparseable rows
- deduplicate on event_id (exactly-once effect at the warehouse level)
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class CleanEvent:
    event_id: str
    source: str
    event_type: str
    customer_id: str
    amount: float          # signed: refunds are negative
    currency: str
    event_time: datetime


def clean_event(raw: dict) -> CleanEvent | None:
    if not raw.get("event_id") or not raw.get("customer_id"):
        return None
    try:
        amount = float(raw["amount"])
        event_time = datetime.fromisoformat(str(raw["event_time"]).replace("Z", "+00:00"))
    except (KeyError, TypeError, ValueError):
        return None
    if amount <= 0:
        return None

    event_type = str(raw.get("event_type", "")).strip().lower()
    signed = -amount if event_type == "refund_issued" else amount
    return CleanEvent(
        event_id=str(raw["event_id"]),
        source=str(raw.get("source", "unknown")).strip().lower(),
        event_type=event_type,
        customer_id=str(raw["customer_id"]).strip().upper(),
        amount=round(signed, 2),
        currency=str(raw.get("currency", "MAD")).strip().upper(),
        event_time=event_time,
    )


def clean_batch(raw_events: list[dict]) -> tuple[list[CleanEvent], dict]:
    seen: set[str] = set()
    clean: list[CleanEvent] = []
    stats = {"received": len(raw_events), "dropped_invalid": 0, "dropped_duplicate": 0}
    for raw in raw_events:
        event = clean_event(raw)
        if event is None:
            stats["dropped_invalid"] += 1
        elif event.event_id in seen:
            stats["dropped_duplicate"] += 1
        else:
            seen.add(event.event_id)
            clean.append(event)
    stats["kept"] = len(clean)
    return clean, stats
