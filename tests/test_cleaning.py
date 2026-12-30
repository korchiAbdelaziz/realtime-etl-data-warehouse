import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from cleaning import clean_batch, clean_event

BASE = {"event_id": "e1", "source": "Web_Store", "event_type": "order_created",
        "customer_id": "cust-1", "amount": 100.0, "currency": "mad",
        "event_time": "2026-12-30T10:00:00+00:00"}


def test_normalises_fields():
    e = clean_event(BASE)
    assert e.source == "web_store" and e.currency == "MAD" and e.customer_id == "CUST-1"


def test_refund_is_negative():
    e = clean_event({**BASE, "event_type": "refund_issued"})
    assert e.amount == -100.0


def test_invalid_rows_dropped():
    assert clean_event({**BASE, "customer_id": None}) is None
    assert clean_event({**BASE, "amount": -5}) is None
    assert clean_event({**BASE, "event_time": "not-a-date"}) is None


def test_deduplication():
    clean, stats = clean_batch([BASE, dict(BASE)])
    assert len(clean) == 1 and stats["dropped_duplicate"] == 1
