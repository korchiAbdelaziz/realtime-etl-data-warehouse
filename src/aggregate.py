"""Aggregations that land in the warehouse mart tables."""
from __future__ import annotations

from collections import defaultdict

from cleaning import CleanEvent


def revenue_by_source(events: list[CleanEvent]) -> list[dict]:
    agg: dict[tuple[str, str], dict] = defaultdict(
        lambda: {"events": 0, "net_revenue": 0.0})
    for e in events:
        row = agg[(e.source, e.currency)]
        row["events"] += 1
        row["net_revenue"] = round(row["net_revenue"] + e.amount, 2)
    return [
        {"source": s, "currency": c, **v}
        for (s, c), v in sorted(agg.items())
    ]


def revenue_by_hour(events: list[CleanEvent]) -> list[dict]:
    agg: dict[str, dict] = defaultdict(lambda: {"events": 0, "net_revenue": 0.0})
    for e in events:
        hour = e.event_time.strftime("%Y-%m-%dT%H:00")
        agg[hour]["events"] += 1
        agg[hour]["net_revenue"] = round(agg[hour]["net_revenue"] + e.amount, 2)
    return [{"hour": h, **v} for h, v in sorted(agg.items())]
