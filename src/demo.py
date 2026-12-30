"""Lightweight local demo: pure Python, no Kafka/Spark/Postgres needed.

Simulates the full flow: multi-source events -> cleaning/dedup ->
aggregation -> warehouse output files (JSON + CSV) in ./output/.

Run:  python3 src/demo.py [--events 200]
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from aggregate import revenue_by_hour, revenue_by_source
from cleaning import clean_batch
from events import generate_events


def main() -> None:
    parser = argparse.ArgumentParser(description="Real-time ETL local demo")
    parser.add_argument("--events", type=int, default=200)
    args = parser.parse_args()

    raw = generate_events(args.events)
    clean, stats = clean_batch(raw)
    by_source = revenue_by_source(clean)
    by_hour = revenue_by_hour(clean)

    out = Path(__file__).resolve().parent.parent / "output"
    out.mkdir(exist_ok=True)
    (out / "mart_revenue_by_source.json").write_text(json.dumps(by_source, indent=2))
    (out / "mart_revenue_by_hour.json").write_text(json.dumps(by_hour, indent=2))
    with open(out / "fact_events_clean.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["event_id", "source", "event_type", "customer_id",
                         "amount", "currency", "event_time"])
        for e in clean:
            writer.writerow([e.event_id, e.source, e.event_type, e.customer_id,
                             e.amount, e.currency, e.event_time.isoformat()])

    print("=== Real-time ETL demo ===")
    print(f"Received: {stats['received']} | kept: {stats['kept']} | "
          f"invalid dropped: {stats['dropped_invalid']} | "
          f"duplicates dropped: {stats['dropped_duplicate']}")
    print("\nNet revenue by source:")
    for row in by_source:
        print(f"  {row['source']:<14} {row['currency']}  "
              f"events={row['events']:<4} net={row['net_revenue']:>10.2f}")
    print(f"\nWarehouse output written to {out}/")


if __name__ == "__main__":
    main()
