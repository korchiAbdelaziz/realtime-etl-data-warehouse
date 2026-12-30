# Real-Time ETL Pipeline & Data Warehouse

![Real-Time ETL Pipeline dashboard](assets/dashboard.webp)


A streaming ETL pipeline that collects business events from **different sources**
(web store, mobile app, POS terminals, CRM), cleans and deduplicates them in
real time, and centralizes them in a PostgreSQL data warehouse for immediate
analysis — instead of waiting for nightly batches.

**Stack:** Apache Kafka · Spark Structured Streaming · PostgreSQL · Apache Airflow · Docker · Python

## Why

Company data is usually scattered across different systems and arrives too
late for timely decisions. This pipeline streams every event as it happens,
applies data-quality rules on the fly, and keeps aggregate marts
(revenue by source, revenue by hour) continuously up to date.

## Architecture

```mermaid
flowchart LR
    A[Web store] --> K[(Kafka topic<br/>raw_business_events)]
    B[Mobile app] --> K
    C[POS terminals] --> K
    D[CRM / CDC] --> K
    K --> S[Spark Structured Streaming<br/>clean · dedup · watermark]
    S --> ST[(Postgres staging)]
    ST -->|ON CONFLICT merge| F[(fact_events)]
    F --> M1[mart_revenue_by_source]
    F --> M2[mart_revenue_by_hour]
    AF[Airflow DAG<br/>freshness · refresh · DQ checks] -.-> F
    AF -.-> M1
    AF -.-> M2
```

Key design decisions:

- **At-least-once delivery + idempotent sink = exactly-once effect.**
  Kafka may redeliver; Spark deduplicates on `event_id` inside a watermark
  window, and the Postgres merge uses `ON CONFLICT (event_id) DO NOTHING`.
- **Event-time processing with a 10-minute watermark**, so late events are
  handled without keeping state forever.
- **Cleaning at ingestion:** invalid rows (missing keys, non-positive
  amounts, unparseable timestamps) are dropped; casing is normalised;
  refunds are stored as negative revenue.
- **Airflow orchestrates around the stream:** freshness checks, mart
  refreshes and data-quality assertions every 15 minutes.

## Quickstart

### 1. Local demo (no infrastructure needed)

Pure Python, standard library only — simulates the full flow and writes
warehouse output files:

```bash
python3 src/demo.py --events 200
# -> output/fact_events_clean.csv
# -> output/mart_revenue_by_source.json
# -> output/mart_revenue_by_hour.json
```

### 2. Full stack (Kafka + PostgreSQL)

```bash
docker compose up -d                 # Kafka on :9092, Postgres on :5432
pip install -r requirements.txt
python3 src/producer.py --events 500 --rate 20
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
  src/spark_streaming_job.py
```

### 3. Tests

```bash
python3 -m pytest tests/ -q
```

## Project structure

```
src/events.py              Simulated multi-source event generator (with dirty data)
src/cleaning.py            Cleaning / validation / deduplication rules
src/aggregate.py           Warehouse mart aggregations
src/demo.py                Lightweight local demo (pure Python)
src/producer.py            Kafka producer (keyed by customer for ordering)
src/spark_streaming_job.py Spark Structured Streaming job (Kafka -> Postgres)
sql/schema.sql             Staging, fact table, idempotent merge, marts
dags/etl_orchestration_dag.py  Airflow DAG (freshness, refresh, DQ checks)
docker-compose.yml         Kafka (KRaft) + PostgreSQL
tests/test_cleaning.py     Unit tests for the cleaning layer
```

## Interview talking points

- **Problem:** data scattered across sources, arriving too late for decisions.
- **Flow:** sources → Kafka (buffering, decoupling, replay) → Spark Structured
  Streaming (clean, dedup, watermark) → PostgreSQL warehouse → marts/dashboards.
- **Why Kafka?** It decouples producers from consumers, absorbs traffic
  spikes, and lets us replay events if the processing logic changes.
- **Why Spark Structured Streaming?** Micro-batch streaming with event-time
  semantics, watermarks and checkpointing for fault recovery.
- **Data quality:** schema enforcement, null/amount validation, normalisation,
  deduplication — bad rows never reach the warehouse.
- **Orchestration:** Airflow does not move the stream; it schedules freshness
  checks, mart refreshes and quality assertions around it.

## Likely Q&A

**How do you guarantee exactly-once?**
Kafka gives at-least-once. I make the sink idempotent: deduplication on
`event_id` in Spark within the watermark, plus `ON CONFLICT DO NOTHING` in
Postgres. The *effect* is exactly-once even if a batch is replayed.

**What is a watermark and why 10 minutes?**
It tells Spark how late an event can arrive and still be processed. Beyond
10 minutes the event is dropped so state stays bounded. The value is a
trade-off between completeness and latency/memory.

**How do you handle schema changes from a source?**
Enforce an explicit schema at ingestion, version the topic or use a schema
registry (Avro/Protobuf) in production, and route non-conforming events to a
dead-letter topic instead of crashing the job.

**How does it scale?**
Partition the Kafka topic (keyed by customer), add Spark executors, and
partition/index the fact table by event time. The bottleneck is usually the
warehouse write, which is why I use micro-batch upserts.

**What if Spark crashes?**
Checkpointing stores offsets and state; on restart it resumes where it left
off, and the idempotent merge absorbs any replayed rows.

**Batch vs streaming — when is streaming worth it?**
When decisions need data in minutes, not tomorrow. If a daily report is
enough, batch is simpler and cheaper.

## Author

Abdelaziz Korchi — AI / Data Engineer
