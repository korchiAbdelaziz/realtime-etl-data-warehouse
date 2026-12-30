-- Warehouse schema: raw staging -> fact table -> aggregate marts.

CREATE TABLE IF NOT EXISTS staging_events (
    event_id    TEXT,
    source      TEXT,
    event_type  TEXT,
    customer_id TEXT,
    amount      DOUBLE PRECISION,
    currency    TEXT,
    event_time  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_events (
    event_id    TEXT PRIMARY KEY,          -- dedup key: exactly-once effect
    source      TEXT NOT NULL,
    event_type  TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    amount      NUMERIC(12, 2) NOT NULL,   -- signed: refunds negative
    currency    CHAR(3) NOT NULL,
    event_time  TIMESTAMPTZ NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_fact_events_time   ON fact_events (event_time);
CREATE INDEX IF NOT EXISTS idx_fact_events_source ON fact_events (source, currency);

-- Idempotent merge called by the Spark job after each micro-batch.
CREATE OR REPLACE FUNCTION merge_staging_events() RETURNS void AS $$
BEGIN
    INSERT INTO fact_events (event_id, source, event_type, customer_id,
                             amount, currency, event_time)
    SELECT event_id, source, event_type, customer_id, amount, currency, event_time
    FROM staging_events
    ON CONFLICT (event_id) DO NOTHING;
    TRUNCATE staging_events;
END;
$$ LANGUAGE plpgsql;

-- Marts refreshed by Airflow (or a materialized-view refresh in production).
CREATE MATERIALIZED VIEW IF NOT EXISTS mart_revenue_by_source AS
SELECT source, currency, COUNT(*) AS events, SUM(amount) AS net_revenue
FROM fact_events GROUP BY source, currency;

CREATE MATERIALIZED VIEW IF NOT EXISTS mart_revenue_by_hour AS
SELECT date_trunc('hour', event_time) AS hour,
       COUNT(*) AS events, SUM(amount) AS net_revenue
FROM fact_events GROUP BY 1;
