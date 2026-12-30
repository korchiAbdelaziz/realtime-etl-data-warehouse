"""Airflow DAG: orchestration around the streaming job.

Streaming handles the real-time path; Airflow handles everything scheduled:
health checks, mart refreshes, data-quality checks and alerting.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {"owner": "data-engineering", "retries": 2,
                "retry_delay": timedelta(minutes=5)}


def check_freshness(**_):
    """Fail (and alert) if no event landed in the last 15 minutes."""
    import psycopg2
    conn = psycopg2.connect(dbname="warehouse", user="etl", password="etl", host="postgres")
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(loaded_at) > now() - interval '15 minutes' FROM fact_events")
        fresh = cur.fetchone()[0]
    conn.close()
    if not fresh:
        raise ValueError("Warehouse is stale: no events in the last 15 minutes")


with DAG(
    dag_id="realtime_etl_orchestration",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    default_args=default_args,
) as dag:
    freshness = PythonOperator(task_id="check_freshness", python_callable=check_freshness)

    refresh_marts = PostgresOperator(
        task_id="refresh_marts",
        postgres_conn_id="warehouse",
        sql=["REFRESH MATERIALIZED VIEW mart_revenue_by_source",
             "REFRESH MATERIALIZED VIEW mart_revenue_by_hour"],
    )

    quality = PostgresOperator(
        task_id="data_quality_checks",
        postgres_conn_id="warehouse",
        sql="""SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 1/0 END
               FROM fact_events WHERE amount = 0 OR customer_id IS NULL""",
    )

    freshness >> refresh_marts >> quality
