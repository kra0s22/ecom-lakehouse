"""F7 - Streaming DAG: produce events to Kafka and micro-batch them to Delta.

Pattern: instead of a continuous job, an "orchestrated micro-batch" every hour:
    produce_events -> stream_to_silver

It relies on `trigger(availableNow=True)` in the Spark job: it reads what is
available in Kafka, writes it to Delta and STOPS (so it fits Airflow like any
other task). The checkpoint makes every execution incremental (exactly-once).
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="stream_orders",
    description="Streaming e-commerce: Kafka -> Delta (orchestrated micro-batch)",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@hourly",
    catchup=False,
    default_args=default_args,
    tags=["ecom", "streaming"],
) as dag:

    produce_events = BashOperator(
        task_id="produce_events",
        bash_command="cd /opt/repo/ingestion && python stream_producer.py --count 20 --delay 0.05",
    )

    stream_to_silver = BashOperator(
        task_id="stream_to_silver",
        bash_command="docker exec spark bash -lc 'cd /opt/jobs && python3 15_stream_orders.py'",
    )

    produce_events >> stream_to_silver
