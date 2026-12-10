"""F5 · E-commerce lakehouse orchestration DAG.

Chain: ingest -> bronze -> dbt_seed -> dbt_run -> dbt_test -> publish_metrics -> check_quality
Start the stack and open http://localhost:8080 (admin/admin).
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator


def alert_on_failure(context) -> None:
    """on_failure_callback: records the alert when a task fails.

    In a real system this would be a webhook (Slack/Teams), an email or a row
    in an `alerts` table. For now: log + a file in Airflow's logs.
    """
    ti = context["task_instance"]
    message = f"[ALERT] {ti.dag_id}.{ti.task_id} FAILED (run={ti.run_id})"
    print(message)
    try:
        with open("/opt/airflow/logs/alerts.log", "a", encoding="utf-8") as fh:
            fh.write(message + "\n")
    except OSError:
        pass


default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="ecom_pipeline",
    description="ELT e-commerce: ingest -> bronze -> dbt -> metrics -> quality gate",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["ecom", "lakehouse"],
) as dag:

    ingest = BashOperator(
        task_id="ingest",
        bash_command="cd /opt/repo/ingestion && python -m extractor.main",
    )

    bronze = BashOperator(
        task_id="bronze",
        bash_command="docker exec spark bash -lc 'cd /opt/jobs && python3 08_write_bronze.py'",
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command="cd /opt/dbt && dbt seed --profiles-dir .",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/dbt && dbt run --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt && dbt test --profiles-dir .",
    )

    publish_metrics = BashOperator(
        task_id="publish_metrics",
        bash_command="cd /opt/observability && python -m publish_metrics --run-id {{ run_id }}",
    )

    check_quality = BashOperator(
        task_id="check_quality",
        bash_command="cd /opt/observability && python -m check_quality",
    )

    ingest >> bronze >> dbt_seed >> dbt_run >> dbt_test >> publish_metrics >> check_quality
