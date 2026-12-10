"""F6 - Publish pipeline observability metrics to the warehouse.

Runs as the `publish_metrics` task of the DAG, AFTER dbt_test.

Metrics v1 (one row per metric):
  rows               volume: row count per mart table
  freshness_minutes  freshness: now - max(source timestamp)
  duration_seconds   run duration (Airflow)
  tests_failed       quality: failed dbt tests
  source_used        lineage: where the data came from ('api'|'fixture')

Destination: the `metrics` table in the DuckDB warehouse.

Usage:
    DBT_DUCKDB_PATH=/opt/dbt/target/warehouse.duckdb \
      python -m publish_metrics --run-id "<run_id>" [--fallback-used]
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import duckdb
from botocore.config import Config

WAREHOUSE = os.environ.get("DBT_DUCKDB_PATH", "../data/warehouse.duckdb")

# Tables we measure volume for.
MART_TABLES = ["fact_orders", "dim_product", "dim_customer", "dim_category", "dim_date"]

METRICS_DDL = """
CREATE TABLE IF NOT EXISTS metrics (
    recorded_at   TIMESTAMP,
    run_id        VARCHAR,
    layer         VARCHAR,
    subject       VARCHAR,
    metric        VARCHAR,
    value_num     DOUBLE,
    value_str     VARCHAR
)
"""


def connect() -> duckdb.DuckDBPyConnection:
    """Open (or create) the warehouse and make sure the `metrics` table exists.

    con = duckdb.connect(WAREHOUSE); con.execute(METRICS_DDL); return con
    """
    con = duckdb.connect(WAREHOUSE)
    con.execute(METRICS_DDL)
    return con


def collect_rows(con) -> list[tuple]:
    """Volume: row count per mart table.

    For each `table` in MART_TABLES -> SELECT count(*) and append the row
    ('gold', table, 'rows', count, None). Skips missing tables.
    """
    rows: list[tuple] = []
    for table in MART_TABLES:
        try:
            count = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            rows.append(("gold", table, "rows", count, None))
        except duckdb.Error as e:
            print(f"table {table} not present in the warehouse: {e}")
    return rows


def collect_freshness(con) -> list[tuple]:
    """SOURCE freshness: minutes since the last ingested updatedAt.

    Source of truth = the watermark at s3://raw/_control/watermarks.json
    (max updatedAt per entity). Read via boto3 so we do NOT depend on opening
    the Delta views (stg_*) through httpfs, which need the S3 SECRET.
    """
    client = boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT", "http://s3:7070"),
        aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "ecom"),
        aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "change_me_s3"),
        region_name=os.environ.get("S3_REGION", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}),
    )
    bucket = os.environ.get("S3_BUCKET", "raw")
    try:
        body = client.get_object(Bucket=bucket, Key="_control/watermarks.json")["Body"].read()
        watermarks = json.loads(body.decode("utf-8"))
    except Exception as e:  # noqa: BLE001 - freshness is best-effort
        print(f"could not read the watermark: {e}")
        return []

    stamps = [v for v in watermarks.values() if v]
    if not stamps:
        return []
    newest = max(datetime.fromisoformat(s.replace("Z", "+00:00")) for s in stamps)
    age_minutes = (datetime.now(timezone.utc) - newest).total_seconds() / 60.0
    return [("source", "escuelajs", "freshness_minutes", round(age_minutes, 2), None)]


def collect_duration(run_id: str) -> list[tuple]:
    """Run duration (seconds) read from the Airflow metadata DB.

    Queries Airflow's DB (AIRFLOW__DATABASE__SQL_ALCHEMY_CONN) for `dag_run`
    with that run_id and computes end_date - start_date in seconds.
    Returns ('pipeline', 'ecom_pipeline', 'duration_seconds', secs, None).
    """
    from sqlalchemy import create_engine, text

    url = os.environ.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN")
    if not url:
        raise RuntimeError("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN is not set")

    # NOTE: Airflow's metadata DB is POSTGRES, not DuckDB -> use SQLAlchemy.
    engine = create_engine(url)
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT end_date - start_date FROM dag_run WHERE run_id = :r"),
                {"r": run_id},
            ).fetchone()
    finally:
        engine.dispose()

    # In Postgres, (timestamp - timestamp) -> interval -> psycopg2 hands it back as timedelta.
    if not row or row[0] is None:
        return []
    return [("pipeline", "ecom_pipeline", "duration_seconds", row[0].total_seconds(), None)]


def collect_tests() -> list[tuple]:
    """Quality: failed dbt tests (reads target/run_results.json).

    Loads the JSON and counts `results` whose status is not 'pass'/'success'.
    Returns ('dbt', 'all', 'tests_failed', n_failed, None).
    """
    run_results_path = Path("/opt/dbt/target/run_results.json")
    if not run_results_path.exists():
        print(f"run_results.json not found: {run_results_path}")
        return []

    import json
    with run_results_path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    n_failed = sum(1 for r in data.get("results", []) if r.get("status") not in {"pass", "success"})
    return [("dbt", "all", "tests_failed", n_failed, None)]


def collect_source(used_fixture: bool) -> list[tuple]:
    """Lineage: which source was actually used.

    value_str = 'fixture' if used_fixture else 'api'
    Returns ('source', 'escuelajs', 'source_used', None, value_str).
    """
    value_str = 'fixture' if used_fixture else 'api'
    return [("source", "escuelajs", "source_used", None, value_str)]

def write(con, run_id: str, rows: list[tuple]) -> None:
    """Insert all metrics with recorded_at = UTC now.

    executemany(INSERT INTO metrics VALUES (?,?,?,?,?,?,?)) prefixing the
    timestamp to each row.
    """
    from datetime import datetime, timezone

    recorded_at = datetime.now(timezone.utc)
    rows_with_timestamp = [(recorded_at, run_id, *row) for row in rows]
    con.executemany(
        "INSERT INTO metrics (recorded_at, run_id, layer, subject, metric, value_num, value_str) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        rows_with_timestamp
    )


def api_reachable() -> bool:
    """Quick probe of the source (for the `source_used` lineage).

    If the API answers -> 'api'; otherwise we are serving from the fixture.
    """
    import requests

    url = os.environ.get("API_BASE_URL", "https://api.escuelajs.co/api/v1")
    try:
        requests.get(url, timeout=5)
        return True
    except requests.RequestException:
        return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish observability metrics (F6)")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--fallback-used", action="store_true",
                        help="mark source_used='fixture'")
    args = parser.parse_args()

    # If not told, we infer it by probing the source.
    fallback_used = args.fallback_used or not api_reachable()

    con = connect()
    rows: list[tuple] = []
    rows += collect_rows(con)
    rows += collect_freshness(con)
    rows += collect_duration(args.run_id)
    rows += collect_tests()
    rows += collect_source(fallback_used)
    write(con, args.run_id, rows)
    print(f"metrics published: {len(rows)} (run_id={args.run_id}, source={'fixture' if fallback_used else 'api'})")


if __name__ == "__main__":
    main()
