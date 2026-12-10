"""F6-4 - Quality gate: fails (exit != 0) when metrics breach the thresholds.

Reads the `metrics` table (latest run) and checks:
  freshness_minutes <= MAX_FRESHNESS_MINUTES   (otherwise -> alert)
  tests_failed       == 0

On failure, Airflow marks the task RED and fires the `on_failure_callback`.

Usage:
    DBT_DUCKDB_PATH=/opt/dbt/target/warehouse.duckdb python -m check_quality
Output: exit 0 = OK ; exit 1 = threshold breached (prints the details).
"""
from __future__ import annotations

import os
import sys

import duckdb

WAREHOUSE = os.environ.get("DBT_DUCKDB_PATH", "../data/warehouse.duckdb")
# Default threshold: 1 day (1440 min). Configurable via env.
MAX_FRESHNESS_MINUTES = float(os.environ.get("MAX_FRESHNESS_MINUTES", "1440"))


def latest_metrics(con) -> dict[str, float]:
    """Return {metric: value_num} of the MOST RECENT run in the `metrics` table.

      1) get the latest run_id: SELECT run_id FROM metrics
         ORDER BY recorded_at DESC LIMIT 1
      2) with that run_id: SELECT metric, value_num FROM metrics WHERE run_id = ?
      3) build and return the dict (skip rows whose value_num is NULL).
    """
    select_run_id = "SELECT run_id FROM metrics ORDER BY recorded_at DESC LIMIT 1"
    row = con.execute(select_run_id).fetchone()
    if row is None:
        return {}
    run_id = row[0]
    select_metrics = "SELECT metric, value_num FROM metrics WHERE run_id = ?"
    rows = con.execute(select_metrics, (run_id,)).fetchall()
    return {row[0]: row[1] for row in rows if row[1] is not None}


def check(values: dict[str, float]) -> list[str]:
    """Return the list of VIOLATIONS (empty = all good).

      - if values.get('freshness_minutes') > MAX_FRESHNESS_MINUTES: add a message
      - if values.get('tests_failed', 0) > 0: add a message
    Example message: f"freshness {x:.0f} min > {MAX_FRESHNESS_MINUTES:.0f} min"
    """
    violations: list[str] = []
    freshness = values.get("freshness_minutes")
    if freshness is not None and freshness > MAX_FRESHNESS_MINUTES:
        violations.append(f"freshness {freshness:.0f} min > {MAX_FRESHNESS_MINUTES:.0f} min")

    tests_failed = values.get("tests_failed", 0)
    if tests_failed > 0:
        violations.append(f"failed tests: {tests_failed}")

    return violations


def main() -> int:
    con = duckdb.connect(WAREHOUSE)
    try:
        values = latest_metrics(con)
    finally:
        con.close()

    violations = check(values)
    if violations:
        for v in violations:
            print(f"ALERT: {v}")
        return 1

    print("quality OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
