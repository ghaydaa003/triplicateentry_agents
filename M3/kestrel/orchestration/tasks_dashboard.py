"""The dashboard_prep task of the Kestrel M3 DAG. Owner: Mariam Hesham.

Replaces Ghaydaa's stub from the M3 skeleton. Already wired to the Airflow
task id through kestrel/orchestration/cli.py:  dashboard_prep -> dashboard_prep()

Airflow runs it as:   python -m kestrel.orchestration.cli dashboard_prep
It can also be run by hand from M3/:
    python kestrel/orchestration/tasks_dashboard.py

pipeline_run is created by sql/m3_tables.sql (Ghaydaa's, applied by the
airflow-init service). The four aggregate tables are defined in our own
files, sql/m3_aggregates.sql and sql/m3_aggregates_refresh.sql.

What it does, in ONE transaction (all or nothing):
  1. runs sql/m3_aggregates.sql          -> creates the 4 aggregate tables if missing
  2. runs sql/m3_aggregates_refresh.sql  -> deletes and refills them from the facts
  3. upserts this run into pipeline_run  -> finished_at is the dashboard's "data as of"

Idempotent: each aggregate table is cleared (DELETE) and refilled in the same
transaction, so it depends only on the facts; pipeline_run is keyed on run_id
with ON CONFLICT, so an Airflow retry updates the row instead of adding one.
finished_at is written LAST, after the refresh, so "data as of" is never
fresher than the data.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import create_engine, text

# Same variable and default as kestrel/common.py, so it runs on the laptop and in Docker.
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg2://kestrel:kestrel@localhost:5432/kestrel")

# M3/kestrel/orchestration/tasks_dashboard.py -> parents[2] is M3/, so M3/sql/.
# KESTREL_SQL_DIR overrides it if the Airflow image puts sql/ somewhere else.
SQL_DIR = Path(os.environ.get("KESTREL_SQL_DIR",
                              Path(__file__).resolve().parents[2] / "sql"))
SQL_FILES = ["m3_aggregates.sql", "m3_aggregates_refresh.sql"]
AGGREGATES = ["tenant_risk_metrics", "agent_daily_behaviour",
              "policy_violation_metrics", "data_quality_metrics"]

UPSERT_RUN = text("""
    INSERT INTO pipeline_run (run_id, started_at, finished_at)
    VALUES (:run_id, :started_at, clock_timestamp())
    ON CONFLICT (run_id) DO UPDATE SET finished_at = EXCLUDED.finished_at
""")


def _run_identity() -> tuple[str, datetime, bool]:
    """(run_id, started_at, from_airflow).

    The DAG passes the Airflow run id as AIRFLOW_RUN_ID (RUN_ID is accepted
    too), and optionally the run's start as AIRFLOW_RUN_STARTED_AT or
    RUN_STARTED_AT; without it, started_at is the time this task started.
    Run by hand, there is no run id: the run gets its own, manual-<UTC time>,
    so manual runs never overwrite each other or an Airflow run.
    """
    now = datetime.now(timezone.utc)
    run_id = os.environ.get("AIRFLOW_RUN_ID") or os.environ.get("RUN_ID")
    started = os.environ.get("AIRFLOW_RUN_STARTED_AT") or os.environ.get("RUN_STARTED_AT")
    started_at = datetime.fromisoformat(started) if started else now
    if started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    if run_id:
        return run_id, started_at, True
    return f"manual-{now:%Y%m%dT%H%M%SZ}", started_at, False


def dashboard_prep() -> dict:
    """Rebuild the aggregates and record the run. Returns row counts for the log."""
    run_id, started_at, from_airflow = _run_identity()
    engine = create_engine(DATABASE_URL)

    with engine.begin() as conn:            # one transaction: commit at the end, or roll back
        for name in SQL_FILES:
            sql = (SQL_DIR / name).read_text(encoding="utf-8")
            # exec_driver_sql sends the file as it is (many statements, $$ bodies)
            # without SQLAlchemy trying to read ":name" placeholders in it.
            conn.exec_driver_sql(sql)
            print(f"ran {name}")

        counts = {t: conn.execute(text(f"SELECT count(*) FROM {t}")).scalar()
                  for t in AGGREGATES}

        has_run_table = conn.execute(
            text("SELECT to_regclass('public.pipeline_run') IS NOT NULL")).scalar()
        if has_run_table:
            conn.execute(UPSERT_RUN, {"run_id": run_id, "started_at": started_at})
            print(f"pipeline_run: {run_id} recorded")
        elif from_airflow:
            # Inside the DAG the table must exist (sql/m3_tables.sql creates it).
            # Fail loudly: rolls back the transaction, and Airflow retries.
            raise RuntimeError("pipeline_run does not exist: run sql/m3_tables.sql first")
        else:
            print("pipeline_run does not exist yet (M2 database): skipped, aggregates refreshed")

    for table, n in counts.items():
        print(f"{table}: {n} rows")
    return counts


if __name__ == "__main__":
    dashboard_prep()
