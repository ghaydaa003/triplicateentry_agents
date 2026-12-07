"""The dashboard_prep task. Owner: Mariam Hesham.

Ghaydaa wrote this stub so the DAG has every box from Wednesday night.
Hesham fills the body; nobody else edits this file.

It is already wired to the Airflow task id through
kestrel/orchestration/cli.py, so filling the body is the only change needed.

    dashboard_prep -> dashboard_prep()

What the brief asks of this step: refresh the aggregates the dashboard reads,
and record the run's finish time, which every page shows as "data as of".

The four aggregate tables, with the grains the team agreed:

    agent_daily_behaviour      (date_key, agent_id, release_version)
    tenant_risk_metrics        (date_key, tenant_id)
    policy_violation_metrics   (date_key, sandbox_profile_id, policy_version)
    data_quality_metrics       (date_key, source_file)

These four are not in the warehouse yet. They sit as TODO comments at
M2/kestrel/warehouse/ddl.sql lines 616-619, with exactly those grains, so they
are built from scratch here in M3.

Two notes from Ghaydaa.

IDEMPOTENCE. The whole DAG has to be runnable twice with no change to the
warehouse, and checks() fingerprints the fact tables to prove it. Build these
four as plain tables refreshed with CREATE OR REPLACE TABLE ... AS SELECT, or
as materialized views refreshed with REFRESH MATERIALIZED VIEW. Both are
idempotent by construction. Do not INSERT into an existing table without
clearing it first.

"DATA AS OF". The pipeline_run row is the one the dashboard reads, so write
finished_at here, at the end, after the aggregates are refreshed - not at the
start. A timestamp that says the data is fresher than it is would be worse
than no timestamp. The DAG passes the Airflow run id in as AIRFLOW_RUN_ID.
"""
from __future__ import annotations


def dashboard_prep() -> None:
    """Refresh the four aggregate tables, then stamp pipeline_run.finished_at.

    Sketch:
        engine = make_engine()                     # kestrel.warehouse.load_facts
        refresh agent_daily_behaviour
        refresh tenant_risk_metrics
        refresh policy_violation_metrics
        refresh data_quality_metrics
        UPSERT pipeline_run (run_id, started_at, finished_at)
               with run_id = os.environ["AIRFLOW_RUN_ID"]

    pipeline_run and run_checks are created by M3/sql/m3_tables.sql, which the
    airflow-init service applies. The four aggregate tables are yours to
    define - add their DDL to a file you own, not to m3_tables.sql, so we do
    not both edit the same file.
    """
    raise NotImplementedError(
        "dashboard_prep - Mariam Hesham. "
        "Set KESTREL_STUB=1 to run the skeleton green until this is filled in.")
