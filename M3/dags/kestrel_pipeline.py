"""Kestrel Milestone 3: the whole pipeline as one Airflow DAG.

Owner: Ghaydaa (Team Lead). Mariam Nehad owns the bodies behind the
stream_analytics group; Mariam Hesham owns the body behind dashboard_prep.
Neither needs to edit this file: every task shells out to one CLI subcommand,
so filling in a task body means editing kestrel/orchestration/tasks_*.py only.

    ingest -> validate -> clean_integrate -> warehouse_load
           -> stream_analytics[create_topics -> replay_stream
                               -> run_consumer -> spark_analyses]
           -> metrics -> dashboard_prep -> checks

Three things the brief asks for, and where they are:

NO XCOM. Every task is a BashOperator running one CLI subcommand. Tasks hand
data to each other through files under data/ and through tables in the kestrel
database. Nothing is pushed to XCom, and the DAG imports no pipeline code -
which also keeps Airflow's dependencies away from pyspark and pandas, since
the pipeline lives in its own virtualenv at /opt/kestrel-venv.

RETRIES. default_args gives every task retries=2 and a 30-second delay.

FAIL AND RETRY. warehouse_load receives the Airflow Variable FAIL_ONCE and its
own try number as environment variables. tasks_core.warehouse_load() raises
when FAIL_ONCE is "true" AND this is try 1, so Airflow retries and try 2
succeeds. Nothing is flipped and no state is written, so the evidence can be
reproduced: set the Variable, trigger, and it happens again the same way.
"""
from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
import pendulum

# The pipeline runs in its own virtualenv, built by Dockerfile.airflow, so
# pyspark and pandas never meet Airflow's own pinned dependencies.
PYTHON = "/opt/kestrel-venv/bin/python"
CLI = f"{PYTHON} -m kestrel.orchestration.cli"

# Passed to every task. PYTHONPATH makes the mounted kestrel package
# importable; the rest are the connection settings the team agreed, which
# kestrel/common.py already reads.
BASE_ENV = {
    "PYTHONPATH": "/opt/kestrel",
    "DATABASE_URL": "{{ var.value.get('DATABASE_URL', "
                    "'postgresql+psycopg2://kestrel:kestrel@postgres:5432/kestrel') }}",
    "KAFKA_BOOTSTRAP": "{{ var.value.get('KAFKA_BOOTSTRAP', 'kafka:29092') }}",
    "KESTREL_DATA_DIR": "/opt/kestrel/data",
    "JAVA_HOME": "/usr/lib/jvm/java-17-openjdk-amd64",
    # Skeleton mode. Set KESTREL_STUB=1 in docker-compose.yml to make every
    # step print its name and succeed, for the first all-green run before the
    # task bodies exist. Remove it once the bodies are filled in.
    "KESTREL_STUB": "{{ var.value.get('KESTREL_STUB', '') }}",
    "AIRFLOW_RUN_ID": "{{ run_id }}",
    # dashboard_prep writes pipeline_run (run_id, started_at, finished_at).
    # started_at is when the RUN began, not when dashboard_prep ran, so it
    # comes from the DAG run rather than from the clock inside the task.
    "AIRFLOW_RUN_STARTED_AT": "{{ dag_run.start_date }}",
    "TRY_NUMBER": "{{ task_instance.try_number }}",
}

default_args = {
    "owner": "ghaydaa",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "depends_on_past": False,
}


def step(task_id: str, *, extra_env: dict | None = None) -> BashOperator:
    """One Airflow task running one CLI subcommand."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"{CLI} {task_id}",
        env={**BASE_ENV, **(extra_env or {})},
        # append_env=True keeps the container's own PATH and locale and adds
        # ours on top, so these values win without us having to restate the
        # whole environment.
        append_env=True,
    )


with DAG(
    dag_id="kestrel_pipeline",
    description="Kestrel M3: ingest to checks, as one orchestrated run",
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Cairo"),
    schedule=None,          # triggered by hand, as the brief expects
    catchup=False,
    max_active_runs=1,      # two runs at once would fight over the warehouse
    default_args=default_args,
    tags=["kestrel", "milestone3"],
) as dag:

    ingest = step("ingest")
    validate = step("validate")
    clean_integrate = step("clean_integrate")

    # The fail-and-retry test lives here. FAIL_ONCE comes from Admin ->
    # Variables; the task raises only on try 1, so try 2 does the real load
    # and its row counts and checksums must equal a clean run's.
    warehouse_load = step(
        "warehouse_load",
        extra_env={"FAIL_ONCE": "{{ var.value.get('FAIL_ONCE', 'false') }}"},
    )

    # One box in the Graph view that expands into four. Task ids read
    # stream_analytics.<task>, which is what the brief asks for.
    with TaskGroup(group_id="stream_analytics") as stream_analytics:
        create_topics = step("create_topics")
        replay_stream = step("replay_stream")
        run_consumer = step("run_consumer")
        spark_analyses = step("spark_analyses")

        create_topics >> replay_stream >> run_consumer >> spark_analyses

    metrics = step("metrics")
    dashboard_prep = step("dashboard_prep")
    checks = step("checks")

    # metrics must follow the group: metric 10 scores the predictions that
    # spark_analyses freezes into detection_predictions.
    (ingest >> validate >> clean_integrate >> warehouse_load
     >> stream_analytics >> metrics >> dashboard_prep >> checks)
