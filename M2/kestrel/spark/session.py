"""Spark session, inputs and result persistence. Lab 7.

Owner: Ghaydaa (Team Lead). Used by all three sets of analyses.

Why Spark reads Parquet and not PostgreSQL
------------------------------------------
Spark can only reach Postgres through a JDBC driver, which is a separate jar
fetched from Maven at session start. That is one more thing to install on three
machines and in the marker's, and it fails late and confusingly.

Reading Parquet avoids it, and is the better choice on its own merits: a JDBC
read shows up in the query plan as a single opaque `Scan JDBCRelation`, while a
Parquet read shows `FileScan parquet` with `PushedFilters` and partition
pruning — which is precisely what the plan write-up has to describe.

Results still land in PostgreSQL as named tables. They are aggregates, a few
hundred rows at most, so they are collected to pandas and written with
SQLAlchemy — the driver we already use everywhere else.

    export_warehouse_to_parquet()       once, after load_all()
    spark = get_spark()
    sessions = read_table(spark, "fact_session")
    ...
    save_result(result, "agent_daily_behaviour")
"""
from __future__ import annotations

import shutil
from pathlib import Path
from typing import Optional

import pandas as pd

from kestrel.common import M2_DIR

__all__ = ["WAREHOUSE_PARQUET", "WAREHOUSE_TABLES", "get_spark", "read_table",
           "export_warehouse_to_parquet", "save_result", "stop_spark"]

WAREHOUSE_PARQUET = M2_DIR / "data" / "warehouse_parquet"

# What Spark needs to see. Dimensions are tiny; the facts are the volume.
WAREHOUSE_TABLES = [
    "dim_tenant", "dim_agent", "dim_tool", "dim_policy", "dim_date", "dim_time",
    "fact_session", "fact_prompt_turn", "fact_tool_call", "fact_rejected_record",
    # Mariam Nehad's security facts. metrics_hesham's 3b and metrics' 7a both
    # look for fact_network_flow and report "pending" until it is exported, so
    # leaving it out of this list would quietly keep two metrics blank.
    "fact_network_flow", "fact_sandbox_decision", "fact_siem_alert",
]

_SPARK = None


def get_spark(app_name: str = "kestrel-m2", shuffle_partitions: int = 8):
    """A local SparkSession, reused across calls.

    shuffle_partitions defaults to 8 rather than Spark's 200: this data is
    hundreds of thousands of rows, not billions, and 200 partitions over
    400,000 rows means 200 tiny tasks and more scheduling than work.

    Adaptive query execution is ON, including skew-join handling. The data is
    deliberately uneven across tenants, so leaving it off would be a choice to
    explain rather than a default to accept - and the plan write-up compares
    the two.
    """
    global _SPARK
    if _SPARK is not None:
        return _SPARK

    from pyspark.sql import SparkSession

    _SPARK = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")   # every timestamp is UTC
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    _SPARK.sparkContext.setLogLevel("WARN")
    return _SPARK


def stop_spark() -> None:
    global _SPARK
    if _SPARK is not None:
        _SPARK.stop()
        _SPARK = None


def export_warehouse_to_parquet(engine=None, tables: Optional[list[str]] = None,
                                out_dir: Optional[Path] = None) -> dict[str, int]:
    """Dump the loaded warehouse to Parquet, once, for Spark to read.

    Run after load_dims.load_dimensions() and load_facts.load_all(). Reading
    with pandas and writing with pyarrow keeps this dependency-free; the facts
    are under a million rows, so it takes seconds.

    fact_session and the two event facts are partitioned by date_key, so a
    query filtered to a day reads one directory instead of the whole table -
    and the plan shows it.
    """
    from kestrel.warehouse.load_facts import make_engine

    engine = engine or make_engine()
    out = Path(out_dir or WAREHOUSE_PARQUET)
    out.mkdir(parents=True, exist_ok=True)

    written: dict[str, int] = {}
    for table in (tables or WAREHOUSE_TABLES):
        frame = pd.read_sql(f"SELECT * FROM {table}", engine)
        target = out / table

        # Delete the previous export of this table first. pandas writes a
        # partitioned dataset by ADDING part files, it does not replace the
        # directory, and Spark reads every part file it finds - so exporting
        # twice without this makes Spark see each row twice. The warehouse
        # load is idempotent; this export has to be too, or running the build
        # script a second time silently doubles every analysis.
        shutil.rmtree(target, ignore_errors=True)

        if "date_key" in frame.columns and frame["date_key"].notna().any():
            frame.to_parquet(target, partition_cols=["date_key"], index=False)
        else:
            target.mkdir(parents=True, exist_ok=True)
            frame.to_parquet(target / "part-0.parquet", index=False)
        written[table] = len(frame)
    return written


def read_table(spark, name: str, base_dir: Optional[Path] = None):
    """Read one warehouse table into Spark."""
    path = Path(base_dir or WAREHOUSE_PARQUET) / name
    if not path.exists():
        raise FileNotFoundError(
            f"{path} not found - run export_warehouse_to_parquet() after "
            f"load_dimensions() and load_all().")
    return spark.read.parquet(str(path))


def save_result(df, name: str, engine=None, *, max_rows: int = 200_000) -> int:
    """Persist an analysis result as a named PostgreSQL table.

    The brief asks for named tables, not printed output. Results are
    aggregates, so they are collected and written with SQLAlchemy rather than
    JDBC. max_rows is a guard: if a "result" is bigger than that, it is not an
    aggregate and collecting it to the driver would be the wrong move.
    """
    from kestrel.warehouse.load_facts import make_engine

    engine = engine or make_engine()
    pdf = df.toPandas() if hasattr(df, "toPandas") else df
    if len(pdf) > max_rows:
        raise ValueError(
            f"{name}: {len(pdf):,} rows is too many to collect - aggregate "
            f"further, or write it as Parquet instead.")
    pdf.to_sql(name, engine, if_exists="replace", index=False)
    return len(pdf)
