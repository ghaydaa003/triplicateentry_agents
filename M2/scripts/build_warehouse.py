"""Build the whole warehouse, from raw files to Parquet ready for Spark.

    python scripts/build_warehouse.py

Everything here is idempotent: run it as often as you like. Order matters and
is enforced by foreign keys, not by hope.

    1  schema       apply ddl.sql, including the SCHEMA UPDATES section
    2  dimensions   tenant, tool, agent, policy + the two policy bridges
    3  calendar     dim_date, dim_time
    4  facts        session, prompt_turn, tool_call, rejected_record
    5  parquet      a copy of the warehouse for Spark to read

Prerequisite: docker compose up -d, and nothing else.

Step 1 exists because a database built from an earlier ddl.sql does NOT gain a
new column when CREATE TABLE IF NOT EXISTS runs again - it silently stays
behind, and the loader then fails with "column ... does not exist" while the
file looks perfectly correct. Applying the schema here means the database can
never be older than the code.
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd

from kestrel.spark.session import WAREHOUSE_PARQUET, export_warehouse_to_parquet
from kestrel.warehouse.load_dims import (
    build_dim_date, build_dim_time, load_dimensions,
)
from kestrel.warehouse.load_facts import load_all, make_engine, upsert


def load_calendar(engine) -> dict[str, int]:
    """Load dim_date and dim_time.

    STOPGAP. These belong in load_dims.load_dimensions() with the others, and
    Mariam Hesham is adding them there - the tables did not exist when she
    wrote it. Until then this keeps the chain unbroken. Delete this function
    once load_dimensions() covers them, and drop the two calls below.

    The range is measured, not assumed: whole calendar months from the earliest
    event to the latest. A sandbox_audit line lands on 2026-01-30 23:59:28Z
    once its +2h clock offset is applied, and the stream replays 2026-04-01, so
    a range of "the pack is 31 Jan to 31 Mar" would break the foreign key at
    both ends.
    """
    dates = build_dim_date(pd.Timestamp("2026-01-01"), pd.Timestamp("2026-04-30"))
    times = build_dim_time()
    return {
        "dim_date": upsert(engine, "dim_date", dates, ["date_key"]),
        "dim_time": upsert(engine, "dim_time", times, ["time_key"]),
    }


def apply_schema(engine) -> None:
    """Run ddl.sql. Safe to repeat: every statement is IF NOT EXISTS, and the
    SCHEMA UPDATES section at the bottom adds any column a database created
    from an older version of the file is missing."""
    from sqlalchemy import text

    ddl = (Path(__file__).resolve().parent.parent
           / "kestrel" / "warehouse" / "ddl.sql").read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.connection.cursor().execute(ddl)


def preflight(engine) -> None:
    """Fail with one readable line, not a hundred-line traceback.

    The two things that are always wrong when this script will not start are
    Postgres being down and the schema not being applied. Both produce
    enormous SQLAlchemy stack traces that bury the actual problem, so catch
    them here and say what to run.
    """
    from sqlalchemy import text
    from sqlalchemy.exc import OperationalError

    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except OperationalError:
        raise SystemExit(
            "\nPostgreSQL is not reachable.\n"
            "  Start it:   docker compose up -d\n"
            "  Check it:   docker compose ps     (wait for 'healthy')\n")


def main() -> int:
    engine = make_engine()
    preflight(engine)

    print("1/5  schema ...", flush=True)
    t0 = time.time()
    apply_schema(engine)
    print(f"     ddl.sql applied  ({time.time() - t0:.0f}s)")

    print("2/5  dimensions ...", flush=True)
    t0 = time.time()
    dims = load_dimensions(engine)
    print(f"     {dims}  ({time.time() - t0:.0f}s)")

    print("3/5  calendar ...", flush=True)
    t0 = time.time()
    cal = load_calendar(engine)
    print(f"     {cal}  ({time.time() - t0:.0f}s)")

    print("4/5  facts ...", flush=True)
    t0 = time.time()
    facts = load_all(engine)
    print(f"     {facts}  ({time.time() - t0:.0f}s)")

    print("5/5  parquet for Spark ...", flush=True)
    t0 = time.time()
    exported = export_warehouse_to_parquet(engine)
    print(f"     {sum(exported.values()):,} rows -> {WAREHOUSE_PARQUET}"
          f"  ({time.time() - t0:.0f}s)")

    print()
    print("warehouse ready. Spark can now read it:")
    print("    from kestrel.spark.session import get_spark, read_table")
    print("    spark = get_spark()")
    print("    sessions = read_table(spark, 'fact_session')")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
