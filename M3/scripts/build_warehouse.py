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

from kestrel.spark.session import WAREHOUSE_PARQUET, export_warehouse_to_parquet
from kestrel.warehouse.load_dims import load_dimensions
from kestrel.warehouse.load_facts import load_all, make_engine
from kestrel.warehouse.load_security_facts import load_security_facts
from kestrel.warehouse.schema_sync import sync_schema


def apply_schema(engine) -> list[str]:
    """Run ddl.sql, then reconcile the columns of any table that already existed.

    ddl.sql alone is not enough to bring an old database up to date, and this
    is the trap it sets: CREATE TABLE IF NOT EXISTS does nothing whatever when
    the table is already there, including when the file has gained a column
    since. The database stays behind, re-running ddl.sql changes nothing, and
    the loader fails with "column ... does not exist".

    Mariam Nehad hit this on dim_agent and had to drop her database to get past
    it. The hand-written SCHEMA UPDATES section in ddl.sql was meant to prevent
    exactly that, but it is a list somebody has to remember to extend, and by
    the time she hit it 305 of the schema's columns had no line in it.

    So the list is not maintained by hand any more: sync_schema reads the
    CREATE TABLE blocks out of ddl.sql, compares them with the live database,
    and adds whatever is missing. Returns the columns it added, which is empty
    on a fresh database and on every run after the first.
    """
    ddl = (Path(__file__).resolve().parent.parent
           / "kestrel" / "warehouse" / "ddl.sql").read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.connection.cursor().execute(ddl)
    return sync_schema(engine, verbose=True)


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
    added = apply_schema(engine)
    detail = f", {len(added)} column(s) added" if added else ""
    print(f"     ddl.sql applied{detail}  ({time.time() - t0:.0f}s)")

    print("2/5  dimensions ...", flush=True)
    t0 = time.time()
    dims = load_dimensions(engine)
    print(f"     {dims}  ({time.time() - t0:.0f}s)")

    print("3/5  activity facts ...", flush=True)
    t0 = time.time()
    facts = load_all(engine)
    print(f"     {facts}  ({time.time() - t0:.0f}s)")

    print("4/5  security facts ...", flush=True)
    t0 = time.time()
    security = load_security_facts(engine)
    print(f"     {security}  ({time.time() - t0:.0f}s)")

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
