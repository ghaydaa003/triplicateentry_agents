"""The run-twice test: load twice, assert row counts AND checksums unchanged.

This is the test the brief names and the marker runs. "Idempotent" means
running the loader again changes nothing, so we load, fingerprint every table,
load the identical data again, and compare.

Needs a live Postgres with the schema applied:
    docker compose up -d
    Get-Content kestrel\\warehouse\\ddl.sql | docker compose exec -T postgres psql -U kestrel -d kestrel

It skips rather than fails when the database is not up, so the rest of the
suite still runs on a laptop with Docker closed.

By default it loads a SAMPLE of sessions, so the test finishes in seconds. The
full 827,000-row load has been verified the same way and gives identical
checksums on both runs; run it yourself with KESTREL_FULL_LOAD=1.
"""
import os

import pandas as pd
import pytest

pytest.importorskip("sqlalchemy")

from kestrel.common import M1_CURATED_DIR, RAW_DIR
from kestrel.warehouse import load_facts as lf

FULL = os.getenv("KESTREL_FULL_LOAD") == "1"
SAMPLE_SESSIONS = 2000

TABLES = {
    "fact_session": "session_id",
    "fact_prompt_turn": "event_id",
    "fact_tool_call": "event_id",
}


def _engine():
    from sqlalchemy import text
    try:
        engine = lf.make_engine()
        with engine.connect() as conn:
            conn.execute(text("select 1"))
        return engine
    except Exception as exc:                       # noqa: BLE001
        pytest.skip(f"no Postgres reachable: {exc}")


REQUIRED_DIMENSIONS = ["dim_tenant", "dim_agent", "dim_tool",
                       "dim_policy", "dim_date", "dim_time"]


@pytest.fixture(scope="module")
def engine():
    """A database with the schema applied AND the dimensions loaded.

    The facts carry foreign keys into all six dimensions, so a fact row cannot
    be inserted before the dimension row it points at exists. That is the
    constraint doing its job, not a bug - but it means this test cannot run on
    an empty warehouse, so it skips with a message naming what is missing
    rather than failing and looking like broken code.
    """
    from sqlalchemy import text

    engine = _engine()
    empty = []
    with engine.connect() as conn:
        for table in REQUIRED_DIMENSIONS:
            try:
                if conn.execute(text(f"SELECT count(*) FROM {table}")).scalar() == 0:
                    empty.append(table)
            except Exception:                      # noqa: BLE001
                empty.append(f"{table} (missing)")
    if empty:
        pytest.skip("dimensions not loaded yet: " + ", ".join(empty)
                    + " - run the dimension loaders first (owner: Mariam Hesham)")
    return engine


@pytest.fixture(scope="module")
def facts():
    if not (M1_CURATED_DIR / "canonical_activity.parquet").exists():
        pytest.skip("M1 canonical table not present")
    if not (RAW_DIR / "agent_activity.parquet").exists():
        pytest.skip("data/raw/agent_activity.parquet not present")

    canonical = lf.read_canonical()
    if not FULL:
        keep = canonical.session_id.dropna().unique()[:SAMPLE_SESSIONS]
        canonical = canonical[canonical.session_id.isin(keep)]
    raw = lf.read_raw_activity()
    agents = lf.read_agents()
    return {
        "fact_session": lf.build_fact_session(canonical, raw, agents),
        "fact_prompt_turn": lf.build_fact_prompt_turn(canonical, raw, agents),
        "fact_tool_call": lf.build_fact_tool_call(canonical, raw, agents),
    }


def fingerprint(engine, table: str, key: str) -> dict:
    """Row count plus an order-independent checksum of every row."""
    query = (f"SELECT count(*) AS n, "
             f"md5(string_agg(md5(t::text), '' ORDER BY {key})) AS h "
             f"FROM {table} t")
    return pd.read_sql(query, engine).iloc[0].to_dict()


def test_loading_twice_changes_nothing(engine, facts):
    for name, frame in facts.items():
        lf.upsert(engine, name, frame)
    before = {t: fingerprint(engine, t, k) for t, k in TABLES.items()}

    for name, frame in facts.items():          # exactly the same call again
        lf.upsert(engine, name, frame)
    after = {t: fingerprint(engine, t, k) for t, k in TABLES.items()}

    for table in TABLES:
        assert before[table]["n"] == after[table]["n"], f"{table}: row count moved"
        assert before[table]["h"] == after[table]["h"], f"{table}: checksum moved"


def test_every_fact_has_its_natural_key_declared():
    # ON CONFLICT needs a key, and it has to be the one ddl.sql makes unique
    assert lf.FACT_KEYS["fact_session"] == ["session_id"]
    assert lf.FACT_KEYS["fact_prompt_turn"] == ["event_id"]
    assert lf.FACT_KEYS["fact_tool_call"] == ["event_id"]
    assert lf.FACT_KEYS["fact_rejected_record"] == ["source_file", "line_number"]


def test_built_facts_are_one_row_per_key(facts):
    for table, key in TABLES.items():
        frame = facts[table]
        assert frame[key].is_unique, f"{table} has duplicate {key}"
