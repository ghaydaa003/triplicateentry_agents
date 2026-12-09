"""Build and load fact_session, fact_prompt_turn, fact_tool_call,
fact_rejected_record.

Owner: Ghaydaa (Team Lead).

Two halves, deliberately separate:

  build_*    pure pandas. Turns the Milestone 1 canonical table into the shape
             a fact table wants. No database, so it is fast to test and the
             tests need no Postgres running.
  upsert     writes a built frame into Postgres. IDEMPOTENT: keyed on the
             table's natural key with ON CONFLICT DO UPDATE, so running the
             loader twice leaves the table identical. tests/test_idempotency.py
             is what proves it.

Where the columns come from
---------------------------
The canonical table keeps one common 25-column shape for every source, so it
does not carry the per-type columns a fact needs (model_id, turn_index,
tool_version, retry_number, error_class, bytes_out, task_category...). Those
are read back from data/raw/agent_activity.parquet and joined on

    event_id = activity_id without its "act:" prefix

M1 prefixed every canonical id with its source: act: for activity rows, flow:
for network flows, sbx: for sandbox log lines, siem: for alerts.
"""
from __future__ import annotations

from pathlib import Path
from typing import Optional

import pandas as pd

from kestrel.common import M1_CURATED_DIR, RAW_DIR

__all__ = [
    "ACT_PREFIX", "read_canonical", "read_raw_activity", "read_agents",
    "build_fact_session", "build_fact_prompt_turn", "build_fact_tool_call",
    "build_fact_rejected_record", "add_calendar_keys", "make_engine",
    "upsert", "load_all", "read_pricing", "FACT_KEYS",
]

ACT_PREFIX = "act:"

# natural key per table - what ON CONFLICT keys on, and what the run-twice
# test compares. Keep this in step with ddl.sql.
FACT_KEYS = {
    "fact_session": ["session_id"],
    "fact_prompt_turn": ["event_id"],
    "fact_tool_call": ["event_id"],
    "fact_rejected_record": ["source_file", "line_number"],
}

# the columns the canonical table does not carry, per event type
TURN_RAW_COLUMNS = ["turn_index", "model_id", "content_source", "finish_reason",
                    "latency_ms", "injection_indicators"]
CALL_RAW_COLUMNS = ["tool_version", "error_class", "retry_number", "bytes_out",
                    "latency_ms", "finished_at"]
START_RAW_COLUMNS = ["task_category", "expected_tool_categories"]


# ---------------------------------------------------------------------------
# reading
# ---------------------------------------------------------------------------
def read_canonical(path: Optional[Path] = None) -> pd.DataFrame:
    """The Milestone 1 canonical activity table. 1,154,314 rows."""
    return pd.read_parquet(path or (M1_CURATED_DIR / "canonical_activity.parquet"))


def read_raw_activity(path: Optional[Path] = None,
                      columns: Optional[list[str]] = None) -> pd.DataFrame:
    """agent_activity.parquet, for the columns the canonical shape drops.

    DEDUPLICATED on read, by the project's rule: keep the copy with the
    earliest ingest_time. The raw file holds 937,752 rows but only 930,325
    distinct event_ids - 7,427 are redelivered copies, because delivery is
    at-least-once. Joining the canonical table to the raw file without
    deduplicating first fans out and silently inflates every fact table.
    """
    frame = pd.read_parquet(path or (RAW_DIR / "agent_activity.parquet"),
                            columns=columns)
    if {"event_id", "ingest_time"} <= set(frame.columns):
        frame = (frame.sort_values("ingest_time", kind="stable")
                 .drop_duplicates("event_id", keep="first"))
    elif "event_id" in frame.columns:
        frame = frame.drop_duplicates("event_id", keep="first")
    return frame


def read_agents(path: Optional[Path] = None) -> pd.DataFrame:
    """agents.csv, for sandbox_profile_id.

    Versions are normalised the same way M1 does it - the leading "v" is a
    systematic variant (finding H-06) and the lookup fails silently without it.
    """
    agents = pd.read_csv(path or (RAW_DIR / "agents.csv"), dtype=str)
    agents["release_version"] = (agents["release_version"].str.strip()
                                 .str.replace(r"^[vV]", "", regex=True))
    return agents[["agent_id", "release_version", "sandbox_profile_id"]].drop_duplicates()


def read_pricing(path: Optional[Path] = None) -> pd.DataFrame:
    """model_pricing.csv via the M1 loader, which already resolves each price's
    effective-window end (H-12) and flags the empty price rows (H-11)."""
    from kestrel import reference
    prices, _ = reference.load_model_pricing(path or (RAW_DIR / "model_pricing.csv"))
    return prices


def _event_id(activity_id: pd.Series) -> pd.Series:
    """act:ev_0158080 -> ev_0158080"""
    return activity_id.astype("string").str.removeprefix(ACT_PREFIX)


def add_calendar_keys(df: pd.DataFrame, time_col: str) -> pd.DataFrame:
    """Attach date_key and time_key, the two conformed calendar keys.

    date_key is YYYYMMDD as an integer and time_key is the UTC hour, exactly as
    Hesham builds dim_date and dim_time. Derived from the SAME column the fact
    is timed by, so a row can never point at a day it did not happen on.
    """
    when = pd.to_datetime(df[time_col], utc=True)
    df = df.copy()
    df["date_key"] = (when.dt.year * 10000 + when.dt.month * 100 + when.dt.day).astype("Int64")
    df["time_key"] = when.dt.hour.astype("Int64")
    return df


def _assert_grain(df: pd.DataFrame, key: str, table: str) -> None:
    """A fact table has one row per key. A join that fans out breaks that
    quietly and every count downstream is wrong, so check it here rather than
    discovering it in a metric on Thursday."""
    extra = len(df) - df[key].nunique()
    if extra:
        raise AssertionError(
            f"{table}: {extra} duplicate {key} rows - a join fanned out")


def _with_profile(df: pd.DataFrame, agents: pd.DataFrame) -> pd.DataFrame:
    """Attach sandbox_profile_id, denormalised from the agent dimension.

    Deliberate denormalisation: it lets the (sandbox_profile_id,
    policy_version_applied) foreign key resolve from the fact row alone, so
    "which policy applied here" needs no join. Justify it in the dictionary.
    """
    return df.merge(agents, on=["agent_id", "release_version"], how="left")


# ---------------------------------------------------------------------------
# fact_session
# ---------------------------------------------------------------------------
def build_fact_session(canonical: pd.DataFrame,
                       raw: Optional[pd.DataFrame] = None,
                       agents: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """One row per session. 100,000 rows.

    Duration is DERIVED - terminal event_time minus session.start event_time -
    as the brief requires. latency_ms is never used for it.

    A session with no terminal row (2,048 of them) keeps its row with a null
    duration and is_terminal false, rather than being dropped: the rejected and
    trace-completeness metrics need to count them.
    """
    life = canonical[canonical["activity_type"] == "lifecycle"]
    starts = life[life["activity_subtype"] == "session.start"].copy()
    terminals = life[life["activity_subtype"].isin(["session.end", "session.error"])]

    # one terminal per session; if a session somehow has two, keep the earliest
    terminals = (terminals.sort_values("event_time_utc")
                 .drop_duplicates("session_id", keep="first"))

    counts = (canonical.groupby("session_id")["activity_type"]
              .value_counts().unstack(fill_value=0))
    turn_count = counts.get("prompt_turn", pd.Series(0, index=counts.index))
    call_count = counts.get("tool_call", pd.Series(0, index=counts.index))

    # every flag seen anywhere in the session, so is_trace_complete can read
    # sequence_gap and no_terminal without re-deriving them
    flags = (canonical.dropna(subset=["quality_flags", "session_id"])
             .groupby("session_id")["quality_flags"]
             .apply(lambda s: "|".join(sorted({f for v in s for f in v.split("|")}))))
    risks = (canonical.dropna(subset=["risk_indicators", "session_id"])
             .groupby("session_id")["risk_indicators"]
             .apply(lambda s: "|".join(sorted({r for v in s for r in v.split("|")}))))

    out = pd.DataFrame({
        "session_id": starts["session_id"].to_numpy(),
        "tenant_id": starts["tenant_id"].to_numpy(),
        "agent_id": starts["agent_id"].to_numpy(),
        "release_version": starts["release_version"].to_numpy(),
        "agent_sk": starts["agent_sk"].to_numpy(),
        "policy_version_applied": starts["policy_version_applied"].to_numpy(),
        "task_id": starts["task_id"].to_numpy(),
        "start_time_utc": starts["event_time_utc"].to_numpy(),
        "ingest_time_utc": starts["ingest_time_utc"].to_numpy(),
        "source_file": starts["source_file"].to_numpy(),
        "source_format": starts["source_format"].to_numpy(),
        "_event_id": _event_id(starts["activity_id"]).to_numpy(),
    })

    end = terminals.set_index("session_id")
    out["end_time_utc"] = out["session_id"].map(end["event_time_utc"])
    out["terminal_event_type"] = out["session_id"].map(end["activity_subtype"])
    out["is_terminal"] = out["terminal_event_type"].notna()
    out["duration_s"] = (
        pd.to_datetime(out["end_time_utc"], utc=True)
        - pd.to_datetime(out["start_time_utc"], utc=True)
    ).dt.total_seconds()

    out["turn_count"] = out["session_id"].map(turn_count).fillna(0).astype(int)
    out["tool_call_count"] = out["session_id"].map(call_count).fillna(0).astype(int)
    out["quality_flags"] = out["session_id"].map(flags)
    out["risk_indicators"] = out["session_id"].map(risks)

    # Appendix A: trace complete = terminal, at least one llm.turn, and no gap
    # in the accepted sequence numbers. M1 already flagged the gaps.
    gap = out["quality_flags"].fillna("").str.contains("sequence_gap")
    out["is_trace_complete"] = out["is_terminal"] & (out["turn_count"] > 0) & ~gap

    if raw is not None:
        extra = raw[raw["event_type"] == "session.start"][["event_id", *START_RAW_COLUMNS]]
        out = out.merge(extra, left_on="_event_id", right_on="event_id", how="left")
        out = out.drop(columns=["event_id"])
    else:
        for col in START_RAW_COLUMNS:
            out[col] = pd.NA

    out = out.drop(columns=["_event_id"])
    out = add_calendar_keys(out, "start_time_utc")
    if agents is not None:
        out = _with_profile(out, agents)
    _assert_grain(out, "session_id", "fact_session")
    return out


# ---------------------------------------------------------------------------
# fact_prompt_turn
# ---------------------------------------------------------------------------
def build_fact_prompt_turn(canonical: pd.DataFrame, raw: pd.DataFrame,
                           agents: Optional[pd.DataFrame] = None,
                           pricing: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """One row per llm.turn. 407,462 rows.

    cost_flag records WHY cost_usd is null, from pricing.cost_quality_flags.
    Without it, "we could not price this turn" and "this turn cost nothing"
    look the same in the warehouse, and metric 11 has to tell them apart.
    """
    turns = canonical[canonical["activity_type"] == "prompt_turn"].copy()
    turns["event_id"] = _event_id(turns["activity_id"])

    extra = raw[raw["event_type"] == "llm.turn"][["event_id", *TURN_RAW_COLUMNS]]
    out = turns.merge(extra, on="event_id", how="left")

    out = out.rename(columns={"tokens_in": "tokens_in", "tokens_out": "tokens_out",
                              "source_line": "source_line"})
    # goal drift is derived, not sourced: an indicator on the turn is the
    # signal M1 recorded in risk_indicators
    out["is_goal_drift"] = out["risk_indicators"].fillna("").str.contains("goal_drift")

    keep = ["event_id", "session_id", "tenant_id", "agent_id", "release_version",
            "agent_sk", "policy_version_applied", "event_time_utc",
            "ingest_time_utc", "lateness_s", "turn_index", "model_id",
            "content_source", "finish_reason", "latency_ms", "tokens_in",
            "tokens_out", "cost_usd", "injection_indicators", "is_goal_drift",
            "risk_indicators", "quality_flags", "status", "source_file",
            "source_format", "source_line"]
    out = out[keep]
    if pricing is not None:
        from kestrel.pricing import cost_quality_flags
        out["cost_flag"] = cost_quality_flags(
            out, pricing, time_col="event_time_utc", model_col="model_id",
            in_col="tokens_in", out_col="tokens_out")
    else:
        out["cost_flag"] = pd.NA
    out = add_calendar_keys(out, "event_time_utc")
    if agents is not None:
        out = _with_profile(out, agents)
    _assert_grain(out, "event_id", "fact_prompt_turn")
    return out


# ---------------------------------------------------------------------------
# fact_tool_call
# ---------------------------------------------------------------------------
def build_fact_tool_call(canonical: pd.DataFrame, raw: pd.DataFrame,
                         agents: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """One row per tool.call. 319,361 rows.

    is_policy_violation stays THREE-STATE: true, false, or null where no policy
    was in effect at event_time (15,923 rows). Filling the nulls with false
    would report undetermined calls as compliant and understate metric 3.
    """
    calls = canonical[canonical["activity_type"] == "tool_call"].copy()
    calls["event_id"] = _event_id(calls["activity_id"])
    # M1 put the tool_id in activity_subtype for tool_call rows
    calls["tool_id"] = calls["activity_subtype"]

    extra = raw[raw["event_type"] == "tool.call"][["event_id", *CALL_RAW_COLUMNS]]
    out = calls.merge(extra, on="event_id", how="left")
    out["finished_at_utc"] = pd.to_datetime(out["finished_at"], utc=True,
                                            format="ISO8601", errors="coerce")

    keep = ["event_id", "session_id", "tenant_id", "agent_id", "release_version",
            "agent_sk", "policy_version_applied", "event_time_utc",
            "finished_at_utc", "ingest_time_utc", "lateness_s", "tool_id",
            "tool_version", "status", "error_class", "retry_number",
            "target_resource", "bytes_out", "latency_ms", "is_policy_violation",
            "risk_indicators", "quality_flags", "source_file", "source_format",
            "source_line"]
    out = add_calendar_keys(out[keep], "event_time_utc")
    if agents is not None:
        out = _with_profile(out, agents)
    _assert_grain(out, "event_id", "fact_tool_call")
    return out


# ---------------------------------------------------------------------------
# fact_rejected_record
# ---------------------------------------------------------------------------
def build_fact_rejected_record(m1_rejects: pd.DataFrame) -> pd.DataFrame:
    """The Milestone 1 rejects, shaped for the warehouse. 13,591 rows.

    The stream consumer writes into this same table with ingest_channel
    'stream', which is why the column exists.
    """
    out = m1_rejects.copy()
    out["ingest_channel"] = "batch"
    out["rejected_at_utc"] = pd.Timestamp.now(tz="UTC")
    from kestrel.common import FACT_REJECTED_COLUMNS
    for col in FACT_REJECTED_COLUMNS:
        if col not in out:
            out[col] = pd.NA
    return out[FACT_REJECTED_COLUMNS]


# ---------------------------------------------------------------------------
# loading
# ---------------------------------------------------------------------------
def make_engine(dsn: Optional[str] = None):
    """A SQLAlchemy engine tuned for bulk upserts.

    executemany_mode="values_plus_batch" makes psycopg2 fold many rows into one
    multi-VALUES statement instead of a round trip each. On the full 827k fact
    rows this is the difference between about four minutes and well under one.
    """
    from sqlalchemy import create_engine
    from kestrel.common import DATABASE_URL
    # executemany_values_page_size was removed in SQLAlchemy 2.1; the mode
    # alone is what folds many rows into one multi-VALUES statement.
    return create_engine(dsn or DATABASE_URL, executemany_mode="values_plus_batch")


def upsert(engine, table: str, df: pd.DataFrame,
           key_cols: Optional[list[str]] = None, chunk: int = 5000) -> int:
    """Insert or update by natural key. Running this twice changes nothing.

    Uses ON CONFLICT (key) DO UPDATE rather than delete-then-insert because the
    dimensions are referenced by foreign keys - deleting a row another table
    points at would fail, and deleting facts first would open a window where
    the warehouse is half empty.
    """
    from sqlalchemy import text

    if len(df) == 0:
        return 0
    keys = key_cols or FACT_KEYS[table]
    cols = list(df.columns)
    updates = [c for c in cols if c not in keys]

    statement = text(
        f"INSERT INTO {table} ({', '.join(cols)}) "
        f"VALUES ({', '.join(':' + c for c in cols)}) "
        f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET "
        + ", ".join(f"{c} = EXCLUDED.{c}" for c in updates)
    )

    frame = df.astype(object).where(pd.notna(df), None)
    written = 0
    with engine.begin() as conn:
        for start in range(0, len(frame), chunk):
            batch = frame.iloc[start:start + chunk].to_dict("records")
            conn.execute(statement, batch)
            written += len(batch)
    return written


# ---------------------------------------------------------------------------
# the one command that loads every fact
# ---------------------------------------------------------------------------
REQUIRED_DIMENSIONS = ["dim_tenant", "dim_agent", "dim_tool",
                       "dim_policy", "dim_date", "dim_time"]


def load_all(engine=None, *, raw_dir: Optional[Path] = None,
             include_rejects: bool = True) -> dict[str, int]:
    """Build every fact from the M1 canonical table and load it. Idempotent.

        from kestrel.warehouse.load_dims import load_dimensions
        from kestrel.warehouse.load_facts import load_all
        load_dimensions()
        load_all()

    load_dimensions() must run FIRST. Every fact carries foreign keys into the
    six dimensions, so a fact cannot be inserted before the dimension row it
    points at exists. This checks for that and says so plainly, instead of
    letting Postgres raise a foreign-key error that reads like a bug in the
    loader.

    Returns {table: rows written}.
    """
    from sqlalchemy import text

    engine = engine or make_engine()
    raw_path = Path(raw_dir) if raw_dir else RAW_DIR

    empty = []
    with engine.connect() as conn:
        for table in REQUIRED_DIMENSIONS:
            try:
                if conn.execute(text(f"SELECT count(*) FROM {table}")).scalar() == 0:
                    empty.append(table)
            except Exception:                      # noqa: BLE001
                empty.append(f"{table} (does not exist)")
    if empty:
        raise RuntimeError(
            "dimensions not loaded: " + ", ".join(empty)
            + ". Run kestrel.warehouse.load_dims.load_dimensions() first, and "
              "apply ddl.sql if a table is missing.")

    canonical = read_canonical()
    raw = read_raw_activity(raw_path / "agent_activity.parquet")
    agents = read_agents(raw_path / "agents.csv")
    pricing = read_pricing(raw_path / "model_pricing.csv")

    frames = {
        "fact_session": build_fact_session(canonical, raw, agents),
        "fact_prompt_turn": build_fact_prompt_turn(canonical, raw, agents, pricing),
        "fact_tool_call": build_fact_tool_call(canonical, raw, agents),
    }
    if include_rejects:
        rejects = M1_CURATED_DIR / "rejects.parquet"
        if rejects.exists():
            frames["fact_rejected_record"] = build_fact_rejected_record(
                pd.read_parquet(rejects))

    # fact_session first: the other two carry a foreign key to it
    written = {}
    for table in ["fact_session", "fact_prompt_turn", "fact_tool_call",
                  "fact_rejected_record"]:
        if table in frames:
            written[table] = upsert(engine, table, frames[table])
    return written
