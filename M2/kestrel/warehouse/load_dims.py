"""Loads dim_tenant, dim_agent, dim_tool, dim_policy, dim_date, dim_time (idempotent).

Owner: Mariam Hesham."""
from __future__ import annotations
from pathlib import Path
import pandas as pd
from kestrel import reference

# ---------- dim_tenant ----------
DIM_TENANT_COLUMNS = [
    "tenant_id", "canonical_tenant_id", "tenant_name", "industry", "plan_tier",
    "region", "onboarded_at_utc", "is_active", "security_contact",
    "quality_flags", "source_file", "source_format", "source_line",
]


def build_dim_tenant(tenants: pd.DataFrame) -> pd.DataFrame:
    """Turn the cleaned tenants (output of reference.load_tenants) into dim_tenant.
    One row per tenant_id. Inactive tenants and the tn_004 alias are kept on purpose."""
    dim = tenants.rename(columns={"_line": "source_line"}).copy()
    dim["source_file"] = "tenants.csv"
    dim["source_format"] = "csv"
    dim = dim[DIM_TENANT_COLUMNS].sort_values("tenant_id").reset_index(drop=True)

    assert dim["tenant_id"].notna().all(), "dim_tenant: empty tenant_id"
    assert dim["tenant_id"].is_unique, "dim_tenant: duplicate tenant_id"
    assert dim["canonical_tenant_id"].isin(dim["tenant_id"]).all(), \
        "dim_tenant: canonical_tenant_id points to a tenant that is not in the table"
    return dim




# ---------- dim_tool ----------
DIM_TOOL_COLUMNS = [
    "tool_id", "tool_version", "tool_name", "tool_category", "risk_tier",
    "requires_approval", "owner_team", "quality_flags",
    "source_file", "source_format", "source_line",
]


def build_dim_tool(tools: pd.DataFrame) -> pd.DataFrame:
    """Turn the cleaned tools (output of reference.load_tools) into dim_tool.
    One row per (tool_id, tool_version): the same tool exists in several versions,
    and a version can differ from another in name and category (M1 H-09, H-10)."""
    dim = tools.rename(columns={"_line": "source_line"}).copy()
    dim["source_file"] = "tools.csv"
    dim["source_format"] = "csv"
    dim = dim[DIM_TOOL_COLUMNS].sort_values(["tool_id", "tool_version"]).reset_index(drop=True)

    assert dim[["tool_id", "tool_version"]].notna().all().all(), "dim_tool: empty key"
    assert not dim.duplicated(["tool_id", "tool_version"]).any(), "dim_tool: duplicate key"
    return dim



# ---------- dim_agent (Type-2) ----------
DIM_AGENT_COLUMNS = [
    "agent_sk", "agent_id", "release_version", "agent_name", "agent_type", "model_id",
    "tenant_id", "sandbox_profile_id", "owner_team", "autonomy_level",
    "max_tool_calls_per_session", "launch_date", "is_deprecated",
    "valid_from_utc", "valid_to_utc", "is_current", "quality_flags",
    "source_file", "source_format", "source_line",
]


def build_dim_agent(agents: pd.DataFrame) -> pd.DataFrame:
    """Turn the cleaned agents (output of reference.load_agents) into dim_agent.
    One row per (agent_id, release_version). agent_sk and the validity window come
    from the M1 reference.build_dim_agent, so the surrogate keys are exactly the ones
    already used in the canonical activity table."""
    scd = reference.build_dim_agent(agents)[
        ["agent_sk", "agent_id", "release_version", "valid_from_utc", "valid_to_utc", "is_current"]]

    extra = agents.rename(columns={"_line": "source_line"}).copy()
    extra["launch_date"] = extra["launch_date_utc"].dt.date
    extra["source_file"] = "agents.csv"
    extra["source_format"] = "csv"
    keep = [c for c in DIM_AGENT_COLUMNS if c not in scd.columns or c in ("agent_id", "release_version")]

    dim = scd.merge(extra[keep], on=["agent_id", "release_version"], how="left", validate="one_to_one")
    dim = dim[DIM_AGENT_COLUMNS].sort_values("agent_sk").reset_index(drop=True)

    assert len(dim) == len(agents), "dim_agent: rows lost or added in the merge"
    assert dim["agent_sk"].is_unique, "dim_agent: duplicate agent_sk"
    assert not dim.duplicated(["agent_id", "release_version"]).any(), "dim_agent: duplicate natural key"
    closed = dim["valid_to_utc"].notna()
    assert (dim.loc[closed, "valid_to_utc"] > dim.loc[closed, "valid_from_utc"]).all(), \
        "dim_agent: a validity window ends before it starts"
    assert (dim.groupby("agent_id")["is_current"].sum() == 1).all(), \
        "dim_agent: an agent must have exactly one current version"
    return dim



# ---------- dim_date ----------
DIM_DATE_COLUMNS = [
    "date_key", "full_date", "year", "month", "month_name", "day_of_month",
    "day_of_week", "day_name", "is_weekend", "iso_year", "iso_week", "iso_year_week",
]


def build_dim_date(earliest, latest) -> pd.DataFrame:
    """One row per calendar day (UTC), from the first day of the month of `earliest`
    to the last day of the month of `latest`. No calendar file exists, so the
    calendar is generated; whole months cover stragglers such as late-converted
    log lines. date_key = YYYYMMDD as an integer."""
    first = pd.Timestamp(earliest).date().replace(day=1)
    last = (pd.Timestamp(latest) + pd.offsets.MonthEnd(0)).date()
    days = pd.date_range(first, last, freq="D")
    iso = days.isocalendar()

    dim = pd.DataFrame({
        "date_key": (days.year * 10000 + days.month * 100 + days.day).astype("int64"),
        "full_date": days.date,
        "year": days.year.astype("int64"),
        "month": days.month.astype("int64"),
        "month_name": days.month_name(),
        "day_of_month": days.day.astype("int64"),
        "day_of_week": iso["day"].to_numpy().astype("int64"),
        "day_name": days.day_name(),
        "is_weekend": iso["day"].to_numpy() >= 6,
        "iso_year": iso["year"].to_numpy().astype("int64"),
        "iso_week": iso["week"].to_numpy().astype("int64"),
    })
    dim["iso_year_week"] = dim["iso_year"].astype(str) + "-W" + dim["iso_week"].astype(str).str.zfill(2)
    dim = dim[DIM_DATE_COLUMNS]

    assert dim["date_key"].is_unique, "dim_date: duplicate date_key"
    assert (pd.Series(days).diff().dropna() == pd.Timedelta(days=1)).all(), "dim_date: a day is missing"
    return dim



# ---------- dim_time ----------
DIM_TIME_COLUMNS = ["time_key", "hour", "hour_label", "hour_band"]


def hour_band(hour: int) -> str:
    """Named band for an hour of the day (UTC): night 0-5, morning 6-11,
    afternoon 12-17, evening 18-23."""
    if hour < 6:
        return "night"
    if hour < 12:
        return "morning"
    if hour < 18:
        return "afternoon"
    return "evening"


def build_dim_time() -> pd.DataFrame:
    """One row per hour of the day (UTC). time_key = the hour, 0-23."""
    dim = pd.DataFrame({"hour": range(24)})
    dim["time_key"] = dim["hour"]
    dim["hour_label"] = dim["hour"].map(lambda h: f"{h:02d}:00-{h:02d}:59")
    dim["hour_band"] = dim["hour"].map(hour_band)
    dim = dim[DIM_TIME_COLUMNS]

    assert len(dim) == 24 and dim["time_key"].is_unique, "dim_time: must be 24 unique hours"
    return dim



# ---------- loading into PostgreSQL ----------
DIM_KEYS = {
    "dim_tenant": ["tenant_id"],
    "dim_tool": ["tool_id", "tool_version"],
    "dim_agent": ["agent_sk"],
    "dim_policy": ["sandbox_profile_id", "policy_version"],
    "dim_date": ["date_key"],
    "dim_time": ["time_key"],
}


def replace_bridge(engine, table: str, df: pd.DataFrame) -> int:
    """Load a bridge table by delete-then-insert in one transaction.
    Bridges have only key columns (nothing to update) and no table references
    them, so replacing them whole is safe and leaves exactly what the file says."""
    from sqlalchemy import text

    cols = list(df.columns)
    insert = text(f"INSERT INTO {table} ({', '.join(cols)}) "
                  f"VALUES ({', '.join(':' + c for c in cols)})")
    rows = df.astype(object).where(pd.notna(df), None).to_dict("records")
    with engine.begin() as conn:
        conn.execute(text(f"DELETE FROM {table}"))
        if rows:
            conn.execute(insert, rows)
    return len(rows)

def event_time_range(raw_dir) -> tuple:
    """Earliest and latest event time across the batch data (the committed M1
    canonical table) and the stream file, so dim_date covers every fact date.
    Stream records that are not JSON objects, or whose event_time is not text,
    are skipped here (the stream consumer rejects them)."""
    import json
    from kestrel.common import M1_CURATED_DIR

    batch = pd.read_parquet(M1_CURATED_DIR / "canonical_activity.parquet",
                            columns=["event_time_utc"])["event_time_utc"]
    with open(Path(raw_dir) / "stream_events.json", encoding="utf-8") as f:
        items = json.load(f)
    texts = [x.get("event_time") for x in items
             if isinstance(x, dict) and isinstance(x.get("event_time"), str)]
    stream = pd.to_datetime(pd.Series(texts, dtype="string"), utc=True,
                            errors="coerce", format="ISO8601")
    times = pd.concat([batch, stream]).dropna()
    return times.min(), times.max()


def load_catalogue(engine, raw_dir) -> int:
    """Insert the source-file catalogue, keeping rows that already exist
    (ON CONFLICT DO NOTHING): a re-run keeps the first ingested_at, and a file
    re-issued with different bytes gets a new row. Returns the files catalogued."""
    from sqlalchemy import text
    from kestrel.storage.catalogue import CATALOGUE_COLUMNS, build_catalogue

    cat = build_catalogue(raw_dir)
    insert = text(
        f"INSERT INTO source_file_catalogue ({', '.join(CATALOGUE_COLUMNS)}) "
        f"VALUES ({', '.join(':' + c for c in CATALOGUE_COLUMNS)}) "
        "ON CONFLICT (source_file, content_sha256) DO NOTHING")
    rows = cat.astype(object).where(pd.notna(cat), None).to_dict("records")
    with engine.begin() as conn:
        conn.execute(insert, rows)
    return len(rows)

def load_dimensions(engine=None, raw_dir=None) -> dict:
    """Build the dimensions from the raw files and load them into PostgreSQL.
    Dimensions are upserted (ON CONFLICT ... DO UPDATE) because facts point at them;
    the two policy bridges are replaced whole. Order: dim_tenant before dim_agent
    (foreign key), dim_policy before its bridges. Running it twice changes nothing.
    Returns {table: rows written}."""
    from kestrel import policy
    from kestrel.common import RAW_DIR
    from kestrel.storage.duckdb_policies import flatten_policies
    from kestrel.warehouse.load_facts import make_engine, upsert

    raw = Path(raw_dir) if raw_dir else RAW_DIR
    engine = engine or make_engine()

    tenants, _ = reference.load_tenants(raw / "tenants.csv")
    tools, _ = reference.load_tools(raw / "tools.csv")
    prices, _ = reference.load_model_pricing(raw / "model_pricing.csv")
    policy_versions, _, _, _ = policy.load_policies(raw / "sandbox_policies.json")
    agents, _ = reference.load_agents(raw / "agents.csv",
                                      known_tenants=tenants["tenant_id"],
                                      known_models=prices["model_id"],
                                      known_profiles=policy_versions["sandbox_profile_id"])
    policies = flatten_policies(raw / "sandbox_policies.json")

    tables = [
        ("dim_tenant", build_dim_tenant(tenants)),
        ("dim_tool", build_dim_tool(tools)),
        ("dim_agent", build_dim_agent(agents)),
        ("dim_policy", policies["dim_policy"]),
    ]
    written = {name: upsert(engine, name, df, DIM_KEYS[name]) for name, df in tables}
    for bridge in ("policy_tool_allow", "policy_egress_allow"):
        written[bridge] = replace_bridge(engine, bridge, policies[bridge])
        earliest, latest = event_time_range(raw)
    written["dim_date"] = upsert(engine, "dim_date", build_dim_date(earliest, latest), DIM_KEYS["dim_date"])
    written["dim_time"] = upsert(engine, "dim_time", build_dim_time(), DIM_KEYS["dim_time"])
    written["source_file_catalogue"] = load_catalogue(engine, raw)
    return written