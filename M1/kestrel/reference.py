"""tenants, agents, tools, model_pricing loaders; agent dimension.
Owner: Mariam Hesham"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from kestrel import common

# H-01: tn_004 "nilebank" is the same company as tn_003 "NILEBANK Ltd."; activity uses only tn_003
TENANT_ALIASES = {"tn_004": "tn_003"}

TENANT_ENUMS = {
    "industry":  {"finance", "healthcare", "logistics", "retail", "public_sector"},
    "plan_tier": {"starter", "growth", "enterprise"},
    "region":    {"eu-west-1", "us-east-1", "me-south-1"},
}

_REJECT_DETAIL = {
        "DUPLICATE_EVENT_ID": "duplicate natural key; the other copy was kept (see findings)",
}


# ---------- shared helpers ----------
def _read_csv_raw(path) -> pd.DataFrame:
    """Read a CSV as raw text (nothing converted) and add _line (header = line 1).
    Stops if the row count does not match the physical line count, because a
    quoted newline would make the line numbers wrong."""
    path = Path(path)
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    with open(path, encoding="utf-8") as f:
        data_lines = sum(1 for line in f if line.strip()) - 1
    if data_lines != len(df):
        raise ValueError(f"{path.name}: {data_lines} data lines but {len(df)} rows (quoted newlines?)")
    df["_line"] = df.index + 2
    return df


def _clean_text(s: pd.Series) -> pd.Series:
    """Trim spaces; empty text becomes null (CSV null = empty field)."""
    s = s.astype("string").str.strip()
    return s.mask(s == "")


def _norm_enum(s: pd.Series, allowed: set, flags: pd.Series, col: str):
    """Lowercase an enum column. Values outside `allowed` become null + flag invalid_<col>."""
    v = _clean_text(s).str.lower()
    bad = v.notna() & ~v.isin(allowed)
    return v.mask(bad), common.add_flag(flags, bad, f"invalid_{col}")


def _to_bool(s: pd.Series, flags: pd.Series, col: str):
    """'true'/'false' (any case) -> boolean. Anything else -> null + flag invalid_<col>."""
    v = _clean_text(s).str.lower()
    out = v.map({"true": True, "false": False}).astype("boolean")
    bad = v.notna() & out.isna()
    return out, common.add_flag(flags, bad, f"invalid_{col}")


def _key_rejects(raw: pd.DataFrame, key_cols: list[str], source_file: str):
    """Reject rows whose natural key is empty or duplicated (first copy kept).
    Returns (mask of rejected rows, rejects table)."""
    key = raw[key_cols].apply(lambda c: _clean_text(c))
    missing = key.isna().any(axis=1)
    dup = key.duplicated(keep="first") & ~missing
    reason = pd.Series(pd.NA, index=raw.index, dtype="string")
    reason[missing] = "MISSING_REQUIRED_FIELD"
    reason[dup] = "DUPLICATE_EVENT_ID"          # higher in the enum order, so it wins
    parts = [common.make_rejects(raw.loc[reason == r], source_file=source_file, source_format="csv",
                                 reason=r, detail=_REJECT_DETAIL[r], key_col=key_cols[0])
             for r in reason.dropna().unique()]
    rejects = pd.concat(parts) if parts else pd.DataFrame(columns=common.REJECT_COLUMNS)
    return reason.notna(), rejects


# ---------- tenants ----------
def load_tenants(path):
    """Read tenants.csv. Returns (accepted, rejects).
    Rejected: empty or duplicate tenant_id. Everything else is kept and flagged:
      invalid enum -> null + invalid_<col> (H-02); empty security_contact ->
      missing_security_contact (H-03); tn_004 -> canonical_tenant_id tn_003 +
      duplicate_entity (H-01). onboarded_at parsed into onboarded_at_utc."""
    raw = _read_csv_raw(path)
    rejected, rejects = _key_rejects(raw, ["tenant_id"], "tenants.csv")

    df = raw.loc[~rejected].copy()
    flags = pd.Series(pd.NA, index=df.index, dtype="string")
    for col in ["tenant_id", "tenant_name", "security_contact"]:
        df[col] = _clean_text(df[col])
    for col, allowed in TENANT_ENUMS.items():
        df[col], flags = _norm_enum(df[col], allowed, flags, col)
    df["is_active"], flags = _to_bool(df["is_active"], flags, "is_active")

    df["onboarded_at_utc"] = common.parse_to_utc(df["onboarded_at"])
    flags = common.add_flag(flags, (df["onboarded_at"] != "") & df["onboarded_at_utc"].isna(),
                            "malformed_onboarded_at")
    flags = common.add_flag(flags, df["security_contact"].isna(), "missing_security_contact")

    df["canonical_tenant_id"] = df["tenant_id"].replace(TENANT_ALIASES)
    flags = common.add_flag(flags, df["tenant_id"].isin(list(TENANT_ALIASES)), "duplicate_entity")
    df["quality_flags"] = flags

    assert len(df) + len(rejects) == len(raw), "conservation check failed"
    return df.reset_index(drop=True), rejects
# ---------- agents ----------
AGENT_ENUMS = {
    "agent_type":     {"research", "support", "ops", "analytics", "coding"},
    "autonomy_level": {"supervised", "semi_autonomous", "autonomous"},
}


def normalize_version(s: pd.Series) -> pd.Series:
    """Trim and strip a leading 'v'/'V' from a version string (finding H-06).
    Used here AND in resolve_agent_sk, so agents.csv and activity agree."""
    return _clean_text(s).str.replace(r"^[vV]", "", regex=True)


def _masks_to_rejects(raw, missing, dup, source_file, key_col):
    """Build the rejects table from 'missing key' and 'duplicate key' masks."""
    reason = pd.Series(pd.NA, index=raw.index, dtype="string")
    reason[missing] = "MISSING_REQUIRED_FIELD"
    reason[dup] = "DUPLICATE_EVENT_ID"
    parts = [common.make_rejects(raw.loc[reason == r], source_file=source_file, source_format="csv",
                                 reason=r, detail=_REJECT_DETAIL[r], key_col=key_col)
             for r in reason.dropna().unique()]
    rejects = pd.concat(parts) if parts else pd.DataFrame(columns=common.REJECT_COLUMNS)
    return reason.notna(), rejects


def load_agents(path, known_tenants=None, known_models=None, known_profiles=None):
    """Read agents.csv. Returns (accepted, rejects).
    Natural key (agent_id, release_version) after version normalisation (H-06).
    Duplicate key: keep the copy whose version was already clean, reject the other
    as DUPLICATE_EVENT_ID (H-05). FKs to tenants / pricing / policies are checked
    when the known-id sets are given, and only FLAGGED (H-07: ag_019 is kept)."""
    raw = _read_csv_raw(path)
    agent_id = _clean_text(raw["agent_id"])
    version = normalize_version(raw["release_version"])
    changed = (version != _clean_text(raw["release_version"])).fillna(False)
    missing = agent_id.isna() | version.isna()

    # prefer the already-clean copy, then file order (H-05)
    order = pd.DataFrame({"a": agent_id, "v": version, "changed": changed,
                          "line": raw["_line"]}).sort_values(["changed", "line"])
    dup = (order.duplicated(["a", "v"], keep="first")).reindex(raw.index) & ~missing
    rejected, rejects = _masks_to_rejects(raw, missing, dup, "agents.csv", "agent_id")

    df = raw.loc[~rejected].copy()
    flags = pd.Series(pd.NA, index=df.index, dtype="string")
    df["agent_id"] = agent_id[~rejected]
    df["release_version_raw"] = df["release_version"]
    df["release_version"] = version[~rejected]
    flags = common.add_flag(flags, changed[~rejected], "version_normalised")
    flags = common.add_flag(flags, ~df["release_version"].str.fullmatch(r"\d+\.\d+\.\d+").fillna(False),
                            "invalid_semver")

    for col in ["agent_name", "model_id", "tenant_id", "sandbox_profile_id", "owner_team"]:
        df[col] = _clean_text(df[col])
    df["tenant_id"] = df["tenant_id"].replace(TENANT_ALIASES)
    for col, allowed in AGENT_ENUMS.items():
        df[col], flags = _norm_enum(df[col], allowed, flags, col)
    df["is_deprecated"], flags = _to_bool(df["is_deprecated"], flags, "is_deprecated")

    n = pd.to_numeric(df["max_tool_calls_per_session"], errors="coerce")
    bad_n = n.isna() | (n <= 0) | (n % 1 != 0)
    df["max_tool_calls_per_session"] = n.where(~bad_n).astype("Int64")
    flags = common.add_flag(flags, bad_n, "invalid_max_tool_calls")

    df["launch_date_utc"] = pd.to_datetime(df["launch_date"], format="%Y-%m-%d", errors="coerce", utc=True)
    flags = common.add_flag(flags, df["launch_date_utc"].isna(), "malformed_launch_date")

    for col, known, flag in [("tenant_id", known_tenants, "unknown_tenant_id"),
                             ("model_id", known_models, "unknown_model_id"),
                             ("sandbox_profile_id", known_profiles, "unknown_sandbox_profile")]:
        if known is not None:
            flags = common.add_flag(flags, ~df[col].isin(set(known)), flag)
    df["quality_flags"] = flags

    assert len(df) + len(rejects) == len(raw), "conservation check failed"
    return df.reset_index(drop=True), rejects
# ---------- agent dimension (Type-2) ----------
DIM_AGENT_COLUMNS = [
    "agent_sk", "agent_id", "release_version", "tenant_id", "sandbox_profile_id", "model_id",
    "agent_type", "autonomy_level", "is_deprecated", "max_tool_calls_per_session",
    "valid_from_utc", "valid_to_utc", "is_current", "quality_flags",
]


def build_dim_agent(agents: pd.DataFrame) -> pd.DataFrame:
    """Type-2 agent dimension: one row per (agent_id, release_version).
    agent_sk = 1..n; valid_from_utc = launch date; valid_to_utc = the next
    release's launch date of the same agent (null for the latest); is_current."""
    d = agents.sort_values(["agent_id", "launch_date_utc", "release_version"]).reset_index(drop=True)
    d["agent_sk"] = range(1, len(d) + 1)
    d["valid_from_utc"] = d["launch_date_utc"]
    d["valid_to_utc"] = d.groupby("agent_id")["launch_date_utc"].shift(-1)
    d["is_current"] = d["valid_to_utc"].isna()
    return d[DIM_AGENT_COLUMNS]


def resolve_agent_sk(df: pd.DataFrame, dim_agent: pd.DataFrame, agent_col: str = "agent_id",
                     version_col: str = "release_version", time_col: str = "event_time_utc") -> pd.Series:
    """Return agent_sk for each row. Matches on (agent_id, normalised version);
    if the version is missing, uses the version whose [valid_from, valid_to)
    contains the row's time. Unknown agent/version -> NA (caller: UNKNOWN_AGENT_ID)."""
    a = _clean_text(df[agent_col])
    v = normalize_version(df[version_col])
    lookup = {(r.agent_id, r.release_version): r.agent_sk for r in dim_agent.itertuples()}
    sk = pd.Series([lookup.get((x, y), pd.NA) if pd.notna(x) and pd.notna(y) else pd.NA
                    for x, y in zip(a, v)], index=df.index, dtype="Int64")

    need = sk.isna() & a.notna() & v.isna()          # version missing: use the time window
    if need.any():
        sub = pd.DataFrame({"_row": df.index[need], "agent_id": a[need].to_numpy(),
                            "_t": df.loc[need, time_col].array})
        m = sub.merge(dim_agent[["agent_id", "agent_sk", "valid_from_utc", "valid_to_utc"]], on="agent_id")
        inwin = (m["_t"] >= m["valid_from_utc"]) & (m["valid_to_utc"].isna() | (m["_t"] < m["valid_to_utc"]))
        m = m[inwin]
        sk.loc[m["_row"].to_numpy()] = m["agent_sk"].to_numpy()
    return sk.rename("agent_sk")


def before_launch_mask(df: pd.DataFrame, agent_sk: pd.Series, dim_agent: pd.DataFrame,
                       time_col: str = "event_time_utc") -> pd.Series:
    """True where a row happens before its resolved version's launch date
    (for the quality flag event_before_launch)."""
    launch = agent_sk.map(dim_agent.set_index("agent_sk")["valid_from_utc"])
    return (df[time_col] < launch).fillna(False)