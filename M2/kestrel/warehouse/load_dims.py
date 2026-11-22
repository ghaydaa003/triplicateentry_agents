"""Loads dim_tenant, dim_agent, dim_tool, dim_policy, dim_date, dim_time (idempotent).

Owner: Mariam Hesham."""
from __future__ import annotations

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