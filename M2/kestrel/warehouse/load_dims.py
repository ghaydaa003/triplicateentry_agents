"""Loads dim_tenant, dim_agent, dim_tool, dim_policy, dim_date, dim_time (idempotent).

Owner: Mariam Hesham."""
from __future__ import annotations

import pandas as pd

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
