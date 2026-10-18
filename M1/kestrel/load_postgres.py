"""Load curated tables into PostgreSQL.
Owner: Mariam Hesham"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

from kestrel import common, policy, reference

LOCAL_URL = "postgresql+psycopg2://kestrel:kestrel@localhost:5432/kestrel"


def build_reference_tables(raw_dir=common.RAW_DIR) -> dict:
    """Run my loaders on the raw files and return the cleaned reference tables."""
    tenants, _ = reference.load_tenants(raw_dir / "tenants.csv")
    pricing, _ = reference.load_model_pricing(raw_dir / "model_pricing.csv")
    pv, pt, pe, _ = policy.load_policies(raw_dir / "sandbox_policies.json")
    agents, _ = reference.load_agents(raw_dir / "agents.csv",
                                      known_tenants=tenants["tenant_id"],
                                      known_models=pricing["model_id"],
                                      known_profiles=pv["sandbox_profile_id"])
    tools, _ = reference.load_tools(raw_dir / "tools.csv")
    return {"tenants": tenants, "dim_agent": reference.build_dim_agent(agents), "tools": tools,
            "model_pricing": pricing, "policy_versions": pv, "policy_tools": pt, "policy_egress": pe}


def _sql_ready(df: pd.DataFrame) -> pd.DataFrame:
    """Lists/dicts (e.g. denied_ports) cannot go into a SQL cell: store them as JSON text."""
    out = df.copy()
    def conv(v):
        if isinstance(v, np.ndarray):
            v = v.tolist()
        return json.dumps(v) if isinstance(v, (list, dict, tuple)) else v
    for col in out.columns:
        if out[col].dtype == object and out[col].map(lambda v: isinstance(v, (list, dict, tuple, np.ndarray))).any():
            out[col] = out[col].map(conv)
    return out


def load_all(url: str | None = None, tables: dict | None = None,
             curated_dir=common.CURATED_DIR, chunksize: int = 10_000) -> dict:
    """Write the curated tables to PostgreSQL with to_sql(if_exists='replace').
    url: DATABASE_URL environment variable, else the local Docker address.
    tables: {name: DataFrame}; if None, my reference tables are rebuilt from the raw
    files and canonical_activity + rejects are read from data/curated/.
    After writing, checks that every table has the same row count in the database."""
    url = url or os.environ.get("DATABASE_URL", LOCAL_URL)
    if tables is None:
        tables = build_reference_tables()
        for name in ["canonical_activity", "rejects"]:
            path = curated_dir / f"{name}.parquet"
            if path.exists():
                tables[name] = pd.read_parquet(path)
            else:
                print(f"warning: {path} not found; {name} not loaded")

    engine = create_engine(url)
    with engine.begin() as conn:                          # one transaction: all tables or none
        for name, df in tables.items():
            _sql_ready(df).to_sql(name, conn, if_exists="replace", index=False, chunksize=chunksize)

    counts = {}
    with engine.connect() as conn:                        # conservation check in the database
        for name, df in tables.items():
            n = conn.execute(text(f'SELECT COUNT(*) FROM "{name}"')).scalar_one()
            assert n == len(df), f"{name}: {n} rows in PostgreSQL but {len(df)} in pandas"
            counts[name] = n
    return counts


if __name__ == "__main__":
    for name, n in load_all().items():
        print(f"{name:20s} {n:>10,} rows")