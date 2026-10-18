"""Runs the whole Milestone 1 pipeline in order. Owner: Ghaydaa (Team Lead).

    python run_pipeline.py                  # clean + write data/interim and data/curated
    python run_pipeline.py --load-postgres  # ... and load the results into PostgreSQL
"""
import argparse
import json
import time

import pandas as pd

from kestrel.common import INTERIM_DIR, RAW_DIR, save
from kestrel.activity import load_activity
from kestrel.sessions import build_sessions
from kestrel.canonical import activity_to_canonical, build_canonical
from kestrel import reference, policy


def report(name, n_read, accepted_n, rejects):
    print(f"\n=== {name}")
    print(f"read {n_read:>9,} | accepted {accepted_n:>9,} | rejected {len(rejects):>7,}"
          f" | check {'OK' if n_read == accepted_n + len(rejects) else 'MISMATCH'}")
    if len(rejects):
        print(rejects["reason"].value_counts().to_string())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--load-postgres", action="store_true")
    args = ap.parse_args()
    t0 = time.time()
    read_counts, reject_parts = {}, []

    # ---- reference files and policies (Mariam Hesham)
    tenants, rej = reference.load_tenants(RAW_DIR / "tenants.csv")
    report("tenants.csv", len(tenants) + len(rej), len(tenants), rej)
    read_counts["tenants.csv"] = len(tenants) + len(rej); reject_parts.append(rej)

    policy_versions, policy_tools, policy_egress, rej = policy.load_policies(RAW_DIR / "sandbox_policies.json")
    report("sandbox_policies.json", len(policy_versions) + len(rej), len(policy_versions), rej)
    read_counts["sandbox_policies.json"] = len(policy_versions) + len(rej); reject_parts.append(rej)

    agents, rej = reference.load_agents(RAW_DIR / "agents.csv", known_tenants=tenants["tenant_id"],
                                        known_profiles=policy_versions["sandbox_profile_id"])
    report("agents.csv", len(agents) + len(rej), len(agents), rej)
    read_counts["agents.csv"] = len(agents) + len(rej); reject_parts.append(rej)
    dim_agent = reference.build_dim_agent(agents)
    save(dim_agent, "dim_agent", INTERIM_DIR)

    # TODO: switch to reference.load_tools / load_model_pricing when Mariam Hesham merges them
    tools = pd.read_csv(RAW_DIR / "tools.csv", dtype=str)

    # ---- agent_activity.parquet (Ghaydaa)
    acc, rej = load_activity(RAW_DIR / "agent_activity.parquet", agents, tenants, tools)
    report("agent_activity.parquet", len(acc) + len(rej), len(acc), rej)
    read_counts["agent_activity.parquet"] = len(acc) + len(rej); reject_parts.append(rej)
    save(acc, "activity_accepted", INTERIM_DIR)
    save(rej, "activity_rejects", INTERIM_DIR)

    sessions = build_sessions(acc, agents)
    save(sessions, "sessions", INTERIM_DIR)
    print(f"\nsessions: {len(sessions):,} | terminal: {int(sessions['is_terminal'].sum()):,}"
          f" | trace complete: {int(sessions['is_trace_complete'].sum()):,}")

    # ---- Hesham's columns for activity rows: agent_sk, policy version, tool-policy violation
    agent_sk = reference.resolve_agent_sk(acc, dim_agent)
    acc["sandbox_profile_id"] = acc["session_id"].map(sessions.set_index("session_id")["sandbox_profile_id"])
    acc["policy_version_applied"] = policy.attach_policy_version(acc, policy_versions)
    is_tool = acc["event_type"].eq("tool.call")
    violation = pd.Series(pd.NA, index=acc.index, dtype="boolean")
    violation[is_tool] = policy.tool_violation(acc[is_tool], policy_tools)
    print(f"\nagent_sk missing: {int(agent_sk.isna().sum())} | no effective policy: "
          f"{int(acc['policy_version_applied'].isna().sum()):,} | tool-policy violations: {int(violation.sum()):,}")

    # ---- canonical table (TODO: cost_usd from Hesham; Nehad's flows / sandbox log / SIEM)
    canon_parts = [activity_to_canonical(acc, sessions, agent_sk=agent_sk,
                                         policy_version=acc["policy_version_applied"],
                                         policy_violation=violation)]
    canonical, rejects = build_canonical(canon_parts, reject_parts)
    print(f"\ncanonical: {len(canonical):,} rows | rejects: {len(rejects):,} rows -> data/curated/")
    print(canonical["activity_type"].value_counts().to_string())

    (INTERIM_DIR / "read_counts.json").write_text(json.dumps(read_counts, indent=2))  # for Metric 9a

    if args.load_postgres:
        print("\n(load into PostgreSQL: not wired in yet, waiting for load_postgres.py)")
    print(f"\ndone in {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
