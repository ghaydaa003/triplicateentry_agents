"""Runs the whole Milestone 1 pipeline in order. Owner: Ghaydaa (Team Lead).

    python run_pipeline.py                  # clean every source, write data/interim and data/curated
    python run_pipeline.py --load-postgres  # ... and load the results into PostgreSQL

Order: reference files (Hesham) -> activity + sessions (Ghaydaa) -> flows, sandbox log,
SIEM + correlation (Nehad) -> canonical activity table + rejects table (data/curated).
"""
import argparse
import json
import time

import pandas as pd

from kestrel.common import INTERIM_DIR, RAW_DIR, save
from kestrel.activity import load_activity
from kestrel.sessions import build_sessions
from kestrel.canonical import activity_to_canonical, build_canonical
from kestrel import reference, policy, pricing, network, sandbox_log, siem, correlate, load_postgres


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
    read_counts, reject_parts, canon_parts = {}, [], []

    def track(name, accepted, rejects):
        report(name, len(accepted) + len(rejects), len(accepted), rejects)
        read_counts[name] = len(accepted) + len(rejects)
        reject_parts.append(rejects)

    # ================= 1. reference files and policies (Mariam Hesham)
    tenants, rej = reference.load_tenants(RAW_DIR / "tenants.csv");            track("tenants.csv", tenants, rej)
    tools, rej = reference.load_tools(RAW_DIR / "tools.csv");                    track("tools.csv", tools, rej)
    prices, rej = reference.load_model_pricing(RAW_DIR / "model_pricing.csv");  track("model_pricing.csv", prices, rej)
    policy_versions, policy_tools, policy_egress, rej = policy.load_policies(RAW_DIR / "sandbox_policies.json")
    track("sandbox_policies.json", policy_versions, rej)
    agents, rej = reference.load_agents(RAW_DIR / "agents.csv", known_tenants=tenants["tenant_id"],
                                        known_models=prices["model_id"],
                                        known_profiles=policy_versions["sandbox_profile_id"])
    track("agents.csv", agents, rej)
    dim_agent = reference.build_dim_agent(agents)
    for name, df in [("tenants_clean", tenants), ("tools_clean", tools), ("model_pricing_clean", prices),
                     ("dim_agent", dim_agent), ("policy_versions", policy_versions),
                     ("policy_tools", policy_tools), ("policy_egress", policy_egress)]:
        save(df, name, INTERIM_DIR)

    # helpers shared by every source (Hesham's functions, bound to the loaded tables)
    sk = lambda d: reference.resolve_agent_sk(d, dim_agent)
    attach = lambda d: policy.attach_policy_version(d, policy_versions)
    egress = lambda d: policy.egress_violation(d, policy_versions, policy_egress)
    overlap = lambda d: policy.in_policy_overlap(d, policy_versions)

    # ================= 2. agent_activity.parquet + sessions (Ghaydaa)
    acc, rej = load_activity(RAW_DIR / "agent_activity.parquet", agents, tenants, tools)
    track("agent_activity.parquet", acc, rej)
    save(acc, "activity_accepted", INTERIM_DIR)
    save(rej, "activity_rejects", INTERIM_DIR)

    sessions = build_sessions(acc, agents)
    save(sessions, "sessions", INTERIM_DIR)
    print(f"\nsessions: {len(sessions):,} | terminal: {int(sessions['is_terminal'].sum()):,}"
          f" | trace complete: {int(sessions['is_trace_complete'].sum()):,}")

    acc["sandbox_profile_id"] = acc["session_id"].map(sessions.set_index("session_id")["sandbox_profile_id"])
    acc["policy_version_applied"] = attach(acc)
    is_tool, is_turn = acc["event_type"].eq("tool.call"), acc["event_type"].eq("llm.turn")
    violation = pd.Series(pd.NA, index=acc.index, dtype="boolean")
    violation[is_tool] = policy.tool_violation(acc[is_tool], policy_tools)
    cost = pd.Series(pd.NA, index=acc.index, dtype="Float64")
    cost[is_turn] = pricing.cost_usd(acc[is_turn], prices, missing_tokens="null")   # Hesham's declared policy
    canon_parts.append(activity_to_canonical(acc, sessions, agent_sk=sk(acc),
                                             policy_version=acc["policy_version_applied"],
                                             policy_violation=violation, cost_usd=cost))
    print(f"tool-policy violations: {int(violation.sum()):,} | no effective policy: "
          f"{int(acc['policy_version_applied'].isna().sum()):,} | turns without cost: "
          f"{int(cost[is_turn].isna().sum()):,} | total cost USD: {float(cost.sum()):,.2f}")

    # ================= 3. network flows, sandbox log, SIEM (Mariam Nehad)
    known = set(sessions["session_id"])
    _, unknown_agent_sessions = network.session_inputs()     # sessions of rejected unknown agents

    flows, rej = network.load_flows(known_sessions=known, unknown_agent_sessions=unknown_agent_sessions)
    track("network_flows.csv", flows, rej)
    canon_parts.append(network.flows_to_canonical(flows, sessions, resolve_agent_sk=sk, attach_policy_version=attach,
                                                  egress_violation=egress, in_policy_overlap=overlap))

    log, rej = sandbox_log.parse_sandbox_log(known_sessions=known, unknown_agent_sessions=unknown_agent_sessions)
    track("sandbox_audit.log", log, rej)
    offsets = sandbox_log.infer_host_offsets(log, flows, tool_calls=acc.loc[is_tool, ["session_id", "event_time_utc"]])
    log = sandbox_log.apply_offsets(log, offsets)
    print("log clock offsets (hours):", offsets["offset_hours"].value_counts().to_dict()
          if "offset_hours" in offsets else offsets.head())
    canon_parts.append(sandbox_log.sandbox_to_canonical(log, sessions, resolve_agent_sk=sk, attach_policy_version=attach,
                                                        egress_violation=egress, in_policy_overlap=overlap))

    alerts, rej = siem.load_siem()
    track("siem_alerts.json", alerts, rej)
    matches, siem_summary = correlate.correlate_siem(alerts, flows, window_s=60)
    print("SIEM correlation:", siem_summary)
    canon_parts.append(siem.siem_to_canonical(alerts, matches, sessions, resolve_agent_sk=sk))
    correlate.save_clean_outputs(flows=flows, sandbox=log, siem=alerts, matches=matches)

    # ================= 4. canonical activity table + rejects (data/curated)
    canonical, rejects = build_canonical(canon_parts, reject_parts)
    print(f"\ncanonical: {len(canonical):,} rows | rejects: {len(rejects):,} rows -> data/curated/")
    print(canonical["activity_type"].value_counts().to_string())

    # inputs for the metrics notebook (Metric 8b and 9a)
    (INTERIM_DIR / "read_counts.json").write_text(json.dumps(read_counts, indent=2))
    (INTERIM_DIR / "siem_summary.json").write_text(json.dumps(siem_summary, indent=2))

    # ================= 5. optional: load everything into PostgreSQL (Mariam Hesham's loader)
    if args.load_postgres:
        tables = {"canonical_activity": canonical, "rejects": rejects, "sessions": sessions,
                  "dim_agent": dim_agent, "tenants": tenants, "tools": tools, "model_pricing": prices,
                  "policy_versions": policy_versions, "policy_tools": policy_tools,
                  "policy_egress": policy_egress}
        print("\nloading into PostgreSQL ...")
        for name, n in load_postgres.load_all(tables=tables).items():
            print(f"  {name:20s} {n:>10,} rows  (count checked in the database)")
    print(f"\ndone in {time.time() - t0:.0f} s")


if __name__ == "__main__":
    main()
