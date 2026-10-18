"""Runs the whole Milestone 1 pipeline in order. Owner: Ghaydaa (Team Lead).
Filled in step by step as each module is finished.

    python run_pipeline.py                  # clean + write data/interim and data/curated
    python run_pipeline.py --load-postgres  # ... and load the results into PostgreSQL
"""
import argparse
import time

import pandas as pd

from kestrel.common import INTERIM_DIR, RAW_DIR, save
from kestrel.activity import load_activity
from kestrel.sessions import build_sessions
from kestrel.canonical import activity_to_canonical, build_canonical


def read_reference():
    """Reference tables read as plain text for lookups.
    TODO: switch to Mariam Hesham's reference.load_* functions once they are merged."""
    agents = pd.read_csv(RAW_DIR / "agents.csv", dtype=str)
    tenants = pd.read_csv(RAW_DIR / "tenants.csv", dtype=str)
    tools = pd.read_csv(RAW_DIR / "tools.csv", dtype=str)
    return agents, tenants, tools


def report(name, n_read, accepted, rejects):
    print(f"\n=== {name}")
    print(f"read {n_read:>9,} | accepted {len(accepted):>9,} | rejected {len(rejects):>7,}"
          f" | check {'OK' if n_read == len(accepted) + len(rejects) else 'MISMATCH'}")
    if len(rejects):
        print(rejects["reason"].value_counts().to_string())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--load-postgres", action="store_true")
    args = ap.parse_args()
    t0 = time.time()

    agents, tenants, tools = read_reference()

    # ---- agent_activity.parquet (Ghaydaa)
    acc, rej = load_activity(RAW_DIR / "agent_activity.parquet", agents, tenants, tools)
    report("agent_activity.parquet", len(acc) + len(rej), acc, rej)
    save(acc, "activity_accepted", INTERIM_DIR)
    save(rej, "activity_rejects", INTERIM_DIR)

    sessions = build_sessions(acc, agents)
    save(sessions, "sessions", INTERIM_DIR)
    print(f"\nsessions: {len(sessions):,} | terminal: {int(sessions['is_terminal'].sum()):,}"
          f" | trace complete: {int(sessions['is_trace_complete'].sum()):,}")

    # ---- canonical table (TODO: add Hesham's agent_sk / policy / cost and Nehad's three sources)
    canon_parts = [activity_to_canonical(acc, sessions)]
    reject_parts = [rej]
    canonical, rejects = build_canonical(canon_parts, reject_parts)
    print(f"\ncanonical: {len(canonical):,} rows | rejects: {len(rejects):,} rows -> data/curated/")
    print(canonical["activity_type"].value_counts().to_string())
    if args.load_postgres:
        print("\n(load into PostgreSQL: not wired in yet, waiting for load_postgres.py)")

    print(f"\ndone in {time.time() - t0:.0f} s; outputs in {INTERIM_DIR}")


if __name__ == "__main__":
    main()
