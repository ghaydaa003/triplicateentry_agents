"""Build the one-row-per-session lookup table from accepted activity.
Owner: Ghaydaa (Team Lead)

    sessions = build_sessions(accepted_activity)

Shared with Mariam Hesham and Mariam Nehad through data/interim/sessions.parquet
(team contract, section 6). Definitions follow Dataset Description Appendix A.
"""
from __future__ import annotations

import pandas as pd

TERMINAL_TYPES = {"session.end", "session.error"}

SESSION_COLUMNS = [
    "session_id", "tenant_id", "agent_id", "release_version", "sandbox_profile_id", "task_id", "task_category",
    "expected_tool_categories", "start_time_utc", "end_time_utc", "terminal_type",
    "terminal_status", "sandbox_instance_ids", "n_events", "n_llm_turns", "n_tool_calls",
    "max_sequence_number", "has_sequence_gap", "is_terminal", "is_trace_complete",
    "duration_s", "terminal_latency_ms",
]


def build_sessions(acc: pd.DataFrame, agents: pd.DataFrame | None = None) -> pd.DataFrame:
    """One row per session_id found in the accepted activity rows.

    sandbox_profile_id  the rulebook of the session's agent version, looked up in agents.csv
                        on (agent_id, release_version) with a leading 'v' removed on both sides.
                        Kept as written even if the profile does not exist (e.g. sp_missing_profile);
                        the policy functions decide what to do with it.

    is_terminal        the session has an accepted session.end or session.error
    terminal_status    'ok' or 'error', taken from the terminal row
    is_trace_complete  terminal, >= 1 llm.turn, and accepted sequence numbers 1..max with no gap
    duration_s         terminal event_time - session.start event_time (terminal sessions only)
    terminal_latency_ms  latency_ms on the terminal row, kept only to cross-check duration_s
    """
    work = acc.assign(is_turn=acc["event_type"].eq("llm.turn"),
                      is_tool=acc["event_type"].eq("tool.call"))
    base = work.groupby("session_id").agg(
        tenant_id=("tenant_id", "first"),
        agent_id=("agent_id", "first"),
        release_version=("release_version", "first"),
        n_events=("event_id", "size"),
        n_llm_turns=("is_turn", "sum"),
        n_tool_calls=("is_tool", "sum"),
        max_sequence_number=("sequence_number", "max"),
        distinct_seq=("sequence_number", "nunique"),
    )
    # all sandbox containers the session ran in, pipe-separated
    sbx = (acc[["session_id", "sandbox_instance_id"]].dropna().drop_duplicates()
           .sort_values(["session_id", "sandbox_instance_id"])
           .groupby("session_id")["sandbox_instance_id"].agg("|".join))
    base["sandbox_instance_ids"] = sbx

    start = (acc[acc["event_type"].eq("session.start")]
             .sort_values("event_time_utc").drop_duplicates("session_id")
             .set_index("session_id")[["event_time_utc", "task_id", "task_category", "expected_tool_categories"]]
             .rename(columns={"event_time_utc": "start_time_utc"}))

    term = (acc[acc["event_type"].isin(TERMINAL_TYPES)]
            .sort_values("event_time_utc").drop_duplicates("session_id", keep="last")
            .set_index("session_id")[["event_time_utc", "event_type", "status", "latency_ms"]]
            .rename(columns={"event_time_utc": "end_time_utc", "event_type": "terminal_type",
                             "status": "terminal_status", "latency_ms": "terminal_latency_ms"}))

    s = base.join(start).join(term)
    s["sandbox_profile_id"] = pd.NA
    if agents is not None:
        a = agents.assign(rv=agents["release_version"].astype(str).str.strip().str.replace(r"^[vV]", "", regex=True))
        profile = a.drop_duplicates(["agent_id", "rv"]).set_index(["agent_id", "rv"])["sandbox_profile_id"]
        keys = pd.MultiIndex.from_arrays([s["agent_id"].astype(str), s["release_version"].astype(str)])
        s["sandbox_profile_id"] = profile.reindex(keys).to_numpy()
    s["is_terminal"] = s["terminal_type"].notna()
    s["has_sequence_gap"] = s["max_sequence_number"] != s["distinct_seq"]
    s["is_trace_complete"] = s["is_terminal"] & (s["n_llm_turns"] >= 1) & ~s["has_sequence_gap"]
    s["duration_s"] = (s["end_time_utc"] - s["start_time_utc"]).dt.total_seconds().where(s["is_terminal"])

    return s.reset_index()[SESSION_COLUMNS]
