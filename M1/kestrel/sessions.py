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
    "session_id", "tenant_id", "agent_id", "release_version", "task_id", "task_category",
    "expected_tool_categories", "start_time_utc", "end_time_utc", "terminal_type",
    "terminal_status", "sandbox_instance_ids", "n_events", "n_llm_turns", "n_tool_calls",
    "max_sequence_number", "has_sequence_gap", "is_terminal", "is_trace_complete",
    "duration_s", "terminal_latency_ms",
]


def build_sessions(acc: pd.DataFrame) -> pd.DataFrame:
    """One row per session_id found in the accepted activity rows.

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
    s["is_terminal"] = s["terminal_type"].notna()
    s["has_sequence_gap"] = s["max_sequence_number"] != s["distinct_seq"]
    s["is_trace_complete"] = s["is_terminal"] & (s["n_llm_turns"] >= 1) & ~s["has_sequence_gap"]
    s["duration_s"] = (s["end_time_utc"] - s["start_time_utc"]).dt.total_seconds().where(s["is_terminal"])

    return s.reset_index()[SESSION_COLUMNS]
