"""Assemble the canonical activity table and the combined rejects table.
Owner: Ghaydaa (Team Lead)

The canonical model (Dataset Description, section 5) is one row shape shared by every source.
Each source has a <source>_to_canonical function; build_canonical() puts them together.
"""
from __future__ import annotations

import pandas as pd

from kestrel.common import CURATED_DIR, REJECT_COLUMNS, add_flag, conform_canonical, save

ACTIVITY_TYPE = {
    "session.start": "lifecycle",
    "session.end": "lifecycle",
    "session.error": "lifecycle",
    "llm.turn": "prompt_turn",
    "tool.call": "tool_call",
}


def _risk_indicators(acc: pd.DataFrame) -> pd.Series:
    """Union of the turn's injection indicators and a 'denied' marker for denied tool calls.
    Policy violations are added later, when Hesham's policy functions are plugged in."""
    ind = acc["injection_indicators"].astype("string").replace("", pd.NA)
    return add_flag(ind, acc["status"].eq("denied"), "denied")


def activity_to_canonical(acc: pd.DataFrame, sessions: pd.DataFrame,
                          agent_sk: pd.Series | None = None,
                          policy_version: pd.Series | None = None,
                          policy_violation: pd.Series | None = None,
                          cost_usd: pd.Series | None = None) -> pd.DataFrame:
    """Map accepted agent_activity rows to the canonical shape.

    agent_sk, policy_version, policy_violation, cost_usd: optional Series aligned to `acc`,
    produced by Mariam Hesham's functions. Until they are merged the columns stay null.

    Choices (documented in the data dictionary):
      activity_id      'act:' + event_id
      activity_subtype the source's own event name; for tool calls the tool_id (what was done)
      target_resource  tool.call: target_resource; llm.turn: model_id; lifecycle: null
      task_id          copied from the session's session.start onto every row of the session
      verdict          null for activity (verdict is the gate's decision on flows / sandbox / SIEM)
      tokens, cost     llm.turn rows only
    """
    task = sessions.set_index("session_id")["task_id"]
    is_turn = acc["event_type"].eq("llm.turn")
    is_tool = acc["event_type"].eq("tool.call")

    out = pd.DataFrame({
        "activity_id": "act:" + acc["event_id"].astype(str),
        "source_file": "agent_activity.parquet",
        "source_format": "parquet",
        "source_line": acc["_line"],
        "event_time_utc": acc["event_time_utc"],
        "ingest_time_utc": acc["ingest_time_utc"],
        "lateness_s": acc["lateness_s"],
        "tenant_id": acc["tenant_id"],
        "agent_sk": agent_sk if agent_sk is not None else pd.NA,
        "agent_id": acc["agent_id"],
        "release_version": acc["release_version"],
        "session_id": acc["session_id"],
        "task_id": acc["session_id"].map(task),
        "activity_type": acc["event_type"].map(ACTIVITY_TYPE),
        "activity_subtype": acc["event_type"].where(~is_tool, acc["tool_id"]),
        "status": acc["status"],
        "verdict": pd.NA,
        "target_resource": acc["target_resource"].where(is_tool, acc["model_id"].where(is_turn)),
        "policy_version_applied": policy_version if policy_version is not None else pd.NA,
        "is_policy_violation": policy_violation if policy_violation is not None else pd.NA,
        "risk_indicators": _risk_indicators(acc),
        "tokens_in": acc["input_tokens"].where(is_turn),
        "tokens_out": acc["output_tokens"].where(is_turn),
        "cost_usd": cost_usd if cost_usd is not None else pd.NA,
        "quality_flags": acc["quality_flags"],
    }, index=acc.index)
    if policy_version is not None:   # rulebook unknown (e.g. ag_019 -> sp_missing_profile): flag, never guess
        out["quality_flags"] = add_flag(out["quality_flags"], pd.Series(policy_version, index=acc.index).isna(),
                                        "no_effective_policy")
    if policy_violation is not None:
        out["risk_indicators"] = add_flag(out["risk_indicators"], policy_violation.fillna(False).astype(bool),
                                          "policy_violation")
    return conform_canonical(out)


def build_canonical(canonical_parts: list[pd.DataFrame], reject_parts: list[pd.DataFrame],
                    write: bool = True) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Concatenate every source's canonical rows and rejects; write them to data/curated/."""
    canonical = (pd.concat(canonical_parts, ignore_index=True)
                 .sort_values(["event_time_utc", "activity_id"], kind="stable")
                 .reset_index(drop=True))
    rejects = pd.concat(reject_parts, ignore_index=True)[REJECT_COLUMNS]
    assert canonical["activity_id"].is_unique, "activity_id must be unique across sources"
    if write:
        save(canonical, "canonical_activity", CURATED_DIR)
        save(rejects, "rejects", CURATED_DIR)
    return canonical, rejects
