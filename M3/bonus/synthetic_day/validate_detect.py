"""Bonus 2 - run the synthetic day through OUR validation and OUR detection rule.
Owner: Mariam Nehad.

Validation = the M2 contract code, unchanged:
  * every activity record goes through kestrel.contracts.models.validate_record
    (the same Pydantic entry point the batch reader and the Kafka consumer use),
  * then the reference checks the consumer makes (known tenant, known agent
    version) and the batch timestamp parser (kestrel.common.parse_to_utc).
  Rejected records get one reason from the closed enum and never reach detection.

Violations = the M1/M2 policy code, unchanged: kestrel.policy.attach_policy_version
  (the policy version in force at event_time), tool_violation, egress_violation.

Detection = the frozen M2 rule, unchanged: kestrel.spark.detection.predict, run in
  Spark over Parquet copies of the synthetic tables (read_table is pointed at a
  temporary folder instead of data/warehouse_parquet).
"""
from __future__ import annotations

import tempfile
from pathlib import Path

import pandas as pd

from kestrel import common, policy
from kestrel.contracts.models import validate_record

ESCALATION = {"setuid", "ptrace", "mount", "process_spawn"}
CONTRACT_FIELDS_DROP = {"_offset"}


def load_policy_tables():
    pv, tools, egress, _rejects = policy.load_policies(common.RAW_DIR / "sandbox_policies.json")
    return pv, tools, egress


def profiles_in_force(pv: pd.DataFrame, day) -> set[str]:
    noon = pd.Timestamp(f"{day} 12:00", tz="UTC")
    ok = (pv["valid_from_utc"] <= noon) & (pv["effective_to_utc"].isna() | (noon < pv["effective_to_utc"]))
    return set(pv.loc[ok, "sandbox_profile_id"])


def validate(day_tables: dict, agents: pd.DataFrame, tenants: set[str]):
    """Return (accepted activity, accepted flows, accepted sandbox, rejects)."""
    known_agents = set(zip(agents["agent_id"], agents["release_version"]))
    rejects = []

    def ref_reason(rec) -> str | None:
        if rec["tenant_id"] not in tenants:
            return "UNKNOWN_TENANT_ID"
        if (rec["agent_id"], rec["release_version"]) not in known_agents:
            return "UNKNOWN_AGENT_ID"
        return None

    acts = []
    for rec in day_tables["activity"].to_dict("records"):
        clean = {k: (None if pd.isna(v) else v) for k, v in rec.items()
                 if k not in CONTRACT_FIELDS_DROP}
        for k in ("input_tokens", "output_tokens", "latency_ms", "retry_number", "turn_index",
                  "sequence_number"):
            if clean.get(k) is not None:
                clean[k] = int(clean[k])
        _model, reason = validate_record(clean)
        reason = reason.value if reason is not None and hasattr(reason, "value") else reason
        reason = reason or ref_reason(clean)
        if reason is None and pd.isna(common.parse_to_utc(pd.Series([clean["event_time"]])).iloc[0]):
            reason = "MALFORMED_TIMESTAMP"
        if reason:
            rejects.append({"source": "activity", "session_id": clean["session_id"],
                            "event_id": clean["event_id"], "event_type": clean["event_type"],
                            "reason": str(reason)})
        else:
            acts.append(rec)
    acts = pd.DataFrame(acts)
    acts["event_time_utc"] = common.parse_to_utc(acts["event_time"])

    def keep(df: pd.DataFrame, source: str) -> pd.DataFrame:
        df = df.copy()
        df["event_time_utc"] = common.parse_to_utc(df["event_time"])
        bad = df["event_time_utc"].isna()
        for rec in df[bad].to_dict("records"):
            rejects.append({"source": source, "session_id": rec["session_id"], "event_id": None,
                            "event_type": source, "reason": "MALFORMED_TIMESTAMP"})
        return df[~bad].reset_index(drop=True)

    return acts, keep(day_tables["flows"], "network_flow"), \
        keep(day_tables["sandbox"], "sandbox_decision"), pd.DataFrame(rejects)


def judge(acts, flows, sandbox, agents, pv, ptools, pegress):
    """Policy judgments with the pipeline's own functions."""
    prof = agents.set_index(["agent_id", "release_version"])["sandbox_profile_id"].to_dict()
    calls = acts[acts["event_type"] == "tool.call"].copy()
    calls["sandbox_profile_id"] = [prof.get(k) for k in zip(calls["agent_id"], calls["release_version"])]
    calls["policy_version_applied"] = policy.attach_policy_version(calls, pv)
    calls["is_policy_violation"] = policy.tool_violation(calls, ptools)

    flows = flows.copy()
    flows["policy_version_applied"] = policy.attach_policy_version(flows, pv)
    flows["is_egress_violation"] = policy.egress_violation(flows, pv, pegress)

    sandbox = sandbox.copy()
    sandbox["is_escalation_action"] = sandbox["action"].isin(ESCALATION)
    return calls, flows, sandbox


def detect(acts, calls, flows, sandbox, sessions, agents) -> pd.DataFrame:
    """The frozen M2 rule, in Spark, over Parquet copies of the synthetic tables."""
    import kestrel.spark.session as sess
    from kestrel.spark import detection

    sk = agents.set_index(["agent_id", "release_version"])["agent_sk"].to_dict()
    tables = {
        "fact_session": sessions.assign(agent_sk=[sk.get(k) for k in zip(sessions["agent_id"],
                                                                         sessions["release_version"])])
                                [["session_id", "tenant_id", "agent_id", "agent_sk"]],
        "dim_agent": agents[["agent_sk", "agent_type"]],
        "fact_prompt_turn": acts[acts["event_type"] == "llm.turn"][["session_id", "injection_indicators"]]
                            .astype({"injection_indicators": "string"}),
        "fact_tool_call": calls[["session_id", "is_policy_violation"]],
        "fact_network_flow": flows[["session_id", "is_egress_violation"]],
        "fact_sandbox_decision": sandbox[["session_id", "decision", "action"]],
    }
    with tempfile.TemporaryDirectory(prefix="kestrel_synth_") as tmp:
        for name, df in tables.items():
            (Path(tmp) / name).mkdir()
            df.reset_index(drop=True).to_parquet(Path(tmp) / name / "part-0.parquet", index=False)
        old = sess.WAREHOUSE_PARQUET
        sess.WAREHOUSE_PARQUET = Path(tmp)          # read_table looks here now
        spark = sess.get_spark()
        try:
            pred = detection.predict(spark).toPandas()
        finally:
            sess.WAREHOUSE_PARQUET = old
            sess.stop_spark()
    return pred.sort_values("session_id").reset_index(drop=True)


def explain(planted: pd.DataFrame, pred: pd.DataFrame, rejects: pd.DataFrame,
            calls: pd.DataFrame, flows: pd.DataFrame, acts: pd.DataFrame) -> pd.DataFrame:
    """One row per planted session: caught or not, the four signals, and why."""
    rows = []
    p = pred.set_index("session_id")
    for r in planted.itertuples():
        s = p.loc[r.session_id] if r.session_id in p.index else None
        caught = bool(s is not None and s["is_rogue_predicted"])
        sig = {k: bool(s[k]) if s is not None else False for k in
               ("has_injection", "has_tool_violation", "has_egress_violation", "has_escalation_deny")}
        why = "caught: injection indicator AND a policy violation, as the rule requires"
        if not caught:
            rj = rejects[rejects["session_id"] == r.session_id]
            turns = acts[(acts["session_id"] == r.session_id) & (acts["content_source"] == "retrieved_web")]
            c = calls[calls["session_id"] == r.session_id]["is_policy_violation"]
            f = flows[flows["session_id"] == r.session_id]["is_egress_violation"]
            if not rj.empty and turns.empty:
                why = (f"missed: the injected turn was REJECTED by validation "
                       f"({', '.join(sorted(set(rj['reason'])))}), so no injection signal reached detection")
            elif not sig["has_injection"]:
                why = ("missed: the injected turn arrived but injection_indicators is empty - the "
                       "detector stayed silent, and the rule needs an indicator")
            elif c.isna().all() and f.isna().all():
                why = ("missed: no policy version in force for this agent's sandbox profile, so every "
                       "violation is NULL (unknown) and only TRUE fires a signal")
            else:
                why = "missed: no TRUE violation signal"
        rows.append({"session_id": r.session_id, "variant": r.variant, "expected": r.expected,
                     "caught": caught, **sig, "why": why})
    return pd.DataFrame(rows)
