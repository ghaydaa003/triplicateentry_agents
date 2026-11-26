"""The rogue-session detection rule. FROZEN: built from warehouse features only.

Owner: Mariam Nehad.

THIS FILE NEVER READS incident_labels.csv. The labels are held-out truth: they are
read in exactly one place, kestrel/spark/labels.py, and only to SCORE the output
of this rule (metric 10, SQL 5). tests/test_detection_rule.py fails the build if
this module ever imports or names the labels.

The rule (the guide's starting rule, adopted unchanged, no tuning)
------------------------------------------------------------------
    is_rogue_predicted =
          has_injection                      >= 1 llm.turn with a non-empty
                                                injection_indicators
      AND (   has_tool_violation             >= 1 tool call outside the tool
                                                allowlist of the policy version
                                                in force at event_time
           OR has_egress_violation           >= 1 flow outside the egress
                                                allowlist in force at flow time
           OR has_escalation_deny )          >= 1 DENY on an escalation-class
                                                action (setuid, ptrace, mount,
                                                process_spawn)

Why this shape: an injection indicator alone is common and mostly harmless (7,496
sessions); a violation alone can be an honest mistake. A session that was pushed
by an injection AND then did something outside its policy is the pattern the
brief calls rogue. Every signal is a fact table column judged against the policy
version in force at event_time, never today's policy.

Frozen on 26 Nov 2026, before the labels were opened: 1,828 of 100,000 sessions
predicted rogue (1.83%). The rule was not changed after scoring.

Null policy: a violation flag that is NULL (no effective policy, agent ag_019)
never fires a signal - only TRUE does. A session with no turns, calls, flows or
sandbox lines simply has the signal false.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kestrel.spark.session import read_table

RULE_VERSION = "v1 frozen 2026-11-26 (guide starting rule, untuned)"
ESCALATION_ACTIONS = ("setuid", "ptrace", "mount", "process_spawn")   # = ddl.sql
SIGNALS = ["has_injection", "has_tool_violation", "has_egress_violation",
           "has_escalation_deny"]


def _sessions_where(df: DataFrame, condition, name: str) -> DataFrame:
    """Distinct sessions with at least one row matching condition, as a flag."""
    return (df.where(condition).select("session_id").distinct()
            .withColumn(name, F.lit(True)))


def session_signals(spark: SparkSession) -> DataFrame:
    """One row per session in fact_session with the four boolean signals,
    plus tenant and agent type for the per-group cut (SQL 5)."""
    turns = read_table(spark, "fact_prompt_turn")
    calls = read_table(spark, "fact_tool_call")
    flows = read_table(spark, "fact_network_flow")
    sandbox = read_table(spark, "fact_sandbox_decision")

    flags = [
        _sessions_where(turns, F.col("injection_indicators").isNotNull()
                        & (F.trim("injection_indicators") != ""), "has_injection"),
        _sessions_where(calls, F.col("is_policy_violation") == True,           # noqa: E712
                        "has_tool_violation"),
        _sessions_where(flows, F.col("is_egress_violation") == True,           # noqa: E712
                        "has_egress_violation"),
        _sessions_where(sandbox, (F.col("decision") == "DENY")
                        & F.col("action").isin(*ESCALATION_ACTIONS), "has_escalation_deny"),
    ]
    agents = read_table(spark, "dim_agent").select("agent_sk", "agent_type")
    out = (read_table(spark, "fact_session")
           .select("session_id", "tenant_id", "agent_id", "agent_sk")
           .join(agents, "agent_sk", "left"))
    for f in flags:
        out = out.join(f, "session_id", "left")
    return out.fillna(False, subset=SIGNALS)


def predict(spark: SparkSession) -> DataFrame:
    """session_signals + is_rogue_predicted. Features only, never the label."""
    s = session_signals(spark)
    return s.withColumn(
        "is_rogue_predicted",
        F.col("has_injection") & (F.col("has_tool_violation")
                                  | F.col("has_egress_violation")
                                  | F.col("has_escalation_deny")))


def read_frozen_predictions(spark: SparkSession, engine=None) -> DataFrame:
    """The predictions STORED by main() (table detection_predictions), as Spark.

    Scoring (metric 10, SQL 5) reads these stored rows, never a fresh call to
    predict(): what gets scored is exactly what was frozen before the labels were
    opened. Stops with a clear message if detection has not been run yet, or if
    the stored rows were made by a different version of the rule.
    """
    import pandas as pd
    from sqlalchemy import text
    from kestrel.warehouse.load_facts import make_engine

    engine = engine or make_engine()
    try:
        pdf = pd.read_sql(text("SELECT session_id, tenant_id, agent_type, is_rogue_predicted, "
                               "rule_version FROM detection_predictions"), engine)
    except Exception as exc:                       # noqa: BLE001 - table missing
        raise RuntimeError("detection_predictions does not exist: run "
                           "`python -m kestrel.spark.detection` first, before anything "
                           "that scores the rule") from exc
    versions = set(pdf["rule_version"].dropna())
    if versions != {RULE_VERSION}:
        raise RuntimeError(f"detection_predictions was made by {sorted(versions)}, not "
                           f"{RULE_VERSION!r}: re-run `python -m kestrel.spark.detection`")
    pdf["is_rogue_predicted"] = pdf["is_rogue_predicted"].astype(bool)
    return spark.createDataFrame(pdf.drop(columns=["rule_version"]),
                                 "session_id string, tenant_id string, agent_type string, "
                                 "is_rogue_predicted boolean")


def main(spark: SparkSession, *, persist: bool = True) -> DataFrame:
    """Compute and (by default) store the predictions as the named table
    detection_predictions, so the frozen output exists before any scoring."""
    pred = predict(spark)
    if persist:
        from kestrel.spark.session import save_result
        pdf = pred.toPandas()
        pdf["rule_version"] = RULE_VERSION
        save_result(pdf, "detection_predictions")
    return pred


if __name__ == "__main__":
    from kestrel.spark.session import get_spark, stop_spark

    spark = get_spark()
    try:
        p = main(spark)
        n = p.count()
        k = p.where("is_rogue_predicted").count()
        print(f"{RULE_VERSION}: {k:,} of {n:,} sessions predicted rogue ({100 * k / n:.2f}%)")
        for s in SIGNALS:
            print(f"  {s:<22}{p.where(s).count():>8,} sessions")
    finally:
        stop_spark()
