"""The eleven required metrics. Ghaydaa 1, 2, 5, 7, 8a, 9 · Hesham 3, 6, 11 · Nehad 4, 8b, 10.

Owner: all three. This file holds the lead's six.

Definitions: Dataset Description, Appendix A. The Project Description requires
four things to be stated for every metric - denominator, population filter,
late-event policy, null policy - so each function returns them in a `policy`
string alongside the value, and `to_markdown` prints them under the table. The
shape of a row is the same as Milestone 1's `kestrel/metrics.py`, deliberately:
the two tables are meant to be read side by side.

Every metric reads the warehouse through Spark. Where a number cannot be
computed yet because the fact table it needs has not been loaded, the row is
returned with `value=None` and a policy saying which loader it waits on,
rather than being left out - a missing row is easy to miss on a marking sheet,
a row that says "pending" is not.
"""
from __future__ import annotations

from typing import Any, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from kestrel.common import LATE_THRESHOLD_S
from kestrel.spark.session import read_table, save_result

__all__ = ["COMPARISON_TO_M1", "metric_1_session_volume", "metric_2_session_duration",
           "metric_5_goal_drift_and_injection", "metric_7_blast_radius_and_ttfv",
           "metric_8a_trace_completeness", "metric_9_rejected_and_late",
           "compute_lead", "to_markdown", "PERCENTILE_ACCURACY"]

# percentile_approx's third argument. The documented guarantee is a relative
# error of at most 1/accuracy on the rank, so 10,000 means 0.01%. Appendix A
# requires the function and its stated error to be named; they are named here,
# in the policy text of metric 2, and in docs/metrics.md.
PERCENTILE_ACCURACY = 10_000


# The brief asks, in two separate places, for the Spark values to be set beside
# the Milestone 1 pandas values and for any difference to be explained, and for
# the missing-token-count policy to be declared. Both live here so that
# regenerating docs/metrics.md cannot drop them.
COMPARISON_TO_M1 = """## Spark against Milestone 1 pandas

Four of these six metrics were also computed in Milestone 1 with pandas, on the
same source data. They are reproduced here from the warehouse rather than from
the curated frames, so agreement is evidence that the star schema preserved the
population - and disagreement would be a loading bug, not a rounding question.

| Metric | M1 (pandas) | M2 (Spark) | Same? |
|---|---|---|---|
| 1a. session volume | 97,952 | 97,952 | yes |
| 1b. success rate % | 92.51 | 92.51 | yes |
| 1c. error rate % | 7.49 | 7.49 | yes |
| 2a. p50 duration (s) | 17.646 | 17.643 - 17.646 | **approximate only** |
| 2b. p95 duration (s) | 39.56 | 39.539 - 39.56 | **approximate only** |
| 8a. trace completeness % | 95.88 | 95.88 | yes |
| 9a. rejected rate % (agent_activity.parquet) | 1.38 | 1.38 | yes |
| 9b. late-event rate % | 1.5 | 1.5 | same rate, different population |

Metric 9b deserves a word even though the rate matches. Milestone 1 measured
lateness over all 924,775 accepted activity rows; the warehouse can only
measure it over rows that became event facts and therefore carry an
`ingest_time` - the 407,462 turns and 319,361 tool calls, 726,823 in total.
Session starts and terminal rows are columns of `fact_session`, not rows of
their own, so they are outside this rate by construction. The two populations
differ by about 200,000 rows and still give 1.5%, which says lateness is spread
evenly across event types rather than concentrated in the lifecycle rows.

Only metric 2 differs in value, and the cause is the percentile function, not
the data.
Milestone 1 used numpy's exact linear interpolation between closest ranks;
Spark uses `percentile_approx`, which keeps a bounded summary per partition
instead of sorting all 97,952 values, and is accurate to a relative error of
1/accuracy on the rank - 0.01% at the accuracy of 10,000 used here. Running
Spark's own exact `percentile` on the same column returns **17.646** and
**39.56**, matching Milestone 1 to the last digit, on every machine we have
run it on. So the warehouse holds exactly the Milestone 1 population, and the
whole of the difference is the approximation.

The approximate value is not even stable between machines, and that is a
property of the method rather than a fault. `percentile_approx` builds one
summary per partition and merges them, so the answer depends on how the input
was split: the same code on the same data returned p50 17.644 / p95 39.539 in a
two-core container and p50 17.643 / p95 39.552 on a twelve-core laptop. Both
sit within 0.021 s of the exact answer, and the stated guarantee is a relative
error of 0.01% on the RANK - about 10 ranks out of 97,952 - which at this
distribution's density is a couple of hundredths of a second. The spread we
observe is inside the guarantee, so the table above quotes a range rather than
pretending one machine's digit is the number.

The approximate figures are the reported ones. At this size the exact function
is affordable, but the point of the milestone is the method that stays
affordable when the warehouse is a hundred times larger, and the cost of that
choice is about two hundredths of a second at p95 - measured on two machines
rather than assumed.

**Missing token counts.** The declaration Appendix A requires belongs to metric
11 (estimated LLM cost, Mariam Hesham), and the warehouse records it per row in
`fact_prompt_turn.cost_flag`: 32,484 turns cannot be priced, each carrying a
reason - `missing_price` 27,934, `missing_tokens` 3,821, `no_effective_price`
452, and 277 with two reasons. None of the six metrics on this page consumes a
token count, so none of them is affected either way; the effect of the choice is
shown on metric 11, where it bites."""


def _row(metric: str, value: Any, num: Optional[int] = None,
         den: Optional[int] = None, policy: str = "") -> dict:
    return {"metric": metric, "value": value, "numerator": num,
            "denominator": den, "policy": policy}


def _pct(num: Optional[int], den: Optional[int]) -> Optional[float]:
    if not den or num is None:
        return None
    return round(100 * num / den, 2)


def _table_or_none(spark: SparkSession, name: str) -> Optional[DataFrame]:
    """The table if it has been exported to Parquet, else None.

    Three of the fact tables belong to Nehad and one catalogue to Hesham. Their
    absence is a scheduling fact, not an error, so it must not raise.
    """
    try:
        return read_table(spark, name)
    except (FileNotFoundError, AnalysisException):
        return None


# ------------------------------------------------------------------ Metric 1
def metric_1_session_volume(spark: SparkSession) -> list[dict]:
    """Session volume, success rate, error rate.

    Appendix A: distinct session_id with a terminal event; successful, resp.
    error, terminal sessions / all terminal.
    """
    sessions = read_table(spark, "fact_session")
    agg = sessions.agg(
        F.count(F.lit(1)).alias("all_sessions"),
        F.sum(F.col("is_terminal").cast("int")).alias("terminal"),
        F.sum((F.col("terminal_event_type") == "session.end").cast("int")).alias("ok"),
        F.sum((F.col("terminal_event_type") == "session.error").cast("int")).alias("err"),
    ).collect()[0]
    n, ok, err = agg["terminal"], agg["ok"], agg["err"]
    open_sessions = agg["all_sessions"] - n

    policy = (
        f"Denominator: terminal sessions only ({n:,}). Population filter: a session with an "
        f"accepted session.end or session.error row; the {open_sessions:,} sessions with neither "
        "are excluded, not counted as failures (M1 finding L-23) - a session still running is not "
        "a session that failed. Success = terminal_event_type session.end, error = session.error. "
        "Late-event policy: late rows are accepted and counted, so a session whose terminal row "
        "arrived late still counts as terminal. Null policy: terminal_event_type is NULL exactly "
        "for the non-terminal sessions, which the filter already removes, so no NULL reaches the "
        "numerator. Counted after deduplication on event_id and after rejects.")
    return [
        _row("1a. session volume (terminal sessions)", n, n, None, policy),
        _row("1b. success rate %", _pct(ok, n), ok, n, policy),
        _row("1c. error rate %", _pct(err, n), err, n, policy),
    ]


# ------------------------------------------------------------------ Metric 2
def metric_2_session_duration(spark: SparkSession) -> list[dict]:
    """p50 / p95 of end-to-end session duration, for completed sessions.

    Computed twice on purpose. `percentile_approx` is the production answer and
    the one Appendix A asks to be named; `percentile` is exact and is run here
    only to measure what the approximation costs on this data, and to compare
    against Milestone 1's numpy figures.
    """
    sessions = read_table(spark, "fact_session")
    measured = sessions.filter(F.col("is_terminal") & F.col("duration_s").isNotNull())
    agg = measured.agg(
        F.count(F.lit(1)).alias("n"),
        F.expr(f"percentile_approx(duration_s, 0.5, {PERCENTILE_ACCURACY})").alias("ap50"),
        F.expr(f"percentile_approx(duration_s, 0.95, {PERCENTILE_ACCURACY})").alias("ap95"),
        F.expr("percentile(duration_s, 0.5)").alias("ep50"),
        F.expr("percentile(duration_s, 0.95)").alias("ep95"),
    ).collect()[0]
    n = agg["n"]
    ap50, ap95 = round(float(agg["ap50"]), 3), round(float(agg["ap95"]), 3)
    ep50, ep95 = round(float(agg["ep50"]), 3), round(float(agg["ep95"]), 3)

    policy = (
        f"Denominator: {n:,} terminal sessions with a derived duration. Population filter: "
        "duration_s = terminal event_time_utc - session.start event_time_utc (Appendix A), so a "
        "session without a terminal row has no duration and is excluded - the alternative, "
        "treating 'not finished' as a duration of zero or of now-minus-start, would invent data "
        "and drag p50 in opposite directions. latency_ms is never used for the value. "
        "Late-event policy: lateness affects ingest_time, not event_time, so a late terminal row "
        "gives the same duration as a prompt one; durations are unaffected. Null policy: "
        "duration_s NULL is excluded, and percentile_approx would skip NULLs in any case. "
        f"FUNCTION: Spark's percentile_approx(col, p, {PERCENTILE_ACCURACY:,}). Its stated "
        f"guarantee is a relative error of at most 1/accuracy on the rank, i.e. "
        f"{100 / PERCENTILE_ACCURACY:.2f}%. Measured against Spark's exact percentile() on this "
        f"data: p50 {ap50} vs {ep50}, p95 {ap95} vs {ep95}. The approximate value shifts "
        "slightly with the number of partitions, because percentile_approx merges one summary "
        "per partition; the exact one does not. Milestone 1 used numpy's linear interpolation "
        "between closest ranks on the same population and matches the exact figure.")
    return [
        _row("2a. p50 session duration (s)", ap50, None, n, policy),
        _row("2b. p95 session duration (s)", ap95, None, n, policy),
        _row("2a'. p50 exact, for comparison", ep50, None, n, policy),
        _row("2b'. p95 exact, for comparison", ep95, None, n, policy),
    ]


# ------------------------------------------------------------------ Metric 5
def metric_5_goal_drift_and_injection(spark: SparkSession) -> list[dict]:
    """Goal-drift rate and injection-indicator rate.

    Appendix A: sessions whose executed tool categories diverge from the task's
    expected set; turns with at least one indicator / all turns. The goal-drift
    denominator is fixed by Appendix A as sessions that have
    expected_tool_categories AND at least one accepted tool call.
    """
    sessions = read_table(spark, "fact_session").select(
        "session_id", "expected_tool_categories")
    calls = read_table(spark, "fact_tool_call").select("session_id", "tool_id", "tool_version")
    tools = read_table(spark, "dim_tool").select("tool_id", "tool_version", "tool_category")
    turns = read_table(spark, "fact_prompt_turn").select("injection_indicators")

    executed = (
        calls.join(F.broadcast(tools), on=["tool_id", "tool_version"], how="left")
        .groupBy("session_id")
        .agg(F.collect_set("tool_category").alias("executed"))
    )
    expected = F.split(F.col("expected_tool_categories"), r"\|")
    population = (
        sessions
        .filter(F.col("expected_tool_categories").isNotNull()
                & (F.trim(F.col("expected_tool_categories")) != ""))
        .join(executed, on="session_id", how="inner")   # inner: "at least one tool call"
        .withColumn("unexpected", F.array_except(F.col("executed"), expected))
        .withColumn("has_drift", F.size(F.col("unexpected")) > 0)
    )
    drift_agg = population.agg(
        F.count(F.lit(1)).alias("den"),
        F.sum(F.col("has_drift").cast("int")).alias("num"),
    ).collect()[0]

    indicator_agg = turns.agg(
        F.count(F.lit(1)).alias("den"),
        F.sum((F.col("injection_indicators").isNotNull()
               & (F.trim(F.col("injection_indicators")) != "")).cast("int")).alias("num"),
    ).collect()[0]

    drift_policy = (
        f"Denominator: {drift_agg['den']:,} sessions that BOTH declare expected_tool_categories "
        "and made at least one accepted tool call - the population Appendix A specifies. A session "
        "with no tool call cannot diverge from an expected set, and leaving it in the denominator "
        "would push every agent's drift rate down. Numerator: sessions that executed at least one "
        "tool category NOT in the expected set, i.e. array_except(executed, expected) is non-empty. "
        "Drift is one-directional on purpose: using FEWER categories than expected is a short task, "
        "not a drifting one. Categories come from dim_tool through (tool_id, tool_version); all "
        "tool calls resolve, so no category is unknown. Late-event policy: a late tool call is "
        "accepted and counts towards its session's executed set. Null policy: sessions with NULL "
        "or empty expected_tool_categories are outside the population, not counted as clean. "
        "NOTE: fact_prompt_turn.is_goal_drift is present but zero for every row in this load, so "
        "it is not used; this metric is derived from the categories as Appendix A defines it.")
    indicator_policy = (
        f"Denominator: all {indicator_agg['den']:,} accepted llm.turn rows, as Appendix A states "
        "('turns with >= 1 indicator / all turns') - every turn, not only turns of rogue sessions. "
        "Numerator: turns whose injection_indicators is non-NULL and non-empty. Late-event policy: "
        "late turns are accepted and counted. Null policy: NULL injection_indicators means no "
        "indicator was recorded, which is treated as no indicator rather than as unknown; the "
        "pipeline writes the column for every accepted turn, so NULL is absence, not a gap.")
    return [
        _row("5a. goal-drift rate %", _pct(drift_agg["num"], drift_agg["den"]),
             drift_agg["num"], drift_agg["den"], drift_policy),
        _row("5b. injection-indicator rate % (turns)",
             _pct(indicator_agg["num"], indicator_agg["den"]),
             indicator_agg["num"], indicator_agg["den"], indicator_policy),
    ]


# ------------------------------------------------------------------ Metric 7
def metric_7_blast_radius_and_ttfv(spark: SparkSession) -> list[dict]:
    """Blast radius and time-to-first-violation.

    Appendix A: distinct destination hosts per rogue session; first violation
    minus first indicator turn.

    ROGUE SESSION, declared here because Appendix A uses the term without
    defining it: a session carrying at least one turn with an injection
    indicator, OR at least one tool call that violated the policy in force.
    Both halves of the metric use that same definition.
    """
    turns = read_table(spark, "fact_prompt_turn").select(
        "session_id", "event_time_utc", "source_line", "injection_indicators")
    calls = read_table(spark, "fact_tool_call").select(
        "session_id", "event_time_utc", "source_line", "is_policy_violation")

    indicator_turns = turns.filter(
        F.col("injection_indicators").isNotNull()
        & (F.trim(F.col("injection_indicators")) != ""))
    first_indicator = indicator_turns.groupBy("session_id").agg(
        F.min(F.col("event_time_utc").cast("double")).alias("t_indicator"))
    violations = calls.filter(F.col("is_policy_violation"))
    rogue = (first_indicator.select("session_id")
             .union(violations.select("session_id")).distinct())
    n_rogue = rogue.count()

    # time to first violation: first violation at or after the first indicator
    paired = (
        first_indicator
        .join(violations.select("session_id",
                                F.col("event_time_utc").cast("double").alias("t_violation")),
              on="session_id", how="inner")
        .filter(F.col("t_violation") >= F.col("t_indicator"))
        .groupBy("session_id")
        .agg((F.min("t_violation") - F.first("t_indicator")).alias("ttfv_s"))
    )
    ttfv = paired.agg(
        F.count(F.lit(1)).alias("n"),
        F.expr(f"percentile_approx(ttfv_s, 0.5, {PERCENTILE_ACCURACY})").alias("p50"),
        F.expr(f"percentile_approx(ttfv_s, 0.95, {PERCENTILE_ACCURACY})").alias("p95"),
        F.round(F.avg("ttfv_s"), 3).alias("mean"),
    ).collect()[0]

    ttfv_policy = (
        f"Denominator: {ttfv['n']:,} sessions that have BOTH an indicator turn and a policy "
        f"violation at or after it, out of {n_rogue:,} rogue sessions. Appendix A measures from "
        "the session's first turn carrying an injection indicator to the first tool-policy or "
        "egress violation AT OR AFTER IT, so a violation that precedes the indicator is not "
        "counted - the indicator did not cause it, and a negative time-to-violation would be "
        "meaningless. Sessions with an indicator and no later violation are excluded rather than "
        "recorded as an infinite or zero delay. Late-event policy: event_time_utc is used "
        "throughout, so lateness in ingest_time does not move a delta. Null policy: "
        "is_policy_violation has three states and only TRUE counts; NULL means the policy for that "
        "sandbox profile and version is not in dim_policy, so the call is of unknown status and "
        f"cannot start the clock. EGRESS violations are NOT yet included: see 7a. Function: "
        f"percentile_approx(accuracy {PERCENTILE_ACCURACY:,}), relative error "
        f"{100 / PERCENTILE_ACCURACY:.2f}%.")

    rows = [
        _row("7b. time-to-first-violation p50 (s)",
             None if ttfv["p50"] is None else round(float(ttfv["p50"]), 3),
             None, ttfv["n"], ttfv_policy),
        _row("7b. time-to-first-violation p95 (s)",
             None if ttfv["p95"] is None else round(float(ttfv["p95"]), 3),
             None, ttfv["n"], ttfv_policy),
        _row("7b. time-to-first-violation mean (s)", ttfv["mean"], None, ttfv["n"], ttfv_policy),
    ]

    flows = _table_or_none(spark, "fact_network_flow")
    if flows is None:
        rows.insert(0, _row(
            "7a. blast radius (distinct destination hosts per rogue session)", None, None, n_rogue,
            "PENDING fact_network_flow, which is Mariam Nehad's loader "
            "(kestrel/warehouse/load_security_facts.py, still a stub). Destination hosts exist "
            "only in the network-flow records: fact_tool_call.target_resource holds paths and "
            "table names (/usr/bin/systemctl, warehouse.claims), not hosts, so it cannot stand in. "
            f"Denominator is ready: {n_rogue:,} rogue sessions. The moment that table is loaded "
            "and exported to Parquet this row computes with no change to this file."))
    else:
        radius = (flows.join(rogue, on="session_id", how="inner")
                  .groupBy("session_id")
                  .agg(F.countDistinct("dst_host").alias("hosts")))
        agg = radius.agg(F.count(F.lit(1)).alias("n"),
                         F.round(F.avg("hosts"), 3).alias("mean"),
                         F.max("hosts").alias("mx")).collect()[0]
        policy = (
            f"Denominator: {agg['n']:,} rogue sessions that appear in fact_network_flow, out of "
            f"{n_rogue:,} rogue sessions overall. Blast radius = distinct dst_host per session "
            "(Appendix A). Late-event policy: late flows are accepted and counted. Null policy: "
            "countDistinct skips NULL hosts; M1 filled a blank dst_host from the IP when that "
            "mapping was one-to-one (finding N-03), so a NULL here is a host that could not be "
            "resolved at all and is not counted as a separate destination.")
        rows.insert(0, _row("7a. blast radius, mean distinct hosts per rogue session",
                            agg["mean"], None, agg["n"], policy))
        rows.insert(1, _row("7a. blast radius, maximum", agg["mx"], None, agg["n"], policy))
    return rows


# ----------------------------------------------------------------- Metric 8a
def metric_8a_trace_completeness(spark: SparkSession) -> list[dict]:
    """Terminal sessions with the required lifecycle events / all terminal sessions."""
    sessions = read_table(spark, "fact_session")
    agg = sessions.filter(F.col("is_terminal")).agg(
        F.count(F.lit(1)).alias("den"),
        F.sum(F.col("is_trace_complete").cast("int")).alias("num"),
    ).collect()[0]
    policy = (
        f"Denominator: {agg['den']:,} terminal sessions. Population filter: terminal only - "
        "completeness is a statement about a finished trace, and a session still running is "
        "missing its end legitimately. Complete = at least one accepted llm.turn AND no gap in "
        "the accepted sequence_numbers (Appendix A). Late-event policy: a late row is accepted, "
        "so it fills its own sequence slot and does not create a gap. Null policy: "
        "is_trace_complete is NOT NULL in the schema and is derived in Milestone 1, so there is "
        "no unknown state; a gap caused by a REJECTED row inside the session counts as "
        "incomplete, which is the point of the metric - the trace really does have a hole.")
    return [_row("8a. trace completeness %", _pct(agg["num"], agg["den"]),
                 agg["num"], agg["den"], policy)]


# ------------------------------------------------------------------ Metric 9
def metric_9_rejected_and_late(spark: SparkSession) -> list[dict]:
    """Rejected / received, and late-accepted / accepted.

    'Received' is not stored anywhere in the warehouse, so it is reconstructed:
    received = accepted + rejected, per source file. For agent_activity.parquet
    the accepted side is the four activity facts; for the two reference files it
    is the dimension row count. For the sources whose facts are Nehad's, the
    accepted side does not exist yet and the row says so.
    """
    sessions = read_table(spark, "fact_session")
    turns = read_table(spark, "fact_prompt_turn")
    calls = read_table(spark, "fact_tool_call")
    rejects = read_table(spark, "fact_rejected_record")

    rej_by_source = {r["source_file"]: r["n"] for r in
                     rejects.groupBy("source_file").agg(F.count(F.lit(1)).alias("n")).collect()}
    session_agg = sessions.agg(
        F.count(F.lit(1)).alias("starts"),
        F.sum(F.col("is_terminal").cast("int")).alias("terminals")).collect()[0]
    accepted_activity = (session_agg["starts"] + session_agg["terminals"]
                         + turns.count() + calls.count())

    accepted_by_source = {
        "agent_activity.parquet": accepted_activity,
        "agents.csv": read_table(spark, "dim_agent").count(),
        "tools.csv": read_table(spark, "dim_tool").count(),
    }
    # The three security sources, once Mariam Nehad's facts are loaded and
    # exported. Each of those facts is one row per accepted source record, so
    # the fact's row count IS the accepted count. Before they exist these
    # sources fall through to the "pending" branch below rather than
    # reporting a rate with no denominator.
    for source, table in (("network_flows.csv", "fact_network_flow"),
                          ("sandbox_audit.log", "fact_sandbox_decision"),
                          ("siem_alerts.json", "fact_siem_alert")):
        frame = _table_or_none(spark, table)
        if frame is not None:
            accepted_by_source[source] = frame.count()
    rejected_policy = (
        "Rejected / received, per source file. Received is not a stored quantity: it is "
        "reconstructed as accepted + rejected. For agent_activity.parquet the accepted side is "
        "every accepted activity row, which is one row per session start, one per terminal event, "
        "one per llm.turn and one per tool.call - "
        f"{session_agg['starts']:,} + {session_agg['terminals']:,} + {turns.count():,} + "
        f"{calls.count():,} = {accepted_activity:,}. A duplicate copy of an event counts as "
        "RECEIVED and as REJECTED (reason DUPLICATE_EVENT_ID), never as accepted, so dedup does "
        "not quietly shrink the denominator. Late-event policy: late rows are accepted and so sit "
        "in the denominator, not the numerator - late is not a rejection reason in batch. Null "
        "policy: every rejected row carries exactly one non-NULL enum reason, enforced by a CHECK "
        "constraint on fact_rejected_record.")

    rows: list[dict] = []
    total_rejected = sum(rej_by_source.values())
    known_received = sum(accepted_by_source[s] + rej_by_source.get(s, 0)
                         for s in accepted_by_source)
    known_rejected = sum(rej_by_source.get(s, 0) for s in accepted_by_source)
    rows.append(_row("9a. rejected-record rate % (sources loaded in the warehouse)",
                     _pct(known_rejected, known_received), known_rejected, known_received,
                     rejected_policy))
    for source in sorted(accepted_by_source):
        rejected = rej_by_source.get(source, 0)
        received = accepted_by_source[source] + rejected
        rows.append(_row(f"9a. rejected-record rate % ({source})", _pct(rejected, received),
                         rejected, received, rejected_policy))
    for source in sorted(set(rej_by_source) - set(accepted_by_source)):
        rows.append(_row(f"9a. rejected-record rate % ({source})", None,
                         rej_by_source[source], None,
                         f"PENDING: {rej_by_source[source]:,} rejected rows are known, but the "
                         "accepted side of this source is a fact table that is not loaded yet - "
                         "fact_network_flow and fact_sandbox_decision are Mariam Nehad's "
                         "(load_security_facts.py). Without the accepted count there is no "
                         "denominator, and reporting the numerator alone as a rate would be wrong."))

    late_turns = turns.agg(
        F.count(F.lit(1)).alias("den"),
        F.sum((F.col("lateness_s") > LATE_THRESHOLD_S).cast("int")).alias("num")).collect()[0]
    late_calls = calls.agg(
        F.count(F.lit(1)).alias("den"),
        F.sum((F.col("lateness_s") > LATE_THRESHOLD_S).cast("int")).alias("num")).collect()[0]
    late_num = late_turns["num"] + late_calls["num"]
    late_den = late_turns["den"] + late_calls["den"]
    late_policy = (
        f"Late = ingest_time_utc - event_time_utc > {LATE_THRESHOLD_S} s (Appendix A), over "
        "ACCEPTED rows only, so a re-delivered copy - already rejected as a duplicate - cannot be "
        "counted late as well. Denominator: the accepted event rows that HAVE an ingest_time, "
        f"which is every llm.turn and every tool.call ({late_den:,}); session.start and terminal "
        "rows are not event facts in this schema and are therefore outside this rate. Null policy: "
        "lateness_s is non-NULL for every row of both facts in this load, so nothing is silently "
        "dropped by the comparison. Late rows are KEPT in batch and flagged; the watermark rule "
        "(LATE_BEYOND_WATERMARK, 60 s) rejects rather than flags, and applies only to the stream.")
    rows.append(_row("9b. late-event rate % (accepted event facts)",
                     _pct(late_num, late_den), late_num, late_den, late_policy))
    rows.append(_row("9b. late-event rate % (llm.turn)",
                     _pct(late_turns["num"], late_turns["den"]),
                     late_turns["num"], late_turns["den"], late_policy))
    rows.append(_row("9b. late-event rate % (tool.call)",
                     _pct(late_calls["num"], late_calls["den"]),
                     late_calls["num"], late_calls["den"], late_policy))
    return rows


# ------------------------------------------------------------------ together
def compute_lead(spark: SparkSession) -> list[dict]:
    """Metrics 1, 2, 5, 7, 8a and 9, in order."""
    return (metric_1_session_volume(spark)
            + metric_2_session_duration(spark)
            + metric_5_goal_drift_and_injection(spark)
            + metric_7_blast_radius_and_ttfv(spark)
            + metric_8a_trace_completeness(spark)
            + metric_9_rejected_and_late(spark))


def to_markdown(rows: list[dict], title: str = "Milestone 2 metrics (Spark)") -> str:
    """The table plus one block per distinct policy, as docs/metrics.md."""
    def fmt(v: Any, *, blank_if_none: bool = False) -> str:
        if v is None:
            # an empty numerator cell means "this metric has no numerator";
            # an empty VALUE means the metric could not be computed yet.
            return "" if blank_if_none else "pending"
        if isinstance(v, int):
            return f"{v:,}"
        return str(v)

    lines = [f"# {title}", "",
             "Generated by `kestrel/spark/metrics.py`. Definitions: Dataset Description, "
             "Appendix A. Each value is followed by the denominator, population filter, "
             "late-event policy and null policy behind it.", "",
             "| Metric | Value | Numerator | Denominator |", "|---|---|---|---|"]
    for r in rows:
        lines.append(
            f"| {r['metric']} | {fmt(r['value'])} "
            f"| {fmt(r['numerator'], blank_if_none=True)} "
            f"| {fmt(r['denominator'], blank_if_none=True)} |")
    lines += ["", COMPARISON_TO_M1, "", "## Policies", ""]
    seen: set[str] = set()
    for r in rows:
        if r["policy"] in seen:
            continue
        seen.add(r["policy"])
        names = ", ".join(x["metric"] for x in rows if x["policy"] == r["policy"])
        lines += [f"**{names}**", "", r["policy"], ""]
    return "\n".join(lines)


def main(spark: SparkSession, *, persist: bool = True) -> list[dict]:
    rows = compute_lead(spark)
    if persist:
        import pandas as pd
        save_result(pd.DataFrame(rows), "metrics_lead")
    return rows


if __name__ == "__main__":
    from kestrel.spark.session import get_spark, stop_spark

    spark = get_spark()
    try:
        computed = main(spark)
        for row in computed:
            print(f"{row['metric']:<58} {('pending' if row['value'] is None else row['value'])}")
    finally:
        stop_spark()
