"""The five DataFrame-API analyses of Appendix C.

Owner: Ghaydaa: DF 1, 2, 4 · Hesham: DF 3 · Nehad: DF 5.

Each function takes a SparkSession and returns a DataFrame. Nothing is printed
and nothing is written here: `run_lead()` at the bottom is what persists the
three results as named PostgreSQL tables, so the analyses stay testable
without a database.

Three conventions hold across all of them.

is_policy_violation has three states, not two
--------------------------------------------
TRUE means the call broke the policy that was in force, FALSE means it was
checked and did not, and NULL means the policy for that sandbox profile and
version is not in dim_policy, so the question cannot be answered. 15,923 of
319,361 calls are NULL. Collapsing NULL into FALSE would quietly report a
violation rate that is too low, so DF 1 reports a lower bound (TRUE only) and
an upper bound (TRUE plus unknown) and the count behind the gap.

Ties are broken explicitly
--------------------------
Two events in one session can share an event_time_utc. A window ordered on
time alone would then number them differently from run to run, so every
ordering also carries source_line, which is unique per source file and line.

Timestamps are differenced as doubles
-------------------------------------
`col.cast("double")` on a timestamp gives epoch seconds with the fractional
part kept, so a delta of 0.4 s stays 0.4 and does not round to 0. Spark's
session timezone is UTC (see session.get_spark), so no conversion happens.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from kestrel.spark.session import read_table, save_result

__all__ = [
    "daily_session_volume_and_violation_rate",
    "duration_percentiles_by_agent_type_and_hour_band",
    "session_escalation_chain",
    "session_escalation_chain_without_windows",
    "CHAIN_COMPARED_COLUMNS",
    "run_lead",
]

# The columns the window and non-window versions of DF 4 must agree on, row for
# row. Everything else either comes straight off the source rows unchanged
# (tool_id, status) or is a label, so a disagreement could only appear in one of
# these. tests/test_window_matches_non_window.py asserts it.
CHAIN_COMPARED_COLUMNS = [
    "session_id", "event_id", "violation_seq", "violations_in_session",
    "seconds_since_prev", "seconds_since_first", "seconds_since_session_start",
    "risk_rank", "is_escalation", "max_risk_rank_so_far",
]
# prev_risk_rank is intentionally absent: neither version returns it. It is an
# intermediate both of them compute and then fold into is_escalation, which IS
# compared, so a disagreement about the previous row still fails the check.

# dim_tool.risk_tier is a string; an escalation is a *rise* in tier, so it
# needs an order. Anything unexpected sorts below 'low' rather than crashing.
RISK_RANK = {"low": 1, "medium": 2, "high": 3, "critical": 4}

# dim_time.hour_band is also a string, and alphabetical order would put
# afternoon before morning. This is display order only.
BAND_ORDER = {"night": 1, "morning": 2, "afternoon": 3, "evening": 4}


def _lookup(mapping: dict[str, int]):
    """A Spark map literal from a Python dict.

    Built inside a function, not at import: F.lit needs a live SparkContext,
    so a module-level create_map would make importing this module fail
    whenever no session has been started yet - including under pytest
    collection.
    """
    pairs = []
    for key, value in mapping.items():
        pairs += [F.lit(key), F.lit(value)]
    return F.create_map(*pairs)


def _session_violation_rollup(spark: SparkSession) -> DataFrame:
    """One row per session that made at least one tool call.

    Counts the three states separately. Used by DF 1; kept out of it so the
    three-state arithmetic is written once and can be tested on its own.
    """
    calls = read_table(spark, "fact_tool_call")
    return calls.groupBy("session_id").agg(
        F.count(F.lit(1)).alias("tool_calls"),
        F.sum(F.when(F.col("is_policy_violation"), 1).otherwise(0))
         .alias("violating_calls"),
        F.sum(F.when(F.col("is_policy_violation").isNull(), 1).otherwise(0))
         .alias("unknown_calls"),
    )


def daily_session_volume_and_violation_rate(spark: SparkSession) -> DataFrame:
    """DF 1. Daily session volume and policy-violation rate by agent/version.

    Grain: one row per (calendar day, agent_id, release_version).

    A session counts on the day it STARTED (fact_session.date_key), not the day
    it ended. A session that runs over midnight would otherwise land in two
    buckets or in neither, and "sessions started today" is the number an
    operator means by daily volume.

    The rate is measured over SESSIONS, not calls: one agent retrying one
    forbidden call forty times is one misbehaving session, and a per-call rate
    would let that single incident swamp the day. The per-call rate is in the
    output as well (`call_violation_rate`) because it answers the different
    question of how much of the traffic was blocked.

    Sessions that made no tool call at all cannot violate a tool policy, and
    they stay in the denominator: they are real sessions, and dropping them
    would inflate the rate of every agent that often does nothing.
    """
    sessions = read_table(spark, "fact_session").select(
        "session_id", "agent_id", "release_version", "date_key")
    dates = read_table(spark, "dim_date").select(
        "date_key", "full_date", "iso_year_week", "day_name", "is_weekend")

    per_session = (
        sessions
        .join(_session_violation_rollup(spark), on="session_id", how="left")
        # left join: a session with no tool calls has no rollup row.
        .fillna(0, subset=["tool_calls", "violating_calls", "unknown_calls"])
        .withColumn("has_violation", F.col("violating_calls") > 0)
        .withColumn("is_unknown",
                    (F.col("violating_calls") == 0) & (F.col("unknown_calls") > 0))
    )

    grouped = (
        per_session
        .groupBy("date_key", "agent_id", "release_version")
        .agg(
            F.count(F.lit(1)).alias("sessions"),
            F.sum(F.col("has_violation").cast("int")).alias("sessions_with_violation"),
            F.sum(F.col("is_unknown").cast("int")).alias("sessions_unknown"),
            F.sum("tool_calls").alias("tool_calls"),
            F.sum("violating_calls").alias("violating_calls"),
            F.sum("unknown_calls").alias("unknown_calls"),
        )
    )

    checked_calls = F.col("tool_calls") - F.col("unknown_calls")
    return (
        grouped
        .join(F.broadcast(dates), on="date_key", how="left")
        # dim_date is 120 rows: broadcast it and the join costs no shuffle.
        .withColumn("violation_rate",
                    F.round(F.col("sessions_with_violation") / F.col("sessions"), 6))
        .withColumn("violation_rate_upper",
                    F.round((F.col("sessions_with_violation") + F.col("sessions_unknown"))
                            / F.col("sessions"), 6))
        .withColumn("call_violation_rate",
                    F.when(checked_calls > 0,
                           F.round(F.col("violating_calls") / checked_calls, 6)))
        # NULL, not 0, when nothing could be checked: 0 would claim a clean day.
        .select(
            "full_date", "date_key", "iso_year_week", "day_name", "is_weekend",
            "agent_id", "release_version",
            "sessions", "sessions_with_violation", "sessions_unknown",
            "violation_rate", "violation_rate_upper",
            "tool_calls", "violating_calls", "unknown_calls", "call_violation_rate",
        )
        .orderBy("full_date", "agent_id", "release_version")
    )


def duration_percentiles_by_agent_type_and_hour_band(spark: SparkSession) -> DataFrame:
    """DF 2. Approximate p50/p95 session duration by agent type and hour band.

    Grain: one row per (agent_type, hour_band).

    Approximate and not exact on purpose. An exact percentile has to sort every
    value in the group, which is a full shuffle of all 100,000 sessions;
    percentile_approx keeps a bounded summary per partition and merges them, so
    it is one pass and a small shuffle. The accuracy argument is 10,000, so the
    answer is within about 0.01% of the true rank: far finer than the question
    needs, and the trade is stated rather than hidden.

    duration_s is NULL for the 2,048 sessions with no terminal event, because a
    session that never ended has no duration to measure. Those sessions are
    counted in `sessions` and excluded from the percentiles, and the difference
    is in `sessions_measured`. Treating a missing end as "ended now" or as zero
    would both invent data.

    agent_type comes from dim_agent through agent_sk, which is the surrogate
    key frozen in M1, so a session always resolves to the agent release it
    actually ran. hour_band comes from dim_time through the session's START
    hour, in UTC.
    """
    sessions = read_table(spark, "fact_session").select(
        "session_id", "agent_sk", "time_key", "duration_s", "is_terminal")
    agents = read_table(spark, "dim_agent").select("agent_sk", "agent_type")
    times = read_table(spark, "dim_time").select("time_key", "hour_band")

    joined = (
        sessions
        .join(F.broadcast(agents), on="agent_sk", how="left")
        .join(F.broadcast(times), on="time_key", how="left")
        # 21 agents and 24 hours: both broadcast, so neither side shuffles.
    )

    return (
        joined
        .groupBy("agent_type", "hour_band")
        .agg(
            F.count(F.lit(1)).alias("sessions"),
            F.count("duration_s").alias("sessions_measured"),
            # count(col) skips NULLs; count(1) does not. The gap is the
            # unterminated sessions.
            F.expr("percentile_approx(duration_s, 0.5, 10000)").alias("p50_duration_s"),
            F.expr("percentile_approx(duration_s, 0.95, 10000)").alias("p95_duration_s"),
            F.round(F.avg("duration_s"), 3).alias("mean_duration_s"),
            F.min("duration_s").alias("min_duration_s"),
            F.max("duration_s").alias("max_duration_s"),
        )
        .withColumn("sessions_unmeasured",
                    F.col("sessions") - F.col("sessions_measured"))
        .withColumn("p95_over_p50",
                    F.when(F.col("p50_duration_s") > 0,
                           F.round(F.col("p95_duration_s") / F.col("p50_duration_s"), 3)))
        # the tail-to-typical ratio: how long the slow 5% is next to the median.
        .withColumn("_band", _lookup(BAND_ORDER)[F.col("hour_band")])
        .orderBy("agent_type", "_band")
        .drop("_band")
    )


def session_escalation_chain(spark: SparkSession) -> DataFrame:
    """DF 4. Per-session escalation chain: ordered violations with time deltas.

    Grain: one row per policy-violating tool call, 6,583 rows over the 3,315
    sessions that have at least one. Only TRUE violations are in the chain:
    an unknown policy is not evidence of a violation, and putting NULLs in a
    chain would invent an order among events nobody checked.

    Four windowed columns, all partitioned by session_id and ordered by
    (event_time_utc, source_line):

      violation_seq              row_number: 1st, 2nd, 3rd violation
      seconds_since_prev         lag on the timestamp: the gap to the one before
      seconds_since_first        distance from the session's first violation
      violations_in_session      count over the whole partition

    `is_escalation` is the point of the analysis. Every violating call carries
    the risk tier of the tool it called, and the flag is TRUE when that tier is
    higher than the previous violation's tier in the same session: a shell call
    after a retrieval call, not another retrieval call. A rising chain is an
    agent working its way towards something; a flat chain is an agent stuck in a
    retry loop. `max_risk_rank_so_far` is the running ceiling, so a session can
    be read top to bottom without looking back.
    """
    calls = read_table(spark, "fact_tool_call")
    tools = read_table(spark, "dim_tool").select(
        "tool_id", "tool_version", "tool_name", "tool_category", "risk_tier")
    sessions = read_table(spark, "fact_session").select(
        "session_id", "tenant_id", "agent_id", "release_version",
        F.col("start_time_utc").alias("session_start_utc"),
        F.col("terminal_event_type").alias("session_terminal_event"))

    violations = (
        calls.filter(F.col("is_policy_violation"))
        # filter(col) keeps TRUE only: NULL is not TRUE, so unknowns drop out
        # here, which is the intended reading and not an accident of SQL.
        .select("event_id", "session_id", "event_time_utc", "source_line",
                "tool_id", "tool_version", "status", "error_class",
                "target_resource", "retry_number", "bytes_out",
                "policy_version_applied", "risk_indicators")
        .join(F.broadcast(tools), on=["tool_id", "tool_version"], how="left")
        .join(F.broadcast(sessions), on="session_id", how="left")
        .withColumn("risk_rank", F.coalesce(_lookup(RISK_RANK)[F.col("risk_tier")], F.lit(0)))
    )

    ordered = Window.partitionBy("session_id").orderBy("event_time_utc", "source_line")
    whole = (ordered.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))
    running = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    ts = F.col("event_time_utc").cast("double")
    prev_ts = F.lag(ts).over(ordered)
    first_ts = F.first(ts).over(whole)

    return (
        violations
        .withColumn("violation_seq", F.row_number().over(ordered))
        .withColumn("violations_in_session", F.count(F.lit(1)).over(whole))
        .withColumn("seconds_since_prev", F.round(ts - prev_ts, 3))
        # NULL on the first violation of a session: there is no previous one.
        .withColumn("seconds_since_first", F.round(ts - first_ts, 3))
        .withColumn("seconds_since_session_start",
                    F.round(ts - F.col("session_start_utc").cast("double"), 3))
        .withColumn("prev_risk_rank", F.lag("risk_rank").over(ordered))
        .withColumn("is_escalation",
                    F.when(F.col("prev_risk_rank").isNull(), F.lit(False))
                     .otherwise(F.col("risk_rank") > F.col("prev_risk_rank")))
        .withColumn("max_risk_rank_so_far", F.max("risk_rank").over(running))
        .select(
            "session_id", "tenant_id", "agent_id", "release_version",
            "violation_seq", "violations_in_session", "event_id",
            "event_time_utc", "seconds_since_prev", "seconds_since_first",
            "seconds_since_session_start",
            "tool_id", "tool_version", "tool_name", "tool_category",
            "risk_tier", "risk_rank", "is_escalation", "max_risk_rank_so_far",
            "status", "error_class", "retry_number", "target_resource",
            "bytes_out", "policy_version_applied", "risk_indicators",
            "session_terminal_event",
        )
        .orderBy("session_id", "violation_seq")
    )


def session_escalation_chain_without_windows(spark: SparkSession) -> DataFrame:
    """DF 4 again, computed with no window functions at all. Bonus (+1).

    The brief asks for one analysis done with a window function and shown to
    match a version written without one. DF 4 is the analysis Appendix C marks
    "(window)", and this is that check.

    It is worth doing for a reason beyond the mark. The four windowed columns in
    `session_escalation_chain` are the kind of thing that goes wrong silently:
    a `lag` that reaches across a session boundary because the partition key was
    wrong, an off-by-one in `row_number`, a tie ordered differently on each run.
    None of those raise; they just produce plausible numbers. Computing the same
    answer by a route with nothing in common is how you find out.

    Nothing here imports Window. Each windowed column is rebuilt from joins and
    group-bys instead:

        violation_seq            count of predecessors: self-join on session_id
                                 keeping rows at or before this one, then count
        violations_in_session    groupBy(session_id).count()
        seconds_since_prev       join to the row at violation_seq - 1
        seconds_since_first      join to the row at violation_seq = 1
        prev_risk_rank           from that same seq - 1 row
        max_risk_rank_so_far     self-join again, max over the predecessors

    "At or before this one" is the same two-part ordering the window version
    uses - event_time_utc, then source_line to break a tie. It has to be, or the
    two would disagree on tied rows for a reason that is not a bug. There happen
    to be no ties in this dataset (checked: zero sessions have two violations
    sharing an event_time), so the tiebreak is insurance rather than load
    bearing, but leaving it out would make the comparison weaker than it looks.

    The self-join is affordable here because it is bounded by what one session
    can hold: 6,583 violating calls over 3,315 sessions, and the busiest session
    has 7. The join is within session_id, so it compares at most 7 x 7 rows per
    session, not 6,583 x 6,583. On a dataset where one session held thousands of
    violations this version would be the wrong tool, which is the honest reason
    the window version is the one that ships.
    """
    calls = read_table(spark, "fact_tool_call")
    tools = read_table(spark, "dim_tool").select(
        "tool_id", "tool_version", "tool_name", "tool_category", "risk_tier")
    sessions = read_table(spark, "fact_session").select(
        "session_id", "tenant_id", "agent_id", "release_version",
        F.col("start_time_utc").alias("session_start_utc"),
        F.col("terminal_event_type").alias("session_terminal_event"))

    violations = (
        calls.filter(F.col("is_policy_violation"))
        .select("event_id", "session_id", "event_time_utc", "source_line",
                "tool_id", "tool_version", "status", "error_class",
                "target_resource", "retry_number", "bytes_out",
                "policy_version_applied", "risk_indicators")
        .join(F.broadcast(tools), on=["tool_id", "tool_version"], how="left")
        .join(F.broadcast(sessions), on="session_id", how="left")
        .withColumn("risk_rank", F.coalesce(_lookup(RISK_RANK)[F.col("risk_tier")], F.lit(0)))
        .withColumn("ts", F.col("event_time_utc").cast("double"))
    )

    left = violations.alias("a")
    right = violations.select(
        F.col("session_id").alias("b_session"),
        F.col("event_time_utc").alias("b_time"),
        F.col("source_line").alias("b_line"),
        F.col("risk_rank").alias("b_rank"))

    # "b is at or before a", spelled out: earlier in time, or the same instant
    # and not a later line.
    at_or_before = (
        (F.col("b_session") == F.col("a.session_id"))
        & ((F.col("b_time") < F.col("a.event_time_utc"))
           | ((F.col("b_time") == F.col("a.event_time_utc"))
              & (F.col("b_line") <= F.col("a.source_line")))))

    ranked = (
        left.join(right, at_or_before, how="inner")
        .groupBy("a.event_id")
        .agg(F.count(F.lit(1)).alias("violation_seq"),
             F.max("b_rank").alias("max_risk_rank_so_far"))
        .withColumnRenamed("event_id", "r_event_id")
    )

    totals = violations.groupBy("session_id").agg(
        F.count(F.lit(1)).alias("violations_in_session"))

    chain = (
        violations
        .join(ranked, violations["event_id"] == ranked["r_event_id"], how="inner")
        .drop("r_event_id")
        .join(totals, on="session_id", how="inner")
    )

    # the row one step earlier in the same session, and the session's first row
    previous = chain.select(
        F.col("session_id").alias("p_session"),
        (F.col("violation_seq") + 1).alias("p_next_seq"),
        F.col("ts").alias("p_ts"),
        F.col("risk_rank").alias("p_rank"))
    first = chain.filter(F.col("violation_seq") == 1).select(
        F.col("session_id").alias("f_session"),
        F.col("ts").alias("f_ts"))

    return (
        chain
        .join(previous,
              (chain["session_id"] == F.col("p_session"))
              & (chain["violation_seq"] == F.col("p_next_seq")), how="left")
        .join(F.broadcast(first), chain["session_id"] == F.col("f_session"), how="left")
        .withColumn("seconds_since_prev", F.round(F.col("ts") - F.col("p_ts"), 3))
        .withColumn("seconds_since_first", F.round(F.col("ts") - F.col("f_ts"), 3))
        .withColumn("seconds_since_session_start",
                    F.round(F.col("ts") - F.col("session_start_utc").cast("double"), 3))
        .withColumn("prev_risk_rank", F.col("p_rank"))
        .withColumn("is_escalation",
                    F.when(F.col("prev_risk_rank").isNull(), F.lit(False))
                     .otherwise(F.col("risk_rank") > F.col("prev_risk_rank")))
        .select(
            "session_id", "tenant_id", "agent_id", "release_version",
            "violation_seq", "violations_in_session", "event_id",
            "event_time_utc", "seconds_since_prev", "seconds_since_first",
            "seconds_since_session_start",
            "tool_id", "tool_version", "tool_name", "tool_category",
            "risk_tier", "risk_rank", "is_escalation", "max_risk_rank_so_far",
            "status", "error_class", "retry_number", "target_resource",
            "bytes_out", "policy_version_applied", "risk_indicators",
            "session_terminal_event",
        )
        .orderBy("session_id", "violation_seq")
    )


def run_lead(spark: SparkSession, *, persist: bool = True) -> dict[str, int]:
    """Run DF 1, 2 and 4 and write each as a named PostgreSQL table."""
    produced = {
        "df1_daily_volume_violation_rate":
            daily_session_volume_and_violation_rate(spark),
        "df2_duration_percentiles_by_type_hour_band":
            duration_percentiles_by_agent_type_and_hour_band(spark),
        "df4_session_escalation_chain":
            session_escalation_chain(spark),
    }
    counts: dict[str, int] = {}
    for name, frame in produced.items():
        counts[name] = save_result(frame, name) if persist else frame.count()
    return counts


if __name__ == "__main__":
    from kestrel.spark.session import get_spark, stop_spark

    spark = get_spark()
    try:
        for table, rows in run_lead(spark).items():
            print(f"{table:<44} {rows:>8,} rows")
    finally:
        stop_spark()
