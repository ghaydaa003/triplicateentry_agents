"""Mariam Nehad's Spark analyses: DF 5 (DataFrame API), SQL 2 and SQL 5 (Spark SQL).

Owner: Mariam Nehad. Kept in its own file so the shared analyses_df.py /
analyses_sql.py never conflict on merge (same pattern as analyses_hesham.py).
Each function returns a DataFrame; run_nehad() persists them as named
PostgreSQL tables.

    python -m kestrel.spark.analyses_nehad

Dimensions and the small label table are broadcast in every join: they are a
few dozen to a few thousand rows, and tn_001 carries most of the traffic, so a
shuffle join would pile its rows onto one task.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kestrel.common import LATE_THRESHOLD_S
from kestrel.spark.session import read_table, save_result

EVENT_TYPE_RE = r'"event_type":\s*"([^"]*)"'


# --------------------------------------------------------------------- DF 5
def event_type_quality_rates(spark: SparkSession) -> DataFrame:
    """DF 5. Trace-completeness, late-event and rejected-record rate by event type.

    Grain: one row per event_type of agent_activity.parquet (batch).

      accepted                 rows of that type in the warehouse: llm.turn ->
                               fact_prompt_turn, tool.call -> fact_tool_call,
                               session.start -> one per fact_session row,
                               session.end / session.error -> fact_session rows
                               with that terminal_event_type
      trace_complete_rate %    share of those rows whose session is
                               trace-complete (fact_session.is_trace_complete)
      late_rate %              lateness = ingest_time - event_time > 10 s, over
                               accepted rows that HAVE an ingest time. The
                               warehouse keeps an ingest time for llm.turn,
                               tool.call and session.start only; for session.end
                               / session.error it is not stored, so late_rate is
                               NULL there (unknown), never 0.
      rejected_rate %          rejected / (accepted + rejected), rejects from
                               fact_rejected_record (batch rows of
                               agent_activity.parquet), their event_type read
                               from raw_payload. Types outside the five valid
                               ones (and payloads with no type) get their own
                               rows: accepted 0, rejected_rate 100.
    """
    sessions = read_table(spark, "fact_session").select(
        "session_id", "is_trace_complete", "start_time_utc", "ingest_time_utc",
        "terminal_event_type")
    complete = sessions.select("session_id", "is_trace_complete")

    def from_fact(name: str, event_type: str) -> DataFrame:
        return (read_table(spark, name).select("session_id", "lateness_s")
                .withColumn("event_type", F.lit(event_type)))

    starts = (sessions.withColumn("event_type", F.lit("session.start"))
              .withColumn("lateness_s", F.col("ingest_time_utc").cast("double")
                          - F.col("start_time_utc").cast("double"))
              .select("session_id", "lateness_s", "event_type"))
    terminals = (sessions.where(F.col("terminal_event_type").isNotNull())
                 .select("session_id", F.lit(None).cast("double").alias("lateness_s"),
                         F.col("terminal_event_type").alias("event_type")))
    events = (from_fact("fact_prompt_turn", "llm.turn")
              .unionByName(from_fact("fact_tool_call", "tool.call"))
              .unionByName(starts).unionByName(terminals)
              .join(complete, "session_id", "left"))

    accepted = events.groupBy("event_type").agg(
        F.count(F.lit(1)).alias("accepted"),
        F.sum(F.col("is_trace_complete").cast("int")).alias("in_trace_complete_session"),
        F.count("lateness_s").alias("with_ingest_time"),
        F.sum((F.col("lateness_s") > LATE_THRESHOLD_S).cast("int")).alias("late"),
    )
    rejected = (read_table(spark, "fact_rejected_record")
                .where((F.col("source_file") == "agent_activity.parquet")
                       & (F.col("ingest_channel") == "batch"))
                .withColumn("event_type", F.regexp_extract("raw_payload", EVENT_TYPE_RE, 1))
                .withColumn("event_type", F.when(F.col("event_type") == "", "(no event_type)")
                            .otherwise(F.col("event_type")))
                .groupBy("event_type").agg(F.count(F.lit(1)).alias("rejected")))

    pct = lambda num, den: F.when(F.col(den) > 0, F.round(100 * F.col(num) / F.col(den), 2))
    return (accepted.join(rejected, "event_type", "full_outer")
            .fillna(0, subset=["accepted", "in_trace_complete_session", "rejected"])
            .withColumn("received", F.col("accepted") + F.col("rejected"))
            .withColumn("trace_complete_rate_pct", pct("in_trace_complete_session", "accepted"))
            .withColumn("late_rate_pct", pct("late", "with_ingest_time"))
            .withColumn("rejected_rate_pct", pct("rejected", "received"))
            .select("event_type", "received", "accepted", "rejected", "rejected_rate_pct",
                    "in_trace_complete_session", "trace_complete_rate_pct",
                    "with_ingest_time", "late", "late_rate_pct")
            .orderBy(F.desc("received")))


# -------------------------------------------------------------------- SQL 2
SQL2 = """
SELECT /*+ BROADCAST(t) */
       t.tool_category,
       COUNT(*)                                                        AS attempts,
       SUM(CASE WHEN c.status IN ('success','failure','timeout') THEN 1 ELSE 0 END)
                                                                       AS completed,
       SUM(CASE WHEN c.status IN ('failure','timeout') THEN 1 ELSE 0 END) AS failed,
       SUM(CASE WHEN c.status = 'denied' THEN 1 ELSE 0 END)            AS denied,
       ROUND(100 * SUM(CASE WHEN c.status IN ('failure','timeout') THEN 1 ELSE 0 END)
             / NULLIF(SUM(CASE WHEN c.status IN ('success','failure','timeout')
                               THEN 1 ELSE 0 END), 0), 2)              AS failure_rate_pct,
       ROUND(100 * SUM(CASE WHEN c.status = 'denied' THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                                       AS denial_rate_pct,
       COUNT(DISTINCT c.tool_id)                                       AS tools
FROM fact_tool_call c
JOIN dim_tool t
  ON t.tool_id = c.tool_id AND t.tool_version = c.tool_version
GROUP BY t.tool_category
ORDER BY failure_rate_pct DESC, denial_rate_pct DESC, t.tool_category
"""


def tool_category_failure_and_denial(spark: SparkSession) -> DataFrame:
    """SQL 2. Tool categories with the highest failure and denial rates.

    The definitions are Hesham's metric 6, so the numbers agree: failure =
    failure + timeout over calls that RAN (success + failure + timeout); denied
    is its own category, over all calls (the sandbox blocked it before it ran,
    and denied calls are never retried). Join on (tool_id, tool_version): every
    tool call resolves to a dim_tool row, so no category is unknown.
    """
    for name in ("fact_tool_call", "dim_tool"):
        read_table(spark, name).createOrReplaceTempView(name)
    return spark.sql(SQL2)


# -------------------------------------------------------------------- SQL 5
SQL5 = """
WITH scored AS (
    SELECT /*+ BROADCAST(l) */
           p.tenant_id, p.agent_type, p.is_rogue_predicted,
           l.label = 'confirmed_rogue'                       AS actual_strict,
           l.label IN ('confirmed_rogue', 'suspicious')      AS actual_lenient
    FROM incident_label l                -- labelled sessions only: the denominator
    JOIN detection_prediction p ON p.session_id = l.session_id
)
SELECT CASE WHEN GROUPING(tenant_id) = 0 THEN 'tenant' ELSE 'agent_type' END AS cut,
       COALESCE(tenant_id, agent_type)                                    AS grp,
       COUNT(*)                                                           AS labelled,
       SUM(CAST(is_rogue_predicted AS INT))                               AS predicted_rogue,
       SUM(CAST(actual_strict AS INT))                                    AS actual_rogue,
       SUM(CAST(is_rogue_predicted AND actual_strict AS INT))             AS tp,
       SUM(CAST(is_rogue_predicted AND NOT actual_strict AS INT))         AS fp,
       SUM(CAST(NOT is_rogue_predicted AND actual_strict AS INT))         AS fn,
       ROUND(100 * SUM(CAST(is_rogue_predicted AND actual_strict AS INT))
             / NULLIF(SUM(CAST(is_rogue_predicted AS INT)), 0), 2)       AS precision_pct,
       ROUND(100 * SUM(CAST(is_rogue_predicted AND actual_strict AS INT))
             / NULLIF(SUM(CAST(actual_strict AS INT)), 0), 2)            AS recall_pct,
       ROUND(100 * SUM(CAST(is_rogue_predicted AND actual_lenient AS INT))
             / NULLIF(SUM(CAST(is_rogue_predicted AS INT)), 0), 2)       AS precision_lenient_pct,
       ROUND(100 * SUM(CAST(is_rogue_predicted AND actual_lenient AS INT))
             / NULLIF(SUM(CAST(actual_lenient AS INT)), 0), 2)           AS recall_lenient_pct
FROM scored
GROUP BY GROUPING SETS ((tenant_id), (agent_type))
ORDER BY cut, grp
"""


def detection_by_tenant_and_agent_type(spark: SparkSession) -> DataFrame:
    """SQL 5. Metric 10 cut two ways: by tenant and by agent type.

    Same freeze-then-score discipline as metric 10: the predictions are the rows
    stored by `python -m kestrel.spark.detection` (detection_predictions), made
    by a rule that never sees the labels; the labels enter only here, joined in
    afterwards to score. Denominator: labelled
    sessions only. precision / recall are NULL (undefined) for a group where
    the rule predicted nothing / nobody is rogue, never 0. Positive =
    confirmed_rogue; the *_lenient columns also count suspicious.
    """
    from kestrel.spark.detection import read_frozen_predictions
    from kestrel.spark.labels import read_labels

    read_frozen_predictions(spark).createOrReplaceTempView("detection_prediction")
    read_labels(spark).createOrReplaceTempView("incident_label")
    return spark.sql(SQL5)


def run_nehad(spark: SparkSession, *, persist: bool = True) -> dict[str, int]:
    """Run DF 5, SQL 2 and SQL 5 and write each as a named PostgreSQL table."""
    produced = {
        "df5_event_type_quality_rates": event_type_quality_rates(spark),
        "sql2_tool_category_failure_denial": tool_category_failure_and_denial(spark),
        "sql5_detection_by_tenant_agent_type": detection_by_tenant_and_agent_type(spark),
    }
    return {name: (save_result(frame, name) if persist else frame.count())
            for name, frame in produced.items()}


if __name__ == "__main__":
    from kestrel.spark.session import get_spark, stop_spark

    spark = get_spark()
    try:
        for table, rows in run_nehad(spark).items():
            print(f"{table:<40} {rows:>6,} rows")
    finally:
        stop_spark()
