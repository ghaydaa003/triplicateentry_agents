"""The five Spark SQL analyses of Appendix C.

Owner: Hesham: SQL 1, 3 · Nehad: SQL 2, 5 · Ghaydaa: SQL 4.

Same contract as analyses_df: each function registers the views it needs,
returns a DataFrame, and writes nothing. `register_views` is shared, so three
people adding analyses here do not each register the same table under a
different name.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from kestrel.spark.session import read_table, save_result

__all__ = ["register_views", "sessions_with_most_tool_attempts_before_terminal",
           "run_lead"]

# View name == table name, so the SQL below reads the same as the warehouse.
VIEWS = ["fact_session", "fact_tool_call", "fact_prompt_turn",
         "dim_agent", "dim_tool", "dim_tenant", "dim_date", "dim_time"]


def register_views(spark: SparkSession, views: list[str] | None = None) -> None:
    """Expose the warehouse Parquet to Spark SQL as temporary views.

    Temporary and not global: the views live for this SparkSession only, so a
    test that registers them cannot leave anything behind for the next test.
    """
    for name in (views or VIEWS):
        read_table(spark, name).createOrReplaceTempView(name)


def sessions_with_most_tool_attempts_before_terminal(
        spark: SparkSession, *, top_n: int = 100) -> DataFrame:
    """SQL 4. Sessions with the most tool attempts before a terminal event.

    Grain: one row per session, the top `top_n` by attempt count.

    Three decisions the SQL makes explicit.

    What counts as an attempt
        Every row in fact_tool_call, whatever its status. A denied call and a
        timeout are both attempts; that is the whole point of the question,
        which is about how hard an agent pushed, not how often it succeeded.
        Retries are separate rows in the source, so retry 3 of one call counts
        as four attempts in total, and `retried_attempts` says how many of them
        were retries so the number can be read either way.

    "Before a terminal event"
        Only sessions that HAVE a terminal event qualify: `is_terminal`. A
        session still open has no "before" to measure, and including it would
        put unfinished work at the top of a ranking about completed work. The
        cut-off is the terminal event's own timestamp, end_time_utc, and the
        comparison is `<=` rather than `<` because a tool call and the
        session.end that follows it can share a second at the source's
        granularity; `<` would silently drop the last attempt, which is usually
        the interesting one.

    Ties
        RANK, not row_number, so the output can be LONGER than top_n and that
        is deliberate. This data's attempt distribution is tight: the busiest
        session made 9 attempts, five sessions tie at 9, and 187 more tie at 8,
        so ranks 1 and 6 are the only ranks at or under 100 and the result is
        192 rows. Truncating mid-tie would make the answer depend on which of
        187 identical sessions Spark happened to read first; row_number would
        do exactly that silently.
    """
    register_views(spark)
    return spark.sql(f"""
        WITH attempts AS (
            SELECT
                c.session_id,
                COUNT(*)                                               AS tool_attempts,
                COUNT(DISTINCT c.tool_id)                              AS distinct_tools,
                SUM(CASE WHEN c.status = 'success' THEN 1 ELSE 0 END)  AS succeeded,
                SUM(CASE WHEN c.status = 'failure' THEN 1 ELSE 0 END)  AS failed,
                SUM(CASE WHEN c.status = 'denied'  THEN 1 ELSE 0 END)  AS denied,
                SUM(CASE WHEN c.status = 'timeout' THEN 1 ELSE 0 END)  AS timed_out,
                SUM(CASE WHEN c.retry_number > 0   THEN 1 ELSE 0 END)  AS retried_attempts,
                SUM(CASE WHEN c.is_policy_violation THEN 1 ELSE 0 END) AS violations,
                SUM(CASE WHEN c.is_policy_violation IS NULL
                         THEN 1 ELSE 0 END)                            AS unknown_policy,
                MIN(c.event_time_utc)                                  AS first_attempt_utc,
                MAX(c.event_time_utc)                                  AS last_attempt_utc
            FROM fact_tool_call c
            JOIN fact_session s
              ON s.session_id = c.session_id
            WHERE s.is_terminal
              AND c.event_time_utc <= s.end_time_utc
            GROUP BY c.session_id
        )
        SELECT
            RANK() OVER (ORDER BY a.tool_attempts DESC)        AS attempt_rank,
            a.session_id,
            s.tenant_id,
            s.agent_id,
            s.release_version,
            g.agent_type,
            s.terminal_event_type,
            a.tool_attempts,
            a.distinct_tools,
            a.succeeded,
            a.failed,
            a.denied,
            a.timed_out,
            a.retried_attempts,
            a.violations,
            a.unknown_policy,
            ROUND(a.failed / a.tool_attempts, 6)               AS failure_rate,
            ROUND(a.denied / a.tool_attempts, 6)               AS denial_rate,
            s.turn_count,
            s.duration_s,
            ROUND(a.tool_attempts / NULLIF(s.duration_s, 0), 6) AS attempts_per_second,
            -- NULLIF: a session that starts and ends in the same instant has
            -- duration 0, and dividing by it would give Infinity.
            s.start_time_utc,
            s.end_time_utc,
            a.first_attempt_utc,
            a.last_attempt_utc,
            ROUND(UNIX_TIMESTAMP(s.end_time_utc)
                  - UNIX_TIMESTAMP(a.last_attempt_utc), 3)      AS seconds_last_attempt_to_end,
            s.is_trace_complete,
            s.risk_indicators
        FROM attempts a
        JOIN fact_session s ON s.session_id = a.session_id
        LEFT JOIN dim_agent g ON g.agent_sk = s.agent_sk
        QUALIFY attempt_rank <= {int(top_n)}
        ORDER BY a.tool_attempts DESC, a.session_id
    """)


def run_lead(spark: SparkSession, *, persist: bool = True) -> dict[str, int]:
    """Run Ghaydaa's SQL analysis and write it as a named PostgreSQL table."""
    frame = sessions_with_most_tool_attempts_before_terminal(spark)
    name = "sql4_most_tool_attempts_before_terminal"
    return {name: save_result(frame, name) if persist else frame.count()}


if __name__ == "__main__":
    from kestrel.spark.session import get_spark, stop_spark

    spark = get_spark()
    try:
        for table, rows in run_lead(spark).items():
            print(f"{table:<44} {rows:>8,} rows")
    finally:
        stop_spark()
