"""Mariam Hesham's Spark analyses: DF 3 (DataFrame API), SQL 1 and SQL 3 (Spark SQL).

Owner: Mariam Hesham. Kept in its own file so the shared analyses_df.py /
analyses_sql.py never conflict on merge. Each function takes a SparkSession and
returns a DataFrame; run_hesham() persists them as named PostgreSQL tables.

Percentiles use percentile_approx(..., accuracy=10000): relative error 1/10000.
Dimensions are broadcast in every join: they are a few dozen rows, and tn_001
carries most of the traffic, so a shuffle join would pile its rows onto one task.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kestrel.spark.session import read_table, save_result

PCT_ACCURACY = 10000          # relative error = 1 / PCT_ACCURACY = 0.0001
GROUP = ["tenant_id", "agent_id", "release_version"]


def token_cost_turn_distribution(spark: SparkSession) -> DataFrame:
    """DF 3. Token, cost and turn distribution by agent/version and tenant.

    Grain: one row per (tenant_id, agent_id, release_version).
    Tokens: turns with a null count are left out of that count's statistics
    (null-excluded, dictionary 4.2). Cost: sum of known cost only; turns that
    could not be priced are counted by reason (cost_flag), never as zero.
    """
    turns = read_table(spark, "fact_prompt_turn").select(
        *GROUP, "session_id", "model_id", "tokens_in", "tokens_out", "cost_usd", "cost_flag")
    agents = read_table(spark, "dim_agent").select(
        "agent_id", "release_version", "agent_name", "agent_type")
    tenants = read_table(spark, "dim_tenant").select("tenant_id", "tenant_name", "plan_tier")

    per_turn = turns.groupBy(*GROUP).agg(
        F.count(F.lit(1)).alias("turns"),
        F.array_join(F.array_sort(F.collect_set("model_id")), "|").alias("models"),
        F.sum("tokens_in").alias("tokens_in_total"),
        F.sum("tokens_out").alias("tokens_out_total"),
        F.percentile_approx("tokens_in", [0.5, 0.95], PCT_ACCURACY).alias("_tin"),
        F.percentile_approx("tokens_out", [0.5, 0.95], PCT_ACCURACY).alias("_tout"),
        F.sum("cost_usd").alias("_cost"),
        F.count("cost_usd").alias("priced_turns"),
        F.sum(F.when(F.col("cost_flag").rlike("missing_price|no_effective_price"), 1)
              .otherwise(0)).alias("unpriced_model_turns"),
        F.sum(F.when(F.col("cost_flag").contains("missing_tokens"), 1)
              .otherwise(0)).alias("missing_token_turns"),
    )

    per_session = (turns.groupBy(*GROUP, "session_id").agg(F.count(F.lit(1)).alias("n"))
                   .groupBy(*GROUP).agg(
                       F.count(F.lit(1)).alias("sessions"),
                       F.round(F.avg("n"), 3).alias("turns_per_session_avg"),
                       F.percentile_approx("n", [0.5, 0.95], PCT_ACCURACY).alias("_tps")))

    return (
        per_turn.join(per_session, on=GROUP, how="inner")
        .join(F.broadcast(agents), on=["agent_id", "release_version"], how="left")
        .join(F.broadcast(tenants), on="tenant_id", how="left")
        .withColumn("cost_usd_known", F.round(F.col("_cost").cast("double"), 6))
        .withColumn("cost_per_priced_turn",
                    F.when(F.col("priced_turns") > 0,
                           F.round(F.col("_cost").cast("double") / F.col("priced_turns"), 6)))
        .withColumn("unpriced_share", F.round((F.col("turns") - F.col("priced_turns")) / F.col("turns"), 4))
        .select(
            "tenant_id", "tenant_name", "plan_tier", "agent_id", "release_version",
            "agent_name", "agent_type", "models", "sessions", "turns",
            "turns_per_session_avg",
            F.col("_tps")[0].alias("turns_per_session_p50"),
            F.col("_tps")[1].alias("turns_per_session_p95"),
            "tokens_in_total", "tokens_out_total",
            F.col("_tin")[0].alias("tokens_in_p50"), F.col("_tin")[1].alias("tokens_in_p95"),
            F.col("_tout")[0].alias("tokens_out_p50"), F.col("_tout")[1].alias("tokens_out_p95"),
            "cost_usd_known", "priced_turns", "cost_per_priced_turn",
            "unpriced_model_turns", "missing_token_turns", "unpriced_share",
        )
        .orderBy(*GROUP)
    )



# SQL 1: p95 needs at least 25 sessions beyond it to be stable: 25 / 0.05 = 500.
MIN_SESSIONS_SQL1 = 500

SQL1 = """
WITH per_agent AS (
    SELECT agent_id, tenant_id,
           count(*)                                      AS sessions,
           count(DISTINCT release_version)               AS versions,
           percentile_approx(duration_s, 0.5, {acc})     AS p50_duration_s,
           percentile_approx(duration_s, 0.95, {acc})    AS p95_duration_s,
           round(avg(duration_s), 3)                     AS mean_duration_s
    FROM fact_session
    WHERE is_terminal AND duration_s IS NOT NULL
    GROUP BY agent_id, tenant_id
    HAVING count(*) >= {min_sessions}
),
agents AS (
    SELECT agent_id, max(agent_name) AS agent_name, max(agent_type) AS agent_type
    FROM dim_agent
    GROUP BY agent_id
),
ranked AS (
    SELECT p.*, a.agent_name, a.agent_type,
           ROW_NUMBER() OVER (ORDER BY p.p95_duration_s DESC, p.sessions DESC, p.agent_id) AS rank
    FROM per_agent p
    LEFT JOIN agents a ON a.agent_id = p.agent_id
)
SELECT rank, agent_id, agent_name, agent_type, tenant_id, versions, sessions,
       round(p50_duration_s, 3) AS p50_duration_s,
       round(p95_duration_s, 3) AS p95_duration_s,
       mean_duration_s,
       round(p95_duration_s / p50_duration_s, 3) AS p95_over_p50
FROM ranked
WHERE rank <= 5
ORDER BY rank
"""


def _views(spark: SparkSession, names: list[str]) -> None:
    """Register warehouse tables as Spark SQL views under their own names."""
    for name in names:
        read_table(spark, name).createOrReplaceTempView(name)


def top_agents_by_p95_duration(spark: SparkSession,
                               min_sessions: int = MIN_SESSIONS_SQL1) -> DataFrame:
    """SQL 1. Top five agents by p95 session duration, with a minimum session threshold.

    Population: terminal sessions with a derived duration (the same filter as
    DF 2 and metric 2). Grain: agent_id, since the question ranks agents, and per
    version one agent could take several places. Ties: p95, then sessions,
    then agent_id, so the order is the same on every run."""
    _views(spark, ["fact_session", "dim_agent"])
    return spark.sql(SQL1.format(acc=PCT_ACCURACY, min_sessions=min_sessions))



# SQL 3: same stability rule as SQL 1, applied to the judged calls in one week.
MIN_JUDGED_SQL3 = 500

SQL3 = """
WITH weekly AS (
    SELECT c.agent_id, c.release_version, d.iso_year_week,
           CAST(date_trunc('week', min(d.full_date)) AS DATE)          AS week_start,
           count(DISTINCT d.full_date)                                AS days,
           count(c.is_policy_violation)                               AS judged,
           sum(CASE WHEN c.is_policy_violation THEN 1 ELSE 0 END)     AS violations
    FROM fact_tool_call c
    JOIN dim_date d ON d.date_key = c.date_key
    GROUP BY c.agent_id, c.release_version, d.iso_year_week
),
eligible AS (
    SELECT *, violations / judged AS rate
    FROM weekly
    WHERE days = 7 AND judged >= {min_judged}
),
wow AS (
    SELECT e.*,
           LAG(iso_year_week) OVER w AS prev_week,
           LAG(week_start)    OVER w AS prev_week_start,
           LAG(rate)          OVER w AS prev_rate,
           LAG(judged)        OVER w AS prev_judged
    FROM eligible e
    WINDOW w AS (PARTITION BY agent_id, release_version ORDER BY week_start)
),
increases AS (
    SELECT *, rate - prev_rate AS increase
    FROM wow
    WHERE prev_rate IS NOT NULL AND datediff(week_start, prev_week_start) = 7
),
best AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY agent_id, release_version
                                 ORDER BY increase DESC, week_start) AS rn
    FROM increases
)
SELECT ROW_NUMBER() OVER (ORDER BY increase DESC, agent_id, release_version) AS rank,
       agent_id, release_version,
       prev_week, iso_year_week AS week,
       prev_judged, round(prev_rate, 6) AS prev_violation_rate,
       judged, violations, round(rate, 6) AS violation_rate,
       round(increase * 100, 3) AS increase_pp
FROM best
WHERE rn = 1
ORDER BY rank
"""


def largest_wow_violation_increase(spark: SparkSession,
                                   min_judged: int = MIN_JUDGED_SQL3) -> DataFrame:
    """SQL 3. Agent versions with the largest week-over-week violation-rate increase.

    Rate = violations / judged tool calls (metric 3; unknown excluded). Weeks are
    ISO weeks from dim_date; only complete weeks (7 days) with >= min_judged judged
    calls are compared, and only with the calendar week right before (7 days
    apart). Increase in percentage points. One row per version: its largest increase."""
    _views(spark, ["fact_tool_call", "dim_date"])
    return spark.sql(SQL3.format(min_judged=min_judged))



def run_hesham(spark: SparkSession, *, persist: bool = True) -> dict[str, int]:
    """Run DF 3, SQL 1 and SQL 3 and write each as a named PostgreSQL table."""
    produced = {
        "df3_token_cost_turn_distribution": token_cost_turn_distribution(spark),
        "sql1_top_agents_p95_duration": top_agents_by_p95_duration(spark),
        "sql3_wow_violation_increase": largest_wow_violation_increase(spark),
    }
    return {name: (save_result(frame, name) if persist else frame.count())
            for name, frame in produced.items()}


if __name__ == "__main__":
    from kestrel.spark.session import get_spark, stop_spark

    spark = get_spark()
    try:
        for table, rows in run_hesham(spark).items():
            print(f"{table:<40} {rows:>6,} rows")
    finally:
        stop_spark()