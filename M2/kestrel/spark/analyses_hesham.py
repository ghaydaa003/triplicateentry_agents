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