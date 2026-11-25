"""Print the physical plan for DF 1 and measure the response to the skew.

Owner: Ghaydaa (Team Lead). Produces everything quoted in
kestrel/spark/explain_notes.md, so the write-up can be re-checked rather than
taken on trust.

    python scripts/explain_plan.py              # on Linux / in the container
    docker compose --profile spark run --rm spark python scripts/explain_plan.py

Four sections:

    1  DF 1's final physical plan
    2  the same plan with adaptive skew-join handling off
    3  how rows land across partitions when the shuffle key is skewed,
       with and without salting
    4  whether Spark's automatic skew-join split engages on this data

Nothing is written to the database; this only reads the warehouse Parquet.
"""
from __future__ import annotations

import contextlib
import io
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import functions as F

from kestrel.spark.analyses_df import daily_session_volume_and_violation_rate
from kestrel.spark.session import get_spark, read_table, stop_spark

RULE = "=" * 78


def finalised_plan(df, mode: str = "simple") -> str:
    """The plan Spark actually ran, not the one it first drew up.

    df.explain() before execution reports `isFinalPlan=false`, because with
    adaptive query execution the real plan is only settled once Spark has seen
    the size of each shuffle. collect() runs this DataFrame's own plan and
    keeps the same QueryExecution, so the explain that follows reports
    `isFinalPlan=true` and both the initial and final trees.

    count() would NOT do: it replaces the projection with a count aggregate,
    so it runs a different plan and leaves this one unexecuted.
    """
    df.collect()
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        df.explain(mode=mode)
    return buffer.getvalue()


def _without_ids(plan: str) -> str:
    """Strip the counters that change on every run, so two plans can be compared."""
    return re.sub(r"plan_id=\d+", "plan_id=x", re.sub(r"#\d+L?", "#x", plan))


def partition_sizes(df) -> list[int]:
    """Rows per partition, biggest first. The biggest one sets the stage's runtime."""
    rows = (df.withColumn("_p", F.spark_partition_id())
              .groupBy("_p").count()
              .orderBy(F.col("count").desc())
              .collect())
    return [r["count"] for r in rows]


def section_1_and_2(spark) -> None:
    print(RULE, "\n1. DF 1 - final physical plan\n", RULE, sep="")
    print(finalised_plan(daily_session_volume_and_violation_rate(spark)))

    print(RULE, "\n2. The same plan with adaptive skew-join handling off\n", RULE, sep="")
    conf = spark.conf
    conf.set("spark.sql.adaptive.skewJoin.enabled", "false")
    off = _without_ids(finalised_plan(daily_session_volume_and_violation_rate(spark)))
    conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    on = _without_ids(finalised_plan(daily_session_volume_and_violation_rate(spark)))
    print(f"plan identical with skewJoin on and off: {off == on}")


def section_3(spark) -> None:
    print("\n", RULE, "\n3. Partitioning on the skewed key (tenant_id), 8 partitions\n",
          RULE, sep="")
    sessions = read_table(spark, "fact_session").select("session_id", "tenant_id")

    plain = partition_sizes(sessions.repartition(8, F.col("tenant_id")))
    print(f"no salt  non-empty {len(plain)}/8  biggest {max(plain):>7,}   "
          f"{[f'{n:,}' for n in plain]}")

    for n in (2, 4, 8, 16):
        salted = sessions.withColumn("_salt", (F.rand(seed=42) * n).cast("int"))
        sizes = partition_sizes(salted.repartition(8, F.col("tenant_id"), F.col("_salt")))
        drop = 100 * (max(plain) - max(sizes)) / max(plain)
        print(f"salt {n:<3} non-empty {len(sizes)}/8  biggest {max(sizes):>7,}   "
              f"({drop:+.0f}% on the biggest partition)")


def section_4(spark) -> None:
    print("\n", RULE, "\n4. Does Spark's automatic skew-join split engage here?\n",
          RULE, sep="")
    conf = spark.conf
    sessions = read_table(spark, "fact_session").select("session_id", "tenant_id")
    calls = read_table(spark, "fact_tool_call").select("tenant_id")
    per_tenant = calls.groupBy("tenant_id").agg(F.count(F.lit(1)).alias("calls"))

    print("map-side partitions:", {
        name: read_table(spark, name).rdd.getNumPartitions()
        for name in ("fact_session", "fact_tool_call")})

    conf.set("spark.sql.autoBroadcastJoinThreshold", -1)   # force a sort-merge join
    conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    settings = [("256MB", "5", "64MB", "false"),     # Spark's defaults
                ("1KB", "1", "16KB", "false"),       # absurdly eager
                ("1KB", "1", "16KB", "true")]        # and forced
    for threshold, factor, advisory, force in settings:
        conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", threshold)
        conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", factor)
        conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", advisory)
        conf.set("spark.sql.adaptive.forceOptimizeSkewedJoin", force)
        plan = finalised_plan(sessions.join(per_tenant, on="tenant_id", how="inner"))
        print(f"threshold={threshold:<6} factor={factor} advisory={advisory:<6} "
              f"force={force:<5} -> split applied: {'skew' in plan.lower()}")


def main() -> int:
    spark = get_spark()
    try:
        section_1_and_2(spark)
        section_3(spark)
        section_4(spark)
    finally:
        stop_spark()
    return 0


if __name__ == "__main__":
    sys.exit(main())
