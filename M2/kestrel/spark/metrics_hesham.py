"""Metrics 3, 6 and 11 (Mariam Hesham), computed in Spark from the warehouse.

Owner: Mariam Hesham. Same row shape as metrics.py (metric, value, numerator,
denominator, policy), so metrics.to_markdown can print all eleven together.
Every value here was measured first on the M1 data and recorded in
docs/data_dictionary.md section 5; the Spark values must match them."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kestrel.spark.metrics import _pct, _row, _table_or_none
from kestrel.spark.session import read_table, save_result

LATE = ("Late-event policy: late-accepted rows are included; lateness only delays "
        "ingest_time and does not change what happened.")


# ------------------------------------------------------------------ Metric 3
def metric_3_violation_rates(spark: SparkSession) -> list[dict]:
    """Tool-policy violation rate (fact_tool_call) and egress-violation rate
    (fact_network_flow), each against the policy version in force at event_time."""
    c = read_table(spark, "fact_tool_call").agg(
        F.count(F.lit(1)).alias("total"),
        F.count("is_policy_violation").alias("judged"),
        F.sum(F.when(F.col("is_policy_violation"), 1).otherwise(0)).alias("viol"),
    ).collect()[0]
    total, judged, viol = c["total"], c["judged"], int(c["viol"] or 0)
    tool_policy = (
        f"Denominator: judged tool calls ({judged:,}), i.e. violation or compliant. "
        f"Population: all {total:,} tool calls; the {total - judged:,} with no policy version "
        "in force (all agent ag_019, whose sandbox profile does not exist) are unknown and "
        "excluded, then reported; counting them as compliant (3a') understates the rate. "
        "Violation = tool_id not in the allowed tools of the version valid at event_time. "
        f"{LATE} Null policy: is_policy_violation NULL = unknown, never false.")
    rows = [
        _row("3a. tool-policy violation rate %", _pct(viol, judged), viol, judged, tool_policy),
        _row("3a'. same, unknown counted as compliant (effect only)",
             _pct(viol, total), viol, total, tool_policy),
    ]

    flows = _table_or_none(spark, "fact_network_flow")
    col = None if flows is None else next(
        (x for x in ("is_egress_violation", "is_policy_violation") if x in flows.columns), None)
    if col is None:
        rows.append(_row("3b. egress-violation rate %", None, None, None,
                         "Pending: needs fact_network_flow (Mariam Nehad) in the warehouse export. "
                         "Expected from the M1 data: 7,458 / 42,308 = 17.63%."))
    else:
        f = flows.agg(F.count(F.lit(1)).alias("total"), F.count(col).alias("judged"),
                      F.sum(F.when(F.col(col), 1).otherwise(0)).alias("viol")).collect()[0]
        fj, fv = f["judged"], int(f["viol"] or 0)
        rows.append(_row("3b. egress-violation rate %", _pct(fv, fj), fv, fj,
                         f"Denominator: judged flows ({fj:,} of {f['total']:,}). Violation if the "
                         "version has no network block, the port is in denied_ports, or the host "
                         "matches no allowlist pattern (fnmatch; '*.d' = subdomains only). "
                         f"{LATE} Null policy: unknown excluded and reported."))
    return rows


# ------------------------------------------------------------------ Metric 6
def metric_6_tool_failure_and_retry(spark: SparkSession) -> list[dict]:
    """Failed / completed attempts, and attempts with retry_number > 0 / all."""
    c = read_table(spark, "fact_tool_call").agg(
        F.count(F.lit(1)).alias("total"),
        *[F.sum(F.when(F.col("status") == s, 1).otherwise(0)).alias(s)
          for s in ("success", "failure", "timeout", "denied")],
        F.sum(F.when(F.col("retry_number") > 0, 1).otherwise(0)).alias("retries"),
    ).collect()[0]
    total, ok, fail, tout, den, retries = (int(c[k] or 0) for k in
                                           ("total", "success", "failure", "timeout", "denied", "retries"))
    ran, failed = ok + fail + tout, fail + tout
    policy = (
        f"Failed = status failure or timeout (the tool ran but delivered nothing). Completed "
        f"attempts = success + failure + timeout ({ran:,}), the calls that actually ran. 'denied' "
        f"({den:,}) is its own category: the sandbox blocked the call before it ran, and denied "
        "calls are never retried. Retry rate = retry_number > 0 over all attempts, denied "
        f"included. Population: all {total:,} tool calls. {LATE} Null policy: no status or "
        "retry_number is missing.")
    return [
        _row("6a. tool failure rate %", _pct(failed, ran), failed, ran, policy),
        _row("6a'. same, denied counted as failure (effect only)",
             _pct(failed + den, total), failed + den, total, policy),
        _row("6b. denied rate %", _pct(den, total), den, total, policy),
        _row("6c. retry rate %", _pct(retries, total), retries, total, policy),
    ]


# ----------------------------------------------------------------- Metric 11
def _prices(spark: SparkSession):
    """The cleaned model_pricing.csv (M1 reference.load_model_pricing) as a tiny
    Spark table: one row per model and validity window."""
    from kestrel import reference
    from kestrel.common import RAW_DIR

    p, _ = reference.load_model_pricing(RAW_DIR / "model_pricing.csv")
    naive = lambda s: s.dt.tz_convert("UTC").dt.tz_localize(None)
    rows = [(m, f.to_pydatetime(), (None if t is None or str(t) == "NaT" else t.to_pydatetime()),
             (None if v != v else float(v)))
            for m, f, t, v in zip(p["model_id"], naive(p["effective_from_utc"]),
                                  naive(p["effective_end_utc"]), p["input_price_per_1k"])]
    return spark.createDataFrame(
        rows, "model_id string, eff_from timestamp, eff_to timestamp, in_price double")


def metric_11_llm_cost(spark: SparkSession) -> list[dict]:
    """Estimated LLM cost at the price effective at turn time, null policy declared,
    and the effect of the zero policy shown."""
    turns = read_table(spark, "fact_prompt_turn")
    c = turns.agg(
        F.count(F.lit(1)).alias("turns"),
        F.count("cost_usd").alias("priced"),
        F.sum("cost_usd").cast("double").alias("cost"),
        F.sum(F.when(F.col("cost_flag").rlike("missing_price|no_effective_price"), 1)
              .otherwise(0)).alias("unpriced_model"),
        F.sum(F.when(F.col("cost_flag").contains("missing_tokens"), 1).otherwise(0)).alias("missing_tokens"),
    ).collect()[0]
    turns_n, priced, cost = c["turns"], c["priced"], round(float(c["cost"]), 6)

    # zero policy: a priced model, output tokens missing -> charge the input tokens only
    only_tokens = turns.filter(F.col("cost_flag") == "missing_tokens")
    p = _prices(spark)
    extra = (only_tokens.join(F.broadcast(p), on="model_id", how="inner")
             .filter((F.col("event_time_utc") >= F.col("eff_from"))
                     & (F.col("eff_to").isNull() | (F.col("event_time_utc") < F.col("eff_to"))))
             .agg(F.sum(F.col("tokens_in") / 1000 * F.col("in_price")).alias("x"))
             .collect()[0]["x"]) or 0.0
    cost_zero = round(cost + float(extra), 6)

    policy = (
        "(tokens_in/1000 x input price) + (tokens_out/1000 x output price), price joined on "
        "model_id with event_time in [effective_from, effective_to). USD, 6 decimals. "
        f"Null policy (declared): null-excluded - a turn with a missing token count has no cost "
        f"({c['missing_tokens']:,} turns), and 11d shows the zero policy for comparison. "
        f"{c['unpriced_model']:,} turns cannot be priced under either policy: mdl_kst_nano_1 has a "
        "price row with empty prices (H-11) or none yet (H-13); it is used only by agents ag_008 "
        "(tn_003) and ag_031 (tn_005). They are reported, never set to zero or given an invented "
        f"price. Population: all {turns_n:,} prompt turns. {LATE} Reasons per turn: "
        "fact_prompt_turn.cost_flag.")
    return [
        _row("11a. estimated LLM cost USD (known, null policy)", cost, priced, turns_n, policy),
        _row("11b. turns without a cost", turns_n - priced, turns_n - priced, turns_n, policy),
        _row("11c. of which unpriced model (nano)", c["unpriced_model"], None, None, policy),
        _row("11d. cost USD under the zero policy (effect only)", cost_zero, None, None, policy),
        _row("11e. zero minus null USD", round(cost_zero - cost, 6), None, None, policy),
    ]


# ------------------------------------------------------------------ together
def compute_hesham(spark: SparkSession) -> list[dict]:
    """Metrics 3, 6 and 11, in order."""
    return (metric_3_violation_rates(spark)
            + metric_6_tool_failure_and_retry(spark)
            + metric_11_llm_cost(spark))


def main(spark: SparkSession, *, persist: bool = True) -> list[dict]:
    rows = compute_hesham(spark)
    if persist:
        import pandas as pd
        save_result(pd.DataFrame(rows), "metrics_hesham")
    return rows


if __name__ == "__main__":
    from kestrel.spark.session import get_spark, stop_spark

    spark = get_spark()
    try:
        for row in main(spark):
            v = "pending" if row["value"] is None else row["value"]
            print(f"{row['metric']:<56} {v}   ({row['numerator']} / {row['denominator']})")
    finally:
        stop_spark()