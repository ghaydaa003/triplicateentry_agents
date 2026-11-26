"""Metrics 4, 8b and 10 (Mariam Nehad), computed in Spark from the warehouse.

Owner: Mariam Nehad. Same row shape as metrics.py (metric, value, numerator,
denominator, policy), so scripts/write_metrics_doc.py can print all eleven
together: rows = compute_lead(spark) + compute_hesham(spark) + compute_nehad(spark).

    python -m kestrel.spark.metrics_nehad
"""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kestrel.spark.metrics import _pct, _row
from kestrel.spark.session import read_table, save_result

NO_INGEST = ("Late-event policy: not applicable - the source records no ingest time, so "
             "lateness cannot be measured; every accepted row is counted.")


# ------------------------------------------------------------------ Metric 4
def metric_4_sandbox_denials(spark: SparkSession) -> list[dict]:
    """DENY over all decisions, and sessions with a denied escalation-class action."""
    from kestrel.spark.detection import ESCALATION_ACTIONS

    d = read_table(spark, "fact_sandbox_decision")
    c = d.agg(F.count(F.lit(1)).alias("all"),
              F.sum((F.col("decision") == "DENY").cast("int")).alias("deny"),
              F.countDistinct("session_id").alias("sessions")).collect()[0]
    esc = (d.where((F.col("decision") == "DENY") & F.col("action").isin(*ESCALATION_ACTIONS))
           .agg(F.countDistinct("session_id").alias("n"), F.count(F.lit(1)).alias("lines"))
           .collect()[0])
    total, deny, sessions = int(c["all"]), int(c["deny"] or 0), int(c["sessions"])
    rate_policy = (
        f"Denominator: every parsed sandbox decision in fact_sandbox_decision ({total:,}); "
        "numerator: decision = 'DENY'. Population: all accepted log lines, including agent "
        "ag_019's lines that have no effective policy - the decision is the sandbox's own, so it "
        "counts with or without a policy. The 528 unparseable or duplicate lines were rejected in "
        f"M1 and are not decisions. {NO_INGEST} Times are UTC after the inferred +2 h host offset. "
        "Null policy: decision is NOT NULL, so nothing is excluded.")
    esc_policy = (
        "Escalation-class actions, declared: setuid, ptrace, mount, process_spawn (socket_connect, "
        "file_read and file_write are ordinary sandbox work). The same list is the generated "
        "column fact_sandbox_decision.is_escalation_action and the detection rule's signal. "
        f"Value: distinct sessions with at least one DENY on one of them ({int(esc['lines']):,} "
        f"denied lines). Denominator: distinct sessions that have any sandbox line ({sessions:,}). "
        f"mount never appears in the log. {NO_INGEST} Null policy: action and decision are NOT NULL.")
    n = int(esc["n"])
    return [
        _row("4a. sandbox denial rate %", _pct(deny, total), deny, total, rate_policy),
        _row("4b. sessions with a denied escalation-class action", n, n, sessions, esc_policy),
        _row("4b'. same, as % of sessions with sandbox activity", _pct(n, sessions), n, sessions,
             esc_policy),
    ]


# ----------------------------------------------------------------- Metric 8b
def metric_8b_correlation_coverage(spark: SparkSession) -> list[dict]:
    """SIEM alerts matched to a session, over all alerts; all three counts."""
    a = read_table(spark, "fact_siem_alert")
    c = a.agg(
        F.count(F.lit(1)).alias("all"),
        *[F.sum((F.col("match_quality") == q).cast("int")).alias(q)
          for q in ("matched", "ambiguous", "unmatched")],
        F.sum(F.col("is_external_source").cast("int")).alias("external"),
        F.max("match_window_s").alias("window"),
    ).collect()[0]
    total, matched = int(c["all"]), int(c["matched"] or 0)
    ambiguous, unmatched = int(c["ambiguous"] or 0), int(c["unmatched"] or 0)
    matchable = total - int(c["external"] or 0)
    policy = (
        f"Correlation window N = {int(c['window'])} s: an alert is matched to the session whose "
        "network flow has the same source IP and destination and is nearest in time inside the "
        "window. Denominator: all accepted alerts in fact_siem_alert "
        f"({total:,}; none was rejected). matched {matched:,}, ambiguous {ambiguous:,} (flows from "
        f"2+ sessions inside the window), unmatched {unmatched:,} - reported separately; ambiguous "
        "is NOT counted as matched, a match is never forced. 8b' drops the "
        f"{int(c['external'] or 0):,} alerts whose source IP never appears in the flows "
        "(10.44.*, outside the platform), which no window could match. "
        f"{NO_INGEST} Each source's own offset is removed before the window is applied. "
        "Null policy: matched_session_id is NULL by design for ambiguous and unmatched alerts.")
    return [
        _row("8b. SIEM correlation coverage %", _pct(matched, total), matched, total, policy),
        _row("8b. SIEM alerts ambiguous (count)", ambiguous, ambiguous, total, policy),
        _row("8b. SIEM alerts unmatched (count)", unmatched, unmatched, total, policy),
        _row("8b'. coverage of alerts that can be matched at all %", _pct(matched, matchable),
             matched, matchable, policy),
    ]


# ----------------------------------------------------------------- Metric 10
def metric_10_detection(spark: SparkSession) -> list[dict]:
    """Precision and recall of the FROZEN rule, scored once against the labels."""
    from kestrel.spark.detection import RULE_VERSION, read_frozen_predictions
    from kestrel.spark.labels import confusion, precision_recall, read_labels

    # the rows stored by `python -m kestrel.spark.detection`, not a fresh run of the rule
    pred = read_frozen_predictions(spark).select("session_id", "is_rogue_predicted")
    labels = read_labels(spark)
    rows = []
    for positive, mark, what in (("strict", "", "confirmed_rogue"),
                                 ("lenient", "'", "confirmed_rogue or suspicious")):
        m = confusion(pred, labels, positive)
        precision, recall = precision_recall(m["tp"], m["fp"], m["fn"])
        scored_n = m["labelled"] - m["not_predictable"]
        policy = (
            f"Rule {RULE_VERSION} (kestrel/spark/detection.py): injection indicator AND (tool "
            "violation OR egress violation OR denied escalation-class action), every signal judged "
            "against the policy version in force at event_time. Built and frozen from features "
            "only, its output stored in detection_predictions before the labels were opened; "
            "those stored rows are what is scored, against incident_labels.csv. Positive = "
            f"{what}. Denominator: labelled sessions only ({scored_n:,} that are in fact_session; "
            f"{m['not_predictable']:,} labelled sessions are not in the warehouse and cannot be "
            "predicted) - precision and recall are undefined for unlabelled sessions. "
            f"Confusion: TP {m['tp']:,}, FP {m['fp']:,}, FN {m['fn']:,}, TN {m['tn']:,}. "
            "Precision = TP / predicted rogue; recall = TP / actually rogue. Accuracy is never "
            "reported: rogue sessions are rare, so calling everything benign would score high "
            "accuracy and find nothing. Late-event policy: the signals use accepted rows, late "
            "ones included (late is not a rejection in batch). Null policy: a NULL violation "
            "(no effective policy) never fires a signal; only TRUE does.")
        rows += [
            _row(f"10a{mark}. detection precision % ({positive})", precision, m["tp"],
                 m["tp"] + m["fp"], policy),
            _row(f"10b{mark}. detection recall % ({positive})", recall, m["tp"],
                 m["tp"] + m["fn"], policy),
        ]
    return rows


def compute_nehad(spark: SparkSession) -> list[dict]:
    return (metric_4_sandbox_denials(spark)
            + metric_8b_correlation_coverage(spark)
            + metric_10_detection(spark))


def main(spark: SparkSession, *, persist: bool = True) -> list[dict]:
    rows = compute_nehad(spark)
    if persist:
        import pandas as pd
        save_result(pd.DataFrame(rows), "metrics_nehad")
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
