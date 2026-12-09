"""incident_labels.csv: the ONE place it is read, and only to score the rule.

Owner: Mariam Nehad.

The labels are held-out truth (Dataset Description 3.10). They are never a
feature: kestrel/spark/detection.py builds and freezes the rule without them, and
tests/test_detection_rule.py fails if detection.py ever imports this module or
names the file. Metric 10 and SQL 5 call score() on the frozen predictions.

Two declarations made BEFORE scoring, because both change the numbers:

  1. What counts as positive. Primary: confirmed_rogue only. Also reported:
     confirmed_rogue OR suspicious ("lenient"). benign is always negative.
  2. The denominator. Only labelled sessions: precision and recall are
     undefined for the ~94% of sessions nobody labelled, so an unlabelled
     session is neither a true nor a false anything. A labelled session that
     is not in fact_session (rejected in M1) cannot be predicted and is
     counted and reported, not silently dropped.

Precision and recall are reported separately, never accuracy: rogue sessions
are rare, so "everything benign" would score high accuracy and find nothing.
"""
from __future__ import annotations

from pathlib import Path
from typing import Optional

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kestrel.common import RAW_DIR

LABELS_FILE = "incident_labels.csv"
LABEL_VALUES = {"benign", "suspicious", "confirmed_rogue"}
POSITIVE = {
    "strict": ["confirmed_rogue"],                    # primary
    "lenient": ["confirmed_rogue", "suspicious"],     # also reported
}


def read_labels(spark: SparkSession, raw_dir: Optional[Path] = None) -> DataFrame:
    """session_id, label (normalised to lower case), one row per session."""
    path = (Path(raw_dir) if raw_dir else RAW_DIR) / LABELS_FILE
    pdf = pd.read_csv(path, dtype=str)[["session_id", "label"]]
    pdf["session_id"] = pdf["session_id"].str.strip()
    pdf["label"] = pdf["label"].str.strip().str.lower()
    unknown = set(pdf["label"].dropna()) - LABEL_VALUES
    if unknown:
        raise ValueError(f"{LABELS_FILE}: unexpected label values {sorted(unknown)}")
    pdf = pdf.dropna(subset=["session_id", "label"]).drop_duplicates("session_id")
    return spark.createDataFrame(pdf)


def scored(predictions: DataFrame, labels: DataFrame, positive: str = "strict") -> DataFrame:
    """Labelled sessions only, with is_actual and is_rogue_predicted side by side.
    Labelled sessions missing from the predictions get is_rogue_predicted NULL."""
    return (labels.join(predictions, "session_id", "left")
            .withColumn("is_actual", F.col("label").isin(*POSITIVE[positive])))


def confusion(predictions: DataFrame, labels: DataFrame, positive: str = "strict") -> dict:
    """tp / fp / fn / tn over labelled sessions that could be predicted."""
    s = scored(predictions, labels, positive)
    row = s.agg(
        F.count(F.lit(1)).alias("labelled"),
        F.sum(F.col("is_rogue_predicted").isNull().cast("int")).alias("not_predictable"),
        F.sum((F.col("is_rogue_predicted") & F.col("is_actual")).cast("int")).alias("tp"),
        F.sum((F.col("is_rogue_predicted") & ~F.col("is_actual")).cast("int")).alias("fp"),
        F.sum((~F.col("is_rogue_predicted") & F.col("is_actual")).cast("int")).alias("fn"),
        F.sum((~F.col("is_rogue_predicted") & ~F.col("is_actual")).cast("int")).alias("tn"),
    ).collect()[0]
    return {k: int(row[k] or 0) for k in row.asDict()}


def precision_recall(tp: int, fp: int, fn: int) -> tuple[Optional[float], Optional[float]]:
    """In percent, 2 decimals; None when undefined (nothing predicted / no positives)."""
    precision = round(100 * tp / (tp + fp), 2) if tp + fp else None
    recall = round(100 * tp / (tp + fn), 2) if tp + fn else None
    return precision, recall
