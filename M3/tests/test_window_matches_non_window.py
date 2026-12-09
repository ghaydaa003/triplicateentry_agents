"""BONUS (+1): DF 4's window version checked against a version with no windows.

Owner: Ghaydaa (Team Lead). The brief's bonus asks for "one Spark analysis done
with a window function and checked against a non-window version". DF 4 is the
analysis Appendix C marks "(window)", and this is the check.

Why it is worth a test rather than a paragraph. The four windowed columns in
session_escalation_chain fail quietly when they fail at all: a lag that reaches
across a session boundary because the partition key was wrong, an off-by-one in
row_number, a tie ordered differently on each run. Every one of those produces
numbers that look reasonable. The only way to find them is to compute the same
answer by a route that shares no code with the first, which is what
session_escalation_chain_without_windows does - counting predecessors with a
self-join, and reaching the previous row by joining on violation_seq - 1.

exceptAll, not except: it keeps duplicates, so two rows that should be distinct
and have collapsed into one are caught. subtract/except would silently forgive
exactly the kind of duplicate a bad window frame produces.

Needs the warehouse exported to Parquet (scripts/build_warehouse.py). Skips
rather than fails without it. Takes around a minute: it starts Spark and runs
both implementations over all 6,583 violating calls, which is the point - the
comparison is over every row, not a sample.
"""
from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from kestrel.spark.analyses_df import (CHAIN_COMPARED_COLUMNS,
                                       session_escalation_chain,
                                       session_escalation_chain_without_windows)
from kestrel.spark.session import WAREHOUSE_PARQUET


@pytest.fixture(scope="module")
def spark():
    for table in ("fact_tool_call", "fact_session", "dim_tool"):
        if not (WAREHOUSE_PARQUET / table).exists():
            pytest.skip(f"{WAREHOUSE_PARQUET / table} is missing. "
                        "Run scripts/build_warehouse.py first.")
    from kestrel.spark.session import get_spark, stop_spark
    session = get_spark()
    yield session
    stop_spark()


@pytest.fixture(scope="module")
def chains(spark):
    windowed = session_escalation_chain(spark).select(*CHAIN_COMPARED_COLUMNS).cache()
    plain = session_escalation_chain_without_windows(spark).select(
        *CHAIN_COMPARED_COLUMNS).cache()
    windowed.count(), plain.count()          # materialise both once
    return windowed, plain


def test_same_number_of_rows(chains):
    windowed, plain = chains
    assert windowed.count() == plain.count(), (
        f"row counts differ: window {windowed.count()}, "
        f"non-window {plain.count()}")


def test_every_row_matches(chains):
    """The whole comparison, both directions, over every row."""
    windowed, plain = chains

    missing_from_plain = windowed.exceptAll(plain)
    missing_from_windowed = plain.exceptAll(windowed)
    extra_w = missing_from_plain.count()
    extra_p = missing_from_windowed.count()

    if extra_w or extra_p:
        print("\nrows the window version has and the non-window version does not:")
        missing_from_plain.orderBy("session_id", "violation_seq").show(10, False)
        print("rows the non-window version has and the window version does not:")
        missing_from_windowed.orderBy("session_id", "violation_seq").show(10, False)

    assert (extra_w, extra_p) == (0, 0), (
        f"{extra_w} row(s) only in the window version, "
        f"{extra_p} only in the non-window version")


def test_the_comparison_can_actually_fail(chains):
    """Guard against a check that passes because it compares nothing.

    A test asserting two things are equal is worthless if it would also pass
    when they are not. One row of the non-window result is perturbed here and
    the same comparison is asserted to notice.
    """
    from pyspark.sql import functions as F

    windowed, plain = chains
    broken = plain.withColumn(
        "violation_seq",
        F.when(F.col("violation_seq") == 1, F.lit(99))
         .otherwise(F.col("violation_seq")))

    assert windowed.exceptAll(broken).count() > 0, (
        "the comparison did not notice a deliberately corrupted row, so it "
        "proves nothing about the uncorrupted ones")
