"""The stream parser and the batch parser must never disagree.

A record that arrives on Kafka and the same record read from the parquet have
to end up with the same UTC timestamp and the same quality flag. If these two
functions drift apart, stream rows and batch rows stop being comparable in the
warehouse and the rejected-record counts stop meaning anything.

This is a differential test: it runs both parsers over the same inputs and
asserts they agree, rather than asserting what either one returns. That way it
keeps working if the team later discovers a new timestamp shape - you fix
parse_event_time, and this test tells you if you forgot parse_event_time_one.
"""
import pandas as pd
import pytest

from kestrel.activity import (
    SHAPE_QUALITY_FLAG, parse_event_time, parse_event_time_one,
)

CASES = [
    # --- shapes M1 found in agent_activity.parquet (findings L-07 to L-09) ---
    "2026-02-26T12:12:16.922Z",       # iso, the canonical shape
    "2026-04-01T00:04:23.595Z",       # iso, inside the stream's half hour
    "2026-03-14T09:22:01Z",           # iso, no fractional seconds
    "2026-03-14T09:22:01.1Z",         # iso, one decimal place
    "2026-03-14T09:22:01+02:00",      # iso with a positive offset
    "2026-03-14T09:22:01-05:00",      # iso with a negative offset
    "1772435438897",                  # epoch_ms -> ts_epoch_ms
    "1775001863595",                  # epoch_ms, April 1
    "28/02/2026 11:24:43",            # dmy -> ts_dmy_format, read as UTC
    "01/04/2026 00:04:23",            # dmy, day-first (NOT 4 January)
    "31/01/2026 23:59:59",            # dmy, first day of the data

    # --- things that must be refused as MALFORMED_TIMESTAMP ---
    "2026-02-30T12:00:00Z",           # right shape, not a real date
    "32/01/2026 10:00:00",            # impossible day
    "2026-13-01T00:00:00Z",           # impossible month
    "2026-03-14T09:22:01+0200",       # offset without a colon: M1 refuses it
    "2026-03-14T09:22:01",            # ISO with no offset at all
    "2026-03-14 09:22:01",            # space instead of T
    "177243543889",                   # 12 digits, not epoch_ms
    "17724354388971",                 # 14 digits, not epoch_ms
    "not-a-time",
    "",
    "   ",
    None,
]


@pytest.mark.parametrize("raw", CASES, ids=lambda v: repr(v)[:28])
def test_scalar_parser_agrees_with_the_batch_parser(raw):
    batch_values, batch_shapes = parse_event_time(pd.Series([raw], dtype="object"))
    batch_value = batch_values.iloc[0]
    batch_shape = batch_shapes.iloc[0]

    scalar_value, scalar_shape = parse_event_time_one(raw)

    assert scalar_shape == batch_shape, f"shape differs for {raw!r}"
    if pd.isna(batch_value):
        assert scalar_value is None, f"batch refused {raw!r} but the stream kept it"
    else:
        assert scalar_value == batch_value.to_pydatetime(), f"time differs for {raw!r}"


def test_day_first_is_not_month_first():
    # 01/04/2026 is 1 April, not 4 January. Getting this backwards would move
    # 387 batch rows by three months and nobody would notice until the p95s
    # came out wrong.
    value, shape = parse_event_time_one("01/04/2026 00:04:23")
    assert shape == "dmy"
    assert (value.month, value.day) == (4, 1)


def test_every_non_iso_shape_has_a_quality_flag():
    # The consumer must tag stream rows the way the batch pipeline tags parquet
    # rows, or the same record carries different quality_flags by arrival route.
    assert SHAPE_QUALITY_FLAG["epoch_ms"] == "ts_epoch_ms"
    assert SHAPE_QUALITY_FLAG["dmy"] == "ts_dmy_format"
    # iso is the expected shape and earns no flag; invalid is rejected outright
    assert "iso" not in SHAPE_QUALITY_FLAG
    assert "invalid" not in SHAPE_QUALITY_FLAG


def test_booleans_are_refused_rather_than_coerced():
    # True would otherwise stringify and fall through the shape checks
    assert parse_event_time_one(True) == (None, "invalid")
    assert parse_event_time_one(False) == (None, "invalid")
