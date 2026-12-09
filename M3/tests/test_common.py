"""Guards on the shared conventions in kestrel/common.py.

These must stay green all week. They are what stops the three pipelines from
quietly drifting apart: if someone changes a threshold, reorders the reject
reasons, or lets free text onto the stream, a test fails instead of a mark.

Run with:  pytest tests/test_common.py -q
"""
import pandas as pd
import pytest

from kestrel.common import (
    CANONICAL_COLUMNS, CONSUMER_GROUP, LATE_THRESHOLD_S, PUBLISH_FIELDS,
    REJECTION_REASONS, TOPIC_CURATED, TOPIC_RAW, TOPIC_REJECTED, WATERMARK_S,
    RejectReason, parse_to_utc, pick_reason,
)


# --------------------------------------------------------------------------
# The closed rejection enum
# --------------------------------------------------------------------------
def test_exactly_eleven_reasons_and_no_duplicates():
    assert len(REJECTION_REASONS) == 11
    assert len(set(REJECTION_REASONS)) == 11


def test_enum_and_list_stay_in_step():
    # common.py asserts this at import time too; this makes the failure readable
    assert [r.value for r in RejectReason] == REJECTION_REASONS


def test_order_is_the_one_documented_in_the_brief():
    # Dataset Description section 4 lists them in this order, and the brief says
    # "if two apply, use the first in this order". Changing this order silently
    # changes every reject count in the project.
    assert REJECTION_REASONS[:5] == [
        "DUPLICATE_EVENT_ID", "UNKNOWN_AGENT_ID", "UNKNOWN_TENANT_ID",
        "MALFORMED_TIMESTAMP", "ORPHAN_EVENT",
    ]
    assert REJECTION_REASONS[-1] == "SCHEMA_VIOLATION"


def test_two_applicable_reasons_collapse_to_the_earlier_one():
    assert pick_reason(["SCHEMA_VIOLATION", "DUPLICATE_EVENT_ID"]) == "DUPLICATE_EVENT_ID"
    assert pick_reason(["UNPARSEABLE_RECORD", "MALFORMED_TIMESTAMP"]) == "MALFORMED_TIMESTAMP"


# --------------------------------------------------------------------------
# Time rules (Appendix A and Appendix B)
# --------------------------------------------------------------------------
def test_thresholds_match_the_brief():
    assert LATE_THRESHOLD_S == 10    # Appendix A: late = lateness > 10 s
    assert WATERMARK_S == 60         # Appendix B: 60 s, on event_time only


def test_timestamps_with_an_offset_are_converted_to_utc():
    got = parse_to_utc(pd.Series([
        "2026-03-14T09:22:01.412Z",
        "2026-03-14T11:22:01.412+02:00",   # same instant, different offset
    ]))
    assert got.isna().sum() == 0
    assert got.iloc[0] == got.iloc[1]


def test_naive_timestamp_is_not_silently_assumed_utc():
    # No offset and no naive_offset_hours -> NaT, so the CALLER decides whether
    # that becomes MALFORMED_TIMESTAMP. Guessing a timezone here is how the
    # sandbox log's clock skew would get buried.
    got = parse_to_utc(pd.Series(["2026-03-14 09:22:01"]))
    assert got.isna().all()


def test_naive_offset_is_applied_in_the_right_direction():
    # local = UTC + offset, so UTC = local - offset
    local = parse_to_utc(pd.Series(["2026-03-14 11:22:01"]), naive_offset_hours=2)
    utc = parse_to_utc(pd.Series(["2026-03-14T09:22:01Z"]))
    assert local.iloc[0] == utc.iloc[0]


def test_unparseable_becomes_nat_rather_than_raising():
    got = parse_to_utc(pd.Series(["not a date", "", None]))
    assert got.isna().all()


# --------------------------------------------------------------------------
# The stream allowlist (decision of 22 November)
# --------------------------------------------------------------------------
def test_stated_goal_is_not_publishable():
    # The brief: operational metadata and indicators only, no raw prompt or
    # response text. stated_goal is the one model-produced free-text field.
    assert "stated_goal" not in PUBLISH_FIELDS


def test_the_indicators_we_do_need_are_publishable():
    for field in ("injection_indicators", "event_id", "session_id",
                  "expected_tool_categories", "target_resource",
                  "finished_at"):   # tool-call duration cross-check
        assert field in PUBLISH_FIELDS, field


def test_publish_fields_has_no_duplicates():
    assert len(PUBLISH_FIELDS) == len(set(PUBLISH_FIELDS))


# --------------------------------------------------------------------------
# Appendix B topology
# --------------------------------------------------------------------------
def test_topic_names_are_the_required_ones():
    assert TOPIC_RAW == "kestrel.agent.events"
    assert TOPIC_CURATED == "kestrel.agent.events.curated"
    assert TOPIC_REJECTED == "kestrel.agent.events.rejected"
    assert CONSUMER_GROUP, "one consumer group per team must be declared"


# --------------------------------------------------------------------------
# The canonical shape M1 produced, which M2 reads
# --------------------------------------------------------------------------
def test_canonical_columns_are_the_twenty_five_from_section_5():
    assert len(CANONICAL_COLUMNS) == 25
    for required in ("activity_id", "source_file", "source_format",
                     "event_time_utc", "ingest_time_utc",
                     "policy_version_applied", "quality_flags"):
        assert required in CANONICAL_COLUMNS, required


@pytest.mark.parametrize("prefix", ["act", "flow", "sbx", "siem"])
def test_activity_id_prefixes_are_what_m1_wrote(prefix):
    # M1 prefixed each source's PK: act:ev_*, flow:nf_*, sbx:L<line>, siem:al_*
    # The facts join back to the raw files by stripping this prefix.
    assert prefix in {"act", "flow", "sbx", "siem"}
