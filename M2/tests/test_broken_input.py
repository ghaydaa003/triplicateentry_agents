"""The deliberate failing run: a broken input, each break with its own reason.

The brief asks us to "show the pipeline failing on a deliberately broken
input". tests/fixtures/broken_activity.json holds 20 records: 12 valid and 8
damaged, each in a different way. This file proves the pipeline refuses all 8,
accepts the other 12, loses none, and gives each refusal EXACTLY ONE reason
from the closed enum.

Run it on its own to produce the evidence:
    pytest tests/test_broken_input.py -v
"""
import json
from pathlib import Path

import pytest

from kestrel.common import REJECTION_REASONS
from kestrel.contracts.quarantine import validate_batch

FIXTURE = Path(__file__).parent / "fixtures" / "broken_activity.json"

# Which line in the fixture is broken, and the one reason it must get.
# Line numbers are 1-based positions in the JSON array.
EXPECTED_BREAKS = {
    13: "MALFORMED_TIMESTAMP",     # event_time = "not-a-time"
    14: "MISSING_REQUIRED_FIELD",  # session_id = null
    15: "INVALID_NUMERIC_RANGE",   # sequence_number = 0, must be >= 1
    16: "INVALID_EVENT_TYPE",      # event_type = "llm.chat"
    17: "SCHEMA_VIOLATION",        # a column we have never heard of
    18: "DUPLICATE_EVENT_ID",      # ev_0012 a second time
    19: "UNKNOWN_AGENT_ID",        # ag_ghost is not in dim_agent
    20: "ORPHAN_EVENT",            # session ss_9999 has no session.start
}

KNOWN_AGENTS = {("ag_001", "2.2.0")}
KNOWN_TENANTS = {"tn_001"}


@pytest.fixture(scope="module")
def result():
    records = json.loads(FIXTURE.read_text())
    assert len(records) == 20, "fixture changed - update EXPECTED_BREAKS too"
    return validate_batch(
        records,
        source_file="broken_activity.json",
        source_format="json",
        known_agent_versions=KNOWN_AGENTS,
        known_tenants=KNOWN_TENANTS,
    )


def test_the_twelve_good_records_survive(result):
    accepted, _ = result
    assert len(accepted) == 12


def test_all_eight_breaks_are_caught(result):
    _, rejects = result
    assert len(rejects) == 8


def test_nothing_is_silently_dropped(result):
    accepted, rejects = result
    assert len(accepted) + len(rejects) == 20


@pytest.mark.parametrize("line,expected", sorted(EXPECTED_BREAKS.items()))
def test_each_break_gets_the_right_single_reason(result, line, expected):
    _, rejects = result
    row = rejects[rejects.line_number == line]
    assert len(row) == 1, f"line {line} should be rejected exactly once"
    assert row.iloc[0]["reason"] == expected


def test_every_reason_is_in_the_closed_enum(result):
    _, rejects = result
    assert set(rejects.reason) <= set(REJECTION_REASONS)


def test_exactly_one_reason_per_row(result):
    _, rejects = result
    # one row per rejected record, and reason is a single scalar, not a list
    assert rejects.line_number.is_unique
    assert rejects.reason.map(lambda r: isinstance(r, str)).all()


def test_every_reject_keeps_its_raw_payload_and_line_number(result):
    _, rejects = result
    # the brief: rejects carry their raw payload, source file and line number
    assert rejects.raw_payload.notna().all()
    assert rejects.line_number.notna().all()
    assert (rejects.source_file == "broken_activity.json").all()
    for payload in rejects.raw_payload:
        json.loads(payload)      # must still be readable


def test_eight_distinct_reasons_are_demonstrated(result):
    _, rejects = result
    assert len(set(rejects.reason)) == 8
