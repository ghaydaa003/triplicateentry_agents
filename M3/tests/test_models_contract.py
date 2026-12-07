"""The Pydantic models must accept what the batch parser accepts.

Every record from both sources arrives FULL WIDTH: a parquet row has every
column, and the stream's JSON carries null for fields its event_type does not
use. These tests pin the three things that broke when that was not handled.
"""
import pytest

from kestrel.contracts.models import drop_nulls, validate_record

ALL_COLUMNS = (
    "event_id session_id tenant_id agent_id release_version sandbox_instance_id "
    "event_time ingest_time sequence_number event_type status latency_ms "
    "turn_index model_id content_source stated_goal injection_indicators "
    "input_tokens output_tokens finish_reason tool_id tool_version finished_at "
    "retry_number error_class target_resource bytes_out task_id task_category "
    "expected_tool_categories"
).split()


def record(**overrides):
    """A full-width record: every column present, unused ones null."""
    rec = {col: None for col in ALL_COLUMNS}
    rec.update(
        event_id="ev_1", session_id="ss_1", tenant_id="tn_001", agent_id="ag_1",
        release_version="2.2.0", sequence_number=1,
        event_time="2026-04-01T00:04:23.595Z",
        ingest_time="2026-04-01T00:04:25.000Z",
    )
    rec.update(overrides)
    return rec


@pytest.mark.parametrize("extra", [
    {"event_type": "session.start", "task_id": "tk_1"},
    {"event_type": "llm.turn", "turn_index": 0, "model_id": "m_1"},
    {"event_type": "tool.call", "tool_id": "tl_shell_exec", "retry_number": 0},
    {"event_type": "session.end"},
    {"event_type": "session.error"},
])
def test_full_width_records_are_accepted(extra):
    # Regression: extra="forbid" once rejected all 9,183 valid stream records
    # because a session.start carries "tool_id": null.
    obj, reason = validate_record(record(**extra))
    assert obj is not None, f"rejected as {reason}"


@pytest.mark.parametrize("field", ["event_time", "ingest_time"])
def test_epoch_milliseconds_arrive_as_a_number(field):
    # 187 stream records carry event_time as a JSON number, and the batch
    # parser keeps them as ts_epoch_ms. The model must not reject them.
    obj, reason = validate_record(record(event_type="session.end",
                                         **{field: 1775001863595}))
    assert obj is not None, f"rejected as {reason}"
    assert getattr(obj, field) == "1775001863595"   # normalised to a string


def test_finished_at_may_also_be_a_number():
    obj, _ = validate_record(record(event_type="tool.call", tool_id="t",
                                    retry_number=0, finished_at=1775001863595))
    assert obj is not None and obj.finished_at == "1775001863595"


def test_an_unknown_column_with_a_real_value_still_fails():
    # Dropping nulls must not cost us schema-change detection.
    obj, reason = validate_record(record(event_type="session.end", mystery="x"))
    assert obj is None and reason.value == "SCHEMA_VIOLATION"


@pytest.mark.parametrize("broken,expected", [
    ({"session_id": None}, "MISSING_REQUIRED_FIELD"),
    ({"sequence_number": 0}, "INVALID_NUMERIC_RANGE"),
    ({"event_type": "llm.chat"}, "INVALID_EVENT_TYPE"),
    ({"event_time": True}, "MALFORMED_TIMESTAMP"),
])
def test_each_break_gets_exactly_one_right_reason(broken, expected):
    base = {"event_type": "session.end"}
    base.update(broken)
    obj, reason = validate_record(record(**base))
    assert obj is None
    assert reason.value == expected


def test_drop_nulls_keeps_empty_strings():
    # injection_indicators is "" when there are none - that is a value, not a
    # null, and it must survive.
    assert drop_nulls({"a": None, "b": "", "c": 0}) == {"b": "", "c": 0}
