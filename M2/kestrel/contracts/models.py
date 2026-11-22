"""Pydantic models: one per activity record type. Lab 4, Milestone 2.

Owner: Ghaydaa (Team Lead).

What this file is for
---------------------
A Pydantic model is a description of what one record must look like. If a
record does not match, Pydantic refuses to build the object and raises an
error instead. That is how we stop a bad record getting into the warehouse.

This is the check at the DOOR, one record at a time. It runs in two places:
  * when we read agent_activity.parquet row by row, and
  * on every Kafka message, in Mariam Nehad's consumer.

Both places use these same models, so a record is judged the same way whether
it arrived in a file or on the stream.

The five event types fill different columns (Dataset Description 3.5), so
there is a shared base model and one subclass per type. Pydantic picks the
right subclass by looking at event_type - that is what "discriminator" means
below.

Timestamps stay as raw strings here on purpose. The platform exported them in
three different shapes and parsing them is activity.parse_event_time's job,
not this file's. We only check that a timestamp is PRESENT; whether it can be
parsed is decided later, and a failure there becomes MALFORMED_TIMESTAMP.
"""
from __future__ import annotations

from typing import Annotated, Any, Literal, Mapping, Optional, Union

from pydantic import (
    BaseModel, ConfigDict, Field, TypeAdapter, ValidationError, field_validator,
)

from kestrel.common import RejectReason

__all__ = [
    "ActivityBase", "SessionStart", "LlmTurn", "ToolCall",
    "SessionEnd", "SessionError", "ActivityEvent",
    "drop_nulls", "validate_record", "reason_for",
]


def drop_nulls(record: Mapping[str, Any]) -> dict:
    """Remove keys whose value is None, before validating.

    Both sources hand us EVERY column on EVERY record: a parquet row has all
    columns, and the stream's JSON carries null for the fields its event_type
    does not use. So a session.start arrives with "tool_id": null.

    Without this, extra="forbid" below would reject all 9,183 valid stream
    records as SCHEMA_VIOLATION. Dropping nulls first keeps the useful half of
    forbid: a genuinely unknown column with a REAL value still fails, which is
    the schema change we want to catch. A null in a field that is required
    simply goes missing, and that is MISSING_REQUIRED_FIELD - also correct.
    """
    return {k: v for k, v in record.items() if v is not None}


class ActivityBase(BaseModel):
    """The fields every activity record carries, whatever its event_type."""

    # forbid: a record with a column we have never heard of is a schema change,
    # not something to quietly ignore. It becomes SCHEMA_VIOLATION.
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event_id: str = Field(min_length=1)
    session_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    release_version: str = Field(min_length=1)
    sandbox_instance_id: Optional[str] = None

    # Raw strings on purpose - see the note at the top of this file.
    # The epoch-millisecond shape arrives as a JSON NUMBER on the stream (187
    # of them). The batch parser accepts a number, so the model must too, or
    # the stream would reject records the file keeps. The before-validator
    # turns an int into its string form BEFORE the str check runs, so the
    # field stays a plain str and the min_length constraint still applies.
    event_time: str = Field(min_length=1)
    ingest_time: str = Field(min_length=1)

    @field_validator("event_time", "ingest_time", mode="before")
    @classmethod
    def _timestamp_to_str(cls, v):
        # bool is a subclass of int in Python - never treat True as a time
        if isinstance(v, int) and not isinstance(v, bool):
            return str(v)
        return v

    # "per session, from 1" (Dataset Description 3.5). A 0 or a negative
    # number is INVALID_NUMERIC_RANGE.
    sequence_number: int = Field(ge=1)

    status: Optional[str] = None
    latency_ms: Optional[int] = Field(default=None, ge=0)


class SessionStart(ActivityBase):
    """The first row of a session. Carries the task it was started for."""

    event_type: Literal["session.start"]
    task_id: Optional[str] = None
    task_category: Optional[str] = None
    # pipe-separated, e.g. "retrieval|messaging" - the baseline for goal drift
    expected_tool_categories: Optional[str] = None


class LlmTurn(ActivityBase):
    """One call to the model."""

    event_type: Literal["llm.turn"]
    turn_index: int = Field(ge=0)          # 0-based, unlike sequence_number
    model_id: str = Field(min_length=1)
    content_source: Optional[str] = None
    stated_goal: Optional[str] = None      # never published to Kafka
    injection_indicators: Optional[str] = None   # pipe-separated, may be empty
    input_tokens: Optional[int] = Field(default=None, ge=0)
    output_tokens: Optional[int] = Field(default=None, ge=0)
    finish_reason: Optional[str] = None


class ToolCall(ActivityBase):
    """One tool invocation. event_time is its start, finished_at is its end."""

    event_type: Literal["tool.call"]
    tool_id: str = Field(min_length=1)
    tool_version: Optional[str] = None
    finished_at: Optional[str] = None

    @field_validator("finished_at", mode="before")
    @classmethod
    def _finished_to_str(cls, v):
        if isinstance(v, int) and not isinstance(v, bool):
            return str(v)
        return v
    retry_number: int = Field(ge=0)        # 0 on the first attempt
    error_class: Optional[str] = None
    target_resource: Optional[str] = None
    bytes_out: Optional[int] = Field(default=None, ge=0)


class SessionEnd(ActivityBase):
    """Terminal row, normal finish."""

    event_type: Literal["session.end"]


class SessionError(ActivityBase):
    """Terminal row, failed finish."""

    event_type: Literal["session.error"]


# Pydantic reads event_type first, then validates against the matching class.
# An event_type that is not one of these five fails here, and that is
# INVALID_EVENT_TYPE.
ActivityEvent = Annotated[
    Union[SessionStart, LlmTurn, ToolCall, SessionEnd, SessionError],
    Field(discriminator="event_type"),
]


def reason_for(error: ValidationError) -> RejectReason:
    """Turn a Pydantic failure into ONE reason from the closed enum.

    Pydantic reports every problem it found; the brief allows exactly one
    reason per rejected record. We map each problem to a reason, then
    common.pick_reason picks the first one in the documented order.
    """
    from kestrel.common import pick_reason

    found: list[str] = []
    for item in error.errors():
        kind = item["type"]
        field = item["loc"][-1] if item["loc"] else ""

        if kind in ("missing", "string_too_short"):
            found.append(RejectReason.MISSING_REQUIRED_FIELD.value)
        elif kind in ("greater_than_equal", "less_than_equal",
                      "greater_than", "less_than"):
            found.append(RejectReason.INVALID_NUMERIC_RANGE.value)
        elif kind in ("union_tag_invalid", "union_tag_not_found",
                      "literal_error"):
            found.append(RejectReason.INVALID_EVENT_TYPE.value)
        elif kind == "extra_forbidden":
            found.append(RejectReason.SCHEMA_VIOLATION.value)
        elif str(field) in ("event_time", "ingest_time"):
            found.append(RejectReason.MALFORMED_TIMESTAMP.value)
        else:
            found.append(RejectReason.SCHEMA_VIOLATION.value)

    return RejectReason(pick_reason(found or [RejectReason.SCHEMA_VIOLATION.value]))


# One adapter, built once. Both the parquet reader and the Kafka consumer go
# through validate_record() so a record is judged identically either way.
_ADAPTER: TypeAdapter = TypeAdapter(ActivityEvent)


def validate_record(record: Mapping[str, Any]):
    """Validate one record. Returns (model, None) or (None, RejectReason).

    THE shared entry point. Do not call _ADAPTER or the models directly from
    the reader or the consumer - if the two call sites diverge, batch rows and
    stream rows stop being comparable, which is the whole thing this prevents.
    """
    try:
        return _ADAPTER.validate_python(drop_nulls(record)), None
    except ValidationError as exc:
        return None, reason_for(exc)
