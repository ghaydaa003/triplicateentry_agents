"""Quarantine: the one and only way a refused record leaves the pipeline.

Owner: Ghaydaa (Team Lead).

The brief is strict about this: every rejected record carries EXACTLY ONE
reason from a closed list of eleven, and nothing is ever silently dropped.
So there is one function that builds a reject row and one that writes it, and
nobody writes to fact_rejected_record directly. If three people each invent
their own reject path, the counts stop being comparable and the marker sees it.

Two layers of check, because they catch different things:

  per record   validate_record() in contracts/models.py - a bad timestamp, a
               missing field, a number out of range, an unknown event_type.
               Sees one record, so it can never see a duplicate.

  per batch    validate_batch() below - a timestamp that will not parse, a
               duplicate event_id, an orphan event, an agent or tenant that
               does not exist. These need more than the record itself: the set
               of known keys, every other record, or the real parser.

               The timestamp one matters: the Pydantic model only checks that
               event_time is PRESENT, because parsing is activity.py's job and
               the three shapes live there. So "not-a-time" passes the model
               and is caught here, as MALFORMED_TIMESTAMP.

validate_batch runs both, in the documented precedence order, and gives each
refused record one reason.
"""
from __future__ import annotations

import json
from typing import Iterable, Mapping, Optional, Sequence

import pandas as pd

from kestrel.common import (
    FACT_REJECTED_COLUMNS, LATE_THRESHOLD_S, RejectReason, pick_reason,
)
from kestrel.activity import parse_event_time_one
from kestrel.contracts.models import validate_record

__all__ = ["reject_row", "rejects_frame", "validate_batch", "write_rejects"]


def reject_row(
    record: Mapping,
    reason: RejectReason | str,
    *,
    source_file: str,
    source_format: str,
    line_number: int,
    record_key: Optional[str] = None,
    detail: str = "",
    ingest_channel: str = "batch",
) -> dict:
    """Build one row for fact_rejected_record.

    line_number is required and must be real: the warehouse keys the table on
    (source_file, line_number), and Postgres treats NULLs as distinct, so a
    missing line number would silently defeat the idempotent upsert.
    """
    reason = RejectReason(reason)          # raises on a twelfth reason
    if line_number is None:
        raise ValueError("line_number is required - it is half the natural key")
    return {
        "source_file": source_file,
        "source_format": source_format,
        "line_number": int(line_number),
        "record_key": record_key if record_key is not None else record.get("event_id"),
        "reason": reason.value,
        "detail": detail,
        "raw_payload": json.dumps(dict(record), default=str),
        "ingest_channel": ingest_channel,
        "rejected_at_utc": pd.Timestamp.now(tz="UTC"),
    }


def rejects_frame(rows: Sequence[dict]) -> pd.DataFrame:
    """Shape reject rows into the agreed column contract."""
    if not rows:
        return pd.DataFrame(columns=FACT_REJECTED_COLUMNS)
    return pd.DataFrame(rows)[FACT_REJECTED_COLUMNS]


def validate_batch(
    records: Iterable[Mapping],
    *,
    source_file: str,
    source_format: str,
    known_agent_versions: Optional[Iterable[tuple[str, str]]] = None,
    known_tenants: Optional[Iterable[str]] = None,
    ingest_channel: str = "batch",
    first_line: int = 1,
) -> tuple[list, pd.DataFrame]:
    """Validate a batch. Returns (accepted models, rejects frame).

    Order matters and follows REASON_PRECEDENCE: when a record trips more than
    one check, pick_reason decides which single reason is reported.

    Conservation: len(accepted) + len(rejects) always equals len(records).
    """
    records = list(records)
    versions = {tuple(v) for v in (known_agent_versions or [])}
    tenants = set(known_tenants or [])

    # ---- pass 1: per-record validation, and note what we have seen ----
    parsed: list[tuple[int, Mapping, object, Optional[str]]] = []
    seen_event_ids: dict[str, int] = {}
    started_sessions: set[str] = set()

    for offset, record in enumerate(records):
        line = first_line + offset
        model, reason = validate_record(record)
        reasons: list[str] = [reason.value] if reason else []

        if model is not None:
            # the model proved event_time is there; now prove it is a time
            when, shape = parse_event_time_one(model.event_time)
            if when is None:
                reasons.append(RejectReason.MALFORMED_TIMESTAMP.value)

            if model.event_id in seen_event_ids:
                reasons.append(RejectReason.DUPLICATE_EVENT_ID.value)
            else:
                seen_event_ids[model.event_id] = line
                if model.event_type == "session.start":
                    started_sessions.add(model.session_id)

            if versions and (model.agent_id, model.release_version) not in versions:
                reasons.append(RejectReason.UNKNOWN_AGENT_ID.value)
            if tenants and model.tenant_id not in tenants:
                reasons.append(RejectReason.UNKNOWN_TENANT_ID.value)

        parsed.append((line, record, model, reasons))

    # ---- pass 2: orphans, which are only knowable once every start is seen ----
    # "ORPHAN_EVENT is any non-start event whose session has no accepted
    # session.start" - Dataset Description section 4.
    accepted, reject_rows = [], []
    for line, record, model, reasons in parsed:
        if model is not None and model.event_type != "session.start":
            if model.session_id not in started_sessions:
                reasons.append(RejectReason.ORPHAN_EVENT.value)

        if reasons:
            reject_rows.append(reject_row(
                record, pick_reason(reasons),
                source_file=source_file, source_format=source_format,
                line_number=line,
                record_key=record.get("event_id"),
                detail=("also matched: " + ", ".join(sorted(set(reasons))[1:])
                        if len(set(reasons)) > 1 else ""),
                ingest_channel=ingest_channel,
            ))
        else:
            accepted.append(model)

    rejects = rejects_frame(reject_rows)
    assert len(accepted) + len(rejects) == len(records), "conservation check failed"
    return accepted, rejects


def write_rejects(rejects: pd.DataFrame, engine) -> int:
    """Upsert reject rows into fact_rejected_record. Idempotent.

    ON CONFLICT on the natural key (source_file, line_number), so re-running
    the loader updates in place instead of inserting a second copy - which is
    what the run-twice test checks.
    """
    from sqlalchemy import text

    if len(rejects) == 0:
        return 0

    statement = text("""
        INSERT INTO fact_rejected_record (
            source_file, source_format, line_number, record_key, reason,
            detail, raw_payload, ingest_channel, rejected_at_utc)
        VALUES (
            :source_file, :source_format, :line_number, :record_key, :reason,
            :detail, :raw_payload, :ingest_channel, :rejected_at_utc)
        ON CONFLICT (source_file, line_number) DO UPDATE SET
            source_format   = EXCLUDED.source_format,
            record_key      = EXCLUDED.record_key,
            reason          = EXCLUDED.reason,
            detail          = EXCLUDED.detail,
            raw_payload     = EXCLUDED.raw_payload,
            ingest_channel  = EXCLUDED.ingest_channel,
            rejected_at_utc = EXCLUDED.rejected_at_utc
    """)
    with engine.begin() as conn:
        conn.execute(statement, rejects.to_dict("records"))
    return len(rejects)
