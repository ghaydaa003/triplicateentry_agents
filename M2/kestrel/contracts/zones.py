"""Pandera schemas between pipeline zones: raw -> curated -> warehouse. Lab 4.

Owner: Ghaydaa (Team Lead).

Pydantic (contracts/models.py) checks ONE record at the door.
Pandera checks a WHOLE TABLE as it crosses from one zone to the next. The two
catch different things: Pydantic cannot see that an event_id is duplicated
across the file, and Pandera cannot stop a single bad Kafka message.

The milestone brief names five kinds of check, and each one below is labelled
with the kind it is, so they can be found:

  TYPE         the column is the dtype we declared
  RANGE        numbers sit inside sane bounds
  UNIQUENESS   the key really is unique
  REFERENTIAL  foreign keys resolve against the dimensions
  FRESHNESS    the data covers the window it should

Nothing here raises and loses rows. validate_zone() collects every failure,
sends the offending rows to quarantine with exactly ONE enum reason, and
returns the rows that passed.

The three zones
---------------
raw       agent_activity.parquet as exported: timestamps still strings,
          every column present, nothing resolved.
curated   the Milestone 1 canonical shape: 25 columns, UTC timestamps,
          entities resolved, policy version applied. 1,154,314 rows.
warehouse what a fact table will accept: curated, plus the foreign keys must
          actually exist in the dimensions.
"""
from __future__ import annotations

from typing import Iterable, Optional

import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors

from kestrel.common import (
    ACTIVITY_TYPES, CANONICAL_COLUMNS, FACT_REJECTED_COLUMNS, RejectReason,
)

__all__ = ["raw_activity_schema", "curated_schema", "warehouse_schema",
           "validate_zone", "FAILURE_REASONS"]

# The pack covers 2026-01-31 to 2026-03-31, but the earliest event_time_utc is
# 2026-01-30 23:59:28Z - a record that happened just before midnight local on
# the first day. The window below allows for that rather than rejecting it.
DATA_START = pd.Timestamp("2026-01-30", tz="UTC")
DATA_END = pd.Timestamp("2026-04-02", tz="UTC")   # stream replays 2026-04-01


# ---------------------------------------------------------------------------
# Which reject reason a failed Pandera check maps to.
#
# Pandera reports a failure by the check's name, so every check below is given
# a name that appears here. A check whose name is missing falls back to
# SCHEMA_VIOLATION, which is the honest default: we know the frame is wrong but
# not in a way we classified.
# ---------------------------------------------------------------------------
FAILURE_REASONS: dict[str, RejectReason] = {
    "column_in_schema": RejectReason.SCHEMA_VIOLATION,
    "activity_id_prefix": RejectReason.SCHEMA_VIOLATION,
    "dtype": RejectReason.SCHEMA_VIOLATION,
    "not_nullable": RejectReason.MISSING_REQUIRED_FIELD,
    "field_uniqueness": RejectReason.DUPLICATE_EVENT_ID,
    "unique_activity_id": RejectReason.DUPLICATE_EVENT_ID,
    "non_negative": RejectReason.INVALID_NUMERIC_RANGE,
    "positive_line_number": RejectReason.INVALID_NUMERIC_RANGE,
    "policy_version_at_least_one": RejectReason.INVALID_NUMERIC_RANGE,
    "known_activity_type": RejectReason.INVALID_EVENT_TYPE,
    "known_tenant": RejectReason.UNKNOWN_TENANT_ID,
    "known_agent_version": RejectReason.UNKNOWN_AGENT_ID,
    "inside_data_window": RejectReason.MALFORMED_TIMESTAMP,
    "parseable_event_time": RejectReason.MALFORMED_TIMESTAMP,
}


def _non_negative(name: str) -> pa.Check:
    """RANGE: counts and money are never below zero."""
    return pa.Check.ge(0, name=name, error=f"{name}: value is below zero")


# ---------------------------------------------------------------------------
# Zone 1: raw
# ---------------------------------------------------------------------------
def raw_activity_schema() -> pa.DataFrameSchema:
    """agent_activity.parquet exactly as exported, before any cleaning.

    Deliberately loose. The raw zone's job is to prove we read the file we
    expected, not to judge its contents - that is the cleaning module's work,
    and the three timestamp columns are still raw strings here.
    """
    return pa.DataFrameSchema(
        {
            # TYPE
            "event_id": pa.Column(str, nullable=False),
            "session_id": pa.Column(str, nullable=True),
            "event_type": pa.Column(str, nullable=False),
            "event_time": pa.Column(str, nullable=True),
            "ingest_time": pa.Column(str, nullable=True),
            # RANGE
            "sequence_number": pa.Column(
                "Int64", pa.Check.ge(1, name="positive_line_number",
                                     error="positive_line_number: below 1"), nullable=True),
        },
        name="raw_activity",
        strict=False,          # the file has many more columns; we only pin these
        coerce=False,
        ordered=False,
    )


# ---------------------------------------------------------------------------
# Zone 2: curated  (the Milestone 1 canonical shape)
# ---------------------------------------------------------------------------
def curated_schema(as_of: Optional[pd.Timestamp] = None,
                   extra_checks: Optional[list] = None) -> pa.DataFrameSchema:
    """The 25-column canonical table, after M1 cleaning and before modelling.

    Null policy comes from the data itself, not from wishful thinking:
      * source_*, event_time_utc, activity_type/subtype never null (0 nulls)
      * tenant_id, agent_id, session_id, agent_sk, release_version, task_id
        are null on 1,319 rows - records that belong to no Kestrel session,
        chiefly SIEM alerts that were never correlated. Those are legitimate,
        so the columns are nullable here and the fact loader decides what to
        do with them.
      * ingest_time_utc is null on 19.9% of rows, so lateness is unknown there.
    """
    nn = dict(nullable=False)
    ok = dict(nullable=True)

    return pa.DataFrameSchema(
        {
            # ---- TYPE + UNIQUENESS ----
            "activity_id": pa.Column(
                str, unique=True, name="activity_id",
                checks=pa.Check.str_matches(
                    r"^(act|flow|sbx|siem):", name="activity_id_prefix",
                    error="activity_id_prefix: missing its source prefix"),
                **nn),
            "source_file": pa.Column(str, **nn),
            "source_format": pa.Column(str, **nn),
            # ---- RANGE ----
            "source_line": pa.Column(
                "int64", pa.Check.ge(0, name="positive_line_number",
                                     error="positive_line_number: below zero"), **nn),
            # ---- TYPE ----
            # coerce: the two sources write different time resolutions
            # (event_time_utc arrives as ns, ingest_time_utc as us). That is a
            # storage detail, not a data error, so normalise it rather than
            # rejecting 1.15M rows over it.
            "event_time_utc": pa.Column("datetime64[ns, UTC]", coerce=True, **nn),
            "ingest_time_utc": pa.Column("datetime64[ns, UTC]", coerce=True, **ok),
            "lateness_s": pa.Column(
                float, _non_negative("non_negative"), **ok),
            # ---- REFERENTIAL shape (values checked in the warehouse zone) ----
            "tenant_id": pa.Column(str, **ok),
            "agent_sk": pa.Column("Int64", **ok),
            "agent_id": pa.Column(str, **ok),
            "release_version": pa.Column(str, **ok),
            "session_id": pa.Column(str, **ok),
            "task_id": pa.Column(str, **ok),
            # ---- enum ----
            "activity_type": pa.Column(
                str,
                pa.Check.isin(sorted(ACTIVITY_TYPES), name="known_activity_type",
                              error="known_activity_type: not a canonical activity_type"),
                **nn),
            "activity_subtype": pa.Column(str, **nn),
            "status": pa.Column(str, **ok),
            "verdict": pa.Column(str, **ok),
            "target_resource": pa.Column(str, **ok),
            # ---- RANGE ----
            "policy_version_applied": pa.Column(
                float, pa.Check.ge(1, name="policy_version_at_least_one",
                                   error="policy_version_at_least_one: below 1"), **ok),
            "is_policy_violation": pa.Column(object, **ok),
            "risk_indicators": pa.Column(str, **ok),
            "tokens_in": pa.Column(float, _non_negative("non_negative"), **ok),
            "tokens_out": pa.Column(float, _non_negative("non_negative"), **ok),
            "cost_usd": pa.Column(float, _non_negative("non_negative"), **ok),
            "quality_flags": pa.Column(str, **ok),
        },
        checks=[
            *(extra_checks or []),
            # ---- FRESHNESS ----
            # Every event sits inside the window the pack covers. A timestamp
            # outside it means a parse went wrong, not that time moved.
            pa.Check(
                lambda df: df["event_time_utc"].between(DATA_START, DATA_END),
                name="inside_data_window",
                error=("inside_data_window: event_time_utc outside "
                       f"{DATA_START.date()}..{DATA_END.date()}"),
                element_wise=False,
            ),
        ],
        name="curated_activity",
        strict=False,
        coerce=False,
        ordered=False,
    )


# ---------------------------------------------------------------------------
# Zone 3: warehouse
# ---------------------------------------------------------------------------
def warehouse_schema(
    known_tenants: Iterable[str],
    known_agent_versions: Iterable[tuple[str, str]],
    as_of: Optional[pd.Timestamp] = None,
) -> pa.DataFrameSchema:
    """Curated, plus REFERENTIAL checks against the loaded dimensions.

    This is the last gate before a row becomes a fact. A foreign key that does
    not resolve here would become a broken join in the warehouse, so it is
    quarantined as UNKNOWN_TENANT_ID or UNKNOWN_AGENT_ID instead.

    Pass the key sets from the dimensions AFTER they are loaded - the check is
    only as good as what it is checking against.
    """
    tenants = set(known_tenants)
    versions = {(a, v) for a, v in known_agent_versions}

    return curated_schema(as_of=as_of, extra_checks=[
        pa.Check(
            lambda df: df["tenant_id"].isna() | df["tenant_id"].isin(tenants),
            name="known_tenant",
            error="known_tenant: tenant_id is not in dim_tenant",
        ),
        pa.Check(
            lambda df: df["agent_id"].isna() | pd.Series(
                list(zip(df["agent_id"], df["release_version"])), index=df.index
            ).isin(versions),
            name="known_agent_version",
            error="known_agent_version: (agent_id, release_version) is not in dim_agent",
        ),
    ])


# ---------------------------------------------------------------------------
# Running a zone check without losing rows
# ---------------------------------------------------------------------------
def validate_zone(
    df: pd.DataFrame,
    schema: pa.DataFrameSchema,
    *,
    source_file: str,
    source_format: str,
    ingest_channel: str = "batch",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Validate a whole frame. Returns (accepted, rejects).

    Every failing row leaves with exactly ONE reason, chosen by
    common.pick_reason when a row trips more than one check. Nothing is
    dropped silently: accepted + rejects always equals what came in.
    """
    from kestrel.common import pick_reason

    empty_rejects = pd.DataFrame(columns=FACT_REJECTED_COLUMNS)
    try:
        # validate returns the COERCED frame - use it, or the coercion above
        # is thrown away and the next zone sees the original dtypes again
        return schema.validate(df, lazy=True), empty_rejects
    except SchemaErrors as exc:
        cases = exc.failure_cases

    # failure_cases has one row per (check, failing value). "index" is the row
    # in df, and is null for frame-level failures such as a missing column.
    bad = cases.dropna(subset=["index"])
    frame_level = cases[cases["index"].isna()]
    if len(bad) == 0 and len(frame_level) > 0:
        # the whole frame is wrong (a column is missing or mistyped), so no
        # single row is at fault - refuse the lot rather than guess
        reasons = [FAILURE_REASONS.get(c, RejectReason.SCHEMA_VIOLATION).value
                   for c in frame_level["check"].astype(str)]
        return df.iloc[0:0], _build_rejects(
            df, pd.Series(pick_reason(reasons), index=df.index),
            source_file, source_format, ingest_channel)

    bad_idx = bad["index"].astype(int)
    per_row: dict[int, list[str]] = {}
    for idx, check in zip(bad_idx, bad["check"].astype(str)):
        reason = _reason_for_check(check)
        per_row.setdefault(idx, []).append(reason.value)

    reason_by_row = pd.Series(
        {idx: pick_reason(reasons) for idx, reasons in per_row.items()})
    failing = df.index.isin(reason_by_row.index)
    rejects = _build_rejects(
        df[failing], reason_by_row.reindex(df.index[failing]),
        source_file, source_format, ingest_channel)
    return df[~failing], rejects


def _reason_for_check(check: str) -> RejectReason:
    """Map a Pandera check name to one enum reason."""
    for name, reason in FAILURE_REASONS.items():
        if check.startswith(name) or name in check:
            return reason
    return RejectReason.SCHEMA_VIOLATION


def _build_rejects(rows, reasons, source_file, source_format, ingest_channel):
    """Shape failing rows into the FACT_REJECTED_COLUMNS contract."""
    import json

    if len(rows) == 0:
        return pd.DataFrame(columns=FACT_REJECTED_COLUMNS)

    line = (rows["source_line"] if "source_line" in rows
            else pd.Series(range(1, len(rows) + 1), index=rows.index))
    key = (rows["activity_id"] if "activity_id" in rows
           else pd.Series(pd.NA, index=rows.index))
    payload_cols = [c for c in rows.columns if not c.startswith("_")]

    out = pd.DataFrame({
        "source_file": source_file,
        "source_format": source_format,
        "line_number": pd.Series(line, dtype="Int64"),
        "record_key": key.astype("string"),
        "reason": pd.Series(reasons, index=rows.index).astype("string"),
        "detail": "failed a " + source_format + " zone check",
        "raw_payload": rows[payload_cols].apply(
            lambda r: json.dumps(r.to_dict(), default=str), axis=1),
        "ingest_channel": ingest_channel,
        "rejected_at_utc": pd.Timestamp.now(tz="UTC"),
    }, index=rows.index)
    return out[FACT_REJECTED_COLUMNS]
