"""Read and clean agent_activity.parquet.
Owner: Ghaydaa (Team Lead)

Main entry point:
    accepted, rejects = load_activity(path, agents, tenants, tools)

Every input row ends up in exactly one of the two outputs (conservation check at the end).
Finding IDs (L-xx) refer to docs/parts/lead.md.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from kestrel.common import REJECTION_REASONS, add_flag, make_rejects

SOURCE_FILE = "agent_activity.parquet"
SOURCE_FORMAT = "parquet"

VALID_EVENT_TYPES = {"session.start", "llm.turn", "tool.call", "session.end", "session.error"}
TERMINAL_TYPES = {"session.end", "session.error"}

# Allowed status values per event type (Dataset Description 3.5)
ALLOWED_STATUS = {
    "session.start": {"ok", "error"},
    "session.end": {"ok", "error"},
    "session.error": {"ok", "error"},
    "llm.turn": {"ok", "error"},
    "tool.call": {"success", "failure", "denied", "timeout"},
}

# Fields that must be filled on every row, and extra fields per event type (L-02, L-13)
REQUIRED_ALL = ["event_id", "event_time", "ingest_time", "sequence_number", "event_type",
                "session_id", "tenant_id", "agent_id", "release_version",
                "sandbox_instance_id", "status"]
REQUIRED_BY_TYPE = {
    "session.start": ["task_id"],
    "llm.turn": ["turn_index", "model_id", "input_tokens"],
    "tool.call": ["tool_id", "tool_version"],
    "session.end": ["latency_ms"],
    "session.error": ["latency_ms"],
}

# Counts that can never be negative (L-16)
NON_NEGATIVE = ["latency_ms", "turn_index", "input_tokens", "output_tokens",
                "retry_number", "bytes_out"]

LATE_THRESHOLD_S = 10  # Appendix A: late = ingest_time - event_time > 10 s

_ISO_RE = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})"
_EPOCH_MS_RE = r"\d{13}"
_DMY_RE = r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}"


# ---------------------------------------------------------------- timestamps
def parse_event_time(raw: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Parse event_time, which comes in several shapes (L-07).

    Returns (parsed UTC timestamps, name of the shape each row had).
      iso        2026-02-26T12:12:16.922Z           standard, kept as is
      epoch_ms   1772435438897                      Unix epoch milliseconds (L-08)
      dmy        28/02/2026 11:24:43                day-first, UTC (L-09)
      invalid    2026-02-30..., not-a-time, empty   -> NaT, rejected later (L-10, L-11)
    """
    s = raw.astype("string").str.strip()
    out = pd.Series(pd.NaT, index=s.index, dtype="datetime64[ns, UTC]")
    shape = pd.Series("invalid", index=s.index, dtype="string")

    iso = s.str.fullmatch(_ISO_RE, na=False)
    out[iso] = pd.to_datetime(s[iso], utc=True, format="ISO8601", errors="coerce")
    shape[iso] = "iso"

    epoch = s.str.fullmatch(_EPOCH_MS_RE, na=False)
    out[epoch] = pd.to_datetime(s[epoch].astype("int64"), unit="ms", utc=True)
    shape[epoch] = "epoch_ms"

    dmy = s.str.fullmatch(_DMY_RE, na=False)
    out[dmy] = pd.to_datetime(s[dmy], format="%d/%m/%Y %H:%M:%S", utc=True, errors="coerce")
    shape[dmy] = "dmy"

    shape[out.isna()] = "invalid"  # e.g. 2026-02-30 matches the ISO shape but is not a real date
    return out, shape


# Which quality flag each timestamp shape earns. Defined once so the batch
# pipeline and the Kafka consumer tag the same shape the same way; without this
# a dd/mm/yyyy row would carry ts_dmy_format in the parquet and nothing on the
# stream, and the two would stop being comparable in the warehouse.
SHAPE_QUALITY_FLAG = {"epoch_ms": "ts_epoch_ms", "dmy": "ts_dmy_format"}


def parse_event_time_one(value) -> tuple[datetime | None, str]:
    """One-value version of parse_event_time, for the Kafka consumer.

    Lives next to its batch twin and reuses the SAME regexes above on purpose:
    two copies of these patterns is how batch and stream drift apart.

    Same shapes, same rules, so a record gets the same timestamp whether it
    arrived in the parquet or on the stream:
      iso       2026-04-01T00:04:23.595Z       -> converted to UTC
      epoch_ms  1775001863595                  -> Unix epoch milliseconds (L-08)
      dmy       01/04/2026 00:04:23            -> day-first, read as UTC (L-09)
      invalid   anything else, or an impossible date -> None, MALFORMED_TIMESTAMP

    Returns (UTC datetime or None, shape name). Map the shape through
    SHAPE_QUALITY_FLAG to get the quality flag the batch pipeline would add.

    Verified against parse_event_time in tests/test_stream_batch_parser_agreement.py.
    """
    if value is None or isinstance(value, bool):
        return None, "invalid"
    s = str(value).strip()
    try:
        if re.fullmatch(_ISO_RE, s):
            return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc), "iso"
        if re.fullmatch(_EPOCH_MS_RE, s):
            return datetime.fromtimestamp(int(s) / 1000, tz=timezone.utc), "epoch_ms"
        if re.fullmatch(_DMY_RE, s):
            return datetime.strptime(s, "%d/%m/%Y %H:%M:%S").replace(tzinfo=timezone.utc), "dmy"
    except ValueError:              # e.g. 2026-02-30: right shape, not a real date
        pass
    return None, "invalid"


def parse_iso(raw: pd.Series) -> pd.Series:
    """Parse a column that only uses the ISO-8601 shape (ingest_time, finished_at)."""
    return pd.to_datetime(raw.astype("string"), utc=True, format="ISO8601", errors="coerce")


# ---------------------------------------------------------------- reference lookups
def _norm_version(v: pd.Series) -> pd.Series:
    """'v2.2.0' -> '2.2.0' (L-18)."""
    return v.astype("string").str.strip().str.replace(r"^[vV]", "", regex=True)


def known_agent_versions(agents: pd.DataFrame) -> set[tuple[str, str]]:
    """(agent_id, release_version) pairs from agents.csv, with a leading 'v' removed."""
    return set(zip(agents["agent_id"].astype(str), _norm_version(agents["release_version"])))


def tool_name_to_id(tools: pd.DataFrame) -> dict[str, str]:
    """Map every tool_name (and tool_id) to its tool_id, e.g. 'http_get' -> 'tl_web_fetch' (L-20)."""
    m = dict(zip(tools["tool_name"].astype(str), tools["tool_id"].astype(str)))
    m.update({t: t for t in tools["tool_id"].astype(str)})
    return m


# ---------------------------------------------------------------- main loader
def load_activity(path: str | Path, agents: pd.DataFrame, tenants: pd.DataFrame,
                  tools: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read agent_activity.parquet and split it into (accepted, rejects).

    accepted: original columns (with safe repairs applied) plus
              event_time_utc, ingest_time_utc, finished_at_utc, lateness_s, _line, quality_flags
    rejects:  one row per rejected record, columns = common.REJECT_COLUMNS
    """
    raw = pd.read_parquet(path)
    raw["_line"] = np.arange(1, len(raw) + 1)          # parquet row position, from 1
    n_read = len(raw)
    original = raw.copy()                               # untouched values, for reject payloads
    df = raw.copy()
    flags = pd.Series(pd.NA, index=df.index, dtype="string")

    # ---- 1. timestamps -> UTC
    df["event_time_utc"], shape = parse_event_time(df["event_time"])
    df["ingest_time_utc"] = parse_iso(df["ingest_time"])
    df["finished_at_utc"] = parse_iso(df["finished_at"])
    flags = add_flag(flags, shape.eq("epoch_ms"), "ts_epoch_ms")
    flags = add_flag(flags, shape.eq("dmy"), "ts_dmy_format")
    df["lateness_s"] = (df["ingest_time_utc"] - df["event_time_utc"]).dt.total_seconds()

    # ---- 2. safe repairs (we know for sure what was meant)
    succeeded = df["status"].eq("succeeded")                                    # L-05
    df.loc[succeeded, "status"] = "success"
    flags = add_flag(flags, succeeded, "status_normalised")
    flags = add_flag(flags, succeeded & df["error_class"].notna(), "status_conflict")  # L-15

    new_version = _norm_version(df["release_version"])                         # L-18
    flags = add_flag(flags, new_version.ne(df["release_version"].astype("string")), "version_normalised")
    df["release_version"] = new_version

    name_map = tool_name_to_id(tools)                                           # L-20
    resolved = df["tool_id"].map(name_map)
    changed = df["tool_id"].notna() & resolved.notna() & resolved.ne(df["tool_id"])
    df.loc[changed, "tool_id"] = resolved[changed]
    flags = add_flag(flags, changed, "tool_id_resolved")

    # ---- 3. one boolean column per rejection reason
    reasons = pd.DataFrame(False, index=df.index, columns=REJECTION_REASONS)

    # L-12: duplicates on event_id; keep the copy with the earliest ingest_time
    order = df.sort_values(["ingest_time_utc", "_line"]).index
    dup_sorted = df.loc[order, "event_id"].duplicated(keep="first")
    reasons["DUPLICATE_EVENT_ID"] = dup_sorted.reindex(df.index)

    # L-17, L-19: references
    pairs = known_agent_versions(agents)
    pair_ok = pd.Series([p in pairs for p in zip(df["agent_id"].astype(str), df["release_version"].astype(str))],
                        index=df.index)
    reasons["UNKNOWN_AGENT_ID"] = ~pair_ok
    reasons["UNKNOWN_TENANT_ID"] = ~df["tenant_id"].isin(set(tenants["tenant_id"].astype(str)))

    # L-10, L-11: timestamps that could not be read
    reasons["MALFORMED_TIMESTAMP"] = (df["event_time_utc"].isna() | df["ingest_time_utc"].isna()
                                      | (df["finished_at"].notna() & df["finished_at_utc"].isna()))

    # L-04
    reasons["INVALID_EVENT_TYPE"] = ~df["event_type"].isin(VALID_EVENT_TYPES)

    # L-02, L-13: required fields
    missing = df[REQUIRED_ALL].isna().any(axis=1)
    for etype, cols in REQUIRED_BY_TYPE.items():
        missing |= df["event_type"].eq(etype) & df[cols].isna().any(axis=1)
    reasons["MISSING_REQUIRED_FIELD"] = missing

    # L-16: impossible numbers
    negative = (df[NON_NEGATIVE] < 0).any(axis=1) | (df["sequence_number"] < 1)
    reasons["INVALID_NUMERIC_RANGE"] = negative

    # status value not allowed for this event type (after the 'succeeded' repair)
    allowed = pd.Series([s in ALLOWED_STATUS.get(t, set()) for t, s in zip(df["event_type"], df["status"])],
                        index=df.index)
    reasons["SCHEMA_VIOLATION"] = df["event_type"].isin(VALID_EVENT_TYPES) & df["status"].notna() & ~allowed

    # L-22: ORPHAN_EVENT needs the other checks first: a non-start event whose session has
    # no ACCEPTED session.start (a start rejected for another reason does not count)
    other_problem = reasons.drop(columns="ORPHAN_EVENT").any(axis=1)
    good_starts = df["event_type"].eq("session.start") & ~other_problem
    sessions_with_start = set(df.loc[good_starts, "session_id"])
    reasons["ORPHAN_EVENT"] = df["event_type"].ne("session.start") & ~df["session_id"].isin(sessions_with_start)

    # ---- 4. one reason per rejected row: the first in the official order
    is_rejected = reasons.any(axis=1)
    first_reason = reasons[is_rejected].idxmax(axis=1)   # columns are in REJECTION_REASONS order

    reject_parts = []
    for reason, idx in first_reason.groupby(first_reason).groups.items():
        reject_parts.append(make_rejects(original.loc[idx], source_file=SOURCE_FILE,
                                         source_format=SOURCE_FORMAT, reason=reason,
                                         detail=REJECT_DETAIL.get(reason, ""), key_col="event_id"))
    rejects = (pd.concat(reject_parts) if reject_parts else
               make_rejects(original.iloc[0:0], source_file=SOURCE_FILE, source_format=SOURCE_FORMAT,
                            reason="SCHEMA_VIOLATION", key_col="event_id"))
    rejects = rejects.sort_values("line_number").reset_index(drop=True)

    accepted = df[~is_rejected].copy()
    accepted["quality_flags"] = flags[~is_rejected]

    # ---- 5. flags on kept rows
    accepted["quality_flags"] = add_flag(accepted["quality_flags"],
                                         accepted["lateness_s"] > LATE_THRESHOLD_S, "late_event")       # L-25
    accepted["quality_flags"] = add_flag(accepted["quality_flags"],
                                         accepted["event_type"].eq("llm.turn") & accepted["output_tokens"].isna(),
                                         "missing_output_tokens")                                        # L-14
    accepted = add_session_flags(accepted)                                                               # L-23, L-24
    accepted = accepted.sort_values(["event_time_utc", "_line"]).reset_index(drop=True)                 # L-27

    # ---- 6. conservation check: nothing silently dropped
    assert len(accepted) + len(rejects) == n_read, "rows lost or duplicated!"
    return accepted, rejects


REJECT_DETAIL = {
    "DUPLICATE_EVENT_ID": "later copy of a re-delivered event (earliest ingest_time kept)",
    "UNKNOWN_AGENT_ID": "(agent_id, release_version) not in agents.csv",
    "UNKNOWN_TENANT_ID": "tenant_id not in tenants.csv",
    "MALFORMED_TIMESTAMP": "event_time / ingest_time / finished_at cannot be parsed to a real UTC time",
    "ORPHAN_EVENT": "session has no accepted session.start",
    "INVALID_EVENT_TYPE": "event_type not in the documented enum",
    "MISSING_REQUIRED_FIELD": "a field required for this event_type is empty",
    "INVALID_NUMERIC_RANGE": "negative count/duration or sequence_number < 1",
    "SCHEMA_VIOLATION": "status value not allowed for this event_type",
}


def add_session_flags(acc: pd.DataFrame) -> pd.DataFrame:
    """Flags that depend on the whole session, computed on accepted rows only.
    no_terminal:   the session has no accepted session.end / session.error (L-23)
    sequence_gap:  accepted sequence_numbers of the session are not consecutive (L-24)
    """
    acc = acc.copy()
    terminal_sessions = set(acc.loc[acc["event_type"].isin(TERMINAL_TYPES), "session_id"])
    acc["quality_flags"] = add_flag(acc["quality_flags"], ~acc["session_id"].isin(terminal_sessions), "no_terminal")

    # a complete diary has pages 1..max with none missing
    seq = acc.groupby("session_id")["sequence_number"].agg(["max", "nunique"])
    gap_sessions = set(seq.index[seq["max"] != seq["nunique"]])
    acc["quality_flags"] = add_flag(acc["quality_flags"], acc["session_id"].isin(gap_sessions), "sequence_gap")
    return acc
