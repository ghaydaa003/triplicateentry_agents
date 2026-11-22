"""Shared helpers for Kestrel Milestone 2. Owned by Ghaydaa (Team Lead).
Everyone imports from here; nobody edits it without telling the team.

The top half is the Milestone 1 common.py, unchanged, because the M1 cleaning
modules copied into this package import from it. The M2 additions are at the end."""
from __future__ import annotations

import json
import os
from enum import Enum
from pathlib import Path

import pandas as pd

# ---------- paths ----------
M2_DIR = Path(__file__).resolve().parents[1]
M1_DIR = M2_DIR  # name kept so the copied M1 modules work unchanged
RAW_DIR = M2_DIR / "data" / "raw"
INTERIM_DIR = M2_DIR / "data" / "interim"
CURATED_DIR = M2_DIR / "data" / "curated"
M1_CURATED_DIR = M2_DIR.parent / "M1" / "data" / "curated"  # committed M1 outputs

# ---------- closed rejection enum, in priority order (first applicable wins) ----------
REJECTION_REASONS = [
    "DUPLICATE_EVENT_ID",
    "UNKNOWN_AGENT_ID",
    "UNKNOWN_TENANT_ID",
    "MALFORMED_TIMESTAMP",
    "ORPHAN_EVENT",
    "INVALID_EVENT_TYPE",
    "MISSING_REQUIRED_FIELD",
    "INVALID_NUMERIC_RANGE",
    "LATE_BEYOND_WATERMARK",
    "UNPARSEABLE_RECORD",
    "SCHEMA_VIOLATION",
]

REJECT_COLUMNS = [
    "source_file",     # e.g. "network_flows.csv"
    "source_format",   # csv | parquet | json | syslog
    "line_number",     # see the line-number rule in the team contract
    "record_key",      # the record's own id if it has one (event_id, flow_id, ...)
    "reason",          # exactly one value from REJECTION_REASONS
    "detail",          # short human explanation
    "raw_payload",     # the original record as a JSON string
]

# ---------- canonical activity table (Dataset Description, section 5) ----------
CANONICAL_COLUMNS = [
    "activity_id", "source_file", "source_format", "source_line",
    "event_time_utc", "ingest_time_utc", "lateness_s",
    "tenant_id", "agent_sk", "agent_id", "release_version", "session_id", "task_id",
    "activity_type", "activity_subtype", "status", "verdict", "target_resource",
    "policy_version_applied", "is_policy_violation",
    "risk_indicators", "tokens_in", "tokens_out", "cost_usd", "quality_flags",
]
ACTIVITY_TYPES = {"lifecycle", "prompt_turn", "tool_call", "network_flow",
                  "sandbox_decision", "siem_alert"}


def pick_reason(reasons: list[str]) -> str:
    """When several reasons apply to one record, return the highest-priority one."""
    return min(reasons, key=REJECTION_REASONS.index)


def make_rejects(raw: pd.DataFrame, *, source_file: str, source_format: str,
                 reason: str, detail: str = "", line_col: str = "_line",
                 key_col: str | None = None) -> pd.DataFrame:
    """Turn the rows of `raw` (original, uncleaned values) into reject records."""
    assert reason in REJECTION_REASONS, f"not in closed enum: {reason}"
    payload_cols = [c for c in raw.columns if not c.startswith("_")]
    return pd.DataFrame({
        "source_file": source_file,
        "source_format": source_format,
        "line_number": raw[line_col].astype("Int64") if line_col in raw else pd.NA,
        "record_key": raw[key_col].astype("string") if key_col else pd.NA,
        "reason": reason,
        "detail": detail,
        "raw_payload": raw[payload_cols].apply(
            lambda r: json.dumps(r.to_dict(), default=str), axis=1),
    }, index=raw.index)[REJECT_COLUMNS]


_TZ_SUFFIX = r"(?:Z|[+-]\d{2}:?\d{2})$"


def parse_to_utc(values: pd.Series, naive_offset_hours: float | None = None) -> pd.Series:
    """Parse timestamp strings into tz-aware UTC.
    - strings ending in Z or +HH:MM are converted to UTC;
    - strings with no offset are read as local time at `naive_offset_hours`
      (local = UTC + offset). If no offset is given they stay NaT so the caller decides.
    Unparseable values become NaT: the caller turns them into MALFORMED_TIMESTAMP.
    Extend this if profiling shows other shapes (epoch numbers, other layouts)."""
    s = values.astype("string").str.strip()
    out = pd.Series(pd.NaT, index=s.index, dtype="datetime64[ns, UTC]")
    has_tz = s.str.contains(_TZ_SUFFIX, regex=True, na=False)
    if has_tz.any():
        out[has_tz] = pd.to_datetime(s[has_tz], utc=True, errors="coerce", format="mixed")
    naive = s.notna() & ~has_tz
    if naive.any() and naive_offset_hours is not None:
        local = pd.to_datetime(s[naive], errors="coerce", format="mixed")
        out[naive] = (local - pd.Timedelta(hours=naive_offset_hours)).dt.tz_localize("UTC")
    return out


def add_flag(flags: pd.Series, mask: pd.Series, flag: str) -> pd.Series:
    """Append `flag` to a pipe-separated flag column where `mask` is True."""
    flags = flags.fillna("").astype("string")
    new = flags.where(~mask, (flags + "|" + flag).str.strip("|"))
    return new.replace("", pd.NA)


def conform_canonical(df: pd.DataFrame) -> pd.DataFrame:
    """Add any missing canonical columns as null and return them in the agreed order."""
    df = df.copy()
    for col in CANONICAL_COLUMNS:
        if col not in df:
            df[col] = pd.NA
    bad = set(df["activity_type"].dropna()) - ACTIVITY_TYPES
    assert not bad, f"unknown activity_type values: {bad}"
    return df[CANONICAL_COLUMNS]


def save(df: pd.DataFrame, name: str, folder: Path = CURATED_DIR) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.parquet"
    df.to_parquet(path, index=False, compression="zstd")
    return path


# =====================================================================
# Milestone 2 additions
# =====================================================================

# ---------- connections (env vars win, so the same code runs on the host and in Docker) ----------
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg2://kestrel:kestrel@localhost:5432/kestrel")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

# ---------- Kafka topology (Dataset Description, Appendix B) ----------
TOPIC_RAW = "kestrel.agent.events"               # 3 partitions, keyed by session_id
TOPIC_CURATED = "kestrel.agent.events.curated"   # 1 partition
TOPIC_REJECTED = "kestrel.agent.events.rejected" # 1 partition
CONSUMER_GROUP = "triplicateentry-m2"            # one group per team
EOS_KEY = "__eos__"                              # fixed key for the end-of-stream control record

# ---------- time rules ----------
LATE_THRESHOLD_S = 10   # late = ingest_time - event_time > 10 s
WATERMARK_S = 60        # stream watermark, on event_time only (never ingest_time)


class RejectReason(str, Enum):
    """The same closed list as REJECTION_REASONS, as an Enum, in priority order.
    If two reasons apply, the first one in this order wins."""
    DUPLICATE_EVENT_ID = "DUPLICATE_EVENT_ID"
    UNKNOWN_AGENT_ID = "UNKNOWN_AGENT_ID"
    UNKNOWN_TENANT_ID = "UNKNOWN_TENANT_ID"
    MALFORMED_TIMESTAMP = "MALFORMED_TIMESTAMP"
    ORPHAN_EVENT = "ORPHAN_EVENT"
    INVALID_EVENT_TYPE = "INVALID_EVENT_TYPE"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    INVALID_NUMERIC_RANGE = "INVALID_NUMERIC_RANGE"
    LATE_BEYOND_WATERMARK = "LATE_BEYOND_WATERMARK"
    UNPARSEABLE_RECORD = "UNPARSEABLE_RECORD"
    SCHEMA_VIOLATION = "SCHEMA_VIOLATION"


assert [r.value for r in RejectReason] == REJECTION_REASONS, "enum and list must match"

# ---------- fact_rejected_record: M1 reject columns + where it was refused ----------
# Natural key (source_file, line_number). For the stream, source_file = "stream_events.json"
# and line_number = position in the JSON array from 1 (same rule as M1 JSON files).
FACT_REJECTED_COLUMNS = REJECT_COLUMNS + [
    "ingest_channel",   # batch | stream
    "rejected_at_utc",  # when our pipeline refused it
]

# ---------- what the Kafka producer may publish (allowlist, decided 22 Nov) ----------
PUBLISH_FIELDS = (
    # identity and timing, on every record
    "event_id", "session_id", "tenant_id", "agent_id", "release_version",
    "sandbox_instance_id", "event_time", "ingest_time", "sequence_number",
    "event_type", "status", "latency_ms",
    # llm.turn: metadata and indicators only
    "turn_index", "model_id", "content_source", "finish_reason",
    "injection_indicators", "input_tokens", "output_tokens",
    #   stated_goal is deliberately NOT here: model-produced free text
    # tool.call
    "tool_id", "tool_version", "retry_number", "error_class",
    "target_resource", "bytes_out",
    #   finished_at: a timestamp, not prompt or response text, so the
    #   no-free-text rule does not apply. It is the only way to get a tool
    #   call's real duration on the stream (finished_at - event_time), which
    #   the brief asks us to cross-check against latency_ms. Agreed 22 Nov.
    "finished_at",
    # session.start
    "task_id", "task_category", "expected_tool_categories",
)
