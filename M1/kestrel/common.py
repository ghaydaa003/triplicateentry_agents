"""Shared helpers for the Kestrel M1 pipeline. Owned by Ghaydaa (Team Lead).
Everyone imports from here; nobody edits it without telling the team."""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

# ---------- paths ----------
M1_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = M1_DIR / "data" / "raw"
INTERIM_DIR = M1_DIR / "data" / "interim"
CURATED_DIR = M1_DIR / "data" / "curated"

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
