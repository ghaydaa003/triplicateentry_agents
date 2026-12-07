"""Build and load fact_network_flow, fact_sandbox_decision, fact_siem_alert.

Owner: Mariam Nehad.

Same two halves as load_facts.py (and it reuses its helpers):

  build_*    pure pandas, no database. Turns the Milestone 1 outputs into the
             shape each fact table wants, so the tests need no Postgres.
  load_*     writes the frames with load_facts.upsert: INSERT ... ON CONFLICT
             (natural key) DO UPDATE, so running the loader twice changes nothing.

Where the columns come from
---------------------------
Two M1 outputs per source, joined one-to-one:

  data/curated canonical table (M1)    tenant, agent, agent_sk, policy version in
                                       force, violation flag, risk indicators,
                                       quality flags, UTC time, source line
  data/interim cleaned file (M1 code)  the source's own columns that the common
                                       25-column canonical shape drops (dst_ip,
                                       bytes, decision, reason, technique, ...)

The canonical ids carry their source as a prefix: flow:nf_000001,
sbx:L1 (L + line number), siem:al_00001.

The interim files are not committed (data/interim is git-ignored). If they are
missing, this module runs `python run_pipeline.py` once to rebuild them (about
40 s), so a clean clone needs nothing extra.

Run:  python -m kestrel.warehouse.load_security_facts
      (after load_dimensions() and load_facts.load_all(): every fact here has a
       foreign key to fact_session and to the dimensions)
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Optional

import pandas as pd

from kestrel.common import INTERIM_DIR, M2_DIR, RAW_DIR
from kestrel.warehouse.load_facts import (_assert_grain, _with_profile, add_calendar_keys,
                                          make_engine, read_agents, read_canonical, upsert)

__all__ = ["SECURITY_FACT_KEYS", "build_fact_network_flow", "build_fact_sandbox_decision",
           "build_fact_siem_alert", "build_all", "load_security_facts"]

# natural key per table: what ON CONFLICT keys on. Keep in step with ddl.sql.
SECURITY_FACT_KEYS = {
    "fact_network_flow": ["flow_id"],
    "fact_sandbox_decision": ["session_id", "event_time_utc", "action", "target"],
    "fact_siem_alert": ["alert_id"],
}

INTERIM_FILES = ["flows_clean", "sandbox_clean", "siem_clean", "siem_matches"]
DEFAULT_WINDOW_S = 60          # M1 correlation window N (finding N-18)
LOG_YEAR = 2026                # the syslog has no year (finding N-09)


# ---------------------------------------------------------------------------
# reading
# ---------------------------------------------------------------------------
def ensure_interim(interim_dir: Path = INTERIM_DIR) -> None:
    """Rebuild data/interim with the M1 pipeline if any cleaned file is missing."""
    missing = [f for f in INTERIM_FILES if not (interim_dir / f"{f}.parquet").exists()]
    if missing:
        print(f"data/interim is missing {missing}: running run_pipeline.py once ...",
              flush=True)
        subprocess.run([sys.executable, "run_pipeline.py"], cwd=M2_DIR, check=True)


def read_interim(name: str, interim_dir: Path = INTERIM_DIR) -> pd.DataFrame:
    return pd.read_parquet(interim_dir / f"{name}.parquet")


def correlation_window_s(interim_dir: Path = INTERIM_DIR) -> int:
    """The N the M1 correlation actually used (written by run_pipeline)."""
    path = interim_dir / "siem_summary.json"
    if path.exists():
        return int(json.loads(path.read_text())["window_s"])
    return DEFAULT_WINDOW_S


def _canonical_rows(canonical: pd.DataFrame, source_file: str, prefix: str,
                    key: str) -> pd.DataFrame:
    """The canonical rows of one source, with the source's own key restored."""
    rows = canonical[canonical["source_file"] == source_file].copy()
    rows[key] = rows["activity_id"].astype("string").str.removeprefix(prefix)
    return rows


def _join_one_to_one(canon: pd.DataFrame, clean: pd.DataFrame, left_on: str,
                     right_on: str, table: str) -> pd.DataFrame:
    """Join canonical to cleaned rows and insist nothing is lost or doubled."""
    out = canon.merge(clean, left_on=left_on, right_on=right_on, how="inner",
                      suffixes=("", "_clean"), validate="one_to_one")
    if len(out) != len(canon) or len(out) != len(clean):
        raise AssertionError(f"{table}: canonical has {len(canon):,} rows, cleaned file "
                             f"{len(clean):,}, joined {len(out):,} - they must all match")
    return out


def _int(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").astype("Int64")


# ---------------------------------------------------------------------------
# fact_network_flow
# ---------------------------------------------------------------------------
FLOW_COLUMNS = [
    "flow_id", "session_id", "tenant_id", "agent_id", "release_version", "agent_sk",
    "sandbox_profile_id", "policy_version_applied", "sandbox_instance_id",
    "event_time_utc", "date_key", "time_key", "ingest_time_utc",
    "src_ip", "dst_host", "dst_ip", "dst_port", "protocol", "bytes_sent", "bytes_received",
    "verdict", "geo_country", "is_egress_violation", "risk_indicators", "quality_flags",
    "source_file", "source_format", "source_line",
]


def build_fact_network_flow(canonical: pd.DataFrame, flows: pd.DataFrame,
                            agents: pd.DataFrame) -> pd.DataFrame:
    """One row per flow_id. 42,308 rows.

    dst_host keeps the M1 decision: filled from the one-to-one IP -> host map
    where possible (flag dst_host_inferred), NULL for direct-to-IP connections
    (flag direct_ip_connection). is_egress_violation is the M1 check against
    the egress allowlist of the policy version in force at flow time.
    """
    canon = _canonical_rows(canonical, "network_flows.csv", "flow:", "flow_id")
    clean = flows.drop(columns=["session_id", "quality_flags", "flow_time", "flow_time_utc",
                                "verdict", "_line"])
    out = _join_one_to_one(canon, clean, "flow_id", "flow_id", "fact_network_flow")
    out = _with_profile(out, agents)
    out["policy_version_applied"] = _int(out["policy_version_applied"])
    out["is_egress_violation"] = out["is_policy_violation"].astype("boolean")
    out["dst_host"] = out["dst_host"].replace("", pd.NA)
    out["ingest_time_utc"] = pd.NaT
    out = add_calendar_keys(out, "event_time_utc")
    _assert_grain(out, "flow_id", "fact_network_flow")
    return out[FLOW_COLUMNS].reset_index(drop=True)


# ---------------------------------------------------------------------------
# fact_sandbox_decision
# ---------------------------------------------------------------------------
SANDBOX_COLUMNS = [
    "session_id", "event_time_utc", "action", "target", "tenant_id", "agent_id",
    "release_version", "agent_sk", "sandbox_profile_id", "policy_version_applied",
    "policy_version_logged", "date_key", "time_key", "ingest_time_utc", "log_time_local",
    "clock_offset_h", "host", "sandbox_instance_id", "decision", "reason",
    "is_policy_violation", "risk_indicators", "quality_flags",
    "source_file", "source_format", "source_line",
]


def build_fact_sandbox_decision(canonical: pd.DataFrame, log: pd.DataFrame,
                                agents: pd.DataFrame) -> pd.DataFrame:
    """One row per parsed log line. 183,477 rows.

    event_time_utc is the log time after the host's clock offset (UTC+2 on
    every host, M1 N-10). clock_offset_h is recomputed per row from the text
    that was written and the UTC time that came out, so it shows what was
    actually applied rather than what we believe was applied.
    """
    canon = _canonical_rows(canonical, "sandbox_audit.log", "sbx:L", "_line_key")
    clean = log.drop(columns=["session_id", "quality_flags", "_raw", "process", "pid"])
    out = _join_one_to_one(canon, clean, "source_line", "_line", "fact_sandbox_decision")
    out = _with_profile(out, agents)

    local = pd.to_datetime(f"{LOG_YEAR} " + out["log_time"], format="%Y %b %d %H:%M:%S")
    utc_naive = pd.to_datetime(out["event_time_utc"], utc=True).dt.tz_localize(None)
    out["clock_offset_h"] = ((local - utc_naive).dt.total_seconds() / 3600).round(1)
    out["log_time_local"] = out["log_time"]
    out["policy_version_applied"] = _int(out["policy_version_applied"])
    out["policy_version_logged"] = _int(out["policy_version"].replace("-", pd.NA))
    out["is_policy_violation"] = out["is_policy_violation"].astype("boolean")
    out["ingest_time_utc"] = pd.NaT
    out = add_calendar_keys(out, "event_time_utc")

    extra = out.duplicated(SECURITY_FACT_KEYS["fact_sandbox_decision"]).sum()
    if extra:
        raise AssertionError(f"fact_sandbox_decision: {extra} rows share a natural key")
    return out[SANDBOX_COLUMNS].reset_index(drop=True)


# ---------------------------------------------------------------------------
# fact_siem_alert
# ---------------------------------------------------------------------------
SIEM_COLUMNS = [
    "alert_id", "matched_session_id", "matched_flow_id", "match_quality", "match_window_s",
    "match_gap_s", "n_candidate_sessions", "is_external_source", "tenant_id", "agent_id",
    "release_version", "agent_sk", "sandbox_profile_id", "policy_version_applied",
    "event_time_utc", "date_key", "time_key", "ingest_time_utc", "detected_at_raw",
    "source_system", "severity", "source_ip", "dst_host", "dst_port", "technique_id",
    "technique_name", "rule", "confidence", "risk_indicators", "quality_flags",
    "source_file", "source_format", "source_line",
]


def _one_match_row_per_alert(matches: pd.DataFrame) -> pd.DataFrame:
    """siem_matches has one row per CANDIDATE: an ambiguous alert has one row per
    session it could belong to. Collapse to one row per alert. The session and
    flow are kept only when the match is unambiguous - never forced."""
    m = matches.assign(abs_gap=matches["gap_s"].abs())
    m = m.sort_values(["alert_id", "abs_gap"], na_position="last")
    first = m.groupby("alert_id", sort=False).first().reset_index()
    matched = first["match_status"].eq("matched")
    return pd.DataFrame({
        "alert_id": first["alert_id"].astype("string"),
        "match_quality": first["match_status"],
        "matched_session_id": first["session_id"].where(matched),
        "matched_flow_id": first["flow_id"].where(matched),
        "match_gap_s": first["gap_s"],                       # nearest candidate
        "n_candidate_sessions": first["n_sessions"].astype("Int64"),
        "is_external_source": ~first["source_ip_in_flows"].astype(bool),
    })


def build_fact_siem_alert(canonical: pd.DataFrame, alerts: pd.DataFrame,
                          matches: pd.DataFrame, flow_fact: pd.DataFrame,
                          window_s: int = DEFAULT_WINDOW_S
                          ) -> pd.DataFrame:
    """One row per alert_id. 3,754 rows. matched_session_id is NULL unless the
    match is unambiguous; tenant and agent are NULL with it."""
    canon = _canonical_rows(canonical, "siem_alerts.json", "siem:", "alert_id")
    clean = alerts.drop(columns=["_line", "detected_at_utc"]).assign(
        alert_id=lambda d: d["alert_id"].astype("string"))
    out = _join_one_to_one(canon, clean, "alert_id", "alert_id", "fact_siem_alert")

    match = _one_match_row_per_alert(matches)
    out = out.merge(match, on="alert_id", how="left", validate="one_to_one")
    if out["match_quality"].isna().any():
        raise AssertionError("fact_siem_alert: an alert has no correlation result")
    if not out["match_quality"].eq(out["verdict"]).all():
        raise AssertionError("fact_siem_alert: match result disagrees with the canonical table")

    # the policy in force is the one on the matched flow (an alert itself is
    # never judged against a sandbox policy)
    pol = flow_fact[["flow_id", "sandbox_profile_id", "policy_version_applied"]]
    out = out.drop(columns=["policy_version_applied"]).merge(
        pol, left_on="matched_flow_id", right_on="flow_id", how="left")

    out["match_window_s"] = int(window_s)
    out["agent_sk"] = _int(out["agent_sk"])
    out["detected_at_raw"] = out["detected_at"]
    out["ingest_time_utc"] = pd.NaT
    out = add_calendar_keys(out, "event_time_utc")
    _assert_grain(out, "alert_id", "fact_siem_alert")
    return out[SIEM_COLUMNS].reset_index(drop=True)


# ---------------------------------------------------------------------------
# build + load
# ---------------------------------------------------------------------------
def build_all(canonical: Optional[pd.DataFrame] = None,
              raw_dir: Optional[Path] = None) -> dict[str, pd.DataFrame]:
    """Build the three frames, in foreign-key order (flows before alerts)."""
    ensure_interim()
    canonical = read_canonical() if canonical is None else canonical
    agents = read_agents((Path(raw_dir) if raw_dir else RAW_DIR) / "agents.csv")
    flows = build_fact_network_flow(canonical, read_interim("flows_clean"), agents)
    return {
        "fact_network_flow": flows,
        "fact_sandbox_decision": build_fact_sandbox_decision(
            canonical, read_interim("sandbox_clean"), agents),
        "fact_siem_alert": build_fact_siem_alert(
            canonical, read_interim("siem_clean"), read_interim("siem_matches"), flows,
            correlation_window_s()),
    }


REQUIRED_TABLES = ["dim_tenant", "dim_agent", "dim_policy", "dim_date", "dim_time",
                   "fact_session"]


def load_security_facts(engine=None, frames: Optional[dict] = None) -> dict[str, int]:
    """Load the three facts. Idempotent: run it twice and nothing changes.

    Needs the dimensions AND fact_session loaded first (foreign keys), so it
    checks and says what to run instead of letting Postgres raise an FK error.
    """
    from sqlalchemy import text

    engine = engine or make_engine()
    empty = []
    with engine.connect() as conn:
        for table in REQUIRED_TABLES:
            try:
                if conn.execute(text(f"SELECT count(*) FROM {table}")).scalar() == 0:
                    empty.append(table)
            except Exception:                      # noqa: BLE001
                empty.append(f"{table} (does not exist)")
    if empty:
        raise RuntimeError(
            "not loaded yet: " + ", ".join(empty) + ". Run "
            "kestrel.warehouse.load_dims.load_dimensions() and "
            "kestrel.warehouse.load_facts.load_all() first (or "
            "python scripts/build_warehouse.py), and apply ddl.sql if a table is missing.")

    frames = frames or build_all()
    return {table: upsert(engine, table, frames[table], SECURITY_FACT_KEYS[table])
            for table in ["fact_network_flow", "fact_sandbox_decision", "fact_siem_alert"]}


def main() -> int:
    written = load_security_facts()
    for table, n in written.items():
        print(f"{table:<24}{n:>9,} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
