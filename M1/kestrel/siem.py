"""siem_alerts.json: flatten the alerts, convert to UTC, map to canonical.

Owner: Mariam Nehad.

Public functions (team guide, section 8.4):
    load_siem(path)                                -> (alerts, rejects)
    siem_to_canonical(alerts, matches, sessions)   -> canonical rows
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from kestrel import common as c

SOURCE_FILE = "siem_alerts.json"
SOURCE_FORMAT = "json"
IP_RE = r"^(25[0-5]|2[0-4]\d|1?\d?\d)(\.(25[0-5]|2[0-4]\d|1?\d?\d)){3}$"
SEVERITIES = {"low", "medium", "high", "critical"}
REQUIRED = ["alert_id", "detected_at", "source_ip", "dst_host", "dst_port"]


def load_siem(path: str | Path = c.RAW_DIR / SOURCE_FILE) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read the nested JSON export and turn it into one flat row per alert.

    In plain words:
      1. The file is an envelope {generated_at, source, alerts: [...]}; we take the list.
      2. Each alert gets its position in the list as line number (from 1).
      3. The nested parts are flattened: destination.host -> dst_host,
         destination.port -> dst_port, technique.id -> technique_id, technique.name -> technique_name.
      4. detected_at carries its own offset (+02:00, +03:00 or -05:00, one per source system,
         finding N-16); parse_to_utc converts each one to UTC.
      5. Rule checks (one reason per bad alert, official order):
         duplicate alert_id, broken time, missing field, number out of range
         (confidence 0-1, port 1-65535), not an object / not readable, wrong format.

    Returns (alerts, rejects). alerts columns: alert_id, source_system, severity,
    detected_at (raw), detected_at_utc, source_ip, dst_host, dst_port (int), technique_id,
    technique_name, rule, confidence (float), _line.
    """
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    items = doc.get("alerts", []) if isinstance(doc, dict) else []
    n_read = len(items)

    rows = []
    for i, a in enumerate(items, start=1):
        ok = isinstance(a, dict)
        dest = a.get("destination") if ok else None
        tech = a.get("technique") if ok else None
        ok = ok and isinstance(dest, dict) and (tech is None or isinstance(tech, dict))
        rows.append({
            "_line": i, "_ok": ok, "_raw": json.dumps(a, default=str),
            "alert_id": a.get("alert_id") if isinstance(a, dict) else None,
            "source_system": a.get("source_system") if isinstance(a, dict) else None,
            "severity": a.get("severity") if isinstance(a, dict) else None,
            "detected_at": a.get("detected_at") if isinstance(a, dict) else None,
            "source_ip": a.get("source_ip") if isinstance(a, dict) else None,
            "dst_host": dest.get("host") if isinstance(dest, dict) else None,
            "dst_port": dest.get("port") if isinstance(dest, dict) else None,
            "technique_id": tech.get("id") if isinstance(tech, dict) else None,
            "technique_name": tech.get("name") if isinstance(tech, dict) else None,
            "rule": a.get("rule") if isinstance(a, dict) else None,
            "confidence": a.get("confidence") if isinstance(a, dict) else None,
        })
    df = pd.DataFrame(rows)
    if df.empty:
        return df, pd.DataFrame(columns=c.REJECT_COLUMNS)

    for col in ["alert_id", "source_system", "severity", "detected_at", "source_ip", "dst_host",
                "technique_id", "technique_name", "rule"]:
        df[col] = df[col].astype("string").str.strip()
    for col in ["source_system", "severity", "rule"]:
        df[col] = df[col].str.lower()
    df["detected_at_utc"] = c.parse_to_utc(df["detected_at"])
    port = pd.to_numeric(df["dst_port"], errors="coerce")
    conf = pd.to_numeric(df["confidence"], errors="coerce")
    missing = df[REQUIRED].isna() | (df[REQUIRED].astype("string") == "")

    checks = {
        "DUPLICATE_EVENT_ID": df["alert_id"].notna() & df["alert_id"].duplicated(keep="first"),
        "MALFORMED_TIMESTAMP": df["detected_at"].notna() & df["detected_at_utc"].isna(),
        "MISSING_REQUIRED_FIELD": df["_ok"] & missing.any(axis=1),
        "INVALID_NUMERIC_RANGE": (port.notna() & ((port < 1) | (port > 65535)))
                                 | (conf.notna() & ((conf < 0) | (conf > 1))),
        "UNPARSEABLE_RECORD": ~df["_ok"],
        "SCHEMA_VIOLATION": (port.isna() & df["dst_port"].notna())
                            | (conf.isna() & df["confidence"].notna())
                            | (df["source_ip"].notna() & ~df["source_ip"].fillna("").str.match(IP_RE))
                            | (df["dst_host"].notna() & ~df["dst_host"].fillna("").str.match(IP_RE))
                            | (df["severity"].notna() & ~df["severity"].isin(SEVERITIES)),
    }
    broken = pd.DataFrame(checks).fillna(False)
    is_bad = broken.any(axis=1)

    parts = []
    if is_bad.any():
        reasons = broken[is_bad].apply(lambda r: c.pick_reason([k for k, v in r.items() if v]), axis=1)
        for reason, idx in reasons.groupby(reasons).groups.items():
            raw = df.loc[idx, ["_line", "alert_id", "_raw"]].rename(columns={"_raw": "alert_json"})
            parts.append(c.make_rejects(raw, source_file=SOURCE_FILE, source_format=SOURCE_FORMAT,
                                        reason=reason, detail=f"alert failed rule {reason}", key_col="alert_id"))
    rejects = (pd.concat(parts) if parts else pd.DataFrame(columns=c.REJECT_COLUMNS)).sort_values("line_number")

    alerts = df[~is_bad].drop(columns=["_ok", "_raw"]).copy()
    alerts["dst_port"] = port[~is_bad].astype("int64")
    alerts["confidence"] = conf[~is_bad].astype(float)
    assert len(alerts) + len(rejects) == n_read, "conservation check failed"
    return alerts, rejects


def siem_to_canonical(alerts: pd.DataFrame, matches: pd.DataFrame, sessions: pd.DataFrame,
                      resolve_agent_sk=None) -> pd.DataFrame:
    """Turn alerts into canonical activity rows (activity_type = siem_alert).

    In plain words: the alert itself has no session. It only gets one when
    correlate.correlate_siem found exactly ONE session for it ("matched").
    Ambiguous and unmatched alerts keep session_id empty and get a flag saying why:
      uncorrelated_external   source_ip never appears in the flows (outside the platform)
      unmatched_alert         source_ip is known, but no flow inside the time window
      ambiguous_correlation   2+ sessions inside the window; we do not choose one
    matches: the per-alert table from correlate.correlate_siem (one row per alert for
    matched/unmatched, one row per candidate for ambiguous).
    """
    per_alert = (matches.sort_values("gap_s", key=lambda s: s.abs(), na_position="last")
                        .drop_duplicates("alert_id")[["alert_id", "match_status", "source_ip_in_flows"]])
    matched = matches[matches["match_status"] == "matched"][["alert_id", "session_id"]]
    df = alerts.merge(per_alert, on="alert_id", how="left").merge(matched, on="alert_id", how="left")
    want = ["session_id", "tenant_id", "agent_id", "release_version", "task_id"]
    have = [col for col in want if col in sessions.columns]
    df = df.merge(sessions[have].drop_duplicates("session_id"), on="session_id", how="left")
    df["event_time_utc"] = df["detected_at_utc"]

    flags = pd.Series(pd.NA, index=df.index, dtype="string")
    status = df["match_status"].fillna("unmatched")
    external = status.eq("unmatched") & ~df["source_ip_in_flows"].fillna(False).astype(bool)
    flags = c.add_flag(flags, external, "uncorrelated_external")
    flags = c.add_flag(flags, status.eq("unmatched") & ~external, "unmatched_alert")
    flags = c.add_flag(flags, status.eq("ambiguous"), "ambiguous_correlation")

    risk = pd.Series(pd.NA, index=df.index, dtype="string")
    for tid in df["technique_id"].dropna().unique():
        risk = c.add_flag(risk, df["technique_id"].eq(tid), str(tid))
    risk = c.add_flag(risk, df["severity"].isin(["high", "critical"]), "siem_high_severity")

    out = pd.DataFrame({
        "activity_id": "siem:" + df["alert_id"],
        "source_file": SOURCE_FILE,
        "source_format": SOURCE_FORMAT,
        "source_line": df["_line"],
        "event_time_utc": df["event_time_utc"],
        "ingest_time_utc": pd.NaT,
        "lateness_s": pd.NA,
        "tenant_id": df.get("tenant_id"),
        "agent_id": df.get("agent_id"),
        "release_version": df.get("release_version"),
        "session_id": df["session_id"],
        "task_id": df.get("task_id"),
        "activity_type": "siem_alert",
        "activity_subtype": df["rule"],
        "status": df["severity"],
        "verdict": status,
        "target_resource": df["dst_host"] + ":" + df["dst_port"].astype(str),
        "risk_indicators": risk,
        "quality_flags": flags,
    }, index=df.index)
    if resolve_agent_sk is not None:
        out["agent_sk"] = resolve_agent_sk(df)
    return c.conform_canonical(out)
