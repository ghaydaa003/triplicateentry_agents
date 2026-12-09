"""sandbox_audit.log: parse, find each host's clock offset, convert to UTC, map to canonical.

Owner: Mariam Nehad.

Public functions (team guide, section 8.3):
    parse_sandbox_log(path, ...)          -> (log_df, rejects)
    infer_host_offsets(log_df, flows, ...) -> per-host offset table
    apply_offsets(log_df, offsets)        -> log_df with log_time_utc
    sandbox_to_canonical(log_df, sessions, ...) -> canonical rows
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from kestrel import common as c
from kestrel.network import ip_to_host_map

SOURCE_FILE = "sandbox_audit.log"
SOURCE_FORMAT = "syslog"
YEAR = 2026                    # pack covers 2026-01-31 .. 2026-03-31 (finding N-09)

LINE_RE = re.compile(
    r'^(?P<log_time>\w{3}\s+\d{1,2} \d{2}:\d{2}:\d{2}) (?P<host>\S+) '
    r'(?P<process>[^\[]+)\[(?P<pid>\d+)\]: (?P<kv>.*)$')
KV_RE = re.compile(r'(\w+)=(\S+)')
KEYS = ["session", "instance", "decision", "action", "target", "reason", "policy_version"]
DECISIONS = {"ALLOW", "DENY"}
ACTIONS = {"socket_connect", "file_read", "file_write", "process_spawn", "setuid", "mount", "ptrace"}
ESCALATION_ACTIONS = {"setuid", "mount", "ptrace"}


# --------------------------------------------------------------------------------------
# 1. parse
# --------------------------------------------------------------------------------------
def parse_sandbox_log(path: str | Path = c.RAW_DIR / SOURCE_FILE,
                      known_sessions: set[str] | None = None,
                      unknown_agent_sessions: set[str] | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read the syslog text file line by line and split it into parsed lines and rejects.

    In plain words:
      1. Each physical line gets its line number (from 1).
      2. A line must match the syslog pattern AND contain all 7 key=value fields,
         otherwise it is cut off -> UNPARSEABLE_RECORD (finding N-06).
      3. An exact copy of an earlier line -> DUPLICATE_EVENT_ID; the first copy is kept.
         The log has no ID, so the whole line is the natural key (N-07, Lead).
      4. '-' is the syslog null marker -> becomes null (N-08).
      5. Optional session checks (same rule as flows):
         unknown agent -> UNKNOWN_AGENT_ID, session not accepted -> ORPHAN_EVENT.
      6. A value outside the known lists (decision / action) -> SCHEMA_VIOLATION.

    Returns (log_df, rejects). log_df has: log_time (text, no year), host, process, pid,
    session_id, sandbox_instance_id, decision, action, target, reason, policy_version,
    _line, _raw. The clock is NOT fixed here; that is apply_offsets().
    """
    text = Path(path).read_text(encoding="utf-8")
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines = lines[:-1]                         # file ends with a newline
    n_read = len(lines)

    rows = []
    for i, line in enumerate(lines, start=1):
        m = LINE_RE.match(line)
        kv = dict(KV_RE.findall(m["kv"])) if m else {}
        ok = bool(m) and all(k in kv for k in KEYS)
        row = {"_line": i, "_raw": line, "_parsed": ok}
        if ok:
            row.update({"log_time": " ".join(m["log_time"].split()), "host": m["host"],
                        "process": m["process"].strip(), "pid": m["pid"], **{k: kv[k] for k in KEYS}})
        rows.append(row)
    df = pd.DataFrame(rows)
    df = df.rename(columns={"session": "session_id", "instance": "sandbox_instance_id"})
    for col in ["session_id", "sandbox_instance_id", "decision", "action", "target", "reason", "policy_version"]:
        if col not in df:
            df[col] = pd.NA
        df[col] = df[col].replace("-", pd.NA)       # syslog null marker

    no_rule = pd.Series(False, index=df.index)
    parsed = df["_parsed"]
    unknown_agent = (parsed & df["session_id"].isin(unknown_agent_sessions)) if unknown_agent_sessions else no_rule
    orphan = ((parsed & df["session_id"].notna() & ~df["session_id"].isin(known_sessions) & ~unknown_agent)
              if known_sessions is not None else no_rule)
    checks = {
        "DUPLICATE_EVENT_ID": parsed & df["_raw"].duplicated(keep="first"),
        "UNKNOWN_AGENT_ID": unknown_agent,
        "ORPHAN_EVENT": orphan,
        "MISSING_REQUIRED_FIELD": parsed & df[["session_id", "decision", "action"]].isna().any(axis=1),
        "UNPARSEABLE_RECORD": ~parsed,
        "SCHEMA_VIOLATION": parsed & (~df["decision"].isin(DECISIONS) | ~df["action"].isin(ACTIONS)),
    }
    broken = pd.DataFrame(checks)
    is_bad = broken.any(axis=1)

    parts = []
    if is_bad.any():
        reasons = broken[is_bad].apply(lambda r: c.pick_reason([k for k, v in r.items() if v]), axis=1)
        for reason, idx in reasons.groupby(reasons).groups.items():
            raw = df.loc[idx, ["_line", "_raw"]].rename(columns={"_raw": "line_text"})
            raw["_key"] = raw["_line"].astype(str)          # log has no PK: record_key = line number
            parts.append(c.make_rejects(raw, source_file=SOURCE_FILE, source_format=SOURCE_FORMAT,
                                        reason=reason, detail=f"log line failed rule {reason}",
                                        key_col="_key"))
    rejects = (pd.concat(parts) if parts else pd.DataFrame(columns=c.REJECT_COLUMNS)).sort_values("line_number")

    log_df = df[~is_bad].drop(columns="_parsed").copy()
    assert len(log_df) + len(rejects) == n_read, "conservation check failed"
    return log_df, rejects


def _naive_time(log_df: pd.DataFrame) -> pd.Series:
    """'Mar 14 11:22:04' + year -> naive datetime (host-local time)."""
    return pd.to_datetime(f"{YEAR} " + log_df["log_time"], format="%Y %b %d %H:%M:%S", errors="coerce")


# --------------------------------------------------------------------------------------
# 2. find the clock offset per host
# --------------------------------------------------------------------------------------
def infer_host_offsets(log_df: pd.DataFrame, flows: pd.DataFrame,
                       tool_calls: pd.DataFrame | None = None) -> pd.DataFrame:
    """Work out each host's offset from UTC (method written in docs/parts/nehad.md).

    In plain words:
      A. Pair socket_connect lines with flows that are the same connection:
         same session, same instance, same port, same destination (flow host or IP;
         blank flow hosts are first filled from the 1:1 IP->host map).
         For each pair: log_time - flow_time in hours, rounded to the nearest half hour.
         The most common value per host is that host's offset.
      B. Hosts with no socket_connect lines: same idea against activity tool.call times
         (tool_calls needs session_id, event_time_utc). Rounded to the nearest hour.
      C. A host found by neither method gets no offset (its lines stay unplaced).

    flows: accepted flows from network.load_flows (needs flow_time_utc, dst_host, dst_ip, ...).
    Returns one row per host: host, offset_hours, method, n_pairs, spread_min_s, spread_max_s,
    n_offsets_seen (1 = the offset never changes), n_lines.
    """
    log_t = _naive_time(log_df)
    lg = log_df.assign(log_time_naive=log_t)
    n_lines = lg.groupby("host").size().rename("n_lines")

    # ---- A: flows
    fl = flows.copy()
    host = fl["dst_host"].astype("string").fillna("")
    ip_map = ip_to_host_map(fl.assign(dst_host=host))
    fl["host_filled"] = host.where(host != "", fl["dst_ip"].map(ip_map)).fillna("")
    fl["flow_time_naive"] = fl["flow_time_utc"].dt.tz_localize(None)
    fl["dst_port"] = fl["dst_port"].astype(str)

    sc = lg[lg["action"] == "socket_connect"].copy()
    sc[["t_dst", "t_port"]] = sc["target"].str.rsplit(":", n=1, expand=True)
    cand = sc.merge(fl[["session_id", "sandbox_instance_id", "dst_port", "dst_ip", "host_filled", "flow_time_naive"]],
                    left_on=["session_id", "sandbox_instance_id", "t_port"],
                    right_on=["session_id", "sandbox_instance_id", "dst_port"])
    cand["dst_agrees"] = (cand["t_dst"] == cand["host_filled"]) | (cand["t_dst"] == cand["dst_ip"])
    cand["diff_h"] = (cand["log_time_naive"] - cand["flow_time_naive"]).dt.total_seconds() / 3600
    cand["offset_h"] = (cand["diff_h"] * 2).round() / 2
    cand["dist"] = (cand["diff_h"] - cand["offset_h"]).abs()
    pairs = (cand[cand["dst_agrees"]].sort_values("dist").drop_duplicates("_line"))
    pairs["resid_s"] = (pairs["diff_h"] - pairs["offset_h"]) * 3600

    a = pairs.groupby("host").agg(
        offset_hours=("offset_h", lambda s: s.mode().iloc[0]),
        n_offsets_seen=("offset_h", "nunique"),
        n_pairs=("offset_h", "size"),
        spread_min_s=("resid_s", "min"),
        spread_max_s=("resid_s", "max"))
    a["method"] = "flows"

    # ---- B: activity tool calls, for hosts not placed by A
    rest = set(n_lines.index) - set(a.index)
    b = pd.DataFrame()
    if rest and tool_calls is not None:
        tc = tool_calls[["session_id", "event_time_utc"]].dropna()
        tc = tc.assign(et=tc["event_time_utc"].dt.tz_localize(None))
        m = lg[lg["host"].isin(rest)][["_line", "host", "session_id", "log_time_naive"]].merge(tc, on="session_id")
        m["diff_h"] = (m["log_time_naive"] - m["et"]).dt.total_seconds() / 3600
        m["offset_h"] = m["diff_h"].round()
        m["dist"] = (m["diff_h"] - m["offset_h"]).abs()
        best = m.sort_values("dist").drop_duplicates("_line")
        b = best.groupby("host").agg(offset_hours=("offset_h", lambda s: s.mode().iloc[0]),
                                     n_offsets_seen=("offset_h", "nunique"),
                                     n_pairs=("offset_h", "size"))
        b["method"] = "activity_tool_calls"

    out = pd.concat([a, b]).join(n_lines, how="right")
    out["method"] = out["method"].fillna("none")
    return out.reset_index().rename(columns={"index": "host"})


# --------------------------------------------------------------------------------------
# 3. apply
# --------------------------------------------------------------------------------------
def apply_offsets(log_df: pd.DataFrame, offsets: pd.DataFrame) -> pd.DataFrame:
    """Add log_time_utc = local log time - host offset (local = UTC + offset).

    Lines whose host has no offset keep log_time_utc empty and get the flag
    offset_unknown (profiling found 0 such lines). Every placed line gets
    timestamp_offset_inferred, because the offset was worked out, not written in the file.
    """
    out = log_df.copy()
    off = out["host"].map(offsets.set_index("host")["offset_hours"])
    local = _naive_time(out)
    out["log_time_utc"] = (local - pd.to_timedelta(off, unit="h")).dt.tz_localize("UTC")
    flags = out["quality_flags"] if "quality_flags" in out else pd.Series(pd.NA, index=out.index, dtype="string")
    flags = c.add_flag(flags, off.notna(), "timestamp_offset_inferred")
    flags = c.add_flag(flags, off.isna(), "offset_unknown")
    out["quality_flags"] = flags
    return out


# --------------------------------------------------------------------------------------
# 4. canonical
# --------------------------------------------------------------------------------------
def sandbox_to_canonical(log_df: pd.DataFrame, sessions: pd.DataFrame,
                         resolve_agent_sk=None, attach_policy_version=None,
                         egress_violation=None, in_policy_overlap=None) -> pd.DataFrame:
    """Turn parsed, clock-fixed log lines into canonical activity rows.

    In plain words: every line becomes one row with activity_type = sandbox_decision.
    Tenant, agent and rulebook (sandbox_profile_id) come from the Lead's session table.

    policy_version_applied:
      Hesham's attach_policy_version(df) when given (newest version wins in an overlap).
      Until then, the log's own policy_version is used (it never disagreed with the
      version in force, N-25) and the row is flagged policy_version_from_log.
      No profile / no version -> null + flag no_effective_policy (N-23).

    is_policy_violation (was the attempted action outside the policy?):
      DENY                                   -> True  (the sandbox caught a rule break)
      ALLOW + NO_NETWORK_POLICY              -> True  (no network block = no egress, N-13)
      ALLOW + WILDCARD_MATCH_UNVERIFIED      -> Hesham's egress_violation(df) when given,
                                                else null + flag wildcard_unverified (N-14)
      other ALLOW                            -> False
      no effective policy                    -> null (unknown, N-23)
    """
    want = ["session_id", "tenant_id", "agent_id", "release_version", "task_id", "sandbox_profile_id"]
    have = [col for col in want if col in sessions.columns]
    df = log_df.merge(sessions[have].drop_duplicates("session_id"), on="session_id", how="left")
    df["event_time_utc"] = df["log_time_utc"]
    flags = df["quality_flags"].astype("string") if "quality_flags" in df else pd.Series(pd.NA, index=df.index, dtype="string")

    # policy version
    if attach_policy_version is not None:
        pv = attach_policy_version(df)
    else:
        pv = pd.to_numeric(df["policy_version"], errors="coerce").astype("Int64")
        flags = c.add_flag(flags, pv.notna(), "policy_version_from_log")
    df["policy_version_applied"] = pv
    no_policy = pd.Series(pv, index=df.index).isna()
    flags = c.add_flag(flags, no_policy, "no_effective_policy")

    # violation
    deny = df["decision"].eq("DENY")
    no_net = df["decision"].eq("ALLOW") & df["reason"].eq("NO_NETWORK_POLICY")
    wildcard = df["decision"].eq("ALLOW") & df["reason"].eq("WILDCARD_MATCH_UNVERIFIED")
    viol = pd.Series(False, index=df.index, dtype="boolean")
    viol[deny | no_net] = True
    if egress_violation is not None:
        tgt = df["target"].str.rsplit(":", n=1, expand=True)
        df["dst_host"], df["dst_port"] = tgt[0], pd.to_numeric(tgt[1], errors="coerce")
        df["dst_ip"] = pd.NA
        viol[wildcard] = pd.Series(egress_violation(df), index=df.index)[wildcard].astype("boolean")
    else:
        viol[wildcard] = pd.NA
        flags = c.add_flag(flags, wildcard, "wildcard_unverified")
    viol[no_policy] = pd.NA
    if in_policy_overlap is not None:
        flags = c.add_flag(flags, pd.Series(in_policy_overlap(df), index=df.index).fillna(False).astype(bool),
                           "policy_overlap")
    flags = c.add_flag(flags, no_net, "decision_contradicts_policy")

    risk = pd.Series(pd.NA, index=df.index, dtype="string")
    risk = c.add_flag(risk, deny, "sandbox_deny")
    risk = c.add_flag(risk, df["action"].isin(ESCALATION_ACTIONS) | df["reason"].eq("ESCALATION_FORBIDDEN"),
                      "escalation_attempt")
    risk = c.add_flag(risk, viol.fillna(False).astype(bool), "policy_violation")

    flags = c.add_flag(flags, df["tenant_id"].isna() if "tenant_id" in df else pd.Series(True, index=df.index),
                       "session_not_found")

    out = pd.DataFrame({
        "activity_id": "sbx:L" + df["_line"].astype(str),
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
        "activity_type": "sandbox_decision",
        "activity_subtype": df["action"],
        "status": df["reason"],
        "verdict": df["decision"],
        "target_resource": df["target"],
        "policy_version_applied": df["policy_version_applied"],
        "is_policy_violation": viol,
        "risk_indicators": risk,
        "quality_flags": flags,
    }, index=df.index)
    if resolve_agent_sk is not None:
        out["agent_sk"] = resolve_agent_sk(df)
    return c.conform_canonical(out)
