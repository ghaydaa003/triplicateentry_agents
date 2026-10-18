"""network_flows.csv: load, validate, and map to the canonical activity table.

Owner: Mariam Nehad.

Public functions (team contract, section 5.2):
    session_inputs()               -> (sessions, unknown_agent_sessions)   shared helper
    load_flows(path, ...)          -> (accepted, rejects)
    flows_to_canonical(flows, ...) -> canonical rows
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from kestrel import common as c

SOURCE_FILE = "network_flows.csv"
SOURCE_FORMAT = "csv"

REQUIRED = ["flow_id", "session_id", "flow_time", "src_ip", "dst_ip", "dst_port", "protocol", "verdict"]
PROTOCOLS = {"https", "http", "ssh", "smb", "dns", "rdp"}      # Dataset Description 3.6
VERDICTS = {"allowed", "blocked", "logged_only"}
IP_RE = r"^(25[0-5]|2[0-4]\d|1?\d?\d)(\.(25[0-5]|2[0-4]\d|1?\d?\d)){3}$"


# --------------------------------------------------------------------------------------
# shared helper: the Lead's session table + the sessions of unknown agents
# --------------------------------------------------------------------------------------
def session_inputs(interim_dir: Path = c.INTERIM_DIR) -> tuple[pd.DataFrame, set[str]]:
    """Read the Lead's outputs that my three sources need.

    sessions:               data/interim/sessions.parquet (one row per accepted session,
                            includes sandbox_profile_id).
    unknown_agent_sessions: session_ids of activity rows the Lead rejected as
                            UNKNOWN_AGENT_ID (ag_999 / ag_321). The session_id sits inside
                            raw_payload (a JSON string), so we read it from there.
    """
    sessions = pd.read_parquet(interim_dir / "sessions.parquet")
    unknown = set()
    rej_path = interim_dir / "activity_rejects.parquet"
    if rej_path.exists():
        rej = pd.read_parquet(rej_path, columns=["reason", "raw_payload"])
        rej = rej[rej["reason"] == "UNKNOWN_AGENT_ID"]
        unknown = {json.loads(p).get("session_id") for p in rej["raw_payload"]} - {None}
    return sessions, unknown


def ip_to_host_map(flows: pd.DataFrame) -> pd.Series:
    """Build dst_ip -> dst_host from the flows that DO have a host.

    Only used if the mapping is one-to-one (each IP has exactly one host and each host
    exactly one IP). Profiling showed 11 such pairs with zero exceptions (finding N-03).
    If that ever stops being true, the map is not trusted and nothing is filled.
    """
    named = flows.loc[flows["dst_host"] != "", ["dst_ip", "dst_host"]].drop_duplicates()
    one_to_one = (named.groupby("dst_ip")["dst_host"].nunique().max() == 1
                  and named.groupby("dst_host")["dst_ip"].nunique().max() == 1)
    if named.empty or not one_to_one:
        return pd.Series(dtype="string")
    return named.set_index("dst_ip")["dst_host"]


# --------------------------------------------------------------------------------------
# load
# --------------------------------------------------------------------------------------
def load_flows(path: str | Path = c.RAW_DIR / SOURCE_FILE,
               known_sessions: set[str] | None = None,
               unknown_agent_sessions: set[str] | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read network_flows.csv and split it into accepted rows and rejects.

    In plain words:
      1. Read every column as text, so the original value can be stored in a reject.
      2. Give each row its CSV line number (header = line 1, so first row = line 2).
      3. Check each row against a list of rules. If a row breaks several rules,
         common.pick_reason keeps the first one in the official order.
      4. Rows that break no rule are accepted. Small issues do not reject the row;
         they become quality flags.
      5. Fill an empty dst_host from the IP -> host map (team decision, N-03).
         Connections made straight to an IP with no name stay empty (N-27).

    known_sessions:          accepted session_ids (from the Lead's sessions table).
                             A flow whose session is not there -> ORPHAN_EVENT.
                             If None, that check is skipped.
    unknown_agent_sessions:  sessions of unknown agents -> UNKNOWN_AGENT_ID
                             (it comes before ORPHAN_EVENT in the official order).

    Returns (accepted, rejects). accepted keeps the original columns plus:
      flow_time_utc, dst_port / bytes as int, _line, quality_flags.
    """
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    raw["_line"] = raw.index + 2
    n_read = len(raw)

    df = raw.copy()
    for col in ["protocol", "verdict", "dst_host"]:
        df[col] = df[col].str.strip().str.lower()
    df["geo_country"] = df["geo_country"].str.strip().str.upper()
    df["flow_time_utc"] = c.parse_to_utc(df["flow_time"])
    port = pd.to_numeric(df["dst_port"], errors="coerce")
    b_sent = pd.to_numeric(df["bytes_sent"], errors="coerce")
    b_recv = pd.to_numeric(df["bytes_received"], errors="coerce")
    no_rule = pd.Series(False, index=df.index)

    # one boolean column per rule -> True means "this rule is broken"
    unknown_agent = (df["session_id"].isin(unknown_agent_sessions)
                     if unknown_agent_sessions else no_rule)
    orphan = ((~df["session_id"].isin(known_sessions) & (df["session_id"] != "") & ~unknown_agent)
              if known_sessions is not None else no_rule)
    checks = {
        "DUPLICATE_EVENT_ID": df["flow_id"].duplicated(keep="first") & (df["flow_id"] != ""),
        "UNKNOWN_AGENT_ID": unknown_agent,
        "MALFORMED_TIMESTAMP": (df["flow_time"] != "") & df["flow_time_utc"].isna(),
        "ORPHAN_EVENT": orphan,
        "MISSING_REQUIRED_FIELD": (df[REQUIRED] == "").any(axis=1),
        "INVALID_NUMERIC_RANGE": (port.notna() & ((port < 1) | (port > 65535)))
                                 | (b_sent < 0) | (b_recv < 0),
        "SCHEMA_VIOLATION": (port.isna() & (df["dst_port"] != ""))
                            | (b_sent.isna() & (df["bytes_sent"] != ""))
                            | (b_recv.isna() & (df["bytes_received"] != ""))
                            | (~df["protocol"].isin(PROTOCOLS) & (df["protocol"] != ""))
                            | (~df["verdict"].isin(VERDICTS) & (df["verdict"] != ""))
                            | (~df["src_ip"].str.match(IP_RE) & (df["src_ip"] != ""))
                            | (~df["dst_ip"].str.match(IP_RE) & (df["dst_ip"] != "")),
    }
    broken = pd.DataFrame(checks)
    is_bad = broken.any(axis=1)

    # rejects: one reason per row, built from the ORIGINAL (raw) values
    parts = []
    if is_bad.any():
        reasons = broken[is_bad].apply(lambda r: c.pick_reason([k for k, v in r.items() if v]), axis=1)
        for reason, idx in reasons.groupby(reasons).groups.items():
            parts.append(c.make_rejects(raw.loc[idx], source_file=SOURCE_FILE,
                                        source_format=SOURCE_FORMAT, reason=reason,
                                        detail=f"flow failed rule {reason}", key_col="flow_id"))
    rejects = (pd.concat(parts) if parts else pd.DataFrame(columns=c.REJECT_COLUMNS)).sort_values("line_number")

    # accepted rows: typed numbers, filled hosts, flags
    accepted = df[~is_bad].copy()
    accepted["dst_port"] = port[~is_bad].astype("int64")
    accepted["bytes_sent"] = b_sent[~is_bad].astype("int64")
    accepted["bytes_received"] = b_recv[~is_bad].astype("int64")

    ip_map = ip_to_host_map(df)
    blank = accepted["dst_host"] == ""
    inferred = blank & accepted["dst_ip"].isin(ip_map.index)
    accepted.loc[inferred, "dst_host"] = accepted.loc[inferred, "dst_ip"].map(ip_map)
    direct_ip = blank & ~inferred
    for col in ["dst_host", "geo_country"]:
        accepted[col] = accepted[col].replace("", pd.NA)          # empty -> null, never 0

    flags = pd.Series(pd.NA, index=accepted.index, dtype="string")
    flags = c.add_flag(flags, inferred, "dst_host_inferred")
    flags = c.add_flag(flags, direct_ip, "direct_ip_connection")
    flags = c.add_flag(flags, accepted["dst_ip"].str.startswith("10."), "private_destination")
    accepted["quality_flags"] = flags

    assert len(accepted) + len(rejects) == n_read, "conservation check failed"
    return accepted, rejects


# --------------------------------------------------------------------------------------
# canonical
# --------------------------------------------------------------------------------------
def flows_to_canonical(flows: pd.DataFrame, sessions: pd.DataFrame,
                       resolve_agent_sk=None, attach_policy_version=None,
                       egress_violation=None, in_policy_overlap=None) -> pd.DataFrame:
    """Turn accepted flows into canonical activity rows.

    In plain words: every flow becomes one row of the shared table, with
    activity_type = network_flow. The flow file has no tenant or agent, so we look
    them up in the Lead's session table, including the session's sandbox_profile_id
    (which rulebook applies).

    Hesham's functions are passed in (None = not available yet; the column stays null):
      resolve_agent_sk(df)       -> Series agent_sk (agent version current at event_time)
      attach_policy_version(df)  -> Series policy_version_applied (needs sandbox_profile_id,
                                    event_time_utc; newest version wins in an overlap)
      egress_violation(df)       -> Series True / False / null (null = no effective policy)
      in_policy_overlap(df)      -> Series True where two policy versions overlap -> flag policy_overlap

    Hesham's real functions take extra tables, so pass small wrappers, e.g.
        pv, pt, pe, prej = policy.load_policies(c.RAW_DIR / "sandbox_policies.json")
        attach_policy_version=lambda d: policy.attach_policy_version(d, pv)
        egress_violation=lambda d: policy.egress_violation(d, pv, pe)

    The df handed to them has: sandbox_profile_id, event_time_utc, dst_host, dst_ip,
    dst_port, policy_version_applied (after attach). Check the column names with Hesham.
    """
    want = ["session_id", "tenant_id", "agent_id", "release_version", "task_id", "sandbox_profile_id"]
    have = [col for col in want if col in sessions.columns]
    df = flows.merge(sessions[have].drop_duplicates("session_id"), on="session_id", how="left")
    df["event_time_utc"] = df["flow_time_utc"]

    out = pd.DataFrame({
        "activity_id": "flow:" + df["flow_id"],
        "source_file": SOURCE_FILE,
        "source_format": SOURCE_FORMAT,
        "source_line": df["_line"],
        "event_time_utc": df["event_time_utc"],
        "ingest_time_utc": pd.NaT,              # flows carry no ingest time
        "lateness_s": pd.NA,
        "tenant_id": df.get("tenant_id"),
        "agent_id": df.get("agent_id"),
        "release_version": df.get("release_version"),
        "session_id": df["session_id"],
        "task_id": df.get("task_id"),
        "activity_type": "network_flow",
        "activity_subtype": df["protocol"],
        "status": pd.NA,
        "verdict": df["verdict"],
        "target_resource": df["dst_host"].fillna(df["dst_ip"]) + ":" + df["dst_port"].astype(str),
        "quality_flags": df["quality_flags"],
    }, index=df.index)

    if resolve_agent_sk is not None:
        out["agent_sk"] = resolve_agent_sk(df)
    if attach_policy_version is not None:
        df["policy_version_applied"] = attach_policy_version(df)
        out["policy_version_applied"] = df["policy_version_applied"]
        out["quality_flags"] = c.add_flag(out["quality_flags"], df["policy_version_applied"].isna(),
                                          "no_effective_policy")
    if egress_violation is not None:
        out["is_policy_violation"] = egress_violation(df)
    if in_policy_overlap is not None:
        out["quality_flags"] = c.add_flag(out["quality_flags"],
                                          pd.Series(in_policy_overlap(df), index=df.index).fillna(False).astype(bool),
                                          "policy_overlap")

    risk = pd.Series(pd.NA, index=out.index, dtype="string")
    risk = c.add_flag(risk, out["verdict"].eq("blocked"), "egress_blocked")
    if "is_policy_violation" in out:
        risk = c.add_flag(risk, out["is_policy_violation"].fillna(False).astype(bool), "egress_violation")
    risk = c.add_flag(risk, out["quality_flags"].fillna("").str.contains("direct_ip_connection"), "direct_ip_egress")
    out["risk_indicators"] = risk

    out["quality_flags"] = c.add_flag(out["quality_flags"], out["tenant_id"].isna(), "session_not_found")
    return c.conform_canonical(out)
