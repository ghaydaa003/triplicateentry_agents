"""Flatten sandbox_policies.json; policy-version and violation logic.
Owner: Mariam Hesham"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from kestrel import common






SOURCE_FILE = "sandbox_policies.json"
SOURCE_FORMAT = "json"

# Nested JSON keys -> simple column names
_RENAME = {
    "network.egress_allowlist": "egress_allowlist",
    "network.denied_ports": "denied_ports",
    "network.max_egress_mb": "max_egress_mb",
    "filesystem.read_scope": "read_scope",
    "filesystem.write_scope": "write_scope",
    "resources.max_runtime_s": "max_runtime_s",
    "resources.max_memory_mb": "max_memory_mb",
}

_REJECT_DETAIL = {
    "DUPLICATE_EVENT_ID": "duplicate (sandbox_profile_id, policy_version); first copy kept",
    "MISSING_REQUIRED_FIELD": "sandbox_profile_id, policy_version or valid_from missing",
    "MALFORMED_TIMESTAMP": "valid_from or valid_to cannot be parsed",
    "SCHEMA_VIOLATION": "policy_version is not an integer",
}

VERSION_COLUMNS = [
    "sandbox_profile_id", "policy_version",
    "valid_from", "valid_to",                                  # raw strings, as in the file
    "valid_from_utc", "valid_to_utc", "effective_to_utc",      # parsed UTC; effective_to = after overlap rule
    "has_network_block", "denied_ports", "max_egress_mb",
    "read_scope", "write_scope", "max_runtime_s", "max_memory_mb",
    "escalation_allowed", "_line", "quality_flags",
]


def load_policies(path: str | Path):
    """Read sandbox_policies.json and flatten it into tables.

    Returns (policy_versions, policy_tools, policy_egress, rejects):
      policy_versions: one row per (sandbox_profile_id, policy_version), with UTC
          validity window. effective_to_utc applies the overlap rule (finding H-15):
          when two versions of a profile overlap, the older one ends where the newer
          one starts (flag valid_to_clipped). valid_to_utc keeps the file's value.
          has_network_block = False means the version allows no egress (H-16).
      policy_tools:  one row per (profile, version, allowed tool_id)
      policy_egress: one row per (profile, version, egress allowlist pattern)
      rejects:       unusable policy objects, built with common.make_rejects
    Line number = position of the object in the JSON list, counted from 1.
    """
    path = Path(path)
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, list):
        raise ValueError(f"{path.name}: expected a JSON list, got {type(data).__name__}")

    # 1. Flatten: nested objects become columns (network.max_egress_mb -> max_egress_mb)
    raw = pd.json_normalize(data).rename(columns=_RENAME)
    for col in ["sandbox_profile_id", "valid_from", "valid_to", "allowed_tools",
                "escalation_allowed", *_RENAME.values()]:
        if col not in raw:                      # a key missing in every object
            raw[col] = pd.NA
    versions = [p.get("policy_version") for p in data]   # read straight from JSON, type intact
    raw["policy_version"] = versions
    raw["_line"] = range(1, len(raw) + 1)
    raw["has_network_block"] = [isinstance(p.get("network"), dict) for p in data]
    raw["_key"] = raw["sandbox_profile_id"].astype("string") + ":v" + pd.Series(versions).astype("string")

    # 2. Parse timestamps to UTC (raw strings stay untouched)
    raw["valid_from_utc"] = common.parse_to_utc(raw["valid_from"])
    raw["valid_to_utc"] = common.parse_to_utc(raw["valid_to"])

    # 3. Find unusable objects; collect every reason that applies, keep the first in enum order
    reasons = {i: [] for i in raw.index}
    def _mark(mask, reason):
        for i in raw.index[mask]:
            reasons[i].append(reason)

    missing = (raw["sandbox_profile_id"].isna() | (raw["sandbox_profile_id"].astype("string").str.strip() == "")
               | pd.Series([v is None for v in versions]) | raw["valid_from"].isna())
    _mark(missing, "MISSING_REQUIRED_FIELD")
    not_int = pd.Series([v is not None and (isinstance(v, bool) or not isinstance(v, int)) for v in versions])
    _mark(not_int, "SCHEMA_VIOLATION")
    bad_time = ((raw["valid_from"].notna() & raw["valid_from_utc"].isna())
                | (raw["valid_to"].notna() & raw["valid_to_utc"].isna()))
    _mark(bad_time, "MALFORMED_TIMESTAMP")
    dup = raw.duplicated(["sandbox_profile_id", "policy_version"], keep="first") & ~missing
    _mark(dup, "DUPLICATE_EVENT_ID")

    reason = pd.Series({i: (common.pick_reason(r) if r else None) for i, r in reasons.items()})
    rejected = reason.notna()

    # 4. Build the rejects table; raw_payload = the original JSON object
    parts = []
    for r in reason.dropna().unique():
        rows = raw.loc[reason == r]
        part = common.make_rejects(rows, source_file=SOURCE_FILE, source_format=SOURCE_FORMAT,
                                   reason=r, detail=_REJECT_DETAIL.get(r, ""), key_col="_key")
        part["raw_payload"] = [json.dumps(data[i], default=str) for i in rows.index]
        parts.append(part)
    rejects = pd.concat(parts) if parts else pd.DataFrame(columns=common.REJECT_COLUMNS)

    # 5. Accepted versions: apply the overlap rule (H-15) and flag missing network blocks (H-16)
    pv = raw.loc[~rejected].copy()
    pv["policy_version"] = pv["policy_version"].astype("int64")
    pv = pv.sort_values(["sandbox_profile_id", "valid_from_utc"]).reset_index(drop=True)
    next_from = pv.groupby("sandbox_profile_id")["valid_from_utc"].shift(-1)
    clipped = next_from.notna() & (pv["valid_to_utc"].isna() | (pv["valid_to_utc"] > next_from))
    pv["effective_to_utc"] = pv["valid_to_utc"].where(~clipped, next_from)

    pv["quality_flags"] = pd.Series(pd.NA, index=pv.index, dtype="string")
    pv["quality_flags"] = common.add_flag(pv["quality_flags"], clipped, "valid_to_clipped")
    pv["quality_flags"] = common.add_flag(pv["quality_flags"], ~pv["has_network_block"], "no_network_block")
    policy_versions = pv[VERSION_COLUMNS]

    # 6. Explode lists into one row per item
    policy_tools = (pv[["sandbox_profile_id", "policy_version", "allowed_tools", "_line"]]
                    .explode("allowed_tools").rename(columns={"allowed_tools": "tool_id"}))
    policy_tools = policy_tools[policy_tools["tool_id"].notna()].reset_index(drop=True)

    policy_egress = (pv[["sandbox_profile_id", "policy_version", "egress_allowlist", "_line"]]
                     .explode("egress_allowlist").rename(columns={"egress_allowlist": "pattern"}))
    policy_egress = policy_egress[policy_egress["pattern"].notna()].copy()
    policy_egress["pattern"] = policy_egress["pattern"].astype("string").str.strip().str.lower()
    policy_egress["is_wildcard"] = policy_egress["pattern"].str.contains(r"[*?\[]", regex=True)
    policy_egress = policy_egress.reset_index(drop=True)

    # 7. Conservation check: every object is either accepted or rejected
    assert len(policy_versions) + len(rejects) == len(data), "conservation check failed"
    return policy_versions, policy_tools, policy_egress, rejects