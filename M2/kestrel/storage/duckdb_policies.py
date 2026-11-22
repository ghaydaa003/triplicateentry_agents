
from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd

DIM_POLICY_SQL = """
WITH w AS (
    SELECT *,
           LEAD(valid_from) OVER (PARTITION BY sandbox_profile_id ORDER BY valid_from) AS next_from
    FROM pol
), c AS (
    SELECT *,
           (next_from IS NOT NULL AND (valid_to IS NULL OR valid_to > next_from)) AS clipped
    FROM w
)
SELECT sandbox_profile_id,
       CAST(policy_version AS INTEGER)              AS policy_version,
       valid_from                                   AS valid_from_utc,
       valid_to                                     AS valid_to_utc,
       CASE WHEN clipped THEN next_from ELSE valid_to END AS effective_to_utc,
       network IS NOT NULL                          AS has_network_block,
       array_to_string(network.denied_ports, '|')   AS denied_ports,
       CAST(network.max_egress_mb AS INTEGER)       AS max_egress_mb,
       array_to_string(filesystem.read_scope, '|')  AS read_scope,
       array_to_string(filesystem.write_scope, '|') AS write_scope,
       CAST(resources.max_runtime_s AS INTEGER)     AS max_runtime_s,
       CAST(resources.max_memory_mb AS INTEGER)     AS max_memory_mb,
       escalation_allowed,
       NULLIF(concat_ws('|',
              CASE WHEN clipped THEN 'valid_to_clipped' END,
              CASE WHEN network IS NULL THEN 'no_network_block' END), '') AS quality_flags,
       'sandbox_policies.json'                      AS source_file,
       'json'                                       AS source_format,
       CAST(source_line AS INTEGER)                 AS source_line
FROM c
ORDER BY sandbox_profile_id, policy_version
"""

TOOL_ALLOW_SQL = """
SELECT sandbox_profile_id, CAST(policy_version AS INTEGER) AS policy_version, trim(tool_id) AS tool_id
FROM (SELECT sandbox_profile_id, policy_version, UNNEST(allowed_tools) AS tool_id FROM pol)
WHERE tool_id IS NOT NULL
ORDER BY 1, 2, 3
"""

EGRESS_ALLOW_SQL = """
SELECT sandbox_profile_id, CAST(policy_version AS INTEGER) AS policy_version,
       lower(trim(host_pattern)) AS host_pattern
FROM (SELECT sandbox_profile_id, policy_version, UNNEST(network.egress_allowlist) AS host_pattern
      FROM pol WHERE network IS NOT NULL)
WHERE host_pattern IS NOT NULL
ORDER BY 1, 2, 3
"""


def flatten_policies(path) -> dict[str, pd.DataFrame]:
    """Read sandbox_policies.json with DuckDB and return
    {"dim_policy", "policy_tool_allow", "policy_egress_allow"} as DataFrames."""
    path = Path(path)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"""CREATE TABLE pol AS
                    SELECT row_number() OVER () AS source_line, *
                    FROM read_json_auto('{path.as_posix()}')""")
    out = {
        "dim_policy": con.sql(DIM_POLICY_SQL).df(),
        "policy_tool_allow": con.sql(TOOL_ALLOW_SQL).df(),
        "policy_egress_allow": con.sql(EGRESS_ALLOW_SQL).df(),
    }
    con.close()

    key = ["sandbox_profile_id", "policy_version"]
    assert not out["dim_policy"].duplicated(key).any(), "dim_policy: duplicate key"
    for bridge, col in [("policy_tool_allow", "tool_id"), ("policy_egress_allow", "host_pattern")]:
        b = out[bridge]
        assert not b.duplicated(key + [col]).any(), f"{bridge}: duplicate row"
        known = b.merge(out["dim_policy"][key], on=key, how="left", indicator=True)
        assert (known["_merge"] == "both").all(), f"{bridge}: row for an unknown policy version"
    return out