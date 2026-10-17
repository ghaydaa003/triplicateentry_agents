# Mariam Hesham: Reference, Policies & Cost

## Data-quality findings
| ID | File | Problem | How detected | Decision | Rows |
|----|------|---------|--------------|----------|------|
| H-01 | tenants.csv | Same company under two tenant_ids: tn_003 "NILEBANK Ltd." and tn_004 "nilebank" (same industry, tier, region, onboarded_at, security_contact) | Name simplified (lowercase, punctuation and "Ltd" removed) → 2 rows collide. Activity counts (Lead): tn_003 = 124,284 rows, tn_004 = 0 | tn_003 is canonical. tn_004 kept with canonical_tenant_id = tn_003 and flag duplicate_entity; any tn_004 reference is mapped to tn_003 | 2 |
| H-02 | tenants.csv | region "eu-central-9" not in allowed enum | `isin(allowed)` check → 1 row (tn_005) | Keep row, region set to null, flag invalid_region. Not rejected: tn_005 has 10,228 sessions that would become UNKNOWN_TENANT_ID | 1 |
| H-03 | tenants.csv | security_contact empty | empty-value count per column → 1 (tn_005) | Keep, null, flag missing_security_contact | 1 |
| H-04 | tenants.csv | tn_006 is_active = false but has activity | value check + Lead's count: 15,043 rows / 2,065 sessions | Keep unchanged; reported. No deactivation date exists, so traffic cannot be judged as after deactivation | 1 |

| H-05 | agents.csv | Natural key (agent_id, release_version) duplicated once the version is normalised: ag_007 "2.3.1" (row 12) and "v2.3.1" (row 21). The copies conflict: agent_name format and autonomy_level (semi_autonomous vs autonomous) | Duplicate check as written = 0; after stripping a leading "v" = 2 rows | PENDING: need ag_007 version strings in activity from Lead | 2 |
| H-06 | agents.csv | release_version not semver: "v2.3.1" | regex `\d+\.\d+\.\d+` → 1 row (same row as H-05) | PENDING (resolved together with H-05) | 1 |
| H-07 | agents.csv | sandbox_profile_id "sp_missing_profile" (ag_019 0.9.0) does not exist in sandbox_policies.json | FK check against the 6 profile ids in the policies file → 1 row | PENDING: need ag_019 activity count from Lead | 1 |



## Checks that passed
- tenants.csv: 6 rows, 8 columns; 0 duplicate tenant_id; industry, plan_tier, is_active all within the allowed values.

- agents.csv: 22 rows, 14 distinct agents (matches the Project Overview); 21 distinct (agent, version) pairs after normalisation; agent_type, autonomy_level, is_deprecated all valid; max_tool_calls all positive; launch_date all valid YYYY-MM-DD; no empty values; every tenant_id and model_id exists.
## Timezone evidence
- tenants.csv `onboarded_at`: every value ends in `Z` (UTC); 0 of 6 failed to parse with `common.parse_to_utc`.

## Policies
| Policy | Rule we chose | Why |
|--------|---------------|-----|
| Entity resolution (tenants) | Records describing the same real entity are mapped to one canonical ID (the one the activity uses); the duplicate is kept and flagged, never deleted | Nothing silently dropped; activity stays joinable |
| Invalid values in reference data | Flag and null the bad field; do not reject the reference row | Rejecting a reference row would orphan all activity pointing to it |