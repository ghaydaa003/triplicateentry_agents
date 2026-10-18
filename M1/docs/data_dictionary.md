# Kestrel Milestone 1: Data dictionary

Compiled by Mariam Hesham from `docs/parts/lead.md`, `docs/parts/hesham.md` and `docs/parts/nehad.md`.
Each problem behind these policies (how it was found, how many rows) is in `docs/dq_findings.md`; IDs L-, H-, N- refer to it.

## 1. Tables delivered

| Table | Grain (one row per) | Where | Built by |
|---|---|---|---|
| canonical_activity | activity record from any source | data/curated/, PostgreSQL | Lead (canonical.py), with rows from Nehad's sources |
| rejects | rejected input record | data/curated/, PostgreSQL | all loaders, via common.make_rejects |
| dim_agent | (agent_id, release_version), Type-2 | PostgreSQL | reference.build_dim_agent |
| tenants | tenant | PostgreSQL | reference.load_tenants |
| tools | (tool_id, tool_version) | PostgreSQL | reference.load_tools |
| model_pricing | (model_id, effective_from) | PostgreSQL | reference.load_model_pricing |
| policy_versions | (sandbox_profile_id, policy_version) | PostgreSQL | policy.load_policies |
| policy_tools | (profile, version, allowed tool_id) | PostgreSQL | policy.load_policies |
| policy_egress | (profile, version, allowlist pattern) | PostgreSQL | policy.load_policies |

PostgreSQL loading: `load_postgres.load_all()` (URL from DATABASE_URL), `if_exists="replace"`, one transaction, row counts checked after writing. List columns (denied_ports, read_scope, write_scope) are stored as JSON text.

## 2. canonical_activity columns

| Column | Logical type | Meaning | Source / rule |
|---|---|---|---|
| activity_id | string | Unique id of the record | Source prefix + source PK: `act:ev_…`, `flow:nf_…`, `sbx:L<line>` (log has no PK), `siem:al_…` |
| source_file | string | File the record came from | Provenance; must survive to the warehouse |
| source_format | string | parquet · csv · json · syslog | Provenance |
| source_line | int | Line of the record in its file | CSV: header = 1, first row = 2 · syslog: physical line from 1 · JSON: position in the array from 1 · Parquet: row position from 1 |
| event_time_utc | timestamp (UTC) | When it happened | Parsed per source (section 3.2) |
| ingest_time_utc | timestamp (UTC) | When the platform received it | Activity rows |
| lateness_s | float (seconds) | ingest_time − event_time | Late if > 10 s → flag late_event (kept) |
| tenant_id | string | Tenant | FK → tenants; canonical id (tn_004 → tn_003, H-01) |
| agent_sk | int (nullable) | Agent version surrogate key | reference.resolve_agent_sk: (agent_id, normalised version); if version missing, the Type-2 window containing event_time |
| agent_id | string | Agent | FK → dim_agent |
| release_version | string | Agent version | Leading "v" removed (H-06, L-18) |
| session_id | string | Session | Join key across activity, flows, sandbox log |
| task_id | string | Task the session was started for | Copied from the session's start row |
| activity_type | enum | lifecycle · prompt_turn · tool_call · network_flow · sandbox_decision · siem_alert | lifecycle = session.start/end/error; prompt_turn = llm.turn; tool_call = tool.call |
| activity_subtype | string | The source's own event / action / decision name | event_type, or tool_id for tool calls (Lead); the source's action or decision name for the other sources |
| status | string | Normalised outcome | Lowercase snake_case |
| verdict | string | Gate decision | Flows, sandbox and SIEM rows; null on activity rows |
| target_resource | string | What was touched | Tool calls: host, table, path or command; llm.turn: model_id |
| policy_version_applied | int (nullable) | Policy version in force at event_time | policy.attach_policy_version (section 3.7); null = no effective policy |
| is_policy_violation | boolean (nullable) | Broke the effective policy | Tool calls: policy.tool_violation · flows: policy.egress_violation · sandbox lines: nehad.md rule · null = cannot be judged |
| risk_indicators | string, pipe-separated | Injection indicators, denials, violations | Union of the signals |
| tokens_in, tokens_out | float (nullable) | Token counts | Prompt turns only; missing stays null (never 0) |
| cost_usd | decimal, 6 places (nullable) | Estimated LLM cost | pricing.cost_usd, prompt turns only (section 3.8) |
| quality_flags | string, pipe-separated | Non-fatal issues kept, not silently fixed | lowercase_snake flag names, e.g. late_event, version_normalised, tool_id_resolved, no_effective_policy, policy_overlap, missing_tokens, missing_price, no_effective_price, direct_ip_connection |

Storage note: in the current parquet file, agent_sk, policy_version_applied, is_policy_violation and cost_usd are stored with the generic "object" type; the logical types above are the intended ones.

## 3. Policies

### 3.1 Nulls
- CSV empty field, JSON `null`, syslog `-` → null. Never replaced with 0: missing ≠ zero.
- Fields an event type does not use stay null (e.g. tokens on tool calls). A field REQUIRED for the event type that is null → MISSING_REQUIRED_FIELD.
- Missing output_tokens on llm.turn: row kept, flag missing_output_tokens (data side); cost_usd = null, flag missing_tokens (cost side). Both flags describe the same turns.
- Missing price (mdl_kst_nano_1, H-11) → cost_usd null, flag missing_price. Missing policy (ag_019, H-07) → violation null, flag no_effective_policy.
- Reference data: an invalid or missing field is set to null and flagged; the row is never rejected for it, because rejecting a reference row would orphan all activity pointing to it.

### 3.2 Timezone: how each source's clock was established
| Source | Convention | Evidence |
|---|---|---|
| network_flows.csv | Already UTC (values end in Z); the reference clock for the others | — |
| agent_activity.parquet | ISO with Z = UTC; 13-digit numbers = Unix epoch ms; dd/mm/yyyy hh:mm:ss = day-first UTC | Gap to ingest_time ≈ 1 s for every format (L-08, L-09) |
| sandbox_audit.log | No year, no offset. Year = 2026. All 42 hosts are UTC+2, constant (no DST jump on 8 or 29 March): log_time_utc = log_time − 2 h, flag timestamp_offset_inferred. Host region names (eu/us/me) do not indicate the zone | 42,179 socket_connect lines paired with flows, cross-checked with activity tool calls; spread after removing 2 h ≤ ±115 s |
| siem_alerts.json | Each detected_at carries its own offset (corp-siem +02:00, egress-proxy +03:00, cloud-ids −05:00); converted per value | Gaps to matching flows centre near 0 s, not near 3,600 / 7,200 s, so no clock is wrong |
| tenants, model_pricing, sandbox_policies | Every value ends in Z (UTC); 0 parse failures | Profiling notebook 01b |
| agents.csv launch_date | Date only, read as 00:00 UTC | Profiling notebook 01b |

### 3.3 Entity resolution
- Tenants: tn_004 "nilebank" = tn_003 "NILEBANK Ltd." (same industry, region, onboarding time, contact; activity uses only tn_003). tn_004 kept with canonical_tenant_id = tn_003, flag duplicate_entity (H-01).
- Versions: a leading "v" is removed before any lookup, in agents.csv and in activity (H-06, L-18).
- Tools: a tool name is mapped to its tool_id by (tool_name, tool_version), e.g. http_get 1.1.0 → tl_web_fetch 1.1.0; no name belongs to two tools (H-09, L-20; flag tool_id_resolved).
- Alias vs duplicate: a different id for the same entity is an alias (kept and mapped); the same natural key twice after normalisation is a duplicate (one copy kept, the other rejected).

### 3.4 Deduplication (declared natural keys)
| Source | Natural key | Kept copy |
|---|---|---|
| agent_activity.parquet | event_id | earliest ingest_time; others → DUPLICATE_EVENT_ID (L-12) |
| sandbox_audit.log | the whole line (time + host + all fields) | first |
| tenants.csv | tenant_id | first |
| agents.csv | (agent_id, release_version after "v" removal) | the copy whose version was already clean (H-05) |
| tools.csv | (tool_id, tool_version) | first; copies are identical (H-08) |
| model_pricing.csv | (model_id, effective_from) | first |
| sandbox_policies.json | (sandbox_profile_id, policy_version) | first |

For reference tables, DUPLICATE_EVENT_ID is used as the nearest value of the closed enum and means "duplicate natural key".

### 3.5 SIEM ↔ network-flow correlation (owner: Nehad)
- Rule: source_ip = src_ip AND destination.host = dst_ip AND destination.port = dst_port AND |detected_at_utc − flow_time_utc| ≤ N. Each detected_at is converted to UTC with its own offset first.
- N = 60 s: gap to the nearest flow with the same IP/port has median 22 s, 90% ≤ 41 s; 60 s covers the main cluster and 120 s gives identical counts, so the result is not sensitive to the exact choice.
- Per alert, count distinct sessions among candidates within N: 1 → matched (nearest flow kept) · 2+ → ambiguous (all candidates kept, none chosen, session_id null) · 0 → unmatched (never forced).
- Result at N = 60 s: 2,435 matched · 1 ambiguous · 1,318 unmatched.
- Unmatched: 1,251 cloud-ids alerts from 10.44.*, a range never seen in the flows (outside the platform, flag uncorrelated_external); 67 late alarms from known IPs (flag unmatched_alert).
- Coverage (metric 8): matched / all alerts = 2,435 / 3,754 = 64.9%; excluding the never-matchable alerts: 2,435 / 2,503 = 97.3%.

| N (s) | matched | ambiguous | unmatched |
|---:|---:|---:|---:|
| 5 | 287 | 0 | 3,467 |
| 30 | 1,670 | 0 | 2,084 |
| **60** | **2,435** | **1** | **1,318** |
| 120 | 2,435 | 1 | 1,318 |
| 300 | 2,479 | 1 | 1,274 |

### 3.6 Rejection priority and repair vs reject
- Every rejected record gets exactly one reason: the first that applies in the official order DUPLICATE_EVENT_ID, UNKNOWN_AGENT_ID, UNKNOWN_TENANT_ID, MALFORMED_TIMESTAMP, ORPHAN_EVENT, INVALID_EVENT_TYPE, MISSING_REQUIRED_FIELD, INVALID_NUMERIC_RANGE, LATE_BEYOND_WATERMARK, UNPARSEABLE_RECORD, SCHEMA_VIOLATION (common.pick_reason).
- ORPHAN_EVENT: a non-start event whose session has no ACCEPTED session.start; checked after the other checks.
- Repair only when the true value is certain (format, spelling, alias) and add a flag; reject when fixing would need a guess. Nothing is silently dropped: accepted + rejected = rows read, for every loader.

### 3.7 Policy version and violations
- Effective version: the one with valid_from ≤ event_time < effective_to (half-open; empty end = still valid).
- Overlap: the higher version applies; the older version's end is clipped to the newer one's start (effective_to_utc; the file's valid_to_utc is kept); records in the window flagged policy_overlap (H-15: sp_research_std v2/v3, 1 day inside the data period).
- No network block → no egress allowed: every flow is a violation (H-16: sp_ops_elevated v4, 3,718 flows).
- Tool violation: the call's tool_id (after name resolution) is not in allowed_tools; versions are ignored.
- Egress violation, in order: no network block → denied port → host matches no allowlist pattern (fnmatch, lowercased; `*.domain` = subdomains only, 0 flows affected) → empty host (direct IP) = violation.
- No effective policy (unknown profile, ag_019) → policy_version_applied and is_policy_violation null.

### 3.8 Cost
- cost_usd = input_tokens/1000 × input_price + output_tokens/1000 × output_price, with the price in force at the turn's time; USD, 6 decimals.
- Missing tokens: null-excluded (declared choice). Effect on total cost over 407,462 accepted turns: $4,055.11 (null) vs $4,087.31 (zero), difference $32.19 (0.8%).
- Not costed: 28,207 nano turns (missing price) + 456 nano turns on 2026-01-31 (before nano's first price) + turns with missing tokens.

### 3.9 Late events
Late = ingest_time − event_time > 10 s. In the batch, late events are kept with flag late_event; LATE_BEYOND_WATERMARK is reserved for the Milestone 2 stream. Watermarks are defined on event_time, never ingest_time.

## 4. rejects columns

| Column | Meaning |
|---|---|
| source_file | File the record came from |
| source_format | csv · parquet · json · syslog |
| line_number | Line in its file (same rule as source_line) |
| record_key | The record's own id if it has one (event_id, flow_id, …) |
| reason | Exactly one value from the closed enum |
| detail | Short human explanation |
| raw_payload | The original, unmodified record as JSON |