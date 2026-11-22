# Kestrel Milestone 2: Data Dictionary

Owner: Mariam Hesham. Every table, column and policy for M2, with its justification.
Types are PostgreSQL types. "Source" says where each column comes from.

## 1. Dimensions

### 1.1 dim_tenant
**Grain:** one row per `tenant_id` as it appears in tenants.csv (6 rows = 5 real companies, because tn_004 is an alias of tn_003). **Key:** `tenant_id` (natural key, primary key).
**Built by:** `reference.load_tenants` (M1 cleaning) → `load_dims.build_dim_tenant`.

| Column | Type | Source | Notes |
|---|---|---|---|
| tenant_id | TEXT, PK | tenants.csv | `tn_*` |
| canonical_tenant_id | TEXT | derived | the real tenant for an alias (M1 rule H-01: tn_004 → tn_003); equals tenant_id otherwise |
| tenant_name | TEXT | tenants.csv | trimmed |
| industry | TEXT | tenants.csv | lower-cased enum; invalid → null + flag |
| plan_tier | TEXT | tenants.csv | lower-cased enum; invalid → null + flag |
| region | TEXT | tenants.csv | lower-cased enum; invalid → null + flag |
| onboarded_at_utc | TIMESTAMPTZ | tenants.csv `onboarded_at` | parsed to UTC; the raw text is not kept |
| is_active | BOOLEAN | tenants.csv | |
| security_contact | TEXT | tenants.csv | empty → null + flag |
| quality_flags | TEXT | derived | pipe-separated non-fatal issues, kept rather than silently fixed |
| source_file | TEXT | derived | always `tenants.csv` |
| source_format | TEXT | derived | always `csv` |
| source_line | INTEGER | derived | line in tenants.csv (header = line 1) |
| is_canonical | BOOLEAN (generated) | computed by PostgreSQL | `tenant_id = canonical_tenant_id`; not sent by the loader |

**Decisions**
- Inactive tenants are kept (tn_006): they still have historical traffic, and removing them would break those facts' foreign keys.
- The alias tn_004 is kept as its own row, pointing to tn_003 through `canonical_tenant_id`. The dimension matches its source exactly (6 rows), no record loses its foreign key, and per-company totals group by `canonical_tenant_id`.
- Bad enum values are set to null with the reason in `quality_flags`, not rejected: the tenant itself is valid and is needed as a foreign key.
- Rows are sorted by `tenant_id`, so a rebuild gives an identical table (idempotent load).
- `canonical_tenant_id` is a foreign key to `dim_tenant(tenant_id)` itself, so an alias can never point at a tenant that does not exist.
- Join facts to `dim_tenant` on `tenant_id`, never on `canonical_tenant_id` (that would match tn_003's facts to two rows and count them twice). Count real companies with `WHERE is_canonical`.

### 1.2 dim_agent
_to do (step 2)_

### 1.3 dim_tool
**Grain:** one row per tool version. **Key:** (`tool_id`, `tool_version`), composite natural key = primary key. **Rows:** 17.
**Built by:** `reference.load_tools` (M1 cleaning) → `load_dims.build_dim_tool`.

| Column | Type | Source | Notes |
|---|---|---|---|
| tool_id | TEXT, PK part 1 | tools.csv | `tl_*`, lower-cased |
| tool_version | TEXT, PK part 2 | tools.csv | semver, leading `v` stripped (M1 H-06) |
| tool_name | TEXT | tools.csv | the name agents and logs use; differs between versions of the same tool (H-09) |
| tool_category | TEXT | tools.csv | enum; can change between versions (H-10) |
| risk_tier | TEXT | tools.csv | enum `low`/`medium`/`high`/`critical` |
| requires_approval | BOOLEAN | tools.csv | |
| owner_team | TEXT | tools.csv | |
| quality_flags | TEXT | derived | pipe-separated non-fatal issues |
| source_file | TEXT | derived | always `tools.csv` |
| source_format | TEXT | derived | always `csv` |
| source_line | INTEGER | derived | line in tools.csv (header = line 1) |

**Decisions**
- Keyed on (`tool_id`, `tool_version`), not `tool_id` alone: the same tool exists in several versions, and versions differ in name (tl_web_fetch is `web_fetch`, `http_get`, `webfetch`) and even in category (tl_code_exec 0.9.0 is `shell`, 0.9.1 is `code_exec`). One row per tool would lose that, and a tool call could not be matched to the version it actually used.
- tools.csv has 18 data lines but 17 distinct tool versions: line 6 is an exact copy of line 5 (tl_vector_search 2.0.1). The first copy is kept and the second goes to the rejects as `DUPLICATE_EVENT_ID` (M1 H-08). That reason is used because the enum is closed and it is the closest fit; nothing is lost, since every column is identical.
- Rows are sorted by (`tool_id`, `tool_version`) so a rebuild is identical. The sort is textual, so it is not a "newer version" order.

### 1.4 dim_policy and its bridge tables
_to do (steps 3 and 5)_

### 1.5 dim_date and dim_time
_to do (step 4)_

## 2. Facts
_Ghaydaa and Nehad's tables; filled in from their notes._

### fact_rejected_record
The M1 reject columns + `ingest_channel` (batch | stream) + `rejected_at_utc`; natural key (`source_file`, `line_number`).

## 3. Storage and catalogue
_to do (steps 6–8): source_file_catalogue, partitioned Parquet, benchmark, file count._

## 4. Policies
### 4.1 Rejection reason precedence
_to do_
### 4.2 Missing token counts
_to do (metric 11)_
### 4.3 Denormalisation
_to do_

## 5. Metrics: denominator, population, late-event and null policy
_to do (all eleven; Thursday)_