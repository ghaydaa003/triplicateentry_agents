-- Star schema for Milestone 2 (PostgreSQL). Owner: Ghaydaa.
-- 6 dimensions, 7 facts, 4 aggregates. See section 5 of the M2 guides.
--
-- Apply with (PowerShell):
--   Get-Content kestrel\warehouse\ddl.sql | docker compose exec -T postgres psql -U kestrel -d kestrel
-- Safe to re-run: everything is IF NOT EXISTS.
--
-- Two tables below are written out in full as the PATTERN to copy: one
-- versioned dimension and one fact. The rest are TODO with their grain and
-- natural key already decided, so nobody has to re-litigate the keys.

-- =========================================================================
-- DIMENSIONS
-- =========================================================================

-- One row per tenant_id AS IT APPEARS IN tenants.csv - which is NOT quite the
-- same as one row per company. M1 finding H-01: tn_003 "NILEBANK Ltd." and
-- tn_004 "nilebank" are the same company, so canonical_tenant_id resolves the
-- alias. The facts already carry the canonical id - the activity table holds
-- tn_001, tn_002, tn_003, tn_005, tn_006 and never tn_004.
--
-- So joining a fact on tenant_id is SAFE: it matches exactly one row.
-- Joining on canonical_tenant_id is NOT: it matches both tn_003 and tn_004 and
-- double-counts. is_canonical is for counting companies (6 rows, 5 companies),
-- not for joining.
CREATE TABLE IF NOT EXISTS dim_tenant (
    tenant_id            TEXT        PRIMARY KEY,
    canonical_tenant_id  TEXT        NOT NULL REFERENCES dim_tenant (tenant_id),
    is_canonical         BOOLEAN     GENERATED ALWAYS AS (tenant_id = canonical_tenant_id) STORED,
    tenant_name          TEXT,
    industry             TEXT,
    plan_tier            TEXT,
    region               TEXT,
    onboarded_at_utc     TIMESTAMPTZ,
    is_active            BOOLEAN,
    security_contact     TEXT,
    quality_flags        TEXT,
    source_file          TEXT        NOT NULL,
    source_format        TEXT        NOT NULL,
    source_line          INTEGER     NOT NULL,
    -- NULL is allowed on all three: an invalid value becomes NULL plus a
    -- quality flag rather than a rejected row. The CHECK stops a NEW bad
    -- value getting in, it does not re-judge what cleaning already handled.
    CONSTRAINT ck_tenant_industry CHECK (industry IS NULL OR industry IN (
        'finance', 'healthcare', 'logistics', 'retail', 'public_sector')),
    CONSTRAINT ck_tenant_plan_tier CHECK (plan_tier IS NULL OR plan_tier IN (
        'starter', 'growth', 'enterprise')),
    CONSTRAINT ck_tenant_region CHECK (region IS NULL OR region IN (
        'eu-west-1', 'us-east-1', 'me-south-1'))
);
CREATE INDEX IF NOT EXISTS ix_dim_tenant_canonical ON dim_tenant (canonical_tenant_id);


-- PATTERN 1: a versioned dimension.
-- Natural key (agent_id, release_version), because an agent is not one thing
-- over time - it is a series of released versions.
--
-- agent_sk is NOT a serial. M1 already assigns agent_sk = 1..n in
-- reference.build_dim_agent, and the canonical activity table carries those
-- exact values (21 distinct, 1..21). If Postgres generated its own numbers the
-- facts would point at the wrong agent, and a reload would renumber and break
-- the run-twice test. The value is loaded from Hesham's build, not invented here.
--
-- Type-2: valid_from_utc is the release's launch date, valid_to_utc the next
-- release's launch date for the same agent (null for the latest), is_current
-- marks it. Those windows are DERIVED from launch_date, not sourced - agents.csv
-- has no attribute history. Say so in the data dictionary.
--
-- 21 rows, not the 22 the overview quotes: one version is a duplicate once the
-- leading "v" is stripped (M1 finding H-06). Document the difference.
CREATE TABLE IF NOT EXISTS dim_agent (
    agent_sk                    INTEGER     PRIMARY KEY,   -- from M1, never generated
    agent_id                    TEXT        NOT NULL,
    release_version             TEXT        NOT NULL,      -- normalised, leading "v" stripped
    tenant_id                   TEXT        NOT NULL REFERENCES dim_tenant (tenant_id),
    sandbox_profile_id          TEXT        NOT NULL,
    model_id                    TEXT        NOT NULL,
    agent_name                  TEXT,
    agent_type                  TEXT        NOT NULL,
    autonomy_level              TEXT,
    owner_team                  TEXT,
    max_tool_calls_per_session  INTEGER,
    launch_date                 DATE,
    is_deprecated               BOOLEAN,
    valid_from_utc              TIMESTAMPTZ,               -- Type-2: derived from launch_date
    valid_to_utc                TIMESTAMPTZ,               -- null on the latest release
    is_current                  BOOLEAN     NOT NULL,
    quality_flags               TEXT,
    source_file                 TEXT        NOT NULL,
    source_format               TEXT        NOT NULL,
    source_line                 INTEGER     NOT NULL,
    CONSTRAINT uq_dim_agent_nk UNIQUE (agent_id, release_version),
    CONSTRAINT ck_agent_type CHECK (agent_type IS NULL OR agent_type IN (
        'research', 'support', 'ops', 'analytics', 'coding')),
    CONSTRAINT ck_agent_autonomy CHECK (autonomy_level IS NULL OR autonomy_level IN (
        'supervised', 'semi_autonomous', 'autonomous'))
);
CREATE INDEX IF NOT EXISTS ix_dim_agent_nk ON dim_agent (agent_id, release_version);

-- The policy dimension. Validity dates stay ORDINARY COLUMNS, as the brief
-- requires: every question about a policy is "which version was in force at
-- this timestamp", and plain columns make that a readable BETWEEN rather than
-- a self-join. Justify this in the data dictionary.
-- No surrogate key here on purpose. M1 never assigns one, the facts reference
-- the policy by (sandbox_profile_id, policy_version_applied), and a BIGSERIAL
-- would renumber on reload and break the run-twice test for nothing.
CREATE TABLE IF NOT EXISTS dim_policy (
    sandbox_profile_id  TEXT        NOT NULL,
    policy_version      INTEGER     NOT NULL,
    valid_from_utc      TIMESTAMPTZ NOT NULL,
    valid_to_utc        TIMESTAMPTZ,              -- NULL = still current
    effective_to_utc    TIMESTAMPTZ,              -- after M1's overlap rule
    has_network_block   BOOLEAN     NOT NULL,     -- false = no egress allowed at all
    denied_ports        TEXT,                     -- pipe-separated, as flattened
    max_egress_mb       INTEGER,
    read_scope          TEXT,
    write_scope         TEXT,
    max_runtime_s       INTEGER,
    max_memory_mb       INTEGER,
    escalation_allowed  BOOLEAN     NOT NULL,
    quality_flags       TEXT,
    source_file         TEXT        NOT NULL,
    source_format       TEXT        NOT NULL,
    source_line         INTEGER     NOT NULL,
    PRIMARY KEY (sandbox_profile_id, policy_version)
);

-- Bridge tables from the DuckDB flatten: one row per allowed tool / destination.
CREATE TABLE IF NOT EXISTS policy_tool_allow (
    sandbox_profile_id TEXT    NOT NULL,
    policy_version     INTEGER NOT NULL,
    tool_id            TEXT    NOT NULL,
    PRIMARY KEY (sandbox_profile_id, policy_version, tool_id)
);

CREATE TABLE IF NOT EXISTS policy_egress_allow (
    sandbox_profile_id TEXT    NOT NULL,
    policy_version     INTEGER NOT NULL,
    host_pattern       TEXT    NOT NULL,   -- may be a wildcard: MATCH it, never compare it
    PRIMARY KEY (sandbox_profile_id, policy_version, host_pattern)
);

-- TODO Hesham: dim_tool     grain one tool version, key (tool_id, tool_version)
-- TODO Hesham: dim_date     grain one day,          key date_key
--              NOTE: build the range through 2026-04-01, not 2026-03-31. The
--              stream replays the first half hour of April 1 and those rows
--              need a date_key to join to.
--              Include an ISO week column - SQL 3 (week-over-week) needs it.
-- TODO Hesham: dim_time     grain one hour band,    key time_key


-- =========================================================================
-- FACTS
-- Every fact carries: tenant_id, agent_id, release_version,
-- policy_version_applied, event_time_utc, ingest_time_utc,
-- source_file, source_format.
-- =========================================================================

-- PATTERN 2: a fact. The natural key is declared UNIQUE so the idempotent
-- upsert (INSERT ... ON CONFLICT) has something to conflict on. Without this
-- constraint the run-twice test cannot pass.
CREATE TABLE IF NOT EXISTS fact_session (
    session_id               TEXT        PRIMARY KEY,
    tenant_id                TEXT        NOT NULL,
    agent_id                 TEXT        NOT NULL,
    release_version          TEXT        NOT NULL,
    agent_sk                 BIGINT      REFERENCES dim_agent (agent_sk),
    policy_version_applied   INTEGER,
    task_id                  TEXT,
    task_category            TEXT,
    expected_tool_categories TEXT,                 -- pipe-separated, as exported
    start_time_utc           TIMESTAMPTZ NOT NULL,
    end_time_utc             TIMESTAMPTZ,
    duration_s               DOUBLE PRECISION,     -- DERIVED: terminal - start
    terminal_event_type      TEXT,                 -- session.end | session.error | NULL
    is_terminal              BOOLEAN     NOT NULL,
    is_trace_complete        BOOLEAN     NOT NULL,
    turn_count               INTEGER     NOT NULL DEFAULT 0,
    tool_call_count          INTEGER     NOT NULL DEFAULT 0,
    quality_flags            TEXT,                 -- pipe-separated, from M1
    risk_indicators          TEXT,                 -- pipe-separated, from M1
    ingest_time_utc          TIMESTAMPTZ,
    source_file              TEXT        NOT NULL,
    source_format            TEXT        NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_fact_session_start ON fact_session (start_time_utc);
CREATE INDEX IF NOT EXISTS ix_fact_session_agent ON fact_session (agent_id, release_version);

-- TODO Ghaydaa: fact_prompt_turn       grain one llm.turn,  key event_id
--               tokens_in, tokens_out, cost_usd, content_source, finish_reason,
--               turn_index, model_id, injection_indicators, is_goal_drift
-- TODO Ghaydaa: fact_tool_call         grain one tool.call, key event_id
--               tool_id, tool_version, status, error_class, retry_number,
--               target_resource, bytes_out, is_policy_violation
-- TODO Nehad:   fact_network_flow      grain one flow,      key flow_id
-- TODO Nehad:   fact_sandbox_decision  grain one log line,
--               key (session_id, log_time_utc, action, target)
-- TODO Nehad:   fact_siem_alert        grain one alert,     key alert_id
--               matched session_id is NULLABLE, plus match_quality
--               (matched | ambiguous | unmatched). Do not force a match.


-- The rejects table. Written to by BOTH the batch pipeline and the Kafka
-- consumer, so the columns are agreed once, here. These match
-- kestrel.common.FACT_REJECTED_COLUMNS exactly - if you change one, change both.
CREATE TABLE IF NOT EXISTS fact_rejected_record (
    reject_sk       BIGSERIAL   PRIMARY KEY,
    source_file     TEXT        NOT NULL,
    source_format   TEXT        NOT NULL,
    -- NOT NULL and in the key on purpose: Postgres treats NULLs as DISTINCT in
    -- a UNIQUE constraint, so a nullable key column means ON CONFLICT never
    -- fires and the run-twice idempotency test fails. Batch has a line number
    -- for every reject (verified: 0 nulls in M1 rejects.parquet) and the
    -- stream carries the array position in the source_line Kafka header.
    line_number     BIGINT      NOT NULL,
    record_key      TEXT,                          -- event_id / flow_id / alert_id;
                                                   -- NULL when unparseable, so it
                                                   -- is NOT part of the key
    reason          TEXT        NOT NULL,          -- EXACTLY ONE of the eleven
    detail          TEXT,
    raw_payload     TEXT        NOT NULL,          -- original record as JSON
    ingest_channel  TEXT        NOT NULL,          -- batch | stream
    rejected_at_utc TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_reject_nk UNIQUE (source_file, line_number),
    CONSTRAINT ck_reject_channel CHECK (ingest_channel IN ('batch', 'stream')),
    CONSTRAINT ck_reject_reason CHECK (reason IN (
        'DUPLICATE_EVENT_ID', 'UNKNOWN_AGENT_ID', 'UNKNOWN_TENANT_ID',
        'MALFORMED_TIMESTAMP', 'ORPHAN_EVENT', 'INVALID_EVENT_TYPE',
        'MISSING_REQUIRED_FIELD', 'INVALID_NUMERIC_RANGE',
        'LATE_BEYOND_WATERMARK', 'UNPARSEABLE_RECORD', 'SCHEMA_VIOLATION'))
);

-- The CHECK constraint above is deliberate: the database itself now refuses a
-- twelfth reason. Cheaper than trusting three people to remember.


-- =========================================================================
-- AGGREGATES (the brief names these four)
-- =========================================================================
-- TODO: agent_daily_behaviour     grain (date_key, agent_id, release_version)
-- TODO: tenant_risk_metrics       grain (date_key, tenant_id)
-- TODO: policy_violation_metrics  grain (date_key, sandbox_profile_id, policy_version)
-- TODO: data_quality_metrics      grain (date_key, source_file)


-- =========================================================================
-- PROVENANCE
-- =========================================================================
-- TODO Hesham: source_file_catalogue
--   source_file, source_path, source_format, size_bytes, content_sha256,
--   row_count, ingested_at
