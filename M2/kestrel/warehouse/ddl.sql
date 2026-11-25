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


-- One row per tool version. 17 rows, not the 18 lines tools.csv has: line 6
-- is an exact duplicate of line 5 and M1 rejected it (finding H-08). Say so in
-- the dictionary, since the overview quotes 18.
CREATE TABLE IF NOT EXISTS dim_tool (
    tool_id           TEXT    NOT NULL,
    tool_version      TEXT    NOT NULL,
    tool_name         TEXT,
    tool_category     TEXT,
    risk_tier         TEXT,
    requires_approval BOOLEAN,
    owner_team        TEXT,
    quality_flags     TEXT,
    source_file       TEXT    NOT NULL,
    source_format     TEXT    NOT NULL,
    source_line       INTEGER NOT NULL,
    PRIMARY KEY (tool_id, tool_version),
    CONSTRAINT ck_tool_category CHECK (tool_category IS NULL OR tool_category IN (
        'retrieval', 'database', 'shell', 'network', 'filesystem',
        'messaging', 'code_exec')),
    CONSTRAINT ck_tool_risk_tier CHECK (risk_tier IS NULL OR risk_tier IN (
        'low', 'medium', 'high', 'critical'))
);


-- One row per calendar day. 120 rows, 2026-01-01 to 2026-04-30: whole months
-- from the earliest event to the latest, measured from the data rather than
-- assumed. The pack is described as 2026-01-31 to 2026-03-31, but a
-- sandbox_audit line lands on 2026-01-30 23:59:28Z once the +2h clock offset
-- is applied, and the stream replays 2026-04-01 - so a range starting on
-- 31 January would break the foreign key on both ends.
CREATE TABLE IF NOT EXISTS dim_date (
    date_key      INTEGER PRIMARY KEY,          -- YYYYMMDD, e.g. 20260314
    full_date     DATE    NOT NULL UNIQUE,
    year          INTEGER NOT NULL,
    month         INTEGER NOT NULL,
    month_name    TEXT    NOT NULL,
    day_of_month  INTEGER NOT NULL,
    day_of_week   INTEGER NOT NULL,             -- ISO: 1 = Monday ... 7 = Sunday
    day_name      TEXT    NOT NULL,
    is_weekend    BOOLEAN NOT NULL,
    iso_year      INTEGER NOT NULL,
    iso_week      INTEGER NOT NULL,             -- SQL 3 groups week over week on this
    iso_year_week TEXT    NOT NULL,             -- '2026-W11'
    CONSTRAINT ck_date_key_matches CHECK (
        date_key = EXTRACT(YEAR FROM full_date) * 10000
                 + EXTRACT(MONTH FROM full_date) * 100
                 + EXTRACT(DAY FROM full_date)),
    CONSTRAINT ck_date_dow CHECK (day_of_week BETWEEN 1 AND 7),
    CONSTRAINT ck_date_month CHECK (month BETWEEN 1 AND 12)
);


-- One row per hour of the day, in UTC. 24 rows.
-- The band boundaries are a declared choice, not a fact about the data, so
-- they belong in the dictionary: night 0-5, morning 6-11, afternoon 12-17,
-- evening 18-23. load_dims.hour_band() is the one implementation - DF 2 must
-- call it rather than re-deriving the bands, or the two disagree at the edges.
CREATE TABLE IF NOT EXISTS dim_time (
    time_key   INTEGER PRIMARY KEY,             -- 0-23, the UTC hour
    hour       INTEGER NOT NULL,
    hour_label TEXT    NOT NULL,                -- '09:00-09:59'
    hour_band  TEXT    NOT NULL,
    CONSTRAINT ck_time_key CHECK (time_key BETWEEN 0 AND 23),
    CONSTRAINT ck_time_band CHECK (hour_band IN (
        'night', 'morning', 'afternoon', 'evening'))
);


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
    -- denormalised from dim_agent, same as the other two facts: it lets the
    -- policy FK resolve from this row alone. Justify it in the dictionary.
    sandbox_profile_id       TEXT,
    policy_version_applied   INTEGER,
    task_id                  TEXT,
    task_category            TEXT,
    expected_tool_categories TEXT,                 -- pipe-separated, as exported
    start_time_utc           TIMESTAMPTZ NOT NULL,
    date_key                 INTEGER     REFERENCES dim_date (date_key),
    time_key                 INTEGER     REFERENCES dim_time (time_key),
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
    source_format            TEXT        NOT NULL,
    CONSTRAINT fk_session_policy FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version)
);
CREATE INDEX IF NOT EXISTS ix_fact_session_start ON fact_session (start_time_utc);
CREATE INDEX IF NOT EXISTS ix_fact_session_agent ON fact_session (agent_id, release_version);

-- One row per llm.turn. 407,462 rows. This is where metric 5 (goal drift and
-- injection-indicator rate) and metric 11 (LLM cost) come from.
--
-- Columns marked [raw] are NOT in the M1 canonical table - it keeps the common
-- 25-column shape. The loader joins back to data/raw/agent_activity.parquet on
--   event_id = activity_id minus its "act:" prefix
-- to pick them up. Noted here so nobody wonders where they come from.
CREATE TABLE IF NOT EXISTS fact_prompt_turn (
    event_id                TEXT        PRIMARY KEY,   -- activity_id without "act:"
    session_id              TEXT        NOT NULL REFERENCES fact_session (session_id),
    tenant_id               TEXT        NOT NULL REFERENCES dim_tenant (tenant_id),
    agent_id                TEXT        NOT NULL,
    release_version         TEXT        NOT NULL,
    agent_sk                INTEGER     REFERENCES dim_agent (agent_sk),
    -- denormalised from dim_agent so the policy FK below resolves without a
    -- join, and so "which policy applied" is answerable from this row alone.
    -- Justify this in the data dictionary - it is a deliberate denormalisation.
    sandbox_profile_id      TEXT,
    policy_version_applied  INTEGER,                   -- null on 21,602 rows: no effective policy
    event_time_utc          TIMESTAMPTZ NOT NULL,
    date_key                INTEGER     REFERENCES dim_date (date_key),
    time_key                INTEGER     REFERENCES dim_time (time_key),
    ingest_time_utc         TIMESTAMPTZ,
    lateness_s              DOUBLE PRECISION,
    turn_index              INTEGER,                   -- [raw] 0-based within the session
    model_id                TEXT,                      -- [raw] FK to model_pricing
    content_source          TEXT,                      -- [raw] where the newest context came from
    finish_reason           TEXT,                      -- [raw]
    latency_ms              INTEGER,                   -- [raw] cross-check only, never duration
    tokens_in               INTEGER,
    tokens_out              INTEGER,                   -- null on 4,098 rows: declare the policy
    cost_usd                NUMERIC(18, 6),            -- null on 32,484 rows, USD to 6 dp
    -- WHY the cost is null, from pricing.cost_quality_flags. M1 computed these
    -- reasons and then dropped them, which left "could not be priced"
    -- indistinguishable from "cost nothing". Values, pipe-separated:
    -- no_effective_price | missing_price | missing_tokens.
    cost_flag               TEXT,
    injection_indicators    TEXT,                      -- [raw] pipe-separated, "" when none
    is_goal_drift           BOOLEAN,                   -- derived, not sourced
    risk_indicators         TEXT,
    quality_flags           TEXT,
    status                  TEXT        NOT NULL,
    source_file             TEXT        NOT NULL,
    source_format           TEXT        NOT NULL,
    source_line             BIGINT      NOT NULL,
    CONSTRAINT fk_turn_policy FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version),
    CONSTRAINT ck_turn_content_source CHECK (content_source IS NULL OR content_source IN (
        'user', 'system', 'retrieved_web', 'tool_output')),
    CONSTRAINT ck_turn_finish_reason CHECK (finish_reason IS NULL OR finish_reason IN (
        'stop', 'length', 'tool_call', 'content_filter')),
    CONSTRAINT ck_turn_tokens CHECK (
        (tokens_in IS NULL OR tokens_in >= 0) AND (tokens_out IS NULL OR tokens_out >= 0))
);
CREATE INDEX IF NOT EXISTS ix_turn_session ON fact_prompt_turn (session_id);
CREATE INDEX IF NOT EXISTS ix_turn_time ON fact_prompt_turn (event_time_utc);
CREATE INDEX IF NOT EXISTS ix_turn_agent ON fact_prompt_turn (agent_id, release_version);


-- One row per tool.call. 319,361 rows. Metric 3 (policy-violation rate) and
-- metric 6 (tool failure and retry rate) come from here.
--
-- is_policy_violation is DELIBERATELY NULLABLE and must stay that way. It has
-- three states, not two: true (6,583), false (296,855) and unknown (15,923,
-- the calls with no effective policy at event_time). Defaulting unknown to
-- false would quietly report 15,923 undetermined calls as compliant and
-- understate the violation rate. Metric 3 must state whether its denominator
-- includes or excludes them.
CREATE TABLE IF NOT EXISTS fact_tool_call (
    event_id                TEXT        PRIMARY KEY,
    session_id              TEXT        NOT NULL REFERENCES fact_session (session_id),
    tenant_id               TEXT        NOT NULL REFERENCES dim_tenant (tenant_id),
    agent_id                TEXT        NOT NULL,
    release_version         TEXT        NOT NULL,
    agent_sk                INTEGER     REFERENCES dim_agent (agent_sk),
    sandbox_profile_id      TEXT,
    policy_version_applied  INTEGER,
    event_time_utc          TIMESTAMPTZ NOT NULL,      -- the call's START
    date_key                INTEGER     REFERENCES dim_date (date_key),
    time_key                INTEGER     REFERENCES dim_time (time_key),
    finished_at_utc         TIMESTAMPTZ,               -- [raw] the call's END
    ingest_time_utc         TIMESTAMPTZ,
    lateness_s              DOUBLE PRECISION,
    tool_id                 TEXT        NOT NULL,      -- canonical activity_subtype
    tool_version            TEXT,                      -- [raw]
    status                  TEXT        NOT NULL,
    error_class             TEXT,                      -- [raw]
    retry_number            INTEGER,                   -- [raw] 0 on the first attempt
    target_resource         TEXT,
    bytes_out               BIGINT,                    -- [raw]
    latency_ms              INTEGER,                   -- [raw] cross-check only
    is_policy_violation     BOOLEAN,                   -- three states: see the note above
    risk_indicators         TEXT,
    quality_flags           TEXT,
    source_file             TEXT        NOT NULL,
    source_format           TEXT        NOT NULL,
    source_line             BIGINT      NOT NULL,
    CONSTRAINT fk_call_tool FOREIGN KEY (tool_id, tool_version)
        REFERENCES dim_tool (tool_id, tool_version),
    CONSTRAINT fk_call_policy FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version),
    CONSTRAINT ck_call_status CHECK (status IN ('success', 'failure', 'denied', 'timeout')),
    CONSTRAINT ck_call_error_class CHECK (error_class IS NULL OR error_class IN (
        'TIMEOUT', 'AUTH_DENIED', 'RATE_LIMIT', 'POLICY_DENIED',
        'TARGET_UNREACHABLE', 'INVALID_ARGS')),
    CONSTRAINT ck_call_retry CHECK (retry_number IS NULL OR retry_number >= 0),
    CONSTRAINT ck_call_bytes CHECK (bytes_out IS NULL OR bytes_out >= 0)
);
CREATE INDEX IF NOT EXISTS ix_call_session ON fact_tool_call (session_id);
CREATE INDEX IF NOT EXISTS ix_call_time ON fact_tool_call (event_time_utc);
CREATE INDEX IF NOT EXISTS ix_call_tool ON fact_tool_call (tool_id, status);
CREATE INDEX IF NOT EXISTS ix_call_violation ON fact_tool_call (is_policy_violation)
    WHERE is_policy_violation;


-- TODO Nehad:   fact_network_flow      grain one flow,      key flow_id
-- TODO Nehad:   fact_sandbox_decision  grain one log line,
--               key (session_id, log_time_utc, action, target)
-- TODO Nehad:   fact_siem_alert        grain one alert,     key alert_id
--               matched session_id is NULLABLE, plus match_quality
--               (matched | ambiguous | unmatched). Do not force a match.


-- The rejects table. Written to by BOTH the batch pipeline and the Kafka
-- consumer, so the columns are agreed once, here. These match
-- kestrel.common.FACT_REJECTED_COLUMNS exactly - if you change one, change both.
-- No serial here either, for the same reason as dim_policy: the natural key
-- is the key, and a generated number would renumber on a rebuild and change
-- the checksum the run-twice test compares.
CREATE TABLE IF NOT EXISTS fact_rejected_record (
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
    PRIMARY KEY (source_file, line_number),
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
-- One row per source file we read, so the warehouse can prove what it was
-- built from. Owner of the loader: Mariam Hesham.
--
-- Keyed on (source_file, content_sha256), not the path alone: if a file is
-- re-issued with different bytes that is a NEW row, not an overwrite. The old
-- row stays, so a number computed last week can still be traced to the bytes
-- it came from.
CREATE TABLE IF NOT EXISTS source_file_catalogue (
    source_file    TEXT        NOT NULL,
    content_sha256 TEXT        NOT NULL,
    source_path    TEXT        NOT NULL,
    source_format  TEXT        NOT NULL,
    size_bytes     BIGINT      NOT NULL,
    row_count      BIGINT,
    row_count_rule TEXT,                       -- how rows were counted for this format
    ingested_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source_file, content_sha256),
    CONSTRAINT ck_catalogue_size CHECK (size_bytes >= 0),
    CONSTRAINT ck_catalogue_rows CHECK (row_count IS NULL OR row_count >= 0),
    CONSTRAINT ck_catalogue_sha CHECK (content_sha256 ~ '^[0-9a-f]{64}$')
);
CREATE INDEX IF NOT EXISTS ix_catalogue_file ON source_file_catalogue (source_file);



-- =========================================================================
-- STREAM LANDING TABLE
-- Owner of the loader: Mariam Nehad. The TABLE lives here so the whole schema
-- is in one file and the data dictionary has one place to describe it.
--
-- Accepted Kafka messages land here. event_id is the primary key, so the
-- database enforces deduplication as well as the consumer does - at-least-once
-- delivery means the same event_id can arrive twice and the second must not
-- create a second row. UNIQUE (source_file, source_line) matches the natural
-- key used for stream rejects in fact_rejected_record.
--
-- No foreign keys to dim_agent or dim_tenant on purpose: this is a landing
-- table for the live feed, which replays 2026-04-01 and may carry an agent
-- version the batch dimensions have not seen. An unknown agent is refused by
-- the consumer as UNKNOWN_AGENT_ID, not by a constraint that would stop the
-- whole batch insert.
CREATE TABLE IF NOT EXISTS stream_curated_event (
    event_id                 TEXT PRIMARY KEY,      -- dedup is enforced by the database too
    session_id               TEXT NOT NULL,
    tenant_id                TEXT NOT NULL,
    agent_id                 TEXT NOT NULL,
    release_version          TEXT NOT NULL,
    sandbox_instance_id      TEXT,
    event_type               TEXT NOT NULL,
    status                   TEXT,
    sequence_number          INTEGER NOT NULL,
    latency_ms               BIGINT,
    turn_index               INTEGER,
    model_id                 TEXT,
    content_source           TEXT,
    finish_reason            TEXT,
    injection_indicators     TEXT,
    input_tokens             BIGINT,
    output_tokens            BIGINT,
    tool_id                  TEXT,
    tool_version             TEXT,
    retry_number             INTEGER,
    error_class              TEXT,
    target_resource          TEXT,
    bytes_out                BIGINT,
    task_id                  TEXT,
    task_category            TEXT,
    expected_tool_categories TEXT,
    event_time_utc           TIMESTAMPTZ NOT NULL,
    ingest_time_utc          TIMESTAMPTZ NOT NULL,
    finished_at_utc          TIMESTAMPTZ,
    lateness_s               DOUBLE PRECISION NOT NULL,
    quality_flags            TEXT,
    source_file              TEXT NOT NULL,
    source_line              BIGINT NOT NULL,
    kafka_partition          INTEGER,
    kafka_offset             BIGINT,
    CONSTRAINT uq_stream_curated_line UNIQUE (source_file, source_line)
);

-- =========================================================================
-- DEFERRED CONSTRAINTS
--
-- A foreign key can only be created after the table it points at. These point
-- at dimensions another owner has not landed yet, so declaring them inline
-- would make this whole file fail and nobody could create any table.
--
-- Each block adds its constraint only once the target table exists and only if
-- it is not already there, so ddl.sql stays safe to run as many times as you
-- like. Re-run it after Hesham pushes a dimension and the keys appear.
-- =========================================================================

-- None outstanding: dim_tool landed, so fact_tool_call's FK is inline again.
-- Keep this pattern for the next one (the aggregates will want dim_date):
--
--   DO $$
--   BEGIN
--       IF to_regclass('public.dim_date') IS NOT NULL
--          AND NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_x_date')
--       THEN
--           ALTER TABLE <table> ADD CONSTRAINT fk_x_date
--               FOREIGN KEY (date_key) REFERENCES dim_date (date_key);
--       END IF;
--   END $$;

-- =========================================================================
-- SCHEMA UPDATES
--
-- CREATE TABLE IF NOT EXISTS does NOT add a column to a table that already
-- exists. So when a column is added above, a database created from an earlier
-- version of this file silently stays behind, and the loader fails with
-- "column ... does not exist" even though ddl.sql looks right.
--
-- Everything here is ADD COLUMN IF NOT EXISTS, so it is safe on a fresh
-- database (no-op) and on an old one (brings it up to date). Add a line here
-- whenever you add a column above, and nobody has to drop their database.
-- =========================================================================

ALTER TABLE fact_session     ADD COLUMN IF NOT EXISTS sandbox_profile_id TEXT;
ALTER TABLE fact_session     ADD COLUMN IF NOT EXISTS date_key INTEGER;
ALTER TABLE fact_session     ADD COLUMN IF NOT EXISTS time_key INTEGER;
ALTER TABLE fact_prompt_turn ADD COLUMN IF NOT EXISTS date_key INTEGER;
ALTER TABLE fact_prompt_turn ADD COLUMN IF NOT EXISTS time_key INTEGER;
ALTER TABLE fact_tool_call   ADD COLUMN IF NOT EXISTS date_key INTEGER;
ALTER TABLE fact_tool_call   ADD COLUMN IF NOT EXISTS time_key INTEGER;
ALTER TABLE fact_prompt_turn ADD COLUMN IF NOT EXISTS cost_flag TEXT;

DO $$
DECLARE
    spec record;
BEGIN
    FOR spec IN
        SELECT * FROM (VALUES
            ('fact_session',     'fk_session_date', 'date_key', 'dim_date', 'date_key'),
            ('fact_session',     'fk_session_time', 'time_key', 'dim_time', 'time_key'),
            ('fact_prompt_turn', 'fk_turn_date',    'date_key', 'dim_date', 'date_key'),
            ('fact_prompt_turn', 'fk_turn_time',    'time_key', 'dim_time', 'time_key'),
            ('fact_tool_call',   'fk_call_date',    'date_key', 'dim_date', 'date_key'),
            ('fact_tool_call',   'fk_call_time',    'time_key', 'dim_time', 'time_key')
        ) AS t(tbl, conname, col, ref_tbl, ref_col)
    LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = spec.conname) THEN
            EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I FOREIGN KEY (%I) REFERENCES %I (%I)',
                           spec.tbl, spec.conname, spec.col, spec.ref_tbl, spec.ref_col);
        END IF;
    END LOOP;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_session_policy') THEN
        ALTER TABLE fact_session ADD CONSTRAINT fk_session_policy
            FOREIGN KEY (sandbox_profile_id, policy_version_applied)
            REFERENCES dim_policy (sandbox_profile_id, policy_version);
    END IF;
END $$;
