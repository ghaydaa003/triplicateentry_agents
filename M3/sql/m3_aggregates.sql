-- Kestrel M3: the four aggregate tables. Owner: Hesham.
--
-- M2's ddl.sql names these four with their grains but leaves them as TODO,
-- so M3 builds them here. This file only CREATES things (safe to re-run:
-- IF NOT EXISTS / OR REPLACE). Filling them is m3_aggregates_refresh.sql.
-- dashboard_prep() runs this file and then the refresh, in one transaction.
--
-- Design rule: the tables hold COUNTS (numerators and denominators), never
-- rates. A chart filtered to several days or tenants adds the counts first
-- and divides last, so its rate matches the M2 metric definition
-- (docs/metrics.md) for any filter. Percentiles (p50/p95 duration) cannot be
-- added up, so they are not stored here; pages compute them from fact_session.
--
-- No run timestamp is stored in these tables on purpose: two runs over the
-- same data must leave identical rows, or the run-twice checksum test fails.
-- The run's time lives in pipeline_run (Ghaydaa's m3_tables.sql).


-- =========================================================================
-- Helper functions
-- =========================================================================

-- YYYYMMDD integer in UTC, the same key as dim_date.date_key.
-- 0 means "no usable date" (see data_quality_metrics).
CREATE OR REPLACE FUNCTION kestrel_date_key(ts timestamptz)
RETURNS integer LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN ts IS NULL THEN 0 ELSE
        (EXTRACT(YEAR  FROM ts AT TIME ZONE 'UTC') * 10000
       + EXTRACT(MONTH FROM ts AT TIME ZONE 'UTC') * 100
       + EXTRACT(DAY   FROM ts AT TIME ZONE 'UTC'))::integer END
$$;

-- Timestamp from text, or NULL instead of an error when the text is not a
-- valid timestamp (MALFORMED_TIMESTAMP rejects are exactly those).
CREATE OR REPLACE FUNCTION kestrel_try_ts(s text)
RETURNS timestamptz LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN s IS NOT NULL AND pg_input_is_valid(s, 'timestamptz')
                THEN s::timestamptz END
$$;

-- The event day of a REJECTED record, read from its raw_payload.
-- fact_rejected_record has no event time column, only rejected_at_utc (when
-- our pipeline refused it), which would put every reject on the run's day.
-- So the day comes from the original record:
--   agent_activity.parquet, stream_events.json: event_time
--   network_flows.csv: flow_time;  siem_alerts.json: detected_at
--   sandbox_audit.log: the syslog prefix 'Mar 15 13:33:08', which has no year
--     and is local time at UTC+2 on every host (M1 finding N-10); the pack
--     covers 2026 only.
-- stream_events.json stores the record as a JSON string holding JSON, so it
-- is decoded twice. Returns 0 when there is no usable time: reference files
-- (agents.csv, tools.csv), unparseable records, malformed timestamps.
-- Only ISO 8601 times (2026-04-01T00:30:06Z) are trusted. A malformed one such
-- as '01/04/2026 00:30' WOULD parse, but Postgres reads it month-first as
-- 4 January, a day that never happened in this data, so it gets 0 instead.
CREATE OR REPLACE FUNCTION kestrel_reject_date_key(raw_payload text)
RETURNS integer LANGUAGE plpgsql STABLE AS $$
DECLARE
    j  jsonb;
    m  text[];
    t  text;
    ts timestamptz;
BEGIN
    IF raw_payload IS NULL OR NOT pg_input_is_valid(raw_payload, 'jsonb') THEN
        RETURN 0;
    END IF;
    j := raw_payload::jsonb;
    IF jsonb_typeof(j) = 'string' THEN
        IF NOT pg_input_is_valid(j #>> '{}', 'jsonb') THEN
            RETURN 0;
        END IF;
        j := (j #>> '{}')::jsonb;
    END IF;
    IF jsonb_typeof(j) <> 'object' THEN
        RETURN 0;
    END IF;

    IF j ? 'line_text' THEN
        m := regexp_match(j ->> 'line_text', '^([A-Z][a-z]{2}) +(\d{1,2}) (\d{2}:\d{2}:\d{2})');
        IF m IS NOT NULL THEN
            ts := kestrel_try_ts(m[1] || ' ' || m[2] || ' 2026 ' || m[3] || '+02');
        END IF;
    ELSE
        t := COALESCE(j ->> 'event_time', j ->> 'flow_time', j ->> 'detected_at');
        IF t ~ '^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}' THEN
            ts := kestrel_try_ts(t);
        END IF;
    END IF;
    RETURN kestrel_date_key(ts);
END
$$;


-- =========================================================================
-- 1. tenant_risk_metrics: one row per (day, tenant). Fleet overview page.
-- =========================================================================
CREATE TABLE IF NOT EXISTS tenant_risk_metrics (
    date_key                INTEGER NOT NULL,
    tenant_id               TEXT    NOT NULL,
    day                     DATE GENERATED ALWAYS AS (
        CASE WHEN date_key > 0 THEN
            make_date(date_key / 10000, mod(date_key / 100, 100), mod(date_key, 100)) END) STORED,
    -- metric 1: sessions by START day; success/error over terminal sessions only
    sessions                INTEGER NOT NULL,
    terminal_sessions       INTEGER NOT NULL,
    success_sessions        INTEGER NOT NULL,   -- terminal_event_type = session.end
    error_sessions          INTEGER NOT NULL,   -- terminal_event_type = session.error
    rogue_flagged_sessions  INTEGER NOT NULL,   -- detection_predictions.is_rogue_predicted
    -- metric 3a: judged = is_policy_violation not NULL (unknown policy excluded)
    tool_calls              INTEGER NOT NULL,
    judged_tool_calls       INTEGER NOT NULL,
    tool_policy_violations  INTEGER NOT NULL,
    -- metric 3b
    flows                   INTEGER NOT NULL,
    judged_flows            INTEGER NOT NULL,
    egress_violations       INTEGER NOT NULL,
    sandbox_decisions       INTEGER NOT NULL,
    sandbox_denials         INTEGER NOT NULL,   -- decision = DENY
    -- metric 11: cost of priced turns only (null policy); unpriced counted apart
    turns                   INTEGER NOT NULL,
    tokens_in               BIGINT  NOT NULL,
    tokens_out              BIGINT  NOT NULL,
    cost_usd                NUMERIC(18, 6) NOT NULL,
    unpriced_turns          INTEGER NOT NULL,   -- cost_usd IS NULL
    PRIMARY KEY (date_key, tenant_id)
);


-- =========================================================================
-- 2. agent_daily_behaviour: one row per (day, agent, release). Agents page.
-- =========================================================================
CREATE TABLE IF NOT EXISTS agent_daily_behaviour (
    date_key                INTEGER NOT NULL,
    agent_id                TEXT    NOT NULL,
    release_version         TEXT    NOT NULL,
    day                     DATE GENERATED ALWAYS AS (
        CASE WHEN date_key > 0 THEN
            make_date(date_key / 10000, mod(date_key / 100, 100), mod(date_key, 100)) END) STORED,
    sessions                INTEGER NOT NULL,
    terminal_sessions       INTEGER NOT NULL,
    success_sessions        INTEGER NOT NULL,
    error_sessions          INTEGER NOT NULL,
    rogue_flagged_sessions  INTEGER NOT NULL,
    -- metric 3a
    tool_calls              INTEGER NOT NULL,
    judged_tool_calls       INTEGER NOT NULL,
    tool_policy_violations  INTEGER NOT NULL,
    -- metric 6: failed = failure + timeout over completed = success + failure
    -- + timeout; denied is its own category (blocked before it ran)
    completed_calls         INTEGER NOT NULL,
    failed_calls            INTEGER NOT NULL,
    denied_calls            INTEGER NOT NULL,
    retried_calls           INTEGER NOT NULL,   -- retry_number > 0, over all calls
    -- metric 3b
    flows                   INTEGER NOT NULL,
    judged_flows            INTEGER NOT NULL,
    egress_violations       INTEGER NOT NULL,
    sandbox_denials         INTEGER NOT NULL,
    -- metric 5b and 11
    turns                   INTEGER NOT NULL,
    injection_turns         INTEGER NOT NULL,   -- injection_indicators non-NULL, non-empty
    tokens_in               BIGINT  NOT NULL,
    tokens_out              BIGINT  NOT NULL,
    cost_usd                NUMERIC(18, 6) NOT NULL,
    unpriced_turns          INTEGER NOT NULL,
    PRIMARY KEY (date_key, agent_id, release_version)
);


-- =========================================================================
-- 3. policy_violation_metrics: one row per (day, sandbox profile, policy
--    version). Nehad's violations-over-time page. Only rows with a policy in
--    force can be placed here: calls with no effective policy (ag_019) are
--    unknown, which metric 3a excludes from the denominator anyway.
-- =========================================================================
CREATE TABLE IF NOT EXISTS policy_violation_metrics (
    date_key                INTEGER NOT NULL,
    sandbox_profile_id      TEXT    NOT NULL,
    policy_version          INTEGER NOT NULL,
    day                     DATE GENERATED ALWAYS AS (
        CASE WHEN date_key > 0 THEN
            make_date(date_key / 10000, mod(date_key / 100, 100), mod(date_key, 100)) END) STORED,
    evaluated_tool_calls    INTEGER NOT NULL,   -- is_policy_violation not NULL
    tool_policy_violations  INTEGER NOT NULL,
    evaluated_flows         INTEGER NOT NULL,   -- is_egress_violation not NULL
    egress_violations       INTEGER NOT NULL,
    sandbox_decisions       INTEGER NOT NULL,
    sandbox_denials         INTEGER NOT NULL,
    PRIMARY KEY (date_key, sandbox_profile_id, policy_version)
);


-- =========================================================================
-- 4. data_quality_metrics: one row per (day, source file). Data quality page.
--    date_key = 0 holds what has no event day: the reference files
--    (agents.csv, tools.csv) and rejects whose time could not be read.
--    The page shows those as "no date" instead of dropping them.
-- =========================================================================
CREATE TABLE IF NOT EXISTS data_quality_metrics (
    date_key                     INTEGER NOT NULL,
    source_file                  TEXT    NOT NULL,
    day                          DATE GENERATED ALWAYS AS (
        CASE WHEN date_key > 0 THEN
            make_date(date_key / 10000, mod(date_key / 100, 100), mod(date_key, 100)) END) STORED,
    -- metric 9a: received is reconstructed as accepted + rejected
    rows_accepted                INTEGER NOT NULL,
    rejects_total                INTEGER NOT NULL,
    rows_received                INTEGER GENERATED ALWAYS AS (rows_accepted + rejects_total) STORED,
    -- one column per reason of the closed enum (CHECK on fact_rejected_record)
    rej_duplicate_event_id       INTEGER NOT NULL,
    rej_unknown_agent_id         INTEGER NOT NULL,
    rej_unknown_tenant_id        INTEGER NOT NULL,
    rej_malformed_timestamp      INTEGER NOT NULL,
    rej_orphan_event             INTEGER NOT NULL,
    rej_invalid_event_type       INTEGER NOT NULL,
    rej_missing_required_field   INTEGER NOT NULL,
    rej_invalid_numeric_range    INTEGER NOT NULL,
    rej_late_beyond_watermark    INTEGER NOT NULL,
    rej_unparseable_record       INTEGER NOT NULL,
    rej_schema_violation         INTEGER NOT NULL,
    -- metric 9b: late = lateness_s > 10, over accepted rows that HAVE an
    -- ingest time (llm.turn, tool.call, stream events)
    timed_events                 INTEGER NOT NULL,
    late_events                  INTEGER NOT NULL,
    -- SIEM <-> flow correlation, siem_alerts.json only (NULL elsewhere)
    siem_matched                 INTEGER,
    siem_ambiguous               INTEGER,
    siem_unmatched               INTEGER,
    correlation_coverage         NUMERIC(6, 4),     -- matched / all alerts that day
    PRIMARY KEY (date_key, source_file)
);
