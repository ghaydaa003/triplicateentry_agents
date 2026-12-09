-- Kestrel Milestone 3: the tables the orchestration itself needs.
-- Owner: Ghaydaa (Team Lead). Applied by the airflow-init service on every
-- `docker compose up`, so a clean clone gets them without a manual step.
--
-- Hesham's four aggregate tables (agent_daily_behaviour, tenant_risk_metrics,
-- policy_violation_metrics, data_quality_metrics) are NOT here on purpose:
-- they belong to him, in a file he owns, so we never edit the same file.
--
-- Everything below is CREATE TABLE IF NOT EXISTS, so applying it twice does
-- nothing the second time.

-- One row per DAG run. dashboard_prep stamps finished_at at the END of the
-- run, after the aggregates are refreshed, and every dashboard page reads the
-- latest row as "data as of".
CREATE TABLE IF NOT EXISTS pipeline_run (
    run_id       text PRIMARY KEY,
    started_at   timestamptz,
    finished_at  timestamptz
);

-- One row per (run, table, try). checks() writes these; comparing two runs'
-- rows is the fail-and-retry evidence. Keeping the try number means the
-- retried run shows try 1 (failed) and try 2 (succeeded) side by side.
CREATE TABLE IF NOT EXISTS run_checks (
    run_id      text        NOT NULL,
    table_name  text        NOT NULL,
    row_count   bigint      NOT NULL,
    checksum    text,
    try_number  integer     NOT NULL DEFAULT 1,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, table_name, try_number)
);

-- Written by the stream consumer (Nehad), read by the stream monitor page.
-- Declared here so the table exists before her task first runs; the columns
-- are the ones the team agreed.
CREATE TABLE IF NOT EXISTS stream_replay_summary (
    run_id       text PRIMARY KEY,
    read         bigint,
    accepted     bigint,
    rejected     bigint,
    by_reason    jsonb,
    finished_at  timestamptz
);

-- The read-only role the dashboard and the MCP server connect as, so a
-- DROP TABLE is refused by the database itself rather than by Python.
-- Nehad owns sql/readonly_role.sql; this block is only a reminder of the
-- shape, and is commented out so the two files never fight.
--
--   CREATE ROLE kestrel_ro LOGIN PASSWORD 'kestrel_ro';
--   GRANT CONNECT ON DATABASE kestrel TO kestrel_ro;
--   GRANT USAGE ON SCHEMA public TO kestrel_ro;
--   GRANT SELECT ON ALL TABLES IN SCHEMA public TO kestrel_ro;
--   ALTER DEFAULT PRIVILEGES IN SCHEMA public
--       GRANT SELECT ON TABLES TO kestrel_ro;
