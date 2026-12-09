-- Read-only role for the warehouse MCP server (M3, Lab 10).
-- Owner: Mariam Nehad.  Safe to run more than once.
--
-- This is guard 1 of run_query: even if a write got past the SQL parser,
-- PostgreSQL itself refuses it, because this role can only SELECT and every
-- transaction it opens is read-only. The 5 s statement_timeout is guard 3.
--
-- Run:  docker compose exec -T postgres psql -U kestrel -d kestrel < sql/readonly_role.sql

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'kestrel_ro') THEN
        CREATE ROLE kestrel_ro LOGIN PASSWORD 'kestrel_ro';
    END IF;
END $$;

-- connect and read, nothing else
GRANT CONNECT ON DATABASE kestrel TO kestrel_ro;
GRANT USAGE ON SCHEMA public TO kestrel_ro;
REVOKE CREATE ON SCHEMA public FROM kestrel_ro;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO kestrel_ro;

-- tables created later by the pipeline (run by user kestrel) are readable too
ALTER DEFAULT PRIVILEGES FOR ROLE kestrel IN SCHEMA public GRANT SELECT ON TABLES TO kestrel_ro;

-- every session of this role is read-only and times out after 5 s
ALTER ROLE kestrel_ro SET default_transaction_read_only = on;
ALTER ROLE kestrel_ro SET statement_timeout = '5s';
