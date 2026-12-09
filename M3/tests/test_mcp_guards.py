"""Unit tests for the run_query SQL guards (no database needed). Owner: Mariam Nehad."""
import pytest

from mcp_server.guards import check_sql

ALLOWED = [
    "SELECT 1",
    "select tenant_id, count(*) from fact_session group by tenant_id",
    "WITH t AS (SELECT * FROM fact_session) SELECT count(*) FROM t",
    "SELECT a FROM x UNION ALL SELECT a FROM y",
    "SELECT * FROM fact_session WHERE quality_flags LIKE '%DROP TABLE%'",   # words in a string are data
    "SELECT 1;",                                                            # trailing semicolon
    "SELECT s.session_id FROM fact_session s JOIN detection_predictions d USING (session_id)",
]

REFUSED = [
    ("DROP TABLE fact_session", "not a SELECT"),
    ("SELECT 1; DELETE FROM fact_session", "multiple statements"),
    ("WITH g AS (DELETE FROM fact_session RETURNING *) SELECT * FROM g", "write inside query"),
    ("WITH g AS (UPDATE fact_session SET turn_count = 0 RETURNING *) SELECT 1 FROM g", "write inside query"),
    ("WITH g AS (INSERT INTO dim_tenant VALUES ('x') RETURNING *) SELECT 1 FROM g", "write inside query"),
    ("INSERT INTO dim_tenant VALUES ('x')", "not a SELECT"),
    ("TRUNCATE fact_session", "not a SELECT"),
    ("SELECT * INTO copy_of_sessions FROM fact_session", "SELECT INTO"),
    ("SELECT * FROM fact_session FOR UPDATE", "write inside query"),
    ("SELECT pg_terminate_backend(123)", "forbidden function"),
    ("SELECT set_config('statement_timeout', '0', false)", "forbidden function"),
    ("VACUUM fact_session", "not a SELECT"),
    ("", "empty"),
    ("   ", "empty"),
    ("SELEC * FRM", ""),   # gibberish: refused, whatever the reason
]


@pytest.mark.parametrize("sql", ALLOWED)
def test_allowed(sql):
    assert check_sql(sql) is None


@pytest.mark.parametrize("sql,reason", REFUSED)
def test_refused(sql, reason):
    got = check_sql(sql)
    assert got is not None and got.startswith(reason), got
