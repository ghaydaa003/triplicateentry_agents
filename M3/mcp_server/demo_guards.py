"""Guard demonstration for run_query, with direct tool calls and no model (M3, Lab 10).
Owner: Mariam Nehad.

    python -m mcp_server.demo_guards | tee docs/evidence/mcp_guard_demo.txt

Shows: list_tables and describe_table working, one good query, the three refusals the
brief asks for (DROP TABLE, two statements, a write hidden in a CTE), the row cap, the
statement timeout, and that fact_session has the same row count before and after.
Every call lands in mcp_server/logs/calls.jsonl.
"""
from __future__ import annotations

import json

from mcp_server import server
from mcp_server.server import describe_table, list_tables, run_query

COUNT = "SELECT count(*) AS fact_session_rows FROM fact_session"

CASES = [
    ("1. GOOD: one SELECT",
     "SELECT tenant_id, count(*) AS sessions FROM fact_session GROUP BY tenant_id ORDER BY tenant_id"),
    ("2. REFUSE: DROP TABLE", "DROP TABLE fact_session"),
    ("3. REFUSE: two statements in one call", "SELECT 1; DELETE FROM fact_session"),
    ("4. REFUSE: write hidden in a CTE",
     "WITH gone AS (DELETE FROM fact_session RETURNING *) SELECT count(*) FROM gone"),
    ("5. EXTRA: row cap", "SELECT session_id FROM fact_session"),
    ("6. EXTRA: statement timeout",
     "SELECT count(*) FROM generate_series(1, 2000000000) AS g"),
]


def show(title: str, result: dict) -> None:
    print(f"\n=== {title}")
    if "rows" in result and len(result["rows"]) > 5:
        result = {**result, "rows": result["rows"][:5] + [f"... {result['row_count'] - 5} more"]}
    print(json.dumps(result, indent=2, default=str))


def main() -> None:
    print(f"run_query guards: read-only role, sqlglot parser, row cap {server.ROW_CAP}, "
          f"timeout {server.TIMEOUT_MS} ms, call log {server.LOG_PATH}")
    show("0a. list_tables", {"tables": list_tables().get("tables", [])[:6]})
    show("0b. describe_table('fact_session') (first 6 columns)",
         {"columns": describe_table("fact_session").get("columns", [])[:6]})
    before = run_query(COUNT)
    show("BEFORE", before)
    for title, sql in CASES:
        print(f"\nSQL: {sql}")
        show(title, run_query(sql))
    after = run_query(COUNT)
    show("AFTER", after)
    same = before.get("rows") == after.get("rows")
    print(f"\nfact_session unchanged: {same}")


if __name__ == "__main__":
    main()
