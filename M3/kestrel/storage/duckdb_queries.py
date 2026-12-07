"""Runs duckdb_queries.sql over the partitioned Parquet and prints each result.

Owner: Mariam Hesham."""
from __future__ import annotations

from pathlib import Path

import duckdb

from kestrel.common import M2_DIR

SQL_FILE = Path(__file__).with_name("duckdb_queries.sql")


def run_queries(sql_file=SQL_FILE) -> None:
    """Execute every statement in sql_file in order. Relative paths resolve from M2/."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET file_search_path = '{M2_DIR.as_posix()}'")
    statements = [s.strip() for s in Path(sql_file).read_text().split(";") if s.strip()]
    for stmt in statements:
        lines = stmt.splitlines()
        comments = [l.lstrip("- ").strip() for l in lines if l.startswith("--")]
        title = comments[-1] if comments else "statement"
        body = "\n".join(l for l in lines if not l.startswith("--")).strip()
        if not body:
            continue
        print(f"\n=== {title}")
        rel = con.sql(body)
        if rel is None or body.upper().startswith("CREATE"):
            print("(done)")
        elif body.upper().startswith("EXPLAIN"):
            print(rel.fetchall()[0][1])
        else:
            print(rel)
    con.close()

if __name__ == "__main__":
    run_queries()