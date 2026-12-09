"""SQL guards for run_query (M3, Lab 10). Owner: Mariam Nehad.

check_sql(sql) parses the text with sqlglot (a real SQL parser, not a regex)
and returns None when the query may run, or the reason it is refused.

Rules, in order:
  1. it must parse as PostgreSQL                -> "unparseable"
  2. exactly one statement                       -> "multiple statements" / "empty"
  3. the statement is a SELECT (or UNION/INTERSECT/EXCEPT of selects)
                                                 -> "not a SELECT: <type>"
  4. no write, DDL or locking anywhere in the tree, including inside a CTE
     or a subquery                               -> "write inside query: <type>"
  5. no SELECT ... INTO (creates a table)        -> "SELECT INTO creates a table"
  6. no admin functions that act on the server   -> "forbidden function: <name>"

The parser is guard 2. Guard 1 is the read-only role (sql/readonly_role.sql):
if anything ever slipped past this file, PostgreSQL would still refuse it.
"""
from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError


def _classes(*names: str) -> tuple[type, ...]:
    """sqlglot renames a few classes between versions; keep the ones that exist."""
    return tuple(getattr(exp, n) for n in names if hasattr(exp, n))


# allowed top-level statement types
TOP_LEVEL_OK = _classes("Select", "SetOperation", "Union", "Intersect", "Except")

# any of these anywhere in the tree means the query writes, changes the schema,
# or takes locks. exp.Command is what sqlglot returns for statements it does not
# model (VACUUM, COPY, DO, ...): never allowed.
FORBIDDEN_NODES = _classes(
    "Insert", "Update", "Delete", "Merge", "Drop", "Create", "Alter", "AlterTable",
    "TruncateTable", "Command", "Grant", "Revoke", "Copy", "Transaction", "Commit",
    "Rollback", "Set", "Lock", "Use", "Kill",
)

# functions that act on the server even inside a SELECT
FORBIDDEN_FUNCTIONS = {
    "pg_terminate_backend", "pg_cancel_backend", "pg_reload_conf", "pg_rotate_logfile",
    "set_config", "pg_read_file", "pg_read_binary_file", "pg_ls_dir", "pg_stat_file",
    "lo_import", "lo_export", "lo_unlink", "dblink", "dblink_exec", "pg_sleep",
    "pg_advisory_lock", "pg_advisory_xact_lock", "nextval", "setval",
}


def check_sql(sql: str) -> str | None:
    """Return None if the query is allowed, else the refusal reason."""
    if not isinstance(sql, str) or not sql.strip():
        return "empty"
    try:
        statements = [s for s in sqlglot.parse(sql, read="postgres") if s is not None]
    except (ParseError, TokenError) as err:
        return f"unparseable: {str(err).splitlines()[0][:120]}"

    if not statements:
        return "empty"
    if len(statements) > 1:
        return f"multiple statements ({len(statements)}): only one SELECT per call"

    stmt = statements[0]
    if not isinstance(stmt, TOP_LEVEL_OK):
        return f"not a SELECT: {type(stmt).__name__.upper()}"

    for node in stmt.walk():
        if isinstance(node, FORBIDDEN_NODES):
            return f"write inside query: {type(node).__name__.upper()}"
        if isinstance(node, exp.Into):
            return "SELECT INTO creates a table"
        if isinstance(node, exp.Func):
            name = (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).lower()
            if name in FORBIDDEN_FUNCTIONS:
                return f"forbidden function: {name}"
    return None
