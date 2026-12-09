"""Bring an existing database up to the current ddl.sql, column by column.

Owner: Ghaydaa (Team Lead).

Why this exists
---------------
`CREATE TABLE IF NOT EXISTS` does nothing at all when the table already exists,
including when the file has gained a column since that table was made. So a
database created last week quietly stays behind, and the loader fails with
`column "valid_from_utc" of relation "dim_agent" does not exist` - and running
ddl.sql again does not help, which is the confusing part.

ddl.sql has a SCHEMA UPDATES section of hand-written ADD COLUMN IF NOT EXISTS
lines for this. The discipline is "add a line there whenever you add a column
above", and it did not survive three people adding columns for three weeks: at
the point this module was written, 305 of the schema's columns had no line.
Mariam Nehad hit exactly that on dim_agent and had to drop her database.

So the list is no longer maintained by hand. This module reads the CREATE TABLE
blocks out of ddl.sql, asks the live database which columns it actually has, and
adds whatever is missing. It cannot drift, because the two sides are the same
file.

What it deliberately changes about a definition
-----------------------------------------------
A column added to a table that already holds rows cannot be NOT NULL without a
default, and cannot be PRIMARY KEY if the table already has one. Both are
stripped here. The column arrives nullable on an old database; on a fresh one
ddl.sql has already created it with the full strictness, and this module finds
nothing to do. The loader fills the column either way, so nullable-on-upgrade
costs nothing and refusing to add it at all costs a dropped database.

DEFAULT, GENERATED, REFERENCES and CHECK on the column are kept as written.
"""
from __future__ import annotations

import re
from pathlib import Path

__all__ = ["parse_ddl_columns", "missing_columns", "sync_schema", "DDL_PATH"]

DDL_PATH = Path(__file__).resolve().parent / "ddl.sql"

# A line inside CREATE TABLE (...) that opens with one of these is a table
# constraint, not a column.
_TABLE_CONSTRAINT = re.compile(
    r"^\s*(PRIMARY\s+KEY|FOREIGN\s+KEY|UNIQUE|CHECK|CONSTRAINT|EXCLUDE)\b", re.I)
_CREATE_TABLE = re.compile(
    r"CREATE TABLE IF NOT EXISTS\s+(\w+)\s*\((.*?)\n\);", re.S | re.I)


def _split_columns(body: str) -> list[str]:
    """Split a CREATE TABLE body on the commas that separate columns.

    A plain `body.split(",")` would cut inside `NUMERIC(12, 6)` and inside a
    CHECK list, so depth of brackets is tracked.
    """
    parts, depth, current = [], 0, []
    for char in body:
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        if char == "," and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(char)
    parts.append("".join(current))
    return parts


def _strip_comment(text: str) -> str:
    return re.sub(r"--.*$", "", text, flags=re.M).strip()


def parse_ddl_columns(ddl: str | None = None) -> dict[str, dict[str, str]]:
    """{table: {column: definition}} for every CREATE TABLE in ddl.sql.

    The definition is what would follow the column name in an ALTER TABLE ADD
    COLUMN, with PRIMARY KEY and NOT NULL removed (see the module docstring).
    """
    text = ddl if ddl is not None else DDL_PATH.read_text(encoding="utf-8")
    # Only the declarative part: the SCHEMA UPDATES section below it contains
    # ALTER statements, not CREATE TABLE blocks.
    head = text.split("-- SCHEMA UPDATES")[0]

    schema: dict[str, dict[str, str]] = {}
    for table, body in _CREATE_TABLE.findall(head):
        columns: dict[str, str] = {}
        # Comments first, commas second. A comment such as "null on 32,484
        # rows" carries a comma at bracket depth 0, and splitting before
        # stripping would cut the line in half and invent a column called
        # "484".
        for raw in _split_columns(_strip_comment(body)):
            piece = raw.strip()
            if not piece or _TABLE_CONSTRAINT.match(piece):
                continue
            match = re.match(r"(\w+)\s+(.+)$", piece, re.S)
            if not match:
                continue
            name, definition = match.group(1), " ".join(match.group(2).split())
            definition = re.sub(r"\s*\bPRIMARY\s+KEY\b", "", definition, flags=re.I)
            definition = re.sub(r"\s*\bNOT\s+NULL\b", "", definition, flags=re.I)
            columns[name] = definition.strip()
        if columns:
            schema[table] = columns
    return schema


def _live_columns(conn) -> dict[str, set[str]]:
    from sqlalchemy import text as sql

    rows = conn.execute(sql(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = 'public'")).fetchall()
    live: dict[str, set[str]] = {}
    for table, column in rows:
        live.setdefault(table, set()).add(column)
    return live


def missing_columns(conn, schema: dict[str, dict[str, str]] | None = None
                    ) -> list[tuple[str, str, str]]:
    """(table, column, definition) for every column ddl.sql has and the database does not.

    Tables the database does not have at all are skipped: ddl.sql creates those
    itself, so nothing is missing from them.
    """
    schema = schema if schema is not None else parse_ddl_columns()
    live = _live_columns(conn)
    gaps: list[tuple[str, str, str]] = []
    for table, columns in schema.items():
        if table not in live:
            continue
        for column, definition in columns.items():
            if column not in live[table]:
                gaps.append((table, column, definition))
    return gaps


def sync_schema(engine, *, verbose: bool = False) -> list[str]:
    """Add the missing columns. Returns 'table.column' for each one added.

    Idempotent: a second call finds nothing missing and returns an empty list.
    """
    from sqlalchemy import text as sql

    added: list[str] = []
    with engine.begin() as conn:
        for table, column, definition in missing_columns(conn):
            conn.execute(sql(
                f'ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {definition}'))
            added.append(f"{table}.{column}")
            if verbose:
                print(f"     + {table}.{column} {definition}")
    return added
