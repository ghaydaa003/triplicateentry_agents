"""Shared helpers for every Kestrel M3 dashboard page. Owner: Hesham.

Every page (Hesham's and Nehad's) imports from here, so all pages connect,
cache, filter, colour and show empty states the same way.
Do not rename anything without telling the group.

How a page uses it:

    import helpers as h
    h.data_as_of()
    values = h.sidebar_filters()
    cols = {"date": "f.event_time_utc", "tenant": "f.tenant_id"}
    where, params = h.build_where(values, cols)
    df = h.query(f"SELECT ... FROM fact_tool_call f {where} GROUP BY ...", params)
    h.show_chart(df, lambda d: px.bar(d, ...))
    h.filter_note(cols)
"""
from __future__ import annotations

import os
from datetime import date, datetime, time, timedelta, timezone
from typing import Callable

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import ProgrammingError

# =====================================================================
# 1. Connection, colours, query, "data as of"
# =====================================================================

# Same variable and same default as M2's kestrel/common.py. We read it here
# directly instead of importing kestrel.common, because the dashboard's Docker
# image only contains the dashboard/ folder (build: ./dashboard).
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg2://kestrel:kestrel@localhost:5432/kestrel")

# Colour carries meaning, the same on every page.
COLOURS = {
    "good": "#2E9E5B",     # success / allowed
    "bad": "#D64545",      # error / denied / violation
    "warn": "#E8A33D",     # timeout / logged_only / in-between states
    "neutral": "#9AA0A6",  # totals, context, "everything else"
    "accent": "#3B6FD8",   # a single highlighted series with no good/bad meaning
}

# Data value -> colour, for plotly's color_discrete_map. Covers the status and
# verdict values that exist in our facts (see the CHECK constraints in ddl.sql).
STATUS_COLOURS = {
    # fact_tool_call.status
    "success": COLOURS["good"], "failure": COLOURS["bad"],
    "denied": COLOURS["bad"], "timeout": COLOURS["warn"],
    # fact_network_flow.verdict
    "allowed": COLOURS["good"], "blocked": COLOURS["bad"], "logged_only": COLOURS["warn"],
    # fact_sandbox_decision.decision
    "ALLOW": COLOURS["good"], "DENY": COLOURS["bad"],
    # fact_session.terminal_event_type, shortened
    "end": COLOURS["good"], "error": COLOURS["bad"],
}


@st.cache_resource
def get_engine() -> Engine:
    """One database engine (a pool of connections) shared by every page and user."""
    return create_engine(DATABASE_URL, pool_pre_ping=True)


@st.cache_data(ttl=600, show_spinner="Querying the warehouse...")
def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    """Run one SELECT with bound parameters and return the rows as a DataFrame.

    Cached for 10 minutes per (sql, params) pair: the same chart with the same
    filters is answered from memory instead of hitting Postgres again.
    Always pass values through params (:name in the SQL), never by pasting
    them into the SQL string.
    """
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params or {})


def warehouse_ready() -> bool:
    """True once the pipeline has built the warehouse (fact_session exists).

    Not cached, so a page notices the first pipeline run as soon as it lands.
    """
    try:
        with get_engine().connect() as conn:
            return bool(conn.execute(
                text("SELECT to_regclass('public.fact_session') IS NOT NULL")).scalar())
    except Exception:              # database not reachable yet: treat as not ready
        return False


def require_warehouse() -> None:
    """Stop the page with a clear message instead of a database error when the
    warehouse is still empty (a clean clone before the first DAG run)."""
    if not warehouse_ready():
        st.info("The warehouse is empty: no pipeline run has built it yet. Trigger the "
                "**kestrel_pipeline** DAG in Airflow (http://localhost:8081), wait for it to "
                "finish, then reload this page.")
        st.stop()


def data_as_of() -> None:
    """Show when the pipeline last finished, at the top of the page.

    Not cached: it is one tiny query, and it must change as soon as a new
    pipeline run lands. Copes with two "nothing yet" cases: pipeline_run does
    not exist (our M2 database, before Ghaydaa's m3_tables.sql has run) and
    pipeline_run exists but is empty.
    """
    try:
        with get_engine().connect() as conn:
            ts = conn.execute(text("SELECT max(finished_at) FROM pipeline_run")).scalar()
    except ProgrammingError:       # relation "pipeline_run" does not exist
        ts = None

    if ts is None:
        st.caption("⏱️ No pipeline run recorded yet")
        require_warehouse()        # stops the page here if there is nothing to show
        return
    ts = pd.Timestamp(ts)
    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    st.caption(f"⏱️ Data as of {ts:%Y-%m-%d %H:%M} UTC")


# =====================================================================
# 2. Filters: sidebar_filters -> build_where -> filter_note
# =====================================================================

# The seven filters, in the order they appear in the sidebar, with the label
# filter_note prints. These keys are the contract with every page's column_map.
FILTERS = {
    "date": "date",
    "tenant": "tenant",
    "agent": "agent",
    "version": "release version",
    "tool": "tool",
    "event_type": "event type",
    "verdict": "verdict",
}

# Event types: one per fact a timeline or union query can draw from.
EVENT_TYPES = ["prompt_turn", "tool_call", "network_flow", "sandbox_decision", "siem_alert"]

# Verdict: what the egress proxy did (fact_network_flow.verdict, closed by its
# CHECK constraint). A page that filters another column on "verdict" maps its
# own values onto these three.
VERDICTS = ["allowed", "blocked", "logged_only"]


@st.cache_data(ttl=3600)
def _filter_options() -> dict:
    """The choices for each dropdown, read once an hour from the dimensions."""
    # Every event day in the warehouse, not only session starts: one sandbox
    # line lands on 2026-01-30 after the UTC+2 shift, and the stream replays
    # 2026-04-01. A narrower default would silently drop them.
    bounds = query("""
        SELECT min(lo)::date AS lo, max(hi)::date AS hi FROM (
            SELECT min(start_time_utc) AS lo, max(start_time_utc) AS hi FROM fact_session
            UNION ALL SELECT min(event_time_utc), max(event_time_utc) FROM fact_sandbox_decision
            UNION ALL SELECT min(event_time_utc), max(event_time_utc) FROM fact_network_flow
            UNION ALL SELECT min(event_time_utc), max(event_time_utc) FROM fact_siem_alert
            UNION ALL SELECT min(event_time_utc), max(event_time_utc) FROM stream_curated_event
        ) b""")
    # is_canonical only: tn_004 is an alias of tn_003 and never appears in the facts.
    tenants = query("SELECT tenant_id, tenant_name FROM dim_tenant "
                    "WHERE is_canonical ORDER BY tenant_id")
    agents = query("SELECT DISTINCT agent_id, release_version FROM dim_agent "
                   "ORDER BY agent_id, release_version")
    tools = query("SELECT DISTINCT tool_id FROM dim_tool ORDER BY tool_id")
    return {
        "lo": bounds.loc[0, "lo"], "hi": bounds.loc[0, "hi"],
        "tenant_names": dict(zip(tenants["tenant_id"], tenants["tenant_name"].fillna(""))),
        "agents": agents,
        "tools": tools["tool_id"].tolist(),
    }


def sidebar_filters() -> dict:
    """Draw the seven filters in the sidebar and return what the user picked.

    Returns {"date": (start, end), "tenant": [...], "agent": [...],
    "version": [...], "tool": [...], "event_type": [...], "verdict": [...]}.
    An empty list means "no filter" (everything), not "nothing".
    """
    require_warehouse()            # pages that skip data_as_of() still stop cleanly
    opt = _filter_options()
    sb = st.sidebar
    sb.header("Filters")

    picked = sb.date_input("Date range (UTC)", value=(opt["lo"], opt["hi"]),
                           min_value=opt["lo"], max_value=opt["hi"], key="f_date")
    # While the user is still choosing, date_input returns only one date.
    if isinstance(picked, (tuple, list)) and len(picked) == 2:
        start, end = picked
    else:
        start = end = picked[0] if isinstance(picked, (tuple, list)) else picked

    names = opt["tenant_names"]
    tenant = sb.multiselect("Tenant", list(names), key="f_tenant",
                            format_func=lambda t: f"{t} · {names[t]}" if names[t] else t)

    agents = opt["agents"]
    agent = sb.multiselect("Agent", sorted(agents["agent_id"].unique()), key="f_agent")
    # Only offer the versions of the agents picked (all versions if none picked).
    shown = agents[agents["agent_id"].isin(agent)] if agent else agents
    version = sb.multiselect("Release version", sorted(shown["release_version"].unique()),
                             key="f_version")

    tool = sb.multiselect("Tool", opt["tools"], key="f_tool")
    event_type = sb.multiselect("Event type", EVENT_TYPES, key="f_event_type")
    verdict = sb.multiselect("Verdict", VERDICTS, key="f_verdict")

    sb.caption("An empty box means all values.")
    return {"date": (start, end), "tenant": tenant, "agent": agent, "version": version,
            "tool": tool, "event_type": event_type, "verdict": verdict}


def build_where(values: dict, column_map: dict, prefix: str = "w") -> tuple[str, dict]:
    """Turn the picked filter values into a SQL WHERE clause with bound parameters.

    column_map says which column THIS query filters on for each filter, e.g.
        {"date": "f.event_time_utc", "tenant": "f.tenant_id"}
    A filter missing from column_map is skipped (filter_note reports it).

    The date filter works on either kind of date column:
      - a column ending in date_key (YYYYMMDD integer, aggregates and facts)
      - a timestamp column (event_time_utc, start_time_utc, ...)

    prefix keeps parameter names unique when one query calls build_where twice
    (e.g. a UNION over two facts): use a different prefix for each part.

    Always returns a clause starting with WHERE ("WHERE TRUE" if nothing
    applies), so a page can safely add its own "AND ..." after it.
    """
    conditions: list[str] = []
    params: dict = {}

    for name, column in column_map.items():
        if name not in FILTERS:
            raise KeyError(f"unknown filter {name!r}; expected one of {list(FILTERS)}")
        value = values.get(name)

        if name == "date":
            if not value:
                continue
            start, end = value
            if column.endswith("date_key"):
                params[f"{prefix}_date_lo"] = int(start.strftime("%Y%m%d"))
                params[f"{prefix}_date_hi"] = int(end.strftime("%Y%m%d"))
                conditions.append(
                    f"{column} BETWEEN :{prefix}_date_lo AND :{prefix}_date_hi")
            else:
                # Whole days in UTC: from start 00:00 up to (not including) end+1 00:00.
                params[f"{prefix}_date_lo"] = datetime.combine(start, time.min, timezone.utc)
                params[f"{prefix}_date_hi"] = datetime.combine(
                    end + timedelta(days=1), time.min, timezone.utc)
                conditions.append(
                    f"{column} >= :{prefix}_date_lo AND {column} < :{prefix}_date_hi")
        elif value:                                   # a non-empty list
            key = f"{prefix}_{name}"
            params[key] = list(value)
            conditions.append(f"{column} = ANY(:{key})")

    where = "WHERE " + (" AND ".join(conditions) if conditions else "TRUE")
    return where, params


def filter_note(supported) -> None:
    """Caption under a chart saying which filters it used and which it ignores.

    Pass the same column_map you gave build_where (or a list of filter names).
    """
    used = [FILTERS[f] for f in FILTERS if f in supported]
    unused = [FILTERS[f] for f in FILTERS if f not in supported]
    note = "Filters applied: " + (", ".join(used) if used else "none")
    if unused:
        note += ". Not used here: " + ", ".join(unused)
    st.caption(note + ".")


# =====================================================================
# 3. Charts with an empty state
# =====================================================================

def show_chart(df: pd.DataFrame, make_fig: Callable[[pd.DataFrame], object]) -> None:
    """Draw a chart, or an empty-state message when the filters match nothing.

    make_fig receives the DataFrame and returns a plotly figure. It is only
    called when there is data, so it never has to handle an empty frame.
    Bars always start at zero (Lab 9 rule).
    """
    if df is None or df.empty:
        st.info("No data matches these filters.")
        return
    fig = make_fig(df)
    if any(trace.type == "bar" for trace in fig.data):
        fig.update_xaxes(rangemode="tozero")
        fig.update_yaxes(rangemode="tozero")
    st.plotly_chart(fig, width="stretch")
