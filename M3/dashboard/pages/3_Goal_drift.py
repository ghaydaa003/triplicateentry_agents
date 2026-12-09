"""Goal drift: sessions whose executed tools fall outside the task's expected
categories. How many drift, in which agents and tasks? Owner: Hesham.

Metric 5a of M2's docs/metrics.md, computed from the facts (it needs the
per-session tool sets, which no aggregate keeps):
  population = sessions that declare expected_tool_categories AND made at
               least one accepted tool call            (99,935 in M2)
  drifting   = executed categories minus expected categories is non-empty
               (one-directional: using FEWER categories is a short task, not drift)
  categories = dim_tool.tool_category via (tool_id, tool_version)
"""
import pandas as pd
import plotly.express as px
import streamlit as st

import helpers as h

st.set_page_config(page_title="Goal drift · Kestrel", page_icon="🛡️", layout="wide")
st.title("Goal drift")
h.data_as_of()
st.caption("Sessions whose tools fall outside the categories their task expects. "
           "How many drift, in which tasks and agents?")

values = h.sidebar_filters()

# Filters on the SESSION (its start day, tenant, agent, version).
SESSION_COLS = {"date": "s.start_time_utc", "tenant": "s.tenant_id",
                "agent": "s.agent_id", "version": "s.release_version"}
where, params = h.build_where(values, SESSION_COLS)
supported = list(SESSION_COLS)

# Tool filter: keep sessions that CALLED one of the picked tools. It must not
# remove the other calls of those sessions, or their executed set (and so their
# drift) would change.
if values["tool"]:
    where += (" AND EXISTS (SELECT 1 FROM fact_tool_call x "
              "WHERE x.session_id = s.session_id AND x.tool_id = ANY(:w_tool))")
    params["w_tool"] = list(values["tool"])
    supported.append("tool")

# One row per session in the metric 5a population, with its category sets.
# Reused by every query below (each one is cached separately).
PER_SESSION = f"""
    WITH sess AS (
        SELECT s.session_id, s.tenant_id, s.agent_id, s.release_version,
               s.task_category, s.start_time_utc,
               regexp_split_to_array(trim(s.expected_tool_categories), '\\s*\\|\\s*') AS expected
        FROM fact_session s
        {where} AND COALESCE(trim(s.expected_tool_categories), '') <> ''
    ),
    executed AS (
        SELECT c.session_id,
               array_agg(DISTINCT t.tool_category ORDER BY t.tool_category) AS executed,
               count(*) AS tool_calls
        FROM fact_tool_call c
        JOIN dim_tool t ON t.tool_id = c.tool_id AND t.tool_version = c.tool_version
        WHERE c.session_id IN (SELECT session_id FROM sess)
          AND t.tool_category IS NOT NULL
        GROUP BY c.session_id
    ),
    per AS (
        SELECT sess.*, e.executed, e.tool_calls,
               ARRAY(SELECT unnest(e.executed) EXCEPT SELECT unnest(sess.expected)
                     ORDER BY 1) AS unexpected
        FROM sess JOIN executed e USING (session_id)
    )
"""
DRIFT = "cardinality(unexpected) > 0"


def counts_by(group_sql: str, alias: str) -> pd.DataFrame:
    """Population and drifting sessions per group, plus the rate."""
    df = h.query(f"""{PER_SESSION}
        SELECT {group_sql} AS {alias},
               count(*)                      AS sessions,
               count(*) FILTER (WHERE {DRIFT}) AS drifting
        FROM per GROUP BY 1 ORDER BY 1""", params)
    df[["sessions", "drifting"]] = df[["sessions", "drifting"]].apply(pd.to_numeric)
    df["drift_rate"] = df["drifting"] / df["sessions"]
    return df


# ---------------------------------------------------------------------------
# KPI row
# ---------------------------------------------------------------------------
total = counts_by("'all'", "scope")
if total.empty:
    st.info("No data matches these filters.")
else:
    t = total.iloc[0]
    k1, k2, k3 = st.columns(3)
    k1.metric("Sessions in scope", f"{t['sessions']:,.0f}",
              help="Declare expected tool categories AND made at least one tool call")
    k2.metric("Drifting sessions", f"{t['drifting']:,.0f}")
    k3.metric("Goal-drift rate", f"{t['drift_rate']:.2%}", help="Metric 5a")
h.filter_note(supported)

left, right = st.columns(2)

# ---------------------------------------------------------------------------
# Chart 1: drift rate per task category
# ---------------------------------------------------------------------------
with left:
    by_task = counts_by("COALESCE(task_category, '(none)')", "task_category")

    def task_chart(d: pd.DataFrame):
        d = d.sort_values("drift_rate", ascending=False)
        top = d.iloc[0]
        fig = px.bar(d, x="drift_rate", y="task_category", orientation="h",
                     color_discrete_sequence=[h.COLOURS["bad"]],
                     category_orders={"task_category": d["task_category"].tolist()},
                     text=d["drift_rate"].map(lambda r: f"{r:.1%}"),
                     hover_data={"sessions": ":,", "drifting": ":,", "drift_rate": ":.2%"},
                     title=(f"'{top['task_category']}' tasks drift most: "
                            f"{top['drift_rate']:.1%} of sessions") if len(d) > 1 else
                           (f"'{top['task_category']}' tasks: {top['drift_rate']:.1%} "
                            "of sessions drift"))
        fig.update_traces(textposition="outside", cliponaxis=False)
        fig.update_layout(xaxis_title="Drifting sessions / sessions in scope", yaxis_title=None)
        fig.update_xaxes(tickformat=".0%", range=[0, max(d["drift_rate"].max(), 0.01) * 1.15])
        return fig

    h.show_chart(by_task, task_chart)
    st.caption("Denominator: sessions of that task category that declare expected tool "
               "categories and made at least one tool call (metric 5a).")
    h.filter_note(supported)

# ---------------------------------------------------------------------------
# Chart 2: what they drifted INTO (the unexpected categories)
# ---------------------------------------------------------------------------
with right:
    into = h.query(f"""{PER_SESSION}
        SELECT u.category, count(*) AS sessions
        FROM per, unnest(per.unexpected) AS u(category)
        GROUP BY 1 ORDER BY 2 DESC""", params)
    into["sessions"] = pd.to_numeric(into["sessions"])

    def into_chart(d: pd.DataFrame):
        top = d.iloc[0]
        share = top["sessions"] / d["sessions"].sum()
        fig = px.bar(d, x="sessions", y="category", orientation="h",
                     color_discrete_sequence=[h.COLOURS["bad"]],
                     category_orders={"category": d["category"].tolist()},
                     text=d["sessions"].map(lambda n: f"{n:,}"),
                     title=f"Drift goes to '{top['category']}' tools most "
                           f"({share:.0%} of unexpected uses)")
        fig.update_traces(textposition="outside", cliponaxis=False)
        fig.update_layout(xaxis_title="Drifting sessions that used this category",
                          yaxis_title=None)
        fig.update_xaxes(range=[0, d["sessions"].max() * 1.15])
        return fig

    h.show_chart(into, into_chart)
    st.caption("Each drifting session counts once per unexpected category it used, so the "
               "bars can add up to more than the number of drifting sessions.")
    h.filter_note(supported)

# ---------------------------------------------------------------------------
# Chart 3: drift rate per agent version
# ---------------------------------------------------------------------------
by_agent = counts_by("agent_id || ' v' || release_version", "agent_version")
min_sessions = st.slider("Minimum sessions in scope per agent version", 0, 500, 50, step=10)
shown = by_agent[by_agent["sessions"] >= min_sessions]
if not by_agent.empty and shown.empty:
    st.warning(f"All {len(by_agent)} agent versions have fewer than {min_sessions} sessions "
               "in scope. Lower the slider to see them.")


def agent_chart(d: pd.DataFrame):
    d = d.sort_values("drift_rate", ascending=False)
    top = d.iloc[0]
    fig = px.bar(d, x="drift_rate", y="agent_version", orientation="h",
                 color_discrete_sequence=[h.COLOURS["bad"]],
                 category_orders={"agent_version": d["agent_version"].tolist()},
                 text=d["drift_rate"].map(lambda r: f"{r:.1%}"),
                 hover_data={"sessions": ":,", "drifting": ":,"},
                 title=(f"{top['agent_version']} drifts most: {top['drift_rate']:.1%} of its "
                        "sessions use tools outside their task") if len(d) > 1 else
                       (f"{top['agent_version']}: {top['drift_rate']:.1%} of its sessions use "
                        "tools outside their task"))
    fig.update_traces(textposition="outside", textfont_size=10, cliponaxis=False)
    fig.update_layout(xaxis_title="Drifting sessions / sessions in scope", yaxis_title=None,
                      height=max(350, 26 * len(d) + 120))
    fig.update_xaxes(tickformat=".0%", range=[0, max(d["drift_rate"].max(), 0.01) * 1.15])
    return fig


h.show_chart(shown, agent_chart)
hidden = len(by_agent) - len(shown)
st.caption("Same definition as above, per agent version."
           + (f" {hidden} version(s) under {min_sessions} sessions in scope hidden."
              if hidden else ""))
h.filter_note(supported)

# ---------------------------------------------------------------------------
# Table: the top drifting sessions (drill-down candidates for the timeline)
# ---------------------------------------------------------------------------
st.subheader("Top drifting sessions")
top_sessions = h.query(f"""{PER_SESSION}
    SELECT session_id, start_time_utc, tenant_id,
           agent_id || ' v' || release_version AS agent_version, task_category,
           array_to_string(expected, ', ')   AS expected,
           array_to_string(executed, ', ')   AS executed,
           array_to_string(unexpected, ', ') AS unexpected,
           cardinality(unexpected)           AS n_unexpected,
           tool_calls
    FROM per WHERE {DRIFT}
    ORDER BY n_unexpected DESC, tool_calls DESC, session_id
    LIMIT 50""", params)

if top_sessions.empty:
    st.info("No drifting session matches these filters.")
else:
    st.dataframe(top_sessions, hide_index=True, width="stretch",
                 column_config={
                     "start_time_utc": st.column_config.DatetimeColumn(
                         "started (UTC)", format="YYYY-MM-DD HH:mm:ss"),
                     "agent_version": "agent version",
                     "n_unexpected": "# unexpected",
                     "tool_calls": "tool calls"})
    st.caption("Sorted by how many unexpected categories the session used, then by tool "
               "calls; top 50. Copy a session_id into the Session timeline page to see "
               "the step from injected content to the first violation.")
h.filter_note(supported)
