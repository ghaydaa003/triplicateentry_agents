"""Policy and egress violations over time. Owner: Mariam Nehad.

Question: are agents breaking their sandbox policy more often, and which kind
of violation dominates?

Two series per day:
- tool-policy violations: fact_tool_call.is_policy_violation = TRUE, judged
  against the policy version in force at event_time (policy_version_applied)
- egress violations: fact_network_flow.is_egress_violation = TRUE

Rates use EVALUATED records only (is_... IS NOT NULL): a NULL means no policy
was in force (agent ag_019), which is unknown, never compliant. Same
denominators as metric 3 in M2/docs/metrics.md.
"""
import pandas as pd
import plotly.express as px
import streamlit as st

import helpers as h

st.set_page_config(page_title="Violations over time", page_icon="🚨", layout="wide")
st.title("🚨 Policy and egress violations over time")
h.data_as_of()
values = h.sidebar_filters()

SERIES_COLOURS = {"tool-policy violations": h.COLOURS["bad"],
                  "egress violations": "#8E2C2C"}          # a second, darker red

# --- which filters each fact supports -------------------------------------
TOOL_COLS = {"date": "f.event_time_utc", "tenant": "f.tenant_id", "agent": "f.agent_id",
             "version": "f.release_version", "tool": "f.tool_id", "verdict": "v.verdict"}
FLOW_COLS = {"date": "f.event_time_utc", "tenant": "f.tenant_id", "agent": "f.agent_id",
             "version": "f.release_version", "verdict": "f.verdict"}

# Verdict = what the proxy / sandbox DID. Tool calls map onto the proxy's values:
# status 'denied' -> blocked, anything else (success, failure, timeout) -> allowed.
TOOL_VERDICT = "CASE WHEN f.status = 'denied' THEN 'blocked' ELSE 'allowed' END"

wanted = set(values.get("event_type") or [])
show_tool = not wanted or "tool_call" in wanted
show_flow = (not wanted or "network_flow" in wanted) and not values.get("tool")

frames = []
if show_tool:
    where, params = h.build_where(values, TOOL_COLS, prefix="t")
    frames.append(h.query(f"""
        SELECT date_trunc('day', f.event_time_utc)::date AS day,
               'tool-policy violations' AS series,
               count(*) FILTER (WHERE f.is_policy_violation)            AS violations,
               count(*) FILTER (WHERE f.is_policy_violation IS NOT NULL) AS evaluated
        FROM fact_tool_call f
        CROSS JOIN LATERAL (SELECT {TOOL_VERDICT} AS verdict) v
        {where}
        GROUP BY 1 ORDER BY 1""", params))
if show_flow:
    where, params = h.build_where(values, FLOW_COLS, prefix="n")
    frames.append(h.query(f"""
        SELECT date_trunc('day', f.event_time_utc)::date AS day,
               'egress violations' AS series,
               count(*) FILTER (WHERE f.is_egress_violation)            AS violations,
               count(*) FILTER (WHERE f.is_egress_violation IS NOT NULL) AS evaluated
        FROM fact_network_flow f
        {where}
        GROUP BY 1 ORDER BY 1""", params))

df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
if not df.empty:
    df = df[df["evaluated"] > 0].copy()
    df["day"] = pd.to_datetime(df["day"])
    df["rate_pct"] = 100 * df["violations"] / df["evaluated"]


def finding(d: pd.DataFrame) -> str:
    """Title that states the finding, computed from the data on screen."""
    totals = d.groupby("series")["violations"].sum().sort_values(ascending=False)
    peak = d.loc[d["violations"].idxmax()]
    head = f"{int(totals.sum()):,} violations"
    if len(totals) == 2 and totals.iloc[1] > 0:
        head += (f": {totals.index[0]} outnumber {totals.index[1]} "
                 f"{totals.iloc[0] / totals.iloc[1]:.1f} to 1")
    return (f"{head}; busiest day {peak['day']:%d %b} "
            f"({int(peak['violations']):,} {peak['series']})")


# --- chart 1: counts per day ----------------------------------------------
st.subheader(finding(df) if not df.empty else "Violations per day")
h.show_chart(df, lambda d: px.line(
    d, x="day", y="violations", color="series", markers=True,
    color_discrete_map=SERIES_COLOURS,
    labels={"day": "Day (UTC)", "violations": "Violations per day", "series": ""},
).update_yaxes(rangemode="tozero"))
st.caption("A violation is judged against the policy version in force at the record's "
           "event_time. Verdict (what the proxy did) is not the same as a violation: a flow "
           "can be 'allowed' and still break the egress allowlist.")
h.filter_note(sorted(set(TOOL_COLS) | set(FLOW_COLS) | {"event_type"}))

# --- chart 2: rate per day ------------------------------------------------
if not df.empty:
    avg = df.groupby("series").apply(
        lambda g: 100 * g["violations"].sum() / g["evaluated"].sum(), include_groups=False)
    rate_title = " · ".join(f"{s}: {v:.2f}% of evaluated records" for s, v in avg.items())
else:
    rate_title = "Violation rate per day"
st.subheader(rate_title)
h.show_chart(df, lambda d: px.line(
    d, x="day", y="rate_pct", color="series", markers=True,
    color_discrete_map=SERIES_COLOURS,
    labels={"day": "Day (UTC)", "rate_pct": "Violation rate (%)", "series": ""},
).update_yaxes(rangemode="tozero"))
st.caption("Denominator: evaluated records only (tool calls / flows whose violation flag is "
           "not NULL). Unknown records (no policy in force) are excluded, not counted as "
           "compliant. The tool filter applies to tool calls only, so it hides the egress series.")
h.filter_note(sorted(set(TOOL_COLS) | set(FLOW_COLS) | {"event_type"}))
