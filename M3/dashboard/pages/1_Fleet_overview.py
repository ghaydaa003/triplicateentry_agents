"""Fleet overview: which tenant is biggest, failing most, costing most? Owner: Hesham.

Reads tenant_risk_metrics (refreshed by dashboard_prep) for the counts, and
fact_session for the duration percentiles, which cannot be pre-aggregated.
Definitions are M2's docs/metrics.md: success and error over TERMINAL sessions
(metric 1), cost of priced turns only (metric 11, null policy).
"""
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import helpers as h

st.set_page_config(page_title="Fleet overview · Kestrel", page_icon="🛡️", layout="wide")
st.title("Fleet overview")
h.data_as_of()
st.caption("Which tenant is biggest, failing most and costing most?")

values = h.sidebar_filters()

# ---------------------------------------------------------------------------
# Counts per tenant, from the aggregate table
# ---------------------------------------------------------------------------
AGG_COLS = {"date": "m.date_key", "tenant": "m.tenant_id"}
where, params = h.build_where(values, AGG_COLS)

per_tenant = h.query(f"""
    SELECT m.tenant_id,
           m.tenant_id || COALESCE(' · ' || t.tenant_name, '') AS tenant,
           SUM(m.sessions)          AS sessions,
           SUM(m.terminal_sessions) AS terminal_sessions,
           SUM(m.success_sessions)  AS success_sessions,
           SUM(m.error_sessions)    AS error_sessions,
           SUM(m.turns)             AS turns,
           SUM(m.tokens_in)         AS tokens_in,
           SUM(m.tokens_out)        AS tokens_out,
           SUM(m.cost_usd)          AS cost_usd,
           SUM(m.unpriced_turns)    AS unpriced_turns
    FROM tenant_risk_metrics m
    LEFT JOIN dim_tenant t ON t.tenant_id = m.tenant_id
    {where}
    GROUP BY m.tenant_id, t.tenant_name
    ORDER BY m.tenant_id
""", params)

# Postgres sums of NUMERIC/BIGINT arrive as Decimal objects: make them numbers.
num_cols = [c for c in per_tenant.columns if c not in ("tenant_id", "tenant")]
per_tenant[num_cols] = per_tenant[num_cols].apply(pd.to_numeric)
per_tenant["tokens"] = per_tenant["tokens_in"] + per_tenant["tokens_out"]
# Sum first, divide last: the rate over the whole selection, as in metric 1.
per_tenant["error_rate"] = per_tenant["error_sessions"] / per_tenant["terminal_sessions"].where(
    per_tenant["terminal_sessions"] > 0)

# ---------------------------------------------------------------------------
# KPI row
# ---------------------------------------------------------------------------
def _short(n: float) -> str:
    """1631226000 -> '1.63 B', so a big number fits its KPI box."""
    for size, unit in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(n) >= size:
            return f"{n / size:.2f} {unit}"
    return f"{n:,.0f}"


if per_tenant.empty:
    st.info("No data matches these filters.")
else:
    tot = per_tenant[num_cols + ["tokens"]].sum()
    terminal = tot["terminal_sessions"]
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Sessions", f"{tot['sessions']:,.0f}")
    k2.metric("Success rate", f"{tot['success_sessions'] / terminal:.2%}" if terminal else "–",
              help="session.end / terminal sessions (metric 1b)")
    k3.metric("Error rate", f"{tot['error_sessions'] / terminal:.2%}" if terminal else "–",
              help="session.error / terminal sessions (metric 1c)")
    k4.metric("Tokens", _short(tot["tokens"]), help=f"{tot['tokens']:,.0f} tokens in + out")
    k5.metric("LLM cost", f"${tot['cost_usd']:,.2f}",
              help=f"Priced turns only. {tot['unpriced_turns']:,.0f} turns have no price "
                   "and are not counted as zero (metric 11, null policy).")
h.filter_note(AGG_COLS)

left, right = st.columns(2)

# ---------------------------------------------------------------------------
# Chart 1: success and error per tenant (stacked)
# ---------------------------------------------------------------------------
with left:
    def outcome_chart(d: pd.DataFrame):
        worst = d.sort_values("error_rate", ascending=False).iloc[0]
        long = d[["tenant", "success_sessions", "error_sessions"]].melt(
            id_vars=["tenant"], var_name="outcome", value_name="finished")
        long["outcome"] = long["outcome"].map({"success_sessions": "success",
                                               "error_sessions": "error"})
        order = d.sort_values("terminal_sessions")["tenant"].tolist()
        fig = px.bar(long, x="finished", y="tenant", color="outcome", orientation="h",
                     color_discrete_map=h.STATUS_COLOURS,
                     category_orders={"tenant": order[::-1], "outcome": ["success", "error"]},
                     title=(f"{worst['tenant_id']} fails most: {worst['error_rate']:.1%} "
                            "of its finished sessions end in error") if len(d) > 1 else
                           (f"{worst['tenant_id']}: {worst['error_rate']:.1%} of its "
                            "finished sessions end in error"))
        fig.update_layout(xaxis_title="Finished sessions", yaxis_title=None,
                          legend_title=None, barmode="stack")
        return fig

    h.show_chart(per_tenant[per_tenant["terminal_sessions"] > 0], outcome_chart)
    st.caption("Denominator: terminal sessions (session.end or session.error). "
               "Sessions still running are left out, not counted as failures.")
    h.filter_note(AGG_COLS)

# ---------------------------------------------------------------------------
# Chart 2: LLM cost per tenant
# ---------------------------------------------------------------------------
with right:
    def cost_chart(d: pd.DataFrame):
        d = d.sort_values("cost_usd", ascending=False)
        top = d.iloc[0]
        share = top["cost_usd"] / d["cost_usd"].sum()
        fig = px.bar(d, x="cost_usd", y="tenant", orientation="h",
                     color_discrete_sequence=[h.COLOURS["accent"]],
                     category_orders={"tenant": d["tenant"].tolist()},
                     hover_data={"tokens": ":,", "unpriced_turns": ":,", "cost_usd": ":$,.2f"},
                     title=(f"{top['tenant_id']} spends the most: {share:.0%} of all LLM cost "
                            f"(${top['cost_usd']:,.0f})") if len(d) > 1 else
                           (f"{top['tenant_id']} spent ${top['cost_usd']:,.2f} on priced turns; "
                            f"{top['unpriced_turns']:,.0f} turns could not be priced"))
        fig.update_layout(xaxis_title="LLM cost (USD)", yaxis_title=None)
        return fig

    h.show_chart(per_tenant[per_tenant["cost_usd"] > 0], cost_chart)
    st.caption("Priced turns only. A turn with no price (unpriced model or missing "
               "tokens) is left out, never counted as $0. Hover a bar for its unpriced turns.")
    h.filter_note(AGG_COLS)

# ---------------------------------------------------------------------------
# Chart 3: session duration p50 / p95 per tenant (from fact_session)
# ---------------------------------------------------------------------------
SESSION_COLS = {"date": "s.start_time_utc", "tenant": "s.tenant_id",
                "agent": "s.agent_id", "version": "s.release_version"}
s_where, s_params = h.build_where(values, SESSION_COLS, prefix="s")

durations = h.query(f"""
    SELECT s.tenant_id,
           count(*)                                                   AS sessions,
           percentile_cont(0.5)  WITHIN GROUP (ORDER BY s.duration_s) AS p50,
           percentile_cont(0.95) WITHIN GROUP (ORDER BY s.duration_s) AS p95
    FROM fact_session s
    {s_where} AND s.is_terminal AND s.duration_s IS NOT NULL
    GROUP BY s.tenant_id
    ORDER BY s.tenant_id
""", s_params)


def duration_chart(d: pd.DataFrame):
    d = d.sort_values("p95")
    slowest = d.iloc[-1]
    fig = go.Figure()
    # Whisker from p50 to p95, with a dot at p50 and a tick at p95.
    fig.add_trace(go.Scatter(
        x=d["p50"], y=d["tenant_id"], mode="markers", name="p50 (median)",
        marker=dict(size=11, color=h.COLOURS["accent"]),
        error_x=dict(type="data", symmetric=False, array=d["p95"] - d["p50"],
                     arrayminus=[0] * len(d), color=h.COLOURS["neutral"], thickness=2)))
    fig.add_trace(go.Scatter(
        x=d["p95"], y=d["tenant_id"], mode="markers", name="p95",
        marker=dict(size=11, symbol="line-ns-open", color=h.COLOURS["neutral"],
                    line=dict(width=2))))
    fig.update_layout(
        title=(f"{slowest['tenant_id']} has the slowest sessions: p95 "
               f"{slowest['p95']:.1f} s, median {slowest['p50']:.1f} s") if len(d) > 1 else
              (f"{slowest['tenant_id']}: half its sessions finish within {slowest['p50']:.1f} s, "
               f"95% within {slowest['p95']:.1f} s"),
        xaxis_title="Session duration (s)", yaxis_title=None)
    fig.update_xaxes(rangemode="tozero")
    return fig


h.show_chart(durations, duration_chart)
st.caption("Terminal sessions with a duration (end − start). Exact percentiles "
           "(linear interpolation between closest ranks, as in M1).")
h.filter_note(SESSION_COLS)

# ---------------------------------------------------------------------------
# Detail table
# ---------------------------------------------------------------------------
with st.expander("All numbers per tenant"):
    if per_tenant.empty:
        st.info("No data matches these filters.")
    else:
        table = per_tenant.merge(durations[["tenant_id", "p50", "p95"]], on="tenant_id", how="left")
        st.dataframe(
            table[["tenant", "sessions", "terminal_sessions", "success_sessions", "error_sessions",
                   "error_rate", "p50", "p95", "turns", "tokens", "cost_usd", "unpriced_turns"]],
            hide_index=True, width="stretch",
            column_config={
                "error_rate": st.column_config.NumberColumn("error rate", format="percent"),
                "p50": st.column_config.NumberColumn("p50 (s)", format="%.1f"),
                "p95": st.column_config.NumberColumn("p95 (s)", format="%.1f"),
                "cost_usd": st.column_config.NumberColumn("cost (USD)", format="dollar"),
            })
