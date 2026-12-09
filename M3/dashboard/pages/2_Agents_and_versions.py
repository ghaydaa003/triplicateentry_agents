"""Agents and versions: which agent release misbehaves most? Owner: Hesham.

Reads agent_daily_behaviour (refreshed by dashboard_prep), joined to dim_agent
for the tenant, so date, tenant, agent and version filters all apply.
Definitions are M2's docs/metrics.md:
  error rate          = error sessions / terminal sessions        (metric 1c)
  tool-violation rate = violations / judged tool calls            (metric 3a)
  egress-violation    = egress violations / judged flows          (metric 3b)
  injection rate      = turns with an indicator / all turns       (metric 5b)
  failure rate        = (failure + timeout) / completed calls     (metric 6a)
All rates: sum the counts over the selection first, divide last.
"""
import pandas as pd
import plotly.express as px
import streamlit as st

import helpers as h

st.set_page_config(page_title="Agents and versions · Kestrel", page_icon="🛡️", layout="wide")
st.title("Agents and versions")
h.data_as_of()
st.caption("Which agent release misbehaves most?")

values = h.sidebar_filters()

AGG_COLS = {"date": "m.date_key", "tenant": "a.tenant_id",
            "agent": "m.agent_id", "version": "m.release_version"}
where, params = h.build_where(values, AGG_COLS)

df = h.query(f"""
    SELECT m.agent_id, m.release_version, a.tenant_id, a.agent_type,
           SUM(m.sessions)               AS sessions,
           SUM(m.terminal_sessions)      AS terminal_sessions,
           SUM(m.error_sessions)         AS error_sessions,
           SUM(m.rogue_flagged_sessions) AS rogue_flagged_sessions,
           SUM(m.tool_calls)             AS tool_calls,
           SUM(m.judged_tool_calls)      AS judged_tool_calls,
           SUM(m.tool_policy_violations) AS tool_policy_violations,
           SUM(m.completed_calls)        AS completed_calls,
           SUM(m.failed_calls)           AS failed_calls,
           SUM(m.denied_calls)           AS denied_calls,
           SUM(m.judged_flows)           AS judged_flows,
           SUM(m.egress_violations)      AS egress_violations,
           SUM(m.turns)                  AS turns,
           SUM(m.injection_turns)        AS injection_turns
    FROM agent_daily_behaviour m
    LEFT JOIN dim_agent a
           ON a.agent_id = m.agent_id AND a.release_version = m.release_version
    {where}
    GROUP BY m.agent_id, m.release_version, a.tenant_id, a.agent_type
    ORDER BY m.agent_id, m.release_version
""", params)

count_cols = [c for c in df.columns
              if c not in ("agent_id", "release_version", "tenant_id", "agent_type")]
df[count_cols] = df[count_cols].apply(pd.to_numeric)
df["agent_version"] = df["agent_id"] + " v" + df["release_version"]


def rate(num: str, den: str) -> pd.Series:
    """num / den, or NaN where the denominator is 0 (no evidence, not 0%)."""
    return df[num] / df[den].where(df[den] > 0)


df["error_rate"] = rate("error_sessions", "terminal_sessions")
df["violation_rate"] = rate("tool_policy_violations", "judged_tool_calls")
df["egress_rate"] = rate("egress_violations", "judged_flows")
df["injection_rate"] = rate("injection_turns", "turns")
df["failure_rate"] = rate("failed_calls", "completed_calls")

# Small samples give extreme rates by chance: hide versions below a threshold.
min_sessions = st.slider("Minimum sessions per agent version", 0, 500, 50, step=10,
                         help="Versions with fewer sessions in the selection are hidden "
                              "from the charts (they stay in the table below).")
shown = df[df["sessions"] >= min_sessions]
hidden = len(df) - len(shown)
if not df.empty and shown.empty:
    # Not an empty selection: everything is under the threshold. Say so.
    st.warning(f"All {len(df)} agent versions in this selection have fewer than "
               f"{min_sessions} sessions. Lower the slider to see them.")

RATE_LABELS = {"violation_rate": "tool-policy violation rate",
               "error_rate": "session error rate",
               "egress_rate": "egress violation rate",
               "injection_rate": "injection-indicator rate"}
# Colour carries meaning: policy violations are the security signal (red),
# errors and injections are warning signs (orange), egress is red too but
# shown on its own chart.
RATE_COLOURS = {RATE_LABELS["violation_rate"]: h.COLOURS["bad"],
                RATE_LABELS["error_rate"]: h.COLOURS["warn"],
                RATE_LABELS["egress_rate"]: h.COLOURS["bad"],
                RATE_LABELS["injection_rate"]: h.COLOURS["warn"]}


def grouped_rates(d: pd.DataFrame, rate_cols: list[str], sort_by: str, title: str):
    """Grouped horizontal bars of several rates, one group per agent version."""
    order = d.sort_values(sort_by, ascending=False)["agent_version"].tolist()
    long = d.melt(id_vars=["agent_version"], value_vars=rate_cols,
                  var_name="measure", value_name="rate")
    long["measure"] = long["measure"].map(RATE_LABELS)
    # Every bar carries its value, so 0% (measured, nothing found) and n/a
    # (nothing to measure: denominator 0) look different instead of both
    # looking like "no bar".
    long["label"] = long["rate"].map(lambda r: "n/a" if pd.isna(r) else f"{r:.1%}")
    long["rate"] = long["rate"].fillna(0)
    fig = px.bar(long, x="rate", y="agent_version", color="measure", orientation="h",
                 barmode="group", color_discrete_map=RATE_COLOURS, text="label",
                 category_orders={"agent_version": order,
                                  "measure": [RATE_LABELS[c] for c in rate_cols]},
                 title=title)
    fig.update_traces(textposition="outside", textfont_size=10, cliponaxis=False)
    fig.update_layout(xaxis_title=None, yaxis_title=None, legend_title=None,
                      height=max(350, 28 * len(order) * len(rate_cols) // 2 + 120))
    top = long["rate"].max()
    fig.update_xaxes(tickformat=".0%", range=[0, (top if top > 0 else 0.01) * 1.15])
    return fig


# ---------------------------------------------------------------------------
# Chart 1: tool-policy violation rate and error rate per agent version
# ---------------------------------------------------------------------------
def violation_chart(d: pd.DataFrame):
    judged = d.dropna(subset=["violation_rate"])
    if judged.empty:
        title = "No agent version in this selection has a judged tool call"
    else:
        worst = judged.sort_values("violation_rate", ascending=False).iloc[0]
        title = (f"{worst['agent_version']} misbehaves most: {worst['violation_rate']:.1%} "
                 "of its tool calls break the sandbox policy") if len(judged) > 1 else \
                (f"{worst['agent_version']}: {worst['violation_rate']:.1%} of its tool calls "
                 "break the sandbox policy")
    return grouped_rates(d, ["violation_rate", "error_rate"], "violation_rate", title)


h.show_chart(shown, violation_chart)
st.caption(
    "Violation rate = tool-policy violations / JUDGED tool calls: calls with no policy in force "
    "(agent ag_019, whose sandbox profile does not exist) are unknown and left out, never "
    "counted as compliant (metric 3a). Error rate = session.error / terminal sessions (metric 1c). "
    "n/a = nothing to measure (no judged calls or no finished sessions), which is not 0%."
    + (f" {hidden} agent version(s) under {min_sessions} sessions hidden." if hidden else ""))
h.filter_note(AGG_COLS)

# ---------------------------------------------------------------------------
# Chart 2: egress violations and injection indicators per agent version
# ---------------------------------------------------------------------------
def egress_chart(d: pd.DataFrame):
    judged = d.dropna(subset=["egress_rate"])
    judged = judged[judged["judged_flows"] > 0]
    if judged.empty:
        title = "No agent version in this selection made a judged network flow"
    else:
        worst = judged.sort_values("egress_rate", ascending=False).iloc[0]
        title = (f"{worst['agent_version']} breaks the egress policy most: "
                 f"{worst['egress_rate']:.1%} of its network flows") if len(judged) > 1 else \
                (f"{worst['agent_version']}: {worst['egress_rate']:.1%} of its network flows "
                 "break the egress policy")
    return grouped_rates(d, ["egress_rate", "injection_rate"], "egress_rate", title)


h.show_chart(shown, egress_chart)
st.caption(
    "Egress violation rate = flows that break the egress allowlist of the policy in force / "
    "judged flows (metric 3b); a flow can be allowed by the proxy and still be a violation. "
    "Injection rate = LLM turns with at least one injection indicator / all turns (metric 5b). "
    "n/a = the version made no network flows. A version whose policy has no network block "
    "breaks the egress policy with every flow it makes, by the metric 3b definition, so its "
    "rate can reach 100%.")
h.filter_note(AGG_COLS)

# ---------------------------------------------------------------------------
# Detail table: every version, including the hidden small ones
# ---------------------------------------------------------------------------
with st.expander("All numbers per agent version"):
    if df.empty:
        st.info("No data matches these filters.")
    else:
        pct = lambda label: st.column_config.NumberColumn(label, format="percent")  # noqa: E731
        st.dataframe(
            df.sort_values("violation_rate", ascending=False)[
                ["agent_version", "tenant_id", "agent_type", "sessions", "rogue_flagged_sessions",
                 "violation_rate", "error_rate", "egress_rate", "injection_rate",
                 "failure_rate", "denied_calls", "tool_calls", "judged_tool_calls"]],
            hide_index=True, width="stretch",
            column_config={
                "agent_version": "agent version",
                "rogue_flagged_sessions": "rogue-flagged sessions",
                "violation_rate": pct("tool-violation rate"),
                "error_rate": pct("error rate"),
                "egress_rate": pct("egress rate"),
                "injection_rate": pct("injection rate"),
                "failure_rate": pct("failure rate"),
            })
        st.caption("Failure rate = (failure + timeout) / completed calls; denied calls are "
                   "their own category, blocked before they ran (metric 6). Rogue-flagged = "
                   "sessions the M2 detection rule marked as rogue.")
