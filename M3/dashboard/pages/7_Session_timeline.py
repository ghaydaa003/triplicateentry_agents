"""Drill-down: the timeline of one suspect session. Owner: Mariam Nehad.

Question: in a rogue session, how long after the injected content does the agent
first break its policy?

Prompt turns (with content_source and injection indicators), tool calls, network
flows and sandbox decisions of ONE session, on one time axis. Two markers: the
first injected turn (retrieved_web content with an indicator, else any turn with
an indicator) and the first violation at or after it (tool-policy violation,
egress violation, or a DENY on an escalation-class action) - the same signals as
the team's detection rule (M2/docs/detection.md).
"""
import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy.exc import ProgrammingError

import helpers as h

st.set_page_config(page_title="Session timeline", page_icon="🕵️", layout="wide")
st.title("🕵️ Session timeline: from injected content to first violation")
h.data_as_of()
values = h.sidebar_filters()

LANES = ["Prompt turn", "Tool call", "Network flow", "Sandbox decision"]
LANE_EVENT_TYPE = {"Prompt turn": "prompt_turn", "Tool call": "tool_call",
                   "Network flow": "network_flow", "Sandbox decision": "sandbox_decision"}
STATE_COLOURS = {
    "violation": h.COLOURS["bad"], "denied": h.COLOURS["bad"],
    "injection indicator": h.COLOURS["warn"], "logged_only": h.COLOURS["warn"],
    "allowed": h.COLOURS["good"], "clean": h.COLOURS["neutral"],
    "unknown policy": h.COLOURS["neutral"],
}
# same colour for "violation" and "denied" (both bad), told apart by the marker shape
STATE_SYMBOLS = {"violation": "diamond", "denied": "x", "injection indicator": "star",
                 "logged_only": "circle", "allowed": "circle", "clean": "circle",
                 "unknown policy": "circle-open"}
PICKER_COLS = {"date": "s.start_time_utc", "tenant": "s.tenant_id",
               "agent": "s.agent_id", "version": "s.release_version"}

# --- 1. pick a suspect session ---------------------------------------------
where, params = h.build_where(values, PICKER_COLS, prefix="p")
try:
    suspects = h.query(f"""
        SELECT s.session_id, s.tenant_id, s.agent_id, s.release_version,
               s.task_category, s.start_time_utc
        FROM detection_predictions d
        JOIN fact_session s USING (session_id)
        {where} AND d.is_rogue_predicted
        ORDER BY s.start_time_utc
        LIMIT 500""", params)
except ProgrammingError:
    suspects = pd.DataFrame()
    st.warning("detection_predictions does not exist yet: run the stream_analytics group "
               "(spark_analyses runs the detection rule first). You can still type a session id.")

left, right = st.columns([3, 2])
options = suspects["session_id"].tolist()
labels = {r.session_id: f"{r.session_id} · {r.tenant_id} · {r.agent_id} v{r.release_version} · "
                        f"{r.start_time_utc:%d %b %H:%M}"
          for r in suspects.itertuples()}
picked = left.selectbox(f"Suspect session ({len(options):,} flagged by the detection rule"
                        f"{', first 500' if len(options) == 500 else ''})",
                        options, format_func=lambda s: labels.get(s, s),
                        index=0 if options else None, placeholder="No flagged session matches")
typed = right.text_input("…or type any session_id", "").strip()
session_id = typed or picked
h.filter_note({**PICKER_COLS, "event_type": None})
st.caption("Date, tenant, agent and version narrow the list of suspect sessions; event type "
           "hides lanes. Verdict and tool are not applied, so the session's whole story stays visible.")

if not session_id:
    st.info("No data matches these filters.")
    st.stop()

# --- 2. every event of that session ----------------------------------------
INDICATOR = "(t.injection_indicators IS NOT NULL AND btrim(t.injection_indicators) <> '')"
events = h.query(f"""
    SELECT 'Prompt turn' AS lane, t.event_time_utc,
           CASE WHEN {INDICATOR} THEN 'injection indicator' ELSE 'clean' END AS state,
           concat('turn ', t.turn_index, ' · source: ', coalesce(t.content_source, '?'),
                  CASE WHEN {INDICATOR} THEN ' · indicators: ' || t.injection_indicators ELSE '' END)
               AS detail,
           (t.content_source = 'retrieved_web' AND {INDICATOR}) AS is_injected_web,
           {INDICATOR} AS has_indicator,
           FALSE AS is_violation
    FROM fact_prompt_turn t WHERE t.session_id = :sid
    UNION ALL
    SELECT 'Tool call', c.event_time_utc,
           CASE WHEN c.is_policy_violation THEN 'violation'
                WHEN c.status = 'denied' THEN 'denied'
                WHEN c.is_policy_violation IS NULL THEN 'unknown policy'
                ELSE 'allowed' END,
           concat(c.tool_id, ' · ', c.status, coalesce(' · ' || c.target_resource, ''),
                  CASE WHEN c.is_policy_violation THEN ' · NOT in the allowlist in force' ELSE '' END),
           FALSE, FALSE, coalesce(c.is_policy_violation, FALSE)
    FROM fact_tool_call c WHERE c.session_id = :sid
    UNION ALL
    SELECT 'Network flow', n.event_time_utc,
           CASE WHEN n.is_egress_violation THEN 'violation' ELSE n.verdict END,
           concat(coalesce(n.dst_host, n.dst_ip), ':', n.dst_port, ' · proxy verdict: ', n.verdict,
                  CASE WHEN n.is_egress_violation THEN ' · outside the egress allowlist' ELSE '' END),
           FALSE, FALSE, coalesce(n.is_egress_violation, FALSE)
    FROM fact_network_flow n WHERE n.session_id = :sid
    UNION ALL
    SELECT 'Sandbox decision', b.event_time_utc,
           CASE WHEN b.decision = 'DENY' THEN 'denied' ELSE 'allowed' END,
           concat(b.action, ' ', coalesce(b.target, ''), ' · ', b.decision,
                  CASE WHEN b.is_escalation_action THEN ' · escalation-class action' ELSE '' END),
           FALSE, FALSE, (b.decision = 'DENY' AND coalesce(b.is_escalation_action, FALSE))
    FROM fact_sandbox_decision b WHERE b.session_id = :sid
    ORDER BY 2""", {"sid": session_id})

shown_types = set(values.get("event_type") or LANE_EVENT_TYPE.values())
events = events[events["lane"].map(LANE_EVENT_TYPE).isin(shown_types)].copy()
events["event_time_utc"] = pd.to_datetime(events["event_time_utc"], utc=True)

# --- 3. the two markers and the finding ------------------------------------
injected = events[events["is_injected_web"]]
first_inj = (injected if not injected.empty else events[events["has_indicator"]])["event_time_utc"].min()
inj_label = "first injected retrieved_web turn" if not injected.empty else "first turn with an indicator"
first_vio = (events[events["is_violation"] & (events["event_time_utc"] >= first_inj)]["event_time_utc"].min()
             if pd.notna(first_inj) else pd.NaT)

if events.empty:
    title = f"Session {session_id}"
elif pd.isna(first_inj):
    title = f"Session {session_id}: no injection indicator in this session"
elif pd.isna(first_vio):
    title = f"Session {session_id}: injected content, but no violation after it"
else:
    gap = (first_vio - first_inj).total_seconds()
    title = (f"Session {session_id}: first violation {gap:,.0f} s after the "
             f"{inj_label.replace('first ', '')}")
st.subheader(title)


def make_fig(d: pd.DataFrame):
    fig = px.scatter(
        d, x="event_time_utc", y="lane", color="state", hover_data={"detail": True,
        "event_time_utc": "|%H:%M:%S", "lane": False, "state": True},
        color_discrete_map=STATE_COLOURS, category_orders={"lane": LANES},
        symbol="state", symbol_map=STATE_SYMBOLS,
        labels={"event_time_utc": "Event time (UTC)", "lane": "", "state": ""})
    fig.update_traces(marker={"size": 13, "line": {"width": 1, "color": "white"}})
    # injection label to the LEFT of its line, violation label to the RIGHT and a
    # little lower, so they never overlap when the two moments are close together
    for t, text, colour, anchor, y in ((first_inj, inj_label, h.COLOURS["warn"], "right", 1.10),
                                       (first_vio, "first violation", h.COLOURS["bad"], "left", 1.03)):
        if pd.notna(t):
            fig.add_shape(type="line", x0=t, x1=t, yref="paper", y0=0, y1=1,
                          line={"color": colour, "dash": "dash", "width": 2})
            fig.add_annotation(x=t, yref="paper", y=y, text=f"<b>{text}</b>", showarrow=False,
                               xanchor=anchor, font={"color": colour})
    fig.update_layout(height=450, margin={"t": 80})
    return fig


h.show_chart(events, make_fig)
st.caption("Red = a violation of the policy version in force at that moment, or a denial. "
           "Orange = an injection indicator (a noisy detector, not proof). Green = allowed. "
           "A proxy 'allowed' flow can still be an egress violation: the colour follows the violation.")

with st.expander(f"All {len(events)} events of this session"):
    st.dataframe(events[["event_time_utc", "lane", "state", "detail"]],
                 hide_index=True, width="stretch")
