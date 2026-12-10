"""Data quality: how trustworthy is the data? Owner: Hesham.

Reads data_quality_metrics (refreshed by dashboard_prep): one row per event
day and source file. Definitions are M2's docs/metrics.md:
  rejected rate (9a) = rejected / received, received = accepted + rejected
  late-event rate (9b) = lateness_s > 10 s over accepted rows with an ingest time
  SIEM correlation  = matched / all alerts (matched, ambiguous, unmatched)
Batch files and the Kafka stream are reported separately, as in M2.
date_key 0 = no usable event day (reference CSVs, unreadable rejects).
"""
import pandas as pd
import plotly.express as px
import streamlit as st

import helpers as h

st.set_page_config(page_title="Data quality · Kestrel", page_icon="🛡️", layout="wide")
st.title("Data quality")
h.data_as_of()
st.caption("How trustworthy is the data? Rejected records, late events and how many SIEM "
           "alerts could be tied to a session.")

values = h.sidebar_filters()
STREAM_FILE = "stream_events.json"
REASONS = ["duplicate_event_id", "unknown_agent_id", "unknown_tenant_id",
           "malformed_timestamp", "orphan_event", "invalid_event_type",
           "missing_required_field", "invalid_numeric_range", "late_beyond_watermark",
           "unparseable_record", "schema_violation"]

# Date filter on the event day of the BATCH files, plus (by default) the
# records that have none. The stream is one replay (1 April), so it is always
# shown whole: cutting it by date would leave only its undated rejects and give
# a false 100% rejected rate.
include_undated = st.checkbox(
    "Include records with no event date", value=True,
    help="Reference files (agents.csv, tools.csv) and rejects whose time could not be read "
         "have no event day. Left in, the totals match the M2 metrics.")
date_where, params = h.build_where(values, {"date": "m.date_key"})
cond = date_where.removeprefix("WHERE ")
keep = [cond, f"m.source_file = '{STREAM_FILE}'"]
if include_undated:
    keep.append("m.date_key = 0")
where = "WHERE (" + " OR ".join(keep) + ")"
COLS = ["date"]
st.caption("The date filter applies to the batch files. The Kafka stream is a single replay "
           "of 1 April and is always counted in full.")

dq = h.query(f"""
    SELECT m.date_key, m.day, m.source_file,
           m.rows_accepted, m.rejects_total, m.rows_received,
           {", ".join("m.rej_" + r for r in REASONS)},
           m.timed_events, m.late_events,
           m.siem_matched, m.siem_ambiguous, m.siem_unmatched
    FROM data_quality_metrics m
    {where}
""", params)
num = [c for c in dq.columns if c not in ("date_key", "day", "source_file")]
dq[num] = dq[num].apply(pd.to_numeric)
dq["channel"] = dq["source_file"].map(lambda f: "stream" if f == STREAM_FILE else "batch")
batch = dq[dq["channel"] == "batch"]
stream = dq[dq["channel"] == "stream"]


def pct(n, d):
    return f"{n / d:.2%}" if d else "–"


# ---------------------------------------------------------------------------
# KPI row
# ---------------------------------------------------------------------------
if dq.empty:
    st.info("No data matches these filters.")
else:
    b = batch[num].sum()
    s = stream[num].sum()
    siem_total = b["siem_matched"] + b["siem_ambiguous"] + b["siem_unmatched"]
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Batch rejected rate", pct(b["rejects_total"], b["rows_received"]),
              help=f"{b['rejects_total']:,.0f} rejected of {b['rows_received']:,.0f} received "
                   "(accepted + rejected) over the batch files (metric 9a)")
    k2.metric("Late-event rate", pct(b["late_events"], b["timed_events"]),
              help=f"{b['late_events']:,.0f} of {b['timed_events']:,.0f} accepted llm.turn and "
                   "tool.call rows arrived more than 10 s after they happened (metric 9b)")
    k3.metric("SIEM alerts matched to a session", pct(b["siem_matched"], siem_total),
              help=f"{b['siem_matched']:,.0f} matched, {b['siem_ambiguous']:,.0f} ambiguous, "
                   f"{b['siem_unmatched']:,.0f} unmatched. A match is never forced.")
    k4.metric("Stream rejected rate", pct(s["rejects_total"], s["rows_received"]),
              help=f"{s['rejects_total']:,.0f} rejected of {s['rows_received']:,.0f} stream "
                   "events received")
h.filter_note(COLS)

left, right = st.columns(2)

# ---------------------------------------------------------------------------
# Chart 1: rejects by reason, batch vs stream
# ---------------------------------------------------------------------------
with left:
    reasons = (dq.groupby("channel")[["rej_" + r for r in REASONS]].sum()
               .reset_index()
               .melt(id_vars="channel", var_name="reason", value_name="rejects"))
    reasons["reason"] = reasons["reason"].str.removeprefix("rej_").str.upper()
    reasons = reasons[reasons["rejects"] > 0]

    def reason_chart(d: pd.DataFrame):
        totals = d.groupby("reason")["rejects"].sum().sort_values(ascending=False)
        top, share = totals.index[0], totals.iloc[0] / totals.sum()
        fig = px.bar(d, x="rejects", y="reason", color="channel", orientation="h",
                     color_discrete_map={"batch": h.COLOURS["neutral"],
                                         "stream": h.COLOURS["accent"]},
                     category_orders={"reason": totals.index.tolist(),
                                      "channel": ["batch", "stream"]},
                     title=f"{top} is the main reject reason: {share:.0%} of "
                           f"{totals.sum():,.0f} rejects")
        fig.update_layout(xaxis_title="Rejected records", yaxis_title=None,
                          legend_title=None, barmode="stack", height=420)
        return fig

    h.show_chart(reasons, reason_chart)
    st.caption("Every rejected record carries exactly one reason from the closed list of 11 "
               "(enforced by a CHECK constraint). Grey = batch files, blue = Kafka stream.")
    h.filter_note(COLS)

# ---------------------------------------------------------------------------
# Chart 2: rejected rate per source file
# ---------------------------------------------------------------------------
with right:
    per_file = dq.groupby(["source_file", "channel"])[
        ["rows_accepted", "rejects_total", "rows_received"]].sum().reset_index()
    per_file["rejected_rate"] = per_file["rejects_total"] / per_file["rows_received"].where(
        per_file["rows_received"] > 0)

    def file_chart(d: pd.DataFrame):
        d = d.sort_values("rejected_rate", ascending=False)
        top = d.iloc[0]
        fig = px.bar(d, x="rejected_rate", y="source_file", orientation="h",
                     color_discrete_sequence=[h.COLOURS["bad"]],
                     category_orders={"source_file": d["source_file"].tolist()},
                     text=d.apply(lambda r: f"{r['rejected_rate']:.2%} "
                                            f"({r['rejects_total']:,.0f} of "
                                            f"{r['rows_received']:,.0f})", axis=1),
                     title=f"{top['source_file']} loses the largest share: "
                           f"{top['rejected_rate']:.1%} of its records rejected")
        fig.update_traces(textposition="outside", cliponaxis=False)
        fig.update_layout(xaxis_title="Rejected / received", yaxis_title=None, height=420)
        fig.update_xaxes(tickformat=".0%", range=[0, max(d["rejected_rate"].max(), 0.01) * 1.45])
        return fig

    h.show_chart(per_file[per_file["rows_received"] > 0], file_chart)
    st.caption("Received = accepted + rejected (metric 9a). A duplicate copy counts as received "
               "and rejected, never accepted. Small reference files (tools.csv: 18 rows) show "
               "large rates from a single reject; read the counts next to each bar.")
    h.filter_note(COLS)

# ---------------------------------------------------------------------------
# Chart 3: late-event rate per day
# ---------------------------------------------------------------------------
late = (dq[(dq["timed_events"] > 0) & dq["day"].notna()]
        .groupby(["day", "channel"])[["late_events", "timed_events"]].sum().reset_index())
late["late_rate"] = late["late_events"] / late["timed_events"]


def late_chart(d: pd.DataFrame):
    b = d[d["channel"] == "batch"]
    overall = (b["late_events"].sum() / b["timed_events"].sum()) if not b.empty else None
    # The worst day of the channel the title talks about (batch when there is any).
    worst = (b if not b.empty else d).sort_values("late_rate", ascending=False).iloc[0]
    title = (f"{overall:.1%} of batch events arrive late; worst day "
             f"{worst['day']:%d %b}: {worst['late_rate']:.1%}") if overall is not None else \
            f"Worst day {worst['day']:%d %b}: {worst['late_rate']:.1%} of events late"
    fig = px.line(d, x="day", y="late_rate", color="channel", markers=True,
                  color_discrete_map={"batch": h.COLOURS["warn"], "stream": h.COLOURS["accent"]},
                  hover_data={"late_events": ":,", "timed_events": ":,", "late_rate": ":.2%"},
                  title=title)
    fig.update_layout(xaxis_title=None, yaxis_title="Late events / events with an ingest time",
                      legend_title=None)
    fig.update_yaxes(tickformat=".1%", rangemode="tozero")
    return fig


h.show_chart(late, late_chart)
st.caption("Late = ingest time − event time > 10 s (metric 9b), over accepted llm.turn and "
           "tool.call rows (batch) and accepted stream events. Late rows are kept and flagged in "
           "batch; only the stream rejects them, past its 60 s watermark (LATE_BEYOND_WATERMARK).")
h.filter_note(COLS)

# ---------------------------------------------------------------------------
# Chart 4: SIEM <-> network-flow correlation per day
# ---------------------------------------------------------------------------
siem = (dq[dq["source_file"] == "siem_alerts.json"]
        .groupby("day")[["siem_matched", "siem_ambiguous", "siem_unmatched"]].sum()
        .reset_index()
        .melt(id_vars="day", var_name="match", value_name="alerts"))
siem["match"] = siem["match"].str.removeprefix("siem_")
siem = siem[siem["alerts"] > 0]


def siem_chart(d: pd.DataFrame):
    tot = d.groupby("match")["alerts"].sum()
    cov = tot.get("matched", 0) / tot.sum()
    fig = px.bar(d, x="day", y="alerts", color="match",
                 color_discrete_map={"matched": h.COLOURS["good"],
                                     "ambiguous": h.COLOURS["warn"],
                                     "unmatched": h.COLOURS["neutral"]},
                 category_orders={"match": ["matched", "ambiguous", "unmatched"]},
                 title=f"{cov:.1%} of SIEM alerts are tied to exactly one session "
                       f"({tot.get('matched', 0):,.0f} of {tot.sum():,.0f})")
    fig.update_layout(xaxis_title=None, yaxis_title="SIEM alerts", legend_title=None,
                      barmode="stack", bargap=0.1)
    return fig


h.show_chart(siem, siem_chart)
st.caption("An alert is matched to the session whose network flow has the same source IP and "
           "destination, closest in time within 60 s. Two or more candidate sessions = "
           "ambiguous, no flow in the window = unmatched; neither is forced onto a session. "
           "Most unmatched alerts come from outside the platform (10.44.*), so grey, not red.")
h.filter_note(COLS)

# ---------------------------------------------------------------------------
# Detail table
# ---------------------------------------------------------------------------
with st.expander("All numbers per source file"):
    if dq.empty:
        st.info("No data matches these filters.")
    else:
        detail = dq.groupby("source_file")[num].sum().reset_index()
        detail.insert(4, "rejected_rate", detail["rejects_total"] / detail["rows_received"])
        st.dataframe(
            detail.drop(columns=["siem_matched", "siem_ambiguous", "siem_unmatched"]),
            hide_index=True, width="stretch",
            column_config={"rejected_rate": st.column_config.NumberColumn(
                "rejected rate", format="percent")})
