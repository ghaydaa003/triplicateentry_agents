"""Monitor of the last stream replay. Owner: Mariam Nehad.

Question: did the last Kafka replay get through, and what was rejected and why?

Reads stream_replay_summary, which stream_analytics.run_consumer writes once per
DAG run from the warehouse tables (stream_curated_event and the stream rows of
fact_rejected_record), so it describes exactly what the warehouse holds.
"""
import json

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy.exc import ProgrammingError

import helpers as h

st.set_page_config(page_title="Stream monitor", page_icon="📡", layout="wide")
st.title("📡 Stream monitor: last Kafka replay")
h.data_as_of()
values = h.sidebar_filters()

try:
    runs = h.query("SELECT run_id, read, accepted, rejected, by_reason, finished_at "
                   "FROM stream_replay_summary ORDER BY finished_at DESC NULLS LAST LIMIT 20")
except ProgrammingError:          # table not created yet (sql/m3_tables.sql not applied)
    runs = pd.DataFrame()

if runs.empty:
    st.info("No stream replay recorded yet. Run the DAG (stream_analytics group) or "
            "`python -m kestrel.orchestration.cli run_consumer`.")
    h.filter_note([])
    st.stop()

last = runs.iloc[0]
read, acc, rej = int(last["read"] or 0), int(last["accepted"]), int(last["rejected"])
total = acc + rej
reasons = last["by_reason"]
reasons = json.loads(reasons) if isinstance(reasons, str) else (reasons or {})
reason_df = (pd.DataFrame(sorted(reasons.items(), key=lambda kv: kv[1]),
                          columns=["reason", "records"]) if reasons else pd.DataFrame())

finished = pd.Timestamp(last["finished_at"])
st.caption(f"Run `{last['run_id']}`, finished {finished:%Y-%m-%d %H:%M} UTC")

k1, k2, k3, k4 = st.columns(4)
k1.metric("Records read (before EOS)", f"{read:,}")
k2.metric("Accepted", f"{acc:,}")
k3.metric("Rejected", f"{rej:,}")
k4.metric("Rejected share", f"{100 * rej / total:.1f}%" if total else "n/a")

# --- chart 1: accepted vs rejected -----------------------------------------
split = pd.DataFrame({"outcome": ["accepted", "rejected"], "records": [acc, rej]})
st.subheader(f"{rej:,} of {total:,} stream records rejected "
             f"({100 * rej / total:.1f}%), each with exactly one reason" if total
             else "Accepted vs rejected")
h.show_chart(split if total else pd.DataFrame(), lambda d: px.bar(
    d, x="records", y="outcome", orientation="h", text="records", color="outcome",
    color_discrete_map={"accepted": h.COLOURS["good"], "rejected": h.COLOURS["bad"]},
    labels={"records": "Records", "outcome": ""},
).update_layout(showlegend=False))

# --- chart 2: rejects by reason --------------------------------------------
if not reason_df.empty:
    top = reason_df.iloc[-1]
    title = (f"{top['reason']} is the top reject reason ({int(top['records']):,} of "
             f"{rej:,}); {len(reason_df)} of the 11 reasons occur")
else:
    title = "Rejected records by reason"
st.subheader(title)
h.show_chart(reason_df, lambda d: px.bar(
    d, x="records", y="reason", orientation="h", text="records",
    color_discrete_sequence=[h.COLOURS["bad"]],
    labels={"records": "Rejected records", "reason": ""},
))
st.caption("ORPHAN_EVENT = an event whose session.start never arrived, decided at EOS. "
           "LATE_BEYOND_WATERMARK only appears when the consumer runs with the 60 s watermark (M2 bonus).")
h.filter_note([])
st.caption("The replay is one fixed feed (1 April 2026, after the batch window), summarised per "
           "run, so the sidebar filters do not apply to this page.")

# --- history ---------------------------------------------------------------
with st.expander(f"Replay history ({len(runs)} most recent runs)"):
    hist = runs[["run_id", "finished_at", "read", "accepted", "rejected"]]
    st.dataframe(hist, hide_index=True, width="stretch")
    if hist[["accepted", "rejected"]].nunique().max() == 1:
        st.caption("Every run holds the same counts: the replay is idempotent.")
