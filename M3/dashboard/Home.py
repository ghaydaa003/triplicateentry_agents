"""Kestrel security dashboard - home page. Owner: Hesham.

Run from M3/dashboard:   streamlit run Home.py
Every .py file in pages/ becomes a page in the sidebar automatically,
ordered by the number at the start of its name.
"""
import streamlit as st

import helpers as h

# Must be the first Streamlit call on the page.
st.set_page_config(page_title="Kestrel security dashboard", page_icon="🛡️", layout="wide")

st.title("🛡️ Kestrel security dashboard")
h.data_as_of()

st.markdown(
    """
Kestrel runs autonomous AI agents for five tenant companies inside sandboxes. This dashboard
shows what those agents did and where they broke their sandbox policy.

**Read it overview first, then detail** (pages in the sidebar):

1. **Fleet overview**: sessions, success and error, duration, tokens and cost per tenant
2. **Agents and versions**: which agent release misbehaves most
3. **Goal drift**: sessions whose tools fall outside the task's expected categories
4. **Data quality**: rejected records by reason, late events, SIEM correlation coverage
5. **Violations over time**, **Stream monitor** and the **Session timeline** drill-down

The filters on the left apply to every page. Under each chart, a note says which
filters that chart uses.
"""
)

# A small live check that the connection, filters and query helpers work together.
values = h.sidebar_filters()
cols = {"date": "start_time_utc", "tenant": "tenant_id",
        "agent": "agent_id", "version": "release_version"}
where, params = h.build_where(values, cols)
n = h.query(f"SELECT count(*) AS n FROM fact_session {where}", params).loc[0, "n"]

st.metric("Sessions in your selection", f"{n:,}")
h.filter_note(cols)
