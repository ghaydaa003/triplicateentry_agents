"""Milestone 1 metrics (Project Description numbers 1, 2, 8 and 9).
Owner: Ghaydaa (Team Lead)

Every function returns a list of rows: {metric, value, numerator, denominator, policy}.
Definitions follow the Dataset Description, Appendix A ("conventions so that every team
computes the same quantities").
"""
from __future__ import annotations

import numpy as np
import pandas as pd

LATE_THRESHOLD_S = 10


def _row(metric, value, num=None, den=None, policy=""):
    return {"metric": metric, "value": value, "numerator": num, "denominator": den, "policy": policy}


def _pct(num, den):
    return round(100 * num / den, 2) if den else None


# ---------------------------------------------------------------- Metric 1
def session_volume(sessions: pd.DataFrame) -> list[dict]:
    """Metric 1: session volume, success rate, error rate.
    Population: sessions with an accepted terminal row (session.end or session.error).
    success = terminal status 'ok'; error = terminal status 'error'."""
    term = sessions[sessions["is_terminal"]]
    n = len(term)
    ok = int((term["terminal_status"] == "ok").sum())
    err = int((term["terminal_status"] == "error").sum())
    pol = ("Terminal sessions only: a session with an accepted session.end or session.error row "
           f"(Appendix A). {len(sessions) - n:,} sessions without a terminal row are excluded "
           "(finding L-23). Success = terminal status ok (session.end); error = status error "
           "(session.error). Counted after dedup and rejects.")
    return [
        _row("1a. session volume (terminal sessions)", n, n, None, pol),
        _row("1b. success rate %", _pct(ok, n), ok, n, pol),
        _row("1c. error rate %", _pct(err, n), err, n, pol),
    ]


# ---------------------------------------------------------------- Metric 2
def session_duration(sessions: pd.DataFrame) -> list[dict]:
    """Metric 2: p50 / p95 of derived end-to-end duration for terminal sessions."""
    term = sessions[sessions["is_terminal"] & sessions["duration_s"].notna()]
    d = term["duration_s"].to_numpy()
    p50 = round(float(np.percentile(d, 50, method="linear")), 3)
    p95 = round(float(np.percentile(d, 95, method="linear")), 3)
    diff_ms = (term["duration_s"] * 1000 - term["terminal_latency_ms"]).abs()
    disagree = int((diff_ms > 1000).sum())
    pol = ("Duration = terminal event_time_utc - session.start event_time_utc (Appendix A), "
           "terminal sessions only, in seconds. Percentiles: numpy linear interpolation between "
           "closest ranks. latency_ms is NOT used for the value; cross-check: "
           f"{disagree:,} of {len(term):,} sessions ({_pct(disagree, len(term))}%) differ from the "
           "terminal row's latency_ms by more than 1 s (tolerance 1 s).")
    return [
        _row("2a. p50 session duration (s)", p50, None, len(term), pol),
        _row("2b. p95 session duration (s)", p95, None, len(term), pol),
        _row("2c. duration vs latency_ms disagreements (>1 s)", disagree, disagree, len(term), pol),
    ]


# ---------------------------------------------------------------- Metric 8
def trace_completeness(sessions: pd.DataFrame) -> list[dict]:
    """Metric 8a: terminal sessions with >= 1 llm.turn and no gap in accepted sequence numbers."""
    term = sessions[sessions["is_terminal"]]
    complete = int(term["is_trace_complete"].sum())
    pol = ("Denominator: terminal sessions. Complete = at least one accepted llm.turn AND accepted "
           "sequence_numbers 1..max with none missing (Appendix A). A gap can come from the source "
           "(finding L-24) or from a rejected row inside the session. "
           f"Incomplete: {int((term['n_llm_turns'] == 0).sum())} without llm.turn, "
           f"{int(term['has_sequence_gap'].sum()):,} with a sequence gap.")
    return [_row("8a. trace completeness %", _pct(complete, len(term)), complete, len(term), pol)]


def correlation_coverage(summary: dict | None) -> list[dict]:
    """Metric 8b: SIEM alerts matched to a session / all alerts (from correlate.correlate_siem)."""
    if not summary:
        return [_row("8b. SIEM correlation coverage %", None, None, None,
                     "Pending: provided by Mariam Nehad's correlate_siem summary.")]
    m, total = summary["matched"], summary["total"]
    pol = (f"Matched / ALL alerts (Appendix A: 'SIEM alerts matched to a session'). Rule: same "
           f"source ip, destination ip and port, |time difference| <= {summary['window_s']} s; exactly one "
           f"candidate session = matched. Ambiguous ({summary['ambiguous']:,}) and unmatched "
           f"({summary['unmatched']:,}) are not counted as matched.")
    if summary.get("coverage_excl_external") is not None:
        pol += (f" Second number: {round(100 * summary['coverage_excl_external'], 2)}% when alerts whose source "
                "IP never appears in the flows (activity outside the platform, cannot match) are excluded.")
    return [_row("8b. SIEM correlation coverage %", _pct(m, total), m, total, pol)]


# ---------------------------------------------------------------- Metric 9
def rejected_and_late(read_counts: dict[str, int], rejects: pd.DataFrame,
                      accepted_with_lateness: dict[str, pd.DataFrame]) -> list[dict]:
    """Metric 9: rejected / received (per source and overall) and late-accepted / accepted.

    read_counts:            {source_file: rows read}
    rejects:                the combined rejects table (column source_file)
    accepted_with_lateness: {source_file: accepted rows that have a lateness_s column}
                            (only sources with an ingest_time can be late)
    """
    rows = []
    rej_by = rejects["source_file"].value_counts()
    total_read = sum(read_counts.values())
    total_rej = int(rej_by.reindex(list(read_counts)).fillna(0).sum())
    pol_r = ("Rejected / received. Received = rows read from the raw file (before dedup); "
             "duplicate copies count as rejected (DUPLICATE_EVENT_ID). Every rejected row "
             "carries exactly one enum reason.")
    rows.append(_row("9a. rejected-record rate % (all sources)", _pct(total_rej, total_read),
                     total_rej, total_read, pol_r))
    for src, n in read_counts.items():
        r = int(rej_by.get(src, 0))
        rows.append(_row(f"9a. rejected-record rate % ({src})", _pct(r, n), r, n, pol_r))

    for src, acc in accepted_with_lateness.items():
        late = int((acc["lateness_s"] > LATE_THRESHOLD_S).sum())
        pol_l = (f"Late = ingest_time - event_time > {LATE_THRESHOLD_S} s (Appendix A), over ACCEPTED "
                 "rows only (after dedup, so re-delivered copies do not count). Late events are kept in "
                 "batch (flag late_event); LATE_BEYOND_WATERMARK applies to the Milestone 2 stream only. "
                 "Only sources with an ingest_time can be late.")
        rows.append(_row(f"9b. late-event rate % ({src})", _pct(late, len(acc)), late, len(acc), pol_l))
    return rows


# ---------------------------------------------------------------- all together
def compute_all(sessions, read_counts, rejects, accepted_with_lateness, siem_summary=None) -> pd.DataFrame:
    rows = (session_volume(sessions) + session_duration(sessions) + trace_completeness(sessions)
            + correlation_coverage(siem_summary)
            + rejected_and_late(read_counts, rejects, accepted_with_lateness))
    table = pd.DataFrame(rows)
    table[["numerator", "denominator"]] = table[["numerator", "denominator"]].astype("Int64")
    table["value"] = table["value"].astype(object)
    return table


def to_markdown(table: pd.DataFrame) -> str:
    """docs/metrics.md: each value with the policy behind it."""
    lines = ["# Milestone 1 metrics", "",
             "Generated by `kestrel/metrics.py` (run `notebooks/02_metrics.ipynb`). "
             "Definitions: Dataset Description, Appendix A.", "",
             "| Metric | Value | Numerator | Denominator |", "|---|---|---|---|"]
    def fmt(v):
        if v is None or v is pd.NA or (isinstance(v, float) and np.isnan(v)):
            return ""
        if isinstance(v, (int, np.integer)) or (isinstance(v, float) and v.is_integer() and abs(v) >= 100):
            return f"{int(v):,}"
        return str(v)
    for r in table.itertuples():
        lines.append(f"| {r.metric} | {fmt(r.value)} | {fmt(r.numerator)} | {fmt(r.denominator)} |")
    lines += ["", "## Policies", ""]
    seen = set()
    for r in table.itertuples():
        if r.policy in seen:
            continue
        seen.add(r.policy)
        names = ", ".join(table.loc[table["policy"] == r.policy, "metric"])
        lines += [f"**{names}**", "", r.policy, ""]
    return "\n".join(lines)
