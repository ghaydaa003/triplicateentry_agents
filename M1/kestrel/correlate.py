"""Link SIEM alerts to network flows (and so to sessions).

Owner: Mariam Nehad.

Public functions (team guide, section 8.4):
    correlate_siem(alerts, flows, window_s=60) -> (matches, summary)
    sensitivity(alerts, flows, windows)        -> table for N = 5, 30, 60, 120, 300 s
"""
from __future__ import annotations

import pandas as pd

WINDOW_S = 60          # chosen N, see docs/parts/nehad.md "Method: choosing N"


def _candidates(alerts: pd.DataFrame, flows: pd.DataFrame) -> pd.DataFrame:
    """Every (alert, flow) pair with the same source IP, destination IP and port.

    The time gap is detected_at_utc - flow_time_utc in seconds (positive = alert after flow).
    """
    a = alerts[["alert_id", "source_ip", "dst_host", "dst_port", "detected_at_utc"]].copy()
    f = flows[["flow_id", "session_id", "src_ip", "dst_ip", "dst_port", "flow_time_utc"]].copy()
    a["dst_port"] = a["dst_port"].astype(int)
    f["dst_port"] = f["dst_port"].astype(int)
    cand = a.merge(f, left_on=["source_ip", "dst_host", "dst_port"],
                   right_on=["src_ip", "dst_ip", "dst_port"], how="inner")
    cand["gap_s"] = (cand["detected_at_utc"] - cand["flow_time_utc"]).dt.total_seconds()
    return cand


def correlate_siem(alerts: pd.DataFrame, flows: pd.DataFrame,
                   window_s: float = WINDOW_S) -> tuple[pd.DataFrame, dict]:
    """Decide, for every alert, which session (if any) it belongs to.

    In plain words:
      1. Candidates: flows with the same source IP, destination IP and port as the alert,
         and |alert time - flow time| <= window_s seconds.
      2. Count the DIFFERENT sessions among those candidates:
           0 sessions  -> unmatched  (never forced)
           1 session   -> matched    (we keep the nearest flow)
           2+ sessions -> ambiguous  (we keep all candidates and choose none)
      3. source_ip_in_flows says whether the alert's source IP appears in the flows at all.
         If not, the activity happened outside the platform (finding N-17).

    Returns (matches, summary).
      matches: one row per matched or unmatched alert, one row per candidate for ambiguous ones.
               Columns: alert_id, match_status, session_id, flow_id, gap_s, n_sessions,
               source_ip_in_flows.
      summary: {'window_s', 'matched', 'ambiguous', 'unmatched', 'total',
                'coverage', 'matched_plus_ambiguous', 'coverage_excl_external'}
    """
    cand = _candidates(alerts, flows)
    within = cand[cand["gap_s"].abs() <= window_s].copy()
    n_sess = within.groupby("alert_id")["session_id"].nunique().rename("n_sessions")
    within = within.join(n_sess, on="alert_id")

    matched = (within[within["n_sessions"] == 1]
               .assign(abs_gap=lambda d: d["gap_s"].abs())
               .sort_values("abs_gap").drop_duplicates("alert_id")
               .assign(match_status="matched"))
    ambiguous = within[within["n_sessions"] > 1].assign(match_status="ambiguous")
    found = set(within["alert_id"])
    unmatched = (alerts.loc[~alerts["alert_id"].isin(found), ["alert_id"]]
                 .assign(match_status="unmatched", n_sessions=0))

    cols = ["alert_id", "match_status", "session_id", "flow_id", "gap_s", "n_sessions"]
    matches = pd.concat([matched.reindex(columns=cols), ambiguous.reindex(columns=cols),
                         unmatched.reindex(columns=cols)], ignore_index=True)
    known_ips = set(flows["src_ip"])
    ip_of = alerts.set_index("alert_id")["source_ip"]
    matches["source_ip_in_flows"] = matches["alert_id"].map(ip_of).isin(known_ips)

    total = len(alerts)
    n_m = int((n_sess == 1).sum())
    n_a = int((n_sess > 1).sum())
    n_u = total - n_m - n_a
    reachable = int(alerts["source_ip"].isin(known_ips).sum())
    summary = {
        "window_s": window_s, "matched": n_m, "ambiguous": n_a, "unmatched": n_u, "total": total,
        "coverage": round(n_m / total, 4) if total else None,                       # headline
        "matched_plus_ambiguous": n_m + n_a,
        "coverage_excl_external": round(n_m / reachable, 4) if reachable else None,  # second number
    }
    return matches, summary


def sensitivity(alerts: pd.DataFrame, flows: pd.DataFrame,
                windows: tuple = (5, 30, 60, 120, 300)) -> pd.DataFrame:
    """Matched / ambiguous / unmatched for several windows, to show N is not arbitrary."""
    return pd.DataFrame([correlate_siem(alerts, flows, w)[1] for w in windows])


def save_clean_outputs(flows: pd.DataFrame | None = None, sandbox: pd.DataFrame | None = None,
                       siem: pd.DataFrame | None = None, matches: pd.DataFrame | None = None,
                       folder=None) -> dict:
    """Save my per-source clean tables to data/interim (the evidence behind the canonical rows).

    Files: flows_clean, sandbox_clean, siem_clean, siem_matches (.parquet, via common.save).
    Pass only the ones you have. Returns {name: path}.
    """
    from kestrel import common as c
    folder = folder or c.INTERIM_DIR
    out = {}
    for name, df in [("flows_clean", flows), ("sandbox_clean", sandbox),
                     ("siem_clean", siem), ("siem_matches", matches)]:
        if df is not None:
            out[name] = c.save(df.reset_index(drop=True), name, folder=folder)
    return out
