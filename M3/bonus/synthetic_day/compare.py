"""Bonus 2 - does the synthetic day look like the real data? Owner: Mariam Nehad.

Compares the BACKGROUND sessions (planted ones excluded) with fact_session:
  * sessions per hour of day: synthetic count vs the real mean per day
  * mix of agents, task categories and tenants: shares, and the total variation
    distance (TVD = half the sum of absolute share differences; 0 = identical mix)
  * total sessions vs the Poisson expectation (sum of the hourly rates)
and checks that no synthetic session_id, event_id or flow_id exists in the warehouse.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from sqlalchemy import text


def tvd(a: pd.Series, b: pd.Series) -> float:
    idx = a.index.union(b.index)
    return float(0.5 * (a.reindex(idx, fill_value=0) - b.reindex(idx, fill_value=0)).abs().sum())


def compare(engine, L, day_tables: dict) -> dict:
    s = day_tables["sessions"]
    bg = s[~s["planted"]]
    real_hour = L.rates.groupby("hour")["rate"].sum().reindex(range(24), fill_value=0.0)
    syn_hour = bg.groupby("hour").size().reindex(range(24), fill_value=0)
    hours = pd.DataFrame({"hour": range(24), "real_mean_per_day": real_hour.round(2).values,
                          "synthetic": syn_hour.values})
    expected = float(real_hour.sum())

    q = lambda sql, **p: pd.read_sql(text(sql), engine, params=p)   # noqa: E731
    mixes = {}
    for col in ("agent_id", "task_category", "tenant_id"):
        real = q(f"SELECT {col} AS k, count(*) AS n FROM fact_session GROUP BY 1").set_index("k")["n"]
        real = real / real.sum()
        syn = bg[col].value_counts(normalize=True)
        table = pd.DataFrame({"real_share": real, "synthetic_share": syn}).fillna(0.0)
        table = table.sort_values("real_share", ascending=False)
        mixes[col] = {"tvd": tvd(real, syn), "table": table}

    syn_sessions = s["session_id"].tolist()
    overlap_sessions = int(q("SELECT count(*) AS n FROM fact_session WHERE session_id = ANY(:i)",
                             i=syn_sessions)["n"][0])
    ev = day_tables["activity"]["event_id"].tolist()
    overlap_events = int(q("""SELECT (SELECT count(*) FROM fact_prompt_turn WHERE event_id = ANY(:i))
                                   + (SELECT count(*) FROM fact_tool_call  WHERE event_id = ANY(:i)) AS n""",
                           i=ev)["n"][0])
    overlap_flows = int(q("SELECT count(*) AS n FROM fact_network_flow WHERE flow_id = ANY(:i)",
                          i=day_tables["flows"]["flow_id"].tolist())["n"][0])
    return {
        "hours": hours,
        "corr_hourly": float(np.corrcoef(hours["real_mean_per_day"], hours["synthetic"])[0, 1]),
        "expected_total": expected,
        "poisson_95": (expected - 1.96 * expected ** 0.5, expected + 1.96 * expected ** 0.5),
        "background_total": int(len(bg)),
        "mixes": mixes,
        "overlap": {"session_id": overlap_sessions, "event_id": overlap_events, "flow_id": overlap_flows},
        "in_memory_overlap": len(set(syn_sessions) & L.real_session_ids),
    }


def hour_chart(hours: pd.DataFrame, path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(9, 3.6))
    ax.bar(hours["hour"], hours["synthetic"], color="#3B6FD8", label="synthetic day (Poisson draw)")
    ax.plot(hours["hour"], hours["real_mean_per_day"], color="#222", marker="o", lw=2,
            label="real data: mean sessions per day")
    ax.set_xlabel("Hour of day (UTC)")
    ax.set_ylabel("Sessions")
    ax.set_ylim(bottom=0)
    ax.set_xticks(range(0, 24, 2))
    ax.legend(frameon=False)
    ax.set_title("Synthetic sessions per hour follow the real hourly profile")
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)
