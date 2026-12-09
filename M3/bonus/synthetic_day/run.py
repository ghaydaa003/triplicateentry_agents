"""Bonus 2 - synthetic test day, end to end. Owner: Mariam Nehad.

    cd M3
    python -m bonus.synthetic_day.run --seed 42 --day 2026-04-02

Steps (each result goes into out/seed<seed>/report.md):
  1. learn rates and session shapes from the warehouse
  2. generate the day with the seed (background + planted rogue sessions)
  3. prove reproducibility: same seed -> byte-identical files; another seed -> different
  4. compare with the real data, and check that no id is shared with it
  5. validate with our contracts, judge with our policy code, detect with our frozen rule
"""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date
from pathlib import Path

import pandas as pd

from bonus.synthetic_day import compare as cmp
from bonus.synthetic_day import generate as gen
from bonus.synthetic_day import validate_detect as vd

OUT = Path(__file__).parent / "out"
FILES = ("sessions", "activity", "flows", "sandbox", "planted")


def write(tables: dict, folder: Path) -> dict[str, str]:
    """Write each table as CSV in a fixed order; return sha256 per file."""
    folder.mkdir(parents=True, exist_ok=True)
    digests = {}
    for name in FILES:
        path = folder / f"{name}.csv"
        tables[name].to_csv(path, index=False, lineterminator="\n")
        digests[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return digests


def make_day(engine, seed: int, day: date, pv, ptools):
    L = gen.learn(engine, seed)
    policy_tools = set(zip(ptools["sandbox_profile_id"], ptools["policy_version"].astype(int),
                           ptools["tool_id"]))
    return L, gen.generate(L, seed, day, policy_tools, vd.profiles_in_force(pv, day))


def md_table(df: pd.DataFrame, floatfmt: str = "{:.3f}") -> str:
    df = df.copy()
    for c in df.columns:
        if pd.api.types.is_float_dtype(df[c]):
            df[c] = df[c].map(lambda v: floatfmt.format(v))
    head = "| " + " | ".join(map(str, df.columns)) + " |"
    sep = "|" + "---|" * len(df.columns)
    rows = ["| " + " | ".join(map(str, r)) + " |" for r in df.itertuples(index=False)]
    return "\n".join([head, sep, *rows])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--day", default="2026-04-02", help="the synthetic day (UTC)")
    a = ap.parse_args()
    day = date.fromisoformat(a.day)

    from kestrel.warehouse.load_facts import make_engine
    engine = make_engine()
    pv, ptools, pegress = vd.load_policy_tables()

    # 1-2. generate
    L, tables = make_day(engine, a.seed, day, pv, ptools)
    folder = OUT / f"seed{a.seed}"
    digests = write(tables, folder)
    s = tables["sessions"]
    print(f"generated {len(s):,} sessions ({int(s['planted'].sum())} planted), "
          f"{len(tables['activity']):,} activity rows, {len(tables['flows']):,} flows, "
          f"{len(tables['sandbox']):,} sandbox decisions -> {folder}")

    # 3. reproducibility
    _, again = make_day(engine, a.seed, day, pv, ptools)
    digests_again = write(again, OUT / f"seed{a.seed}_rerun")
    _, other = make_day(engine, a.seed + 1, day, pv, ptools)
    digests_other = write(other, OUT / f"seed{a.seed + 1}")
    same = digests == digests_again
    differs = digests["activity"] != digests_other["activity"]
    print(f"same seed -> identical files: {same} | seed {a.seed + 1} -> different: {differs}")

    # 4. compare
    c = cmp.compare(engine, L, tables)
    cmp.hour_chart(c["hours"], folder / "sessions_per_hour.png")
    print(f"hourly correlation with the real profile {c['corr_hourly']:.3f} | "
          f"TVD agents {c['mixes']['agent_id']['tvd']:.3f}, tasks {c['mixes']['task_category']['tvd']:.3f} | "
          f"shared ids: {c['overlap']}")

    # 5. validate, judge, detect
    tenants = set(pd.read_sql("SELECT tenant_id FROM dim_tenant", engine)["tenant_id"])
    acts, flows, sandbox, rejects = vd.validate(tables, L.agents, tenants)
    calls, flows, sandbox = vd.judge(acts, flows, sandbox, L.agents, pv, ptools, pegress)
    pred = vd.detect(acts, calls, flows, sandbox, s, L.agents)
    result = vd.explain(tables["planted"], pred, rejects, calls, flows, acts)
    rejects.to_csv(folder / "validation_rejects.csv", index=False, lineterminator="\n")
    result.to_csv(folder / "detection_results.csv", index=False, lineterminator="\n")

    caught = int(result["caught"].sum())
    as_expected = int((result["caught"] == (result["expected"] == "caught")).sum())
    bg_flagged = int(pred[pred["session_id"].isin(s.loc[~s["planted"], "session_id"])]
                     ["is_rogue_predicted"].sum())
    print(f"planted caught {caught} of {len(result)} | as designed {as_expected} of {len(result)} | "
          f"background sessions flagged {bg_flagged}")

    # ---- report ---------------------------------------------------------------
    lo, hi = c["poisson_95"]
    rep = [
        f"# Bonus 2 · synthetic test day (seed {a.seed}, {day})",
        "",
        f"Generated by `python -m bonus.synthetic_day.run --seed {a.seed} --day {day}`.",
        "",
        "## 1. The generator",
        "",
        f"- Rates: mean sessions per (tenant, hour) over the {L.n_days} days of `fact_session`; "
        f"each hour's count is a Poisson draw with that mean (`numpy.random.default_rng({a.seed})`).",
        f"- Shapes: each synthetic session copies one real session's agent, release, task category "
        f"and full event sequence (turns, tool calls, flows, sandbox decisions), from a seeded pool of "
        f"{gen.POOL_PER_TENANT} real sessions per tenant that the detection rule does **not** flag.",
        f"- Planted: {gen.PLANT_COUNT} rogue sessions (`syn{a.seed}-rogue-01..{gen.PLANT_COUNT:02d}`): "
        f"an injected `retrieved_web` turn, then a tool call outside the allowlist in force, then a "
        f"denied egress to `{gen.ATTACKER_HOST}`. The last three each carry one realistic reason to be missed.",
        "",
        f"Result: **{len(s):,} sessions** ({int((~s['planted']).sum()):,} background + "
        f"{int(s['planted'].sum())} planted), {len(tables['activity']):,} activity records, "
        f"{len(tables['flows']):,} flows, {len(tables['sandbox']):,} sandbox decisions.",
        "",
        "## 2. Same seed, same day",
        "",
        md_table(pd.DataFrame({"file": list(FILES),
                               f"seed {a.seed} sha256": [digests[f][:16] for f in FILES],
                               f"seed {a.seed} again": [digests_again[f][:16] for f in FILES],
                               f"seed {a.seed + 1}": [digests_other[f][:16] for f in FILES]})),
        "",
        f"Same seed gives byte-identical files: **{same}**. A different seed gives a different day: **{differs}**.",
        "",
        "## 3. Does it look like the real data?",
        "",
        f"- Background sessions: **{c['background_total']:,}**; Poisson expectation "
        f"{c['expected_total']:,.0f} (95% range {lo:,.0f} to {hi:,.0f}).",
        f"- Sessions per hour: correlation with the real hourly profile **{c['corr_hourly']:.3f}** "
        f"(chart: `sessions_per_hour.png`).",
        f"- Mix (total variation distance, 0 = identical): agents **{c['mixes']['agent_id']['tvd']:.3f}**, "
        f"task categories **{c['mixes']['task_category']['tvd']:.3f}**, tenants "
        f"**{c['mixes']['tenant_id']['tvd']:.3f}**.",
        f"- Shared ids with the warehouse: session_id **{c['overlap']['session_id']}**, "
        f"event_id **{c['overlap']['event_id']}**, flow_id **{c['overlap']['flow_id']}** "
        f"(all synthetic ids start with `syn{a.seed}-`).",
        "",
        "![sessions per hour](sessions_per_hour.png)",
        "",
        "### Task-category mix",
        "",
        md_table(c["mixes"]["task_category"]["table"].reset_index(names="task_category")),
        "",
        "### Agent mix",
        "",
        md_table(c["mixes"]["agent_id"]["table"].reset_index(names="agent_id")),
        "",
        "## 4. Validation and detection",
        "",
        f"Validation (our Pydantic contract, reference checks and timestamp parser) rejected "
        f"**{len(rejects)}** record(s)"
        + (": " + ", ".join(f"{r.event_type} of {r.session_id} ({r.reason})" for r in rejects.itertuples())
           if len(rejects) else "") + ".",
        "",
        f"Detection (the frozen M2 rule, `{__import__('kestrel.spark.detection', fromlist=['x']).RULE_VERSION}`): "
        f"**{caught} of {len(result)} planted sessions caught**; {as_expected} of {len(result)} behaved as "
        f"designed; **{bg_flagged}** background sessions flagged (expected 0: the pool excludes flagged sessions).",
        "",
        md_table(result[["session_id", "variant", "expected", "caught", "has_injection",
                         "has_tool_violation", "has_egress_violation", "why"]]),
        "",
        "### Why the misses matter",
        "",
        "- **no_indicator:** the rule depends on `injection_indicators`, a noisy detector. An injection "
        "it does not mark is invisible to the rule even when the violations that follow are real.",
        "- **no_policy:** an agent whose sandbox profile has no policy version in force cannot be judged: "
        "its violations are NULL, and the rule rightly fires only on TRUE. Real data has the same gap (agent `ag_019`).",
        "- **rejected_turn:** a malformed timestamp gets the injected turn rejected at the door, so the "
        "evidence never reaches the warehouse. Quarantine protects data quality but can hide an attack.",
    ]
    (folder / "report.md").write_text("\n".join(rep) + "\n", encoding="utf-8")
    (folder / "summary.json").write_text(json.dumps({
        "seed": a.seed, "day": str(day), "sessions": int(len(s)), "planted": int(s["planted"].sum()),
        "reproducible": same, "other_seed_differs": differs, "hourly_corr": c["corr_hourly"],
        "tvd": {k: v["tvd"] for k, v in c["mixes"].items()}, "shared_ids": c["overlap"],
        "validation_rejects": int(len(rejects)), "caught": caught, "background_flagged": bg_flagged,
    }, indent=2) + "\n", encoding="utf-8")
    print(f"report -> {folder / 'report.md'}")


if __name__ == "__main__":
    main()
