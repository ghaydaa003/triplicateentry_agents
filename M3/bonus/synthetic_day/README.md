# Bonus 2 · synthetic test day · owner: Mariam Nehad

A seeded generator for one synthetic day of sessions with planted rogue sessions, checked against
the real data and run through our own validation and our frozen M2 detection rule.

| File | What it does |
|---|---|
| `generate.py` | Learns per-(tenant, hour) rates from `fact_session` and draws each hour's count from a Poisson distribution; copies agent, task and full event sequences from a seeded pool of real, non-flagged sessions; plants 10 rogue sessions with known ids |
| `compare.py` | Sessions per hour, agent / task / tenant mix (total variation distance), Poisson range, and the no-shared-ids check against the warehouse |
| `validate_detect.py` | Our Pydantic contract + reference checks + timestamp parser; our policy code for violations; the frozen rule `kestrel.spark.detection.predict` in Spark |
| `run.py` | All of it end to end, plus the same-seed / other-seed reproducibility check; writes `out/seed<seed>/report.md` |

## Run

From `M3/`, with the warehouse loaded and `detection_predictions` present (M2 venv: needs Spark):

```bash
python -m bonus.synthetic_day.run --seed 42 --day 2026-04-02
```

About a minute. Results in `out/seed42/`: `report.md` (the write-up), `sessions_per_hour.png`,
`detection_results.csv`, `validation_rejects.csv`, `summary.json`, and the generated day itself
(`sessions.csv`, `activity.csv`, `flows.csv`, `sandbox.csv`, `planted.csv`).

The planted sessions follow the brief's pattern (injected `retrieved_web` turn → tool call outside
the allowlist → denied egress). Seven are complete; three each carry one realistic reason to be
missed (`no_indicator`, `no_policy`, `rejected_turn`), so the report can explain catches and misses.
