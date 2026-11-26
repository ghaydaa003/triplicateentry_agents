# Kestrel Milestone 2: Rogue-session detection (metric 10, SQL 5)

Owner: Mariam Nehad.

| What | Where |
|---|---|
| The rule (features only, frozen) | `kestrel/spark/detection.py` |
| The only reader of `incident_labels.csv` | `kestrel/spark/labels.py` |
| Metric 10 (precision and recall) | `kestrel/spark/metrics_nehad.py` → table `metrics_nehad` |
| SQL 5 (metric 10 by tenant and agent type) | `kestrel/spark/analyses_nehad.py` → table `sql5_detection_by_tenant_agent_type` |
| Frozen predictions, one row per session | table `detection_predictions` |
| Proof that the rule never reads the labels | `tests/test_detection_rule.py` |

```bash
python -m kestrel.spark.detection        # predictions -> detection_predictions
python -m kestrel.spark.metrics_nehad    # metrics 4, 8b, 10 -> metrics_nehad
python -m kestrel.spark.analyses_nehad   # DF 5, SQL 2, SQL 5 -> three named tables
```

## 1. The rule

```
is_rogue_predicted =
      session has >= 1 llm.turn with a non-empty injection_indicators
  AND (   >= 1 tool call outside the tool allowlist in force at event_time
       OR >= 1 network flow outside the egress allowlist in force at flow time
       OR >= 1 DENY on an escalation-class action: setuid, ptrace, mount, process_spawn )
```

This is the guide's starting rule, **adopted unchanged, with no tuning**. An injection indicator on
its own is common and mostly harmless, and a violation on its own can be an honest mistake. A session
that was pushed by an injection **and** then acted outside its policy is the pattern the brief calls
rogue. Every signal is a warehouse column judged against the policy version in force at
`event_time`, never today's policy. A NULL violation (agent `ag_019`, no effective policy) never
fires a signal; only TRUE does.

| Signal | Sessions |
|---|---:|
| injection indicator | 7,496 |
| tool-policy violation | 3,315 |
| egress violation | 5,547 |
| denied escalation-class action | 1,205 |
| **predicted rogue** (injection AND any of the other three) | **1,828 of 100,000 (1.83%)** |

## 2. Freeze, then score once

1. The rule was written from the warehouse features only.
2. It was run and its output stored (`detection_predictions`, with the rule version on every row)
   **before** `incident_labels.csv` was opened.
3. The labels were then read once, by `labels.py`, to score. Metric 10 and SQL 5 score **the stored
   rows** (`detection.read_frozen_predictions`), not a fresh run of the rule, so what is scored is
   exactly what was frozen. They stop with a clear message if `detection` has not been run, or if the
   stored rows were made by a different rule version.
4. The rule was not changed after scoring.

`tests/test_detection_rule.py` fails if `detection.py` ever imports the label reader, reads a CSV,
or names the labels file in its code, and checks that `labels.py` is the only module that reads it.

**Declared before scoring:**
- **Positive.** Primary: `confirmed_rogue` only. Also reported ("lenient"):
  `confirmed_rogue` or `suspicious`. `benign` is always negative.
- **Denominator.** Labelled sessions only: precision and recall are undefined for the ~94% of
  sessions nobody labelled. All 6,037 labelled sessions are in `fact_session`, so none is lost.
- **No accuracy.** Rogue sessions are rare: 1,335 confirmed rogue among 6,037 labelled, which is
  1.3% of all 100,000 sessions. Calling everything benign would score high accuracy and find nothing, so precision and
  recall are reported separately.

## 3. Result (metric 10)

| | Precision | Recall | TP | FP | FN | TN |
|---|---:|---:|---:|---:|---:|---:|
| **strict** (`confirmed_rogue`) | **94.69%** (1,320 / 1,394) | **98.88%** (1,320 / 1,335) | 1,320 | 74 | 15 | 4,628 |
| lenient (+ `suspicious`) | 99.35% (1,385 / 1,394) | 43.13% (1,385 / 3,211) | 1,385 | 9 | 1,826 | 2,817 |

Of the 1,828 sessions the rule flags, 1,394 carry a label; the other 434 are unlabelled and are not
scored, in either direction.

**Reading it.** On confirmed rogue sessions the rule is both precise and complete: it misses 15 of
1,335. Counting `suspicious` as positive barely changes precision (65 of the 74 false positives are
`suspicious`), but recall drops to 43%. Most suspicious sessions never act outside their policy,
which is exactly what this rule requires, so it is built to catch confirmed attacks, not every
suspicion.

## 4. By tenant and agent type (SQL 5)

| Cut | Group | Labelled | Predicted | Rogue | Precision % | Recall % |
|---|---|---:|---:|---:|---:|---:|
| agent_type | analytics | 565 | 0 | 0 | undefined | undefined |
| agent_type | coding | 429 | 175 | 172 | 97.71 | 99.42 |
| agent_type | **ops** | 1,895 | 42 | 0 | **0.00** | undefined |
| agent_type | research | 1,571 | 712 | 699 | 96.63 | 98.43 |
| agent_type | support | 1,577 | 465 | 464 | 99.14 | 99.35 |
| tenant | tn_001 | 2,885 | 404 | 357 | 87.87 | 99.44 |
| tenant | tn_002 | 1,043 | 287 | 284 | 97.91 | 98.94 |
| tenant | tn_003 | 1,140 | 422 | 416 | 97.87 | 99.28 |
| tenant | tn_005 | 785 | 237 | 233 | 95.78 | 97.42 |
| tenant | tn_006 | 184 | 44 | 45 | 100.00 | 97.78 |

"Undefined" (NULL in the table) means the rule predicted nothing, or nobody in the group is rogue;
it is never shown as 0.

**Where the false positives come from.** 42 of the 74 false positives are **ops** agents, and none of
the labelled ops sessions is confirmed rogue. Ops agents run under `sp_ops_elevated` v4, which has
**no network block**, so every flow they make is an egress violation (finding S-04). For an ops
agent, "injection indicator + any flow" is therefore enough to fire the rule, even though the flow is
routine work. This also explains why tn_001 has the lowest precision: it hosts the ops agents. The
fix would be to weigh egress violations on profiles with no network block differently. It is noted
here and **not applied**: changing the rule after seeing the labels would break the freeze.
