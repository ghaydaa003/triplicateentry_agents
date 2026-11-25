# Warehouse design notes

Owner: Ghaydaa (Team Lead).

The two things the data dictionary asks the warehouse owner to justify: why the
eleven rejection reasons sit in the order they do, and why each descriptive
column was copied into a fact instead of left in its dimension.

---

## 1. Rejection-reason precedence

A refused record carries exactly one reason. When it trips more than one check,
`common.REASON_PRECEDENCE` decides which is reported, and `common.pick_reason`
applies it. The order is:

```
DUPLICATE_EVENT_ID · UNKNOWN_AGENT_ID · UNKNOWN_TENANT_ID ·
MALFORMED_TIMESTAMP · ORPHAN_EVENT · INVALID_EVENT_TYPE ·
MISSING_REQUIRED_FIELD · INVALID_NUMERIC_RANGE · LATE_BEYOND_WATERMARK ·
UNPARSEABLE_RECORD · SCHEMA_VIOLATION
```

This is the order the Dataset Description lists them in, adopted verbatim so our
counts stay comparable with the specification and, more importantly, so batch
and stream rejects can be compared with each other. It is also the order M1 used
(`kestrel.common.REJECTION_REASONS`), so the two milestones agree.

The principle it encodes: **the earlier a reason sits, the more it tells you
about why the record failed, and the more directly it points at who fixes it.**
Precedence is specificity plus actionability, not severity.

| Position | Reason | Why it outranks what follows |
|---|---|---|
| 1 | `DUPLICATE_EVENT_ID` | If the record is a second copy of one already accepted, nothing else about it matters — we were never going to store it. Reporting it as a field defect would hide that the pipeline is seeing redeliveries, which is a delivery fact worth knowing: at-least-once means duplicates are expected, and the count is how we check deduplication is working. |
| 2–3 | `UNKNOWN_AGENT_ID`, `UNKNOWN_TENANT_ID` | A record that cannot be attached to a known agent or tenant is unusable even when perfectly formed. These also point at a **reference-data gap rather than a record defect** — a different fix, by a different person. `ag_019` having no sandbox profile is the example: one missing row, not 15,923 broken records. |
| 4 | `MALFORMED_TIMESTAMP` | Every later decision depends on the timestamp: which policy was in force, which day it belongs to, whether it is late. An unreadable `event_time` makes the record unusable whatever else is right, so it outranks field-level defects. |
| 5 | `ORPHAN_EVENT` | A non-start event whose session has no accepted `session.start` belongs to nothing. Still a context failure rather than a field failure, so above the field checks; below timestamps because orphanhood is only knowable once the batch is read. |
| 6–8 | `INVALID_EVENT_TYPE`, `MISSING_REQUIRED_FIELD`, `INVALID_NUMERIC_RANGE` | Record-level defects, coarse to fine. An unknown `event_type` means we do not even know which shape to expect, so it comes first. Then a known shape with a field absent. Then a field present but holding an impossible value. Each step assumes the previous one passed. |
| 9 | `LATE_BEYOND_WATERMARK` | The record may be flawless; we refuse it because **we** closed the window. That is our policy, not its defect, so it must not mask a genuine problem — a malformed record arriving late is a malformed record, and reporting it as "late" would misattribute a data-quality problem to a timing choice. |
| 10–11 | `UNPARSEABLE_RECORD`, `SCHEMA_VIOLATION` | The catch-alls, and therefore last. `UNPARSEABLE_RECORD` means we could not read it at all; `SCHEMA_VIOLATION` means we read it, it does not match the contract, and we have not classified why. Anything more specific is more useful, so these only apply when nothing else does. |

**Consequence to be aware of when reading the counts:** because precedence is
fixed, a reason's count is "records whose *first* applicable reason was this",
not "records that failed this check". A late record that is also a duplicate is
counted as a duplicate. `validate_batch` records the others in the `detail`
column, so the information is not lost — but the headline count is
first-reason-only, and any statement about it should say so.

---

## 2. Denormalisation

Every column below is derivable through a join and was copied into the fact
anyway. Each one needs a reason, because a copy is a thing that can go stale.

| Column | In fact | Derivable via | Why it was copied |
|---|---|---|---|
| `agent_id`, `release_version` | all three | `dim_agent` on `agent_sk` | They are `dim_agent`'s natural key, and `agent_sk` is **null on 1,319 rows** where M1 could not resolve the agent. Without the ids those rows would lose all agent identity. They also make the fact readable on its own, which matters when someone is reading rejected or anomalous rows by hand. |
| `sandbox_profile_id` | all three | `dim_agent` | This one is load-bearing, not convenience. The policy foreign key is `(sandbox_profile_id, policy_version_applied)`; without the profile on the fact, answering *which policy applied here* needs `fact → dim_agent → dim_policy`, and the database could not enforce the key at all. Copying it makes the constraint declarable. |
| `tenant_id` | all three | `dim_agent` | The most common filter and group-by in the whole project — every tenant-level metric starts with it. It is also conceptually a property of the event, not only of the agent: a session happened *for* a tenant. Carrying it avoids a join on every metric and survives a null `agent_sk`. |
| `tool_id`, `tool_version` | `fact_tool_call` | `dim_tool` | `dim_tool`'s natural key. `tool_id` comes from the canonical record itself (M1 put it in `activity_subtype`), so it is not really a copy — it is the fact's own value, and `dim_tool` is what it points at. |
| `model_id` | `fact_prompt_turn` | also present in `dim_agent` | **Not** a copy of the dimension: this is the model used for *that turn*, read from the raw record. `dim_agent.model_id` is the agent's configured default. They can differ, and when they do the fact is authoritative. Worth stating explicitly, because two columns with the same name in a star schema invite the wrong join. |
| `task_category`, `expected_tool_categories` | `fact_session` | nothing — no `dim_task` exists | A degenerate dimension, deliberately. There are 100,000 `task_id`s, one per session, so a `dim_task` would be 1:1 with `fact_session` and buy a join for nothing. `expected_tool_categories` is the baseline the goal-drift metric compares against, so it belongs on the row it describes. |
| `date_key`, `time_key` | all three | derived from `event_time_utc` | Conformed keys, not denormalisation. Both are computed from the same column the fact is timed by (`add_calendar_keys`), so a row can never point at a day it did not happen on. |
| `quality_flags`, `risk_indicators` | all three | nothing | Derived in M1 and carried forward so a warehouse row can be traced to the cleaning decisions behind it, without reopening the canonical table. |
| `cost_flag` | `fact_prompt_turn` | recomputable from `model_pricing` | Carried because `cost_usd` is null for 32,484 turns and the *reason* was computed in M1 and then dropped. Without it, "could not be priced" and "cost nothing" are indistinguishable, and metric 11 has to tell them apart. |

**The staleness question, answered once:** none of these copies can drift,
because the facts are built from an immutable snapshot (the M1 canonical table
plus the raw files) and reloaded wholesale by `load_all()`. There is no path by
which a dimension is edited and a fact silently keeps an old value — a change
upstream means a rebuild, and the rebuild rewrites every copied column. That is
what makes the denormalisation safe here, and it would not be safe in a
warehouse fed by live updates.
