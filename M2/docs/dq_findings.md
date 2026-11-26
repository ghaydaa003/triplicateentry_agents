# Kestrel Milestone 2: Data-quality findings

Owner: Mariam Nehad.

Covers the three security sources as they now sit in the warehouse
(`fact_network_flow`, `fact_sandbox_decision`, `fact_siem_alert`) and the live feed
(`stream_events.json` through Kafka). The full Milestone 1 findings table (N-01 to N-32) is
in `M1/docs/parts/nehad.md`; the M1 IDs are quoted here so each decision can be traced.

Every count below was measured on the loaded tables or the stream run, not copied from M1.

---

## 1. Sandbox log clock offsets (restated)

**The problem.** `sandbox_audit.log` writes host-local time with **no year and no offset**
(`Jan 31 01:59:28`). Without fixing that, every sandbox decision would sit hours away from the
tool call that caused it, and `fact_sandbox_decision` could not be joined on time at all.

**The year (N-09).** The pack covers 2026-01-31 to 2026-03-31, so the year is 2026.

**The offset, and how it was inferred (N-10).**
1. **A clock we trust.** `network_flows.csv` is in UTC (`...Z`), and every flow lands
   0.14 to 0.55 s after its `tool.call` in the activity data (N-21). So flow times are the reference.
2. **Pair the same event in both files.** Each `socket_connect` log line was paired with the flow of
   the same session, sandbox instance, port and destination (after filling blank flow hosts from the
   one-to-one IP to host map, N-03). All **42,179** socket_connect lines found their flow.
3. **Measure.** `log_time - flow_time` was between **1.97 and 2.03 h** on every pair, so the
   offset is **+2 h** (rounded to the nearest half hour).
4. **Per host, not per region.** The host names suggest three regions (`sbx-eu`, `sbx-us`, `sbx-me`),
   but all **42 hosts** are +2 h. The name says nothing about the clock.
5. **The 15 hosts with no network lines** were placed with the nearest `tool.call` of the same
   session instead: +2 h on all of them, and the two methods agree on the 27 hosts that have both.
6. **No daylight saving.** Each host shows exactly one offset on every day, including around
   8 March (US) and 29 March (EU).
7. **Result.** `event_time_utc = log time - 2 h` on every line, flag `timestamp_offset_inferred`.
   Lines dated `Apr 1` local become 31 March UTC (N-12). Lines that could not be placed: **0**.
8. **What is left.** After removing the 2 h, log and flow still differ by a median of 40 s
   (max 91 s): small per-host clock drift plus one-second log resolution, nowhere near a whole hour.
   That is also why the earliest line lands at 2026-01-30 23:59:28 UTC (N-28), and why
   `dim_date` starts on 30 January.

**Checked in the warehouse.** `fact_sandbox_decision.clock_offset_h` is recomputed for every row
from the text that was written and the UTC time that came out, so it records what was actually
applied: **2.0 on all 183,477 rows** (test `test_sandbox_clock_offset_is_one_constant`).

<details>
<summary>Per-host offset table (42 hosts)</summary>

| Host | Offset (h) | Method | Pairs with flows | Spread after −2 h (s) | Offsets seen per day | Log lines |
|---|---:|---|---:|---|---:|---:|
| sbx-eu-100 | +2 | flows + activity | 1,311 | -62 to -17 | 1 | 38,543 |
| sbx-eu-101 | +2 | flows + activity | 1,186 | -4 to 46 | 1 | 37,860 |
| sbx-eu-102 | +2 | flows + activity | 1,208 | -105 to -47 | 1 | 37,922 |
| sbx-eu-103 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 891 |
| sbx-eu-104 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 877 |
| sbx-eu-105 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 904 |
| sbx-eu-106 | +2 | flows + activity | 1,258 | -54 to 1 | 1 | 1,401 |
| sbx-eu-107 | +2 | flows + activity | 1,202 | -36 to 12 | 1 | 1,348 |
| sbx-eu-108 | +2 | flows + activity | 1,248 | -1 to 45 | 1 | 1,391 |
| sbx-eu-109 | +2 | flows + activity | 1,695 | -56 to 19 | 1 | 4,575 |
| sbx-eu-110 | +2 | flows + activity | 1,641 | -33 to 31 | 1 | 4,471 |
| sbx-eu-111 | +2 | flows + activity | 1,760 | -55 to 2 | 1 | 4,682 |
| sbx-eu-133 | +2 | flows + activity | 2,681 | 36 to 86 | 1 | 2,849 |
| sbx-eu-134 | +2 | flows + activity | 2,810 | -27 to 44 | 1 | 2,968 |
| sbx-eu-135 | +2 | flows + activity | 2,618 | 36 to 115 | 1 | 2,788 |
| sbx-eu-136 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 4,006 |
| sbx-eu-137 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 3,785 |
| sbx-eu-138 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 3,885 |
| sbx-eu-139 | +2 | flows + activity | 543 | 12 to 47 | 1 | 565 |
| sbx-eu-140 | +2 | flows + activity | 573 | 22 to 86 | 1 | 609 |
| sbx-eu-141 | +2 | flows + activity | 442 | -19 to 5 | 1 | 467 |
| sbx-me-121 | +2 | flows + activity | 2,534 | -13 to 50 | 1 | 2,775 |
| sbx-me-122 | +2 | flows + activity | 2,545 | -14 to 13 | 1 | 2,776 |
| sbx-me-123 | +2 | flows + activity | 2,554 | 44 to 89 | 1 | 2,800 |
| sbx-me-124 | +2 | flows + activity | 1,053 | -15 to 39 | 1 | 1,129 |
| sbx-me-125 | +2 | flows + activity | 1,093 | 26 to 87 | 1 | 1,162 |
| sbx-me-126 | +2 | flows + activity | 1,171 | -113 to -47 | 1 | 1,242 |
| sbx-me-127 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 645 |
| sbx-me-128 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 578 |
| sbx-me-129 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 571 |
| sbx-me-130 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 283 |
| sbx-me-131 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 298 |
| sbx-me-132 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 299 |
| sbx-us-112 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 831 |
| sbx-us-113 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 782 |
| sbx-us-114 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 833 |
| sbx-us-115 | +2 | flows + activity | 1,275 | -3 to 58 | 1 | 1,381 |
| sbx-us-116 | +2 | flows + activity | 1,251 | -43 to 2 | 1 | 1,338 |
| sbx-us-117 | +2 | flows + activity | 1,231 | -13 to 28 | 1 | 1,351 |
| sbx-us-118 | +2 | flows + activity | 1,768 | -96 to -52 | 1 | 1,881 |
| sbx-us-119 | +2 | flows + activity | 1,800 | -79 to 7 | 1 | 1,908 |
| sbx-us-120 | +2 | flows + activity | 1,728 | -5 to 70 | 1 | 1,831 |
</details>

---

## 2. The security fact tables

| # | Table | Finding | Count | Decision in the warehouse |
|---|---|---|---:|---|
| S-01 | fact_network_flow | Blank `dst_host` that can be recovered: every `dst_ip` maps to exactly one host (N-03) | 1,190 | Filled from the IP to host map, flag `dst_host_inferred` |
| S-02 | fact_network_flow | Blank `dst_host` that cannot be recovered: connections straight to an IP with no hostname, internal `10.20.x.x` or `203.0.113.47` (N-27) | 2,317 | **Kept NULL**: empty is the true value. Flag `direct_ip_connection`; counted as an egress violation, since an IP can never match a hostname allowlist |
| S-03 | fact_network_flow | `geo_country` empty on private `10.x` destinations (N-04) | 2,084 | NULL is correct (private addresses have no country); flag `private_destination` |
| S-04 | fact_network_flow | The proxy's `verdict` is not the policy verdict: `sp_ops_elevated` v4 has no network block, so all its flows are violations even when the proxy allowed them (N-31) | 7,458 violations of 42,308 (17.63%) | Two separate columns: `verdict` (what the proxy did) and `is_egress_violation` (what the policy in force says). Nullable, but 0 unknown: the agent with no policy makes no flows |
| S-05 | fact_sandbox_decision | `policy_version = -` in the log: every one belongs to `ag_019`, whose profile is missing from the policy file (N-08, N-23) | 2,446 | `policy_version_logged` and `policy_version_applied` NULL, `is_policy_violation` NULL (unknown, not false), flag `no_effective_policy` |
| S-06 | fact_sandbox_decision | The version the log writes never disagrees with the version in force from the policy validity windows (N-25, N-32) | 0 disagreements | Both stored: `policy_version_applied` (the join) is the one used, `policy_version_logged` is the cross-check (test `test_logged_policy_version_never_disagrees`) |
| S-07 | fact_sandbox_decision | `ALLOW` with reason `NO_NETWORK_POLICY` contradicts the policy contract (N-13) | 3,705 | Kept as written, flag `decision_contradicts_policy`; the violation comes from the policy, not the log's decision |
| S-08 | fact_sandbox_decision | `ALLOW` with `WILDCARD_MATCH_UNVERIFIED`: none of the targets is on the allowlist (N-14, N-30) | 425 | `is_policy_violation = true` |
| S-09 | fact_sandbox_decision | Natural key `(session_id, event_time_utc, action, target)` | 0 duplicates in 183,477 | Primary key; `source_line` also kept, NOT NULL and unique. The 4 exact duplicate lines were rejected in M1 (N-07) |
| S-10 | fact_sandbox_decision | Only 6 of the 7 action types appear: no `mount` line in the log | 0 `mount` | `mount` stays in the CHECK and in the escalation class, so a future line is accepted and counted |
| S-11 | fact_siem_alert | Alerts from `10.44.*` (all `cloud-ids`): that range never appears in the flows, activity outside the platform (N-17) | 1,251 | Not forced: `matched_session_id` NULL, `is_external_source = true`, `match_quality = unmatched` |
| S-12 | fact_siem_alert | Alerts with a known source IP but no flow inside the window (N-29) | 67 | `unmatched`, session NULL |
| S-13 | fact_siem_alert | Alert with flows from 2 sessions inside the window (N-19) | 1 | `ambiguous`, session NULL, `n_candidate_sessions = 2`. A CHECK makes Postgres refuse a session on anything but `matched` |
| S-14 | fact_siem_alert | Matched alerts | 2,435 of 3,754 (64.9%) | Window **N = 60 s** stored on every row (`match_window_s`); 97.3% of the alerts that can be matched at all |
| S-15 | all three | None of the three files records when the platform received a row | all rows | `ingest_time_utc` carried for the shared fact shape, always NULL. Lateness is therefore not measurable for these sources |
| S-16 | fact_siem_alert | tenant and agent are unknown whenever the session is | 1,319 | `tenant_id` / `agent_id` / `release_version` nullable **with** their foreign keys: Postgres skips the check on NULL, so unmatched alerts load and a wrong id is still refused |

---

## 3. The live feed (`stream_events.json` through Kafka)

The consumer reaches the **same decision as the batch pipeline on every record batch can read**
(9,506 records, test `test_stream_and_batch_agree`). So the stream findings below are the same
problems as in `agent_activity.parquet`, arriving one at a time, plus two that only exist on a stream.

| # | Finding | Count | Decision |
|---|---|---:|---|
| K-01 | The file holds 9,575 elements: 9,574 records + the EOS control record | 9,575 | All published, all consumed: read = accepted + rejected (8,929 + 645) |
| K-02 | **Broken JSON**: elements that are strings cut off mid-record, not objects | 68 | Published as they are (cut before any `stated_goal` key); rejected as `UNPARSEABLE_RECORD`. Batch cannot read these at all |
| K-03 | **Events that arrive before their own `session.start`** (the feed is in `ingest_time` order) | 38 | Held back until the start is accepted, then judged. Rejecting them at once as `ORPHAN_EVENT` would be wrong: their start exists. Stream-only problem |
| K-04 | Events whose session never gets an accepted start | 97 | `ORPHAN_EVENT` (decided at EOS) |
| K-05 | Unknown agents `ag_321` (36) and `ag_999` (32) | 68 | `UNKNOWN_AGENT_ID` |
| K-06 | Unknown tenant `tn_777` | 68 | `UNKNOWN_TENANT_ID` |
| K-07 | Event types outside the five: `agent.telepathy` (35), `llm.thought` (33) | 68 | `INVALID_EVENT_TYPE` |
| K-08 | Negative counts: `input_tokens` (38), `retry_number` (30) | 68 | `INVALID_NUMERIC_RANGE` |
| K-09 | Redelivered copies of an `event_id` | 66 | `DUPLICATE_EVENT_ID`; the first copy (earliest `ingest_time`) is kept. `event_id` is also the primary key of `stream_curated_event` |
| K-10 | A field required for the event type is missing | 66 | `MISSING_REQUIRED_FIELD` |
| K-11 | `status = 'fine'`, not an allowed value for the event type | 43 | `SCHEMA_VIOLATION` |
| K-12 | `event_time = 2026-04-31T00:00:00Z`: the right shape, but 31 April does not exist | 34 (33 rejected for this; 1 had a higher-priority reason) | `MALFORMED_TIMESTAMP` |
| K-13 | `event_time` as **epoch milliseconds, sent as a JSON number** | 178 accepted | Accepted and converted, flag `ts_epoch_ms`, same as batch (the shared Pydantic model accepts `str` or `int`) |
| K-14 | `event_time` as `dd/mm/yyyy HH:MM:SS` with no offset | 34 accepted | Read day-first as UTC, flag `ts_dmy_format`, same as batch (L-09) |
| K-15 | `status = 'succeeded'` | 24 accepted | Repaired to `success`, flag `status_normalised` (3 also carry an `error_class`: flag `status_conflict`) |
| K-16 | Tool given by name instead of id | 5 accepted | Resolved to `tool_id`, flag `tool_id_resolved` |
| K-17 | **Late events**: `ingest_time - event_time > 10 s` | 170 accepted (102 later than 60 s; max 1,227 s) | Accepted and flagged `late_event` (late is not a reject reason in the core pipeline). With the bonus watermark on, the ones more than 60 s behind the newest `event_time` are rejected as `LATE_BEYOND_WATERMARK` instead (`docs/streaming.md`) |
| K-18 | Every event is on **2026-04-01**, the day after the batch data ends | 9,574 | Kept; `dim_date` runs to 1 April so the calendar keys resolve |
| K-19 | `stated_goal` (model-written free text) is in the feed | on llm.turn records | Never published: the producer sends only the `PUBLISH_FIELDS` allowlist (test `test_stream_contains_no_free_text`) |
