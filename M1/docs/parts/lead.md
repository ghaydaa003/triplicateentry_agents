# Findings and policies (Ghaydaa)

Source profiled: `agent_activity.parquet` — 937,752 rows, 30 columns (930,325 after removing duplicate event_ids).
Evidence for every finding: `notebooks/01a_profile_activity.ipynb` (section numbers given in "How detected").

## Data-quality findings
| ID | File | Problem | How detected | Decision | Rows |
|---|---|---|---|---|---|
| L-01 | agent_activity.parquet | event_time, ingest_time, finished_at stored as text, not timestamps | pyarrow read_schema shows type string (section 1) | parse to UTC ourselves | all rows |
| L-02 | agent_activity.parquet | status is empty (required field): 400 llm.turn + 338 tool.call | null rate of status = 0.08% (section 2) | reject: MISSING_REQUIRED_FIELD | 738 |
| L-03 | agent_activity.parquet | sequence_number is empty; these are exactly the rows of L-04 | null rate 0.03%; fill-rate per type shows 0% only on the invalid types (sections 2, 6) | covered by L-04 | 302 |
| L-04 | agent_activity.parquet | event_type not in the official list: agent.telepathy (152), llm.thought (150) | value_counts of event_type vs Dataset Description (section 3) | reject: INVALID_EVENT_TYPE | 302 |
| L-05 | agent_activity.parquet | status "succeeded" is not allowed; same meaning as "success" | value_counts of status (section 3) | normalise to "success", flag status_normalised | 160 |
| L-06 | agent_activity.parquet | content_source, finish_reason, task_category, error_class: all values valid | value_counts vs allowed lists (section 3) | no action | 0 |
| L-07 | agent_activity.parquet | event_time written in 5 different formats | replace digits with 9, value_counts (section 4) | handle each format separately | 937,752 |
| L-08 | agent_activity.parquet | 13-digit event_time = Unix epoch milliseconds | read as ms, median gap to ingest_time = 0.916 s, same as normal rows (section 4) | convert from epoch ms, flag ts_epoch_ms | 14,029 |
| L-09 | agent_activity.parquet | dd/mm/yyyy hh:mm:ss event_time, no timezone | day values > 12 exist; read day-first as UTC, median gap 1.41 s (section 4) | parse day-first as UTC, flag ts_dmy_format | 392 |
| L-10 | agent_activity.parquet | impossible date 2026-02-30T10:00:00Z | the no-milliseconds shape is always this one invalid date (section 4) | reject: MALFORMED_TIMESTAMP | 366 |
| L-11 | agent_activity.parquet | event_time = "not-a-time" | rows with no digits (section 4) | reject: MALFORMED_TIMESTAMP | 347 |
| L-12 | agent_activity.parquet | 7,427 event_ids appear exactly twice; copies identical except ingest_time (re-delivery) | duplicated(event_id), compare columns between copies (section 5) | keep earliest ingest_time; other copy -> DUPLICATE_EVENT_ID | 7,427 |
| L-13 | agent_activity.parquet | the 1,332 rows of the unknown agents (ag_999, ag_321, version 9.9.9) also miss type-required fields (333 per event type: model_id/input_tokens, task_id, latency_ms, tool_id) | fill-rate per event_type (section 6); cleaning showed all 1,332 rows belong to the unknown agents | already rejected as UNKNOWN_AGENT_ID (earlier in the priority order) | 1,332 |
| L-14 | agent_activity.parquet | llm.turn rows with no output_tokens | fill-rate per event_type: 98.9% (section 6) | keep row; cost policy agreed with Hesham; flag missing_output_tokens | 4,449 |
| L-15 | agent_activity.parquet | 17 of the 160 "succeeded" tool calls also carry an error_class | crosstab status x error_class (section 6) | normalise to success, flag status_conflict | 17 |
| L-16 | agent_activity.parquet | negative values: latency_ms (411, llm.turn), input_tokens (830, llm.turn), retry_number = -1 (321, tool.call) | min/max and count < 0 per column (section 7) | reject: INVALID_NUMERIC_RANGE | 1,562 |
| L-17 | agent_activity.parquet | unknown agent_id ag_999 (672) and ag_321 (660) | agent_id not in agents.csv (section 8) | reject: UNKNOWN_AGENT_ID | 1,332 |
| L-18 | agent_activity.parquet | release_version with a "v" prefix for ag_007: "v2.3.1" (1,992 rows) and "v2.2.0" (359 rows); agents.csv itself also lists "v2.3.1" as a separate version | profiling found v2.2.0; cleaning found v2.3.1 too, hidden because agents.csv contains the same mistake (tell Hesham) | strip "v" on both sides, flag version_normalised (entity resolution) | 2,351 |
| L-19 | agent_activity.parquet | unknown tenant_id tn_777; also the only rows whose tenant differs from the agent's owner | tenant_id not in tenants.csv (section 8) | reject: UNKNOWN_TENANT_ID | 736 |
| L-20 | agent_activity.parquet | tool_id holds tool names "http_get" / "webfetch" instead of an id | not in tools.csv; both are tool_name of tl_web_fetch, and their versions match real tools.csv rows (http_get 1.1.0 = tl_web_fetch 1.1.0, webfetch 1.0.0 = tl_web_fetch 1.0.0) (section 8) | map to tl_web_fetch, flag tool_id_resolved (entity resolution) | 980 |
| L-21 | agent_activity.parquet | model_id and tool versions all valid | lookups in model_pricing.csv and tools.csv (section 8) | no action | 0 |
| L-22 | agent_activity.parquet | 200 sessions have no session.start; each is a single lone tool.call row | count session.start per session after dedup (section 9) | reject: ORPHAN_EVENT | 200 |
| L-23 | agent_activity.parquet | 2,248 sessions have no terminal event (session.end/error); not explained by data ending (only 1 was active in the last hour) | count terminal events per session; last ingest vs data end (section 9) | keep rows; exclude these sessions from success-rate and duration metrics; flag no_terminal | 2,248 sessions (17,568 rows) |
| L-24 | agent_activity.parquet | 500 sessions miss exactly one sequence_number (a page missing in the diary); no repeats | max-min+1 vs count of distinct sequence numbers (section 9) | keep; count as incomplete trace for Metric 8; flag sequence_gap | 500 sessions |
| L-25 | agent_activity.parquet | late events (ingest - event > 10 s): 13,717 = 1.5% after dedup with the official rule (keep earliest ingest_time). Profiling first counted 17,395 because it kept the first copy in file order, which was sometimes the late re-delivery. Two groups: most arrive within 2 s, a small group 1 min to 1 h late | lateness distribution on clean-format rows (section 10); recount with earliest-ingest dedup | keep in batch, flag late_event; LATE_BEYOND_WATERMARK only for the M2 stream | 13,717 |
| L-26 | agent_activity.parquet | no negative lateness (nothing received before it happened) | count lateness < 0 (section 10) | no action; clocks consistent | 0 |
| L-27 | agent_activity.parquet | file is not sorted by event_time | is_monotonic_increasing = False (section 10) | always sort by event_time_utc, never rely on file order | all rows |
| L-28 | agent_activity.parquet | data skew: tn_001 = 61.7% of rows; agent ag_004 = 47.3% of rows | value_counts per tenant and agent (section 11) | no action in M1; note for M2 Spark partitioning | - |

## Policies
| Policy | Rule we chose | Why |
|---|---|---|