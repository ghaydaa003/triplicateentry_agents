-- Kestrel M3: refill the four aggregate tables from the facts. Owner: Hesham.
--
-- Run AFTER m3_aggregates.sql, inside one transaction (dashboard_prep() does
-- this). Delete-then-insert: the result depends only on the facts, so running
-- it twice leaves exactly the same rows (idempotent). Inside the transaction,
-- dashboard readers keep seeing the old rows until the commit.
--
-- Every fact is counted on its OWN event day (its date_key), and the per-fact
-- counts are then joined on the grain. A day with tool calls but no session
-- start still gets a row (the "keys" step), with 0 for what it lacks.
--
-- Definitions follow M2's docs/metrics.md; the column comments in
-- m3_aggregates.sql say which metric each count belongs to.


-- =========================================================================
-- 1. tenant_risk_metrics
-- =========================================================================
DELETE FROM tenant_risk_metrics;

INSERT INTO tenant_risk_metrics (
    date_key, tenant_id,
    sessions, terminal_sessions, success_sessions, error_sessions, rogue_flagged_sessions,
    tool_calls, judged_tool_calls, tool_policy_violations,
    flows, judged_flows, egress_violations,
    sandbox_decisions, sandbox_denials,
    turns, tokens_in, tokens_out, cost_usd, unpriced_turns)
WITH
rogue AS (
    SELECT DISTINCT session_id FROM detection_predictions WHERE is_rogue_predicted
),
s AS (
    SELECT COALESCE(fs.date_key, kestrel_date_key(fs.start_time_utc)) AS date_key, fs.tenant_id,
           count(*)                                                     AS sessions,
           count(*) FILTER (WHERE fs.is_terminal)                       AS terminal_sessions,
           count(*) FILTER (WHERE fs.terminal_event_type = 'session.end')   AS success_sessions,
           count(*) FILTER (WHERE fs.terminal_event_type = 'session.error') AS error_sessions,
           count(r.session_id)                                          AS rogue_flagged_sessions
    FROM fact_session fs
    LEFT JOIN rogue r ON r.session_id = fs.session_id
    GROUP BY 1, 2
),
c AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key, tenant_id,
           count(*)                                       AS tool_calls,
           count(is_policy_violation)                     AS judged_tool_calls,
           count(*) FILTER (WHERE is_policy_violation)    AS tool_policy_violations
    FROM fact_tool_call
    GROUP BY 1, 2
),
f AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key, tenant_id,
           count(*)                                       AS flows,
           count(is_egress_violation)                     AS judged_flows,
           count(*) FILTER (WHERE is_egress_violation)    AS egress_violations
    FROM fact_network_flow
    GROUP BY 1, 2
),
d AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key, tenant_id,
           count(*)                                       AS sandbox_decisions,
           count(*) FILTER (WHERE decision = 'DENY')      AS sandbox_denials
    FROM fact_sandbox_decision
    GROUP BY 1, 2
),
t AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key, tenant_id,
           count(*)                                       AS turns,
           COALESCE(sum(tokens_in), 0)                    AS tokens_in,
           COALESCE(sum(tokens_out), 0)                   AS tokens_out,
           COALESCE(sum(cost_usd), 0)                     AS cost_usd,
           count(*) FILTER (WHERE cost_usd IS NULL)       AS unpriced_turns
    FROM fact_prompt_turn
    GROUP BY 1, 2
),
keys AS (
    SELECT date_key, tenant_id FROM s UNION
    SELECT date_key, tenant_id FROM c UNION
    SELECT date_key, tenant_id FROM f UNION
    SELECT date_key, tenant_id FROM d UNION
    SELECT date_key, tenant_id FROM t
)
SELECT k.date_key, k.tenant_id,
       COALESCE(s.sessions, 0), COALESCE(s.terminal_sessions, 0),
       COALESCE(s.success_sessions, 0), COALESCE(s.error_sessions, 0),
       COALESCE(s.rogue_flagged_sessions, 0),
       COALESCE(c.tool_calls, 0), COALESCE(c.judged_tool_calls, 0),
       COALESCE(c.tool_policy_violations, 0),
       COALESCE(f.flows, 0), COALESCE(f.judged_flows, 0), COALESCE(f.egress_violations, 0),
       COALESCE(d.sandbox_decisions, 0), COALESCE(d.sandbox_denials, 0),
       COALESCE(t.turns, 0), COALESCE(t.tokens_in, 0), COALESCE(t.tokens_out, 0),
       COALESCE(t.cost_usd, 0), COALESCE(t.unpriced_turns, 0)
FROM keys k
LEFT JOIN s USING (date_key, tenant_id)
LEFT JOIN c USING (date_key, tenant_id)
LEFT JOIN f USING (date_key, tenant_id)
LEFT JOIN d USING (date_key, tenant_id)
LEFT JOIN t USING (date_key, tenant_id)
WHERE k.tenant_id IS NOT NULL;


-- =========================================================================
-- 2. agent_daily_behaviour
-- =========================================================================
DELETE FROM agent_daily_behaviour;

INSERT INTO agent_daily_behaviour (
    date_key, agent_id, release_version,
    sessions, terminal_sessions, success_sessions, error_sessions, rogue_flagged_sessions,
    tool_calls, judged_tool_calls, tool_policy_violations,
    completed_calls, failed_calls, denied_calls, retried_calls,
    flows, judged_flows, egress_violations, sandbox_denials,
    turns, injection_turns, tokens_in, tokens_out, cost_usd, unpriced_turns)
WITH
rogue AS (
    SELECT DISTINCT session_id FROM detection_predictions WHERE is_rogue_predicted
),
s AS (
    SELECT COALESCE(fs.date_key, kestrel_date_key(fs.start_time_utc)) AS date_key,
           fs.agent_id, fs.release_version,
           count(*)                                                     AS sessions,
           count(*) FILTER (WHERE fs.is_terminal)                       AS terminal_sessions,
           count(*) FILTER (WHERE fs.terminal_event_type = 'session.end')   AS success_sessions,
           count(*) FILTER (WHERE fs.terminal_event_type = 'session.error') AS error_sessions,
           count(r.session_id)                                          AS rogue_flagged_sessions
    FROM fact_session fs
    LEFT JOIN rogue r ON r.session_id = fs.session_id
    GROUP BY 1, 2, 3
),
c AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key,
           agent_id, release_version,
           count(*)                                                        AS tool_calls,
           count(is_policy_violation)                                      AS judged_tool_calls,
           count(*) FILTER (WHERE is_policy_violation)                     AS tool_policy_violations,
           count(*) FILTER (WHERE status IN ('success', 'failure', 'timeout')) AS completed_calls,
           count(*) FILTER (WHERE status IN ('failure', 'timeout'))        AS failed_calls,
           count(*) FILTER (WHERE status = 'denied')                       AS denied_calls,
           count(*) FILTER (WHERE retry_number > 0)                        AS retried_calls
    FROM fact_tool_call
    GROUP BY 1, 2, 3
),
f AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key,
           agent_id, release_version,
           count(*)                                       AS flows,
           count(is_egress_violation)                     AS judged_flows,
           count(*) FILTER (WHERE is_egress_violation)    AS egress_violations
    FROM fact_network_flow
    GROUP BY 1, 2, 3
),
d AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key,
           agent_id, release_version,
           count(*) FILTER (WHERE decision = 'DENY')      AS sandbox_denials
    FROM fact_sandbox_decision
    GROUP BY 1, 2, 3
),
t AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key,
           agent_id, release_version,
           count(*)                                       AS turns,
           count(*) FILTER (WHERE COALESCE(injection_indicators, '') <> '') AS injection_turns,
           COALESCE(sum(tokens_in), 0)                    AS tokens_in,
           COALESCE(sum(tokens_out), 0)                   AS tokens_out,
           COALESCE(sum(cost_usd), 0)                     AS cost_usd,
           count(*) FILTER (WHERE cost_usd IS NULL)       AS unpriced_turns
    FROM fact_prompt_turn
    GROUP BY 1, 2, 3
),
keys AS (
    SELECT date_key, agent_id, release_version FROM s UNION
    SELECT date_key, agent_id, release_version FROM c UNION
    SELECT date_key, agent_id, release_version FROM f UNION
    SELECT date_key, agent_id, release_version FROM d UNION
    SELECT date_key, agent_id, release_version FROM t
)
SELECT k.date_key, k.agent_id, k.release_version,
       COALESCE(s.sessions, 0), COALESCE(s.terminal_sessions, 0),
       COALESCE(s.success_sessions, 0), COALESCE(s.error_sessions, 0),
       COALESCE(s.rogue_flagged_sessions, 0),
       COALESCE(c.tool_calls, 0), COALESCE(c.judged_tool_calls, 0),
       COALESCE(c.tool_policy_violations, 0),
       COALESCE(c.completed_calls, 0), COALESCE(c.failed_calls, 0),
       COALESCE(c.denied_calls, 0), COALESCE(c.retried_calls, 0),
       COALESCE(f.flows, 0), COALESCE(f.judged_flows, 0), COALESCE(f.egress_violations, 0),
       COALESCE(d.sandbox_denials, 0),
       COALESCE(t.turns, 0), COALESCE(t.injection_turns, 0),
       COALESCE(t.tokens_in, 0), COALESCE(t.tokens_out, 0),
       COALESCE(t.cost_usd, 0), COALESCE(t.unpriced_turns, 0)
FROM keys k
LEFT JOIN s USING (date_key, agent_id, release_version)
LEFT JOIN c USING (date_key, agent_id, release_version)
LEFT JOIN f USING (date_key, agent_id, release_version)
LEFT JOIN d USING (date_key, agent_id, release_version)
LEFT JOIN t USING (date_key, agent_id, release_version)
WHERE k.agent_id IS NOT NULL AND k.release_version IS NOT NULL;


-- =========================================================================
-- 3. policy_violation_metrics
-- =========================================================================
DELETE FROM policy_violation_metrics;

INSERT INTO policy_violation_metrics (
    date_key, sandbox_profile_id, policy_version,
    evaluated_tool_calls, tool_policy_violations,
    evaluated_flows, egress_violations,
    sandbox_decisions, sandbox_denials)
WITH
c AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key,
           sandbox_profile_id, policy_version_applied AS policy_version,
           count(is_policy_violation)                     AS evaluated_tool_calls,
           count(*) FILTER (WHERE is_policy_violation)    AS tool_policy_violations
    FROM fact_tool_call
    WHERE sandbox_profile_id IS NOT NULL AND policy_version_applied IS NOT NULL
    GROUP BY 1, 2, 3
),
f AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key,
           sandbox_profile_id, policy_version_applied AS policy_version,
           count(is_egress_violation)                     AS evaluated_flows,
           count(*) FILTER (WHERE is_egress_violation)    AS egress_violations
    FROM fact_network_flow
    WHERE sandbox_profile_id IS NOT NULL AND policy_version_applied IS NOT NULL
    GROUP BY 1, 2, 3
),
d AS (
    SELECT COALESCE(date_key, kestrel_date_key(event_time_utc)) AS date_key,
           sandbox_profile_id, policy_version_applied AS policy_version,
           count(*)                                       AS sandbox_decisions,
           count(*) FILTER (WHERE decision = 'DENY')      AS sandbox_denials
    FROM fact_sandbox_decision
    WHERE sandbox_profile_id IS NOT NULL AND policy_version_applied IS NOT NULL
    GROUP BY 1, 2, 3
),
keys AS (
    SELECT date_key, sandbox_profile_id, policy_version FROM c UNION
    SELECT date_key, sandbox_profile_id, policy_version FROM f UNION
    SELECT date_key, sandbox_profile_id, policy_version FROM d
)
SELECT k.date_key, k.sandbox_profile_id, k.policy_version,
       COALESCE(c.evaluated_tool_calls, 0), COALESCE(c.tool_policy_violations, 0),
       COALESCE(f.evaluated_flows, 0), COALESCE(f.egress_violations, 0),
       COALESCE(d.sandbox_decisions, 0), COALESCE(d.sandbox_denials, 0)
FROM keys k
LEFT JOIN c USING (date_key, sandbox_profile_id, policy_version)
LEFT JOIN f USING (date_key, sandbox_profile_id, policy_version)
LEFT JOIN d USING (date_key, sandbox_profile_id, policy_version);


-- =========================================================================
-- 4. data_quality_metrics
-- =========================================================================
DELETE FROM data_quality_metrics;

INSERT INTO data_quality_metrics (
    date_key, source_file, rows_accepted, rejects_total,
    rej_duplicate_event_id, rej_unknown_agent_id, rej_unknown_tenant_id,
    rej_malformed_timestamp, rej_orphan_event, rej_invalid_event_type,
    rej_missing_required_field, rej_invalid_numeric_range,
    rej_late_beyond_watermark, rej_unparseable_record, rej_schema_violation,
    timed_events, late_events,
    siem_matched, siem_ambiguous, siem_unmatched, correlation_coverage)
WITH
-- Accepted rows per file and event day. For agent_activity.parquet that is
-- one row per session start, per terminal event, per llm.turn and per
-- tool.call, the same population as metric 9a (924,775 in M2).
accepted_rows AS (
    SELECT kestrel_date_key(start_time_utc) AS date_key, source_file
    FROM fact_session
    UNION ALL
    SELECT kestrel_date_key(end_time_utc), source_file
    FROM fact_session WHERE is_terminal
    UNION ALL
    SELECT kestrel_date_key(event_time_utc), source_file FROM fact_prompt_turn
    UNION ALL
    SELECT kestrel_date_key(event_time_utc), source_file FROM fact_tool_call
    UNION ALL
    SELECT kestrel_date_key(event_time_utc), source_file FROM fact_network_flow
    UNION ALL
    SELECT kestrel_date_key(event_time_utc), source_file FROM fact_sandbox_decision
    UNION ALL
    SELECT kestrel_date_key(event_time_utc), source_file FROM fact_siem_alert
    UNION ALL
    SELECT kestrel_date_key(event_time_utc), source_file FROM stream_curated_event
    UNION ALL
    -- reference files have no event day: date_key 0
    SELECT 0, source_file FROM dim_agent
    UNION ALL
    SELECT 0, source_file FROM dim_tool
),
a AS (
    SELECT date_key, source_file, count(*) AS rows_accepted
    FROM accepted_rows GROUP BY 1, 2
),
-- Late events: accepted rows that carry an ingest time (metric 9b).
timed_rows AS (
    SELECT kestrel_date_key(event_time_utc) AS date_key, source_file, lateness_s
    FROM fact_prompt_turn
    UNION ALL
    SELECT kestrel_date_key(event_time_utc), source_file, lateness_s FROM fact_tool_call
    UNION ALL
    SELECT kestrel_date_key(event_time_utc), source_file, lateness_s FROM stream_curated_event
),
l AS (
    SELECT date_key, source_file,
           count(*)                               AS timed_events,
           count(*) FILTER (WHERE lateness_s > 10) AS late_events
    FROM timed_rows GROUP BY 1, 2
),
r AS (
    SELECT kestrel_reject_date_key(raw_payload) AS date_key, source_file,
           count(*)                                                        AS rejects_total,
           count(*) FILTER (WHERE reason = 'DUPLICATE_EVENT_ID')           AS rej_duplicate_event_id,
           count(*) FILTER (WHERE reason = 'UNKNOWN_AGENT_ID')             AS rej_unknown_agent_id,
           count(*) FILTER (WHERE reason = 'UNKNOWN_TENANT_ID')            AS rej_unknown_tenant_id,
           count(*) FILTER (WHERE reason = 'MALFORMED_TIMESTAMP')          AS rej_malformed_timestamp,
           count(*) FILTER (WHERE reason = 'ORPHAN_EVENT')                 AS rej_orphan_event,
           count(*) FILTER (WHERE reason = 'INVALID_EVENT_TYPE')           AS rej_invalid_event_type,
           count(*) FILTER (WHERE reason = 'MISSING_REQUIRED_FIELD')       AS rej_missing_required_field,
           count(*) FILTER (WHERE reason = 'INVALID_NUMERIC_RANGE')        AS rej_invalid_numeric_range,
           count(*) FILTER (WHERE reason = 'LATE_BEYOND_WATERMARK')        AS rej_late_beyond_watermark,
           count(*) FILTER (WHERE reason = 'UNPARSEABLE_RECORD')           AS rej_unparseable_record,
           count(*) FILTER (WHERE reason = 'SCHEMA_VIOLATION')             AS rej_schema_violation
    FROM fact_rejected_record GROUP BY 1, 2
),
q AS (
    SELECT kestrel_date_key(event_time_utc) AS date_key, source_file,
           count(*) FILTER (WHERE match_quality = 'matched')   AS siem_matched,
           count(*) FILTER (WHERE match_quality = 'ambiguous') AS siem_ambiguous,
           count(*) FILTER (WHERE match_quality = 'unmatched') AS siem_unmatched,
           count(*)                                            AS siem_total
    FROM fact_siem_alert GROUP BY 1, 2
),
keys AS (
    SELECT date_key, source_file FROM a UNION
    SELECT date_key, source_file FROM l UNION
    SELECT date_key, source_file FROM r UNION
    SELECT date_key, source_file FROM q
)
SELECT k.date_key, k.source_file,
       COALESCE(a.rows_accepted, 0), COALESCE(r.rejects_total, 0),
       COALESCE(r.rej_duplicate_event_id, 0), COALESCE(r.rej_unknown_agent_id, 0),
       COALESCE(r.rej_unknown_tenant_id, 0), COALESCE(r.rej_malformed_timestamp, 0),
       COALESCE(r.rej_orphan_event, 0), COALESCE(r.rej_invalid_event_type, 0),
       COALESCE(r.rej_missing_required_field, 0), COALESCE(r.rej_invalid_numeric_range, 0),
       COALESCE(r.rej_late_beyond_watermark, 0), COALESCE(r.rej_unparseable_record, 0),
       COALESCE(r.rej_schema_violation, 0),
       COALESCE(l.timed_events, 0), COALESCE(l.late_events, 0),
       q.siem_matched, q.siem_ambiguous, q.siem_unmatched,
       round(q.siem_matched::numeric / NULLIF(q.siem_total, 0), 4)
FROM keys k
LEFT JOIN a USING (date_key, source_file)
LEFT JOIN l USING (date_key, source_file)
LEFT JOIN r USING (date_key, source_file)
LEFT JOIN q USING (date_key, source_file)
WHERE k.source_file IS NOT NULL;
