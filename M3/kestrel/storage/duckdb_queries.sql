-- DuckDB queries over the partitioned Parquet files. Owner: Mariam Hesham.
-- Paths are relative to M2/ (run with storage/duckdb_queries.run_queries, or from M2/).
-- Needs data/parquet/activity_by_date/ (written by storage/parquet_write.write_partitioned).

-- setup: one view over all 61 day-folders, event_date comes from the folder names
CREATE OR REPLACE VIEW activity AS
SELECT * FROM read_parquet('data/parquet/activity_by_date/**/*.parquet', hive_partitioning = true);

-- Q1 one week, rows per day and activity type (reads only 7 of the 61 folders)
SELECT event_date, activity_type, count(*) AS n
FROM activity
WHERE event_date BETWEEN '2026-03-09' AND '2026-03-15'
GROUP BY event_date, activity_type
ORDER BY event_date, activity_type;

-- Q2 LLM cost and tokens per tenant over the whole period
SELECT tenant_id,
       count(*)                AS prompt_turns,
       sum(tokens_in)          AS tokens_in,
       sum(tokens_out)         AS tokens_out,
       round(sum(cost_usd), 2) AS cost_usd,
       count(*) FILTER (WHERE cost_usd IS NULL) AS turns_without_cost
FROM activity
WHERE activity_type = 'prompt_turn'
GROUP BY tenant_id
ORDER BY cost_usd DESC;

-- Q3 tool-call policy violations per day, three states (unknown = no policy in force)
SELECT event_date,
       count(*) FILTER (WHERE is_policy_violation)            AS violations,
       count(*) FILTER (WHERE NOT is_policy_violation)        AS compliant,
       count(*) FILTER (WHERE is_policy_violation IS NULL)    AS unknown,
       count(*)                                               AS tool_calls
FROM activity
WHERE activity_type = 'tool_call'
GROUP BY event_date
ORDER BY event_date;

-- Q4 proof of partition pruning: DuckDB reports how many files it actually read
EXPLAIN ANALYZE
SELECT count(*) FROM activity WHERE event_date = '2026-03-14';