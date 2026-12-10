-- Idempotency check: does running the whole DAG twice change the warehouse?
-- Owner: Ghaydaa (Team Lead).
--
-- The `checks` task writes one row per fact table into run_checks on every DAG
-- run: the row count, and a checksum over the table's data columns taken in a
-- row-order-independent way. Audit columns are excluded on purpose - see
-- kestrel/orchestration/tasks_core.py, AUDIT_COLUMNS - because a column that
-- records WHEN a row was written is expected to move and would make a
-- correctly idempotent loader look broken.
--
-- This query finds the two most recent DAG runs by itself, so there is nothing
-- to paste in. Run it from M3/ with the stack up:
--
--     Get-Content sql/idempotency_check.sql | docker compose exec -T postgres psql -U kestrel -d kestrel     # PowerShell
--     docker compose exec -T postgres psql -U kestrel -d kestrel < sql/idempotency_check.sql                 # bash
--
-- Every row of the last column must read `t`. A single `f` means the pipeline
-- is not idempotent and the cause has to be found before submitting.

WITH two_runs AS (
    -- Airflow run ids look like manual__2026-12-10T11:35:18.442976+00:00.
    -- Fingerprints taken by hand (run_id 'manual', 'idem_before', ...) are
    -- deliberately excluded so this always compares two real DAG runs.
    SELECT   run_id, max(recorded_at) AS finished
    FROM     run_checks
    WHERE    run_id LIKE 'manual!_!_%' ESCAPE '!'
    GROUP BY run_id
    ORDER BY finished DESC
    LIMIT    2
),
newer AS (SELECT run_id FROM two_runs ORDER BY finished DESC LIMIT 1),
older AS (SELECT run_id FROM two_runs ORDER BY finished ASC  LIMIT 1)
SELECT
    a.table_name,
    a.row_count                  AS first_run_rows,
    b.row_count                  AS second_run_rows,
    (a.row_count = b.row_count)  AS rows_identical,
    (a.checksum  = b.checksum)   AS checksum_identical
FROM       run_checks a
JOIN       run_checks b USING (table_name)
WHERE      a.run_id = (SELECT run_id FROM older)
  AND      b.run_id = (SELECT run_id FROM newer)
ORDER BY   a.table_name;

-- Which two runs were compared, so the output above is self-describing.
SELECT   run_id, min(recorded_at) AS recorded_at, count(*) AS tables
FROM     run_checks
WHERE    run_id LIKE 'manual!_!_%' ESCAPE '!'
GROUP BY run_id
ORDER BY recorded_at DESC
LIMIT    2;
