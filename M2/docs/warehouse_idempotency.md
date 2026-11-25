# Idempotent loads and the run-twice test

Milestone 2 requires loads to be *"idempotent: keyed on a declared natural key,
written with upsert or delete-then-insert-partition semantics, with a test that
runs the load twice and asserts row counts and checksums are unchanged."*

Owner: Ghaydaa (Team Lead).

## The declared natural keys

| Table | Natural key | Why |
|---|---|---|
| `fact_session` | `session_id` | one row per session |
| `fact_prompt_turn` | `event_id` | the source PK, `activity_id` without its `act:` prefix |
| `fact_tool_call` | `event_id` | same |
| `fact_rejected_record` | `(source_file, line_number)` | a refused record has no usable id of its own |

`load_facts.FACT_KEYS` holds this list, and every `ON CONFLICT` clause reads from
it, so the loader can never key on something `ddl.sql` has not made unique.

## Upsert, not delete-then-insert

The brief allows either. These tables use `INSERT ... ON CONFLICT (key) DO UPDATE`
because the facts sit behind foreign keys into six dimensions: deleting a
partition first would either fail against a constraint or leave the warehouse
half empty while the reload runs. Upsert never empties anything.

## The test

`tests/test_idempotency.py` loads, fingerprints every table, loads the identical
data again, and compares. The fingerprint is the row count plus an
order-independent md5 over every row:

```sql
SELECT count(*) AS n,
       md5(string_agg(md5(t::text), '' ORDER BY <key>)) AS h
FROM <table> t
```

A checksum is used rather than a row count alone because a row count stays the
same when a value changes. Both must match.

## Verified result

Run against PostgreSQL 16 over the full dataset, with all six dimensions
populated (`dim_date` and `dim_time` built by Mariam Hesham's
`build_dim_date` / `build_dim_time`):

```
run 1   fact_session       rows=  100,000  md5=2be44c0b7f446a5675da
        fact_prompt_turn   rows=  407,462  md5=8d5ce7773599faeb9cca
        fact_tool_call     rows=  319,361  md5=7b5bb1f51fdbc7ace79d

run 2   fact_session       rows=  100,000  md5=2be44c0b7f446a5675da
        fact_prompt_turn   rows=  407,462  md5=8d5ce7773599faeb9cca
        fact_tool_call     rows=  319,361  md5=7b5bb1f51fdbc7ace79d

IDENTICAL AFTER SECOND LOAD: True
```

Calendar keys on `fact_prompt_turn`: `date_key` 20260131 to 20260331, all 24
`time_key` values present, zero nulls.

## Why the test skips on an unloaded warehouse

Every fact carries foreign keys into `dim_tenant`, `dim_agent`, `dim_tool`,
`dim_policy`, `dim_date` and `dim_time`. A fact row cannot be inserted before
the dimension row it points at exists — the database refuses it, correctly.

So the test checks those six tables have rows and skips with a message naming
the empty ones. It is a real dependency, not a broken test: **the dimension
loaders have to run before the fact loaders.** Once they do, the test runs for
real and the result above is reproduced.

## One trap worth recording

`CREATE TABLE IF NOT EXISTS` does nothing to a table that already exists, so a
database built from an earlier `ddl.sql` silently stays behind while the file
looks correct — and the loader fails with `column ... does not exist`. The
**SCHEMA UPDATES** section at the bottom of `ddl.sql` is `ADD COLUMN IF NOT
EXISTS` for every column added since, plus `DO` blocks for the new constraints.
Re-applying `ddl.sql` brings an old database up to date; nobody has to drop
theirs. Add a line there whenever you add a column.
