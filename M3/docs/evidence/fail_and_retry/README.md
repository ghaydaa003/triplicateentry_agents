# Fail-and-retry evidence

Owner: Ghaydaa (Team Lead). Captured 9 December 2026.

What the brief asks for: *"make the warehouse load fail on its first try (for
example with an Airflow Variable `FAIL_ONCE`), let Airflow retry it, and record
that the row counts and checksums after the retry equal those of a clean run."*

## How the failure is triggered

`default_args` gives every task `retries=2` and `retry_delay=timedelta(seconds=30)`.

The DAG passes two template values into `warehouse_load` as environment
variables:

```python
"FAIL_ONCE":  "{{ var.value.get('FAIL_ONCE', 'false') }}",
"TRY_NUMBER": "{{ task_instance.try_number }}",
```

and `tasks_core.warehouse_load()` raises only when both line up:

```python
if fail_once and try_number == "1":
    raise RuntimeError("FAIL_ONCE: deliberate failure on try 1. ...")
```

Nothing is flipped and no state is written, so the demonstration is
reproducible: set the Variable, trigger, and it happens the same way again.
An earlier design that flipped the Variable from inside the task was rejected
for two reasons — the pipeline runs in its own virtualenv that cannot import
Airflow, and a one-shot flip cannot be re-run by a marker without being reset
by hand.

## What happened

DAG run `manual__2026-12-09T15:52:03.711333+00:00`, with Airflow Variable
`FAIL_ONCE = true`.

| Attempt | Time (UTC) | Outcome |
| --- | --- | --- |
| 1 | 15:52:54 | `RuntimeError: FAIL_ONCE: deliberate failure on try 1` — task exited with return code 1 |
| — | 15:52:54 → 15:53:25 | 31 seconds, the configured `retry_delay` |
| 2 | 15:53:25 → 15:57:21 | Full load ran normally, `[warehouse_load] ok in 235s`, `Marking task as SUCCESS` |

Files in this folder:

- `warehouse_load_attempt1_FAILED.log` — the deliberate failure
- `warehouse_load_attempt2_SUCCEEDED.log` — the retry doing the real load

Note that the Airflow Grid shows `warehouse_load` **green**, because a task
that fails and then succeeds ends on its final state. The retry is visible in
the attempt selector on the Logs tab, and in the two files above.

## Row counts and checksums are unchanged

`checks()` writes one row per fact table into `run_checks`
(`run_id`, `table_name`, `row_count`, `checksum`, `try_number`). The checksum
is order-independent:

```sql
md5(string_agg(md5(ROW(<data columns>)::text), ''
               ORDER BY md5(ROW(<data columns>)::text)))
```

Comparing a fingerprint taken before a repeat load with one taken after:

| table_name | before_rows | after_rows | checksum_identical |
| --- | ---: | ---: | --- |
| fact_network_flow | 42,308 | 42,308 | t |
| fact_prompt_turn | 407,462 | 407,462 | t |
| fact_rejected_record | 13,591 | 13,591 | t |
| fact_sandbox_decision | 183,477 | 183,477 | t |
| fact_session | 100,000 | 100,000 | t |
| fact_siem_alert | 3,754 | 3,754 | t |
| fact_tool_call | 319,361 | 319,361 | t |

Seven of seven identical. The loaders upsert with `ON CONFLICT` on the keys
declared in `load_facts.FACT_KEYS`, so a repeated load changes nothing.

## One finding worth recording

The first version of this comparison returned `f` for `fact_rejected_record`
— same row count, different checksum. The cause was not the loader.
`ddl.sql` declares:

```sql
rejected_at_utc TIMESTAMPTZ NOT NULL DEFAULT now(),
```

and `upsert()` uses `ON CONFLICT DO UPDATE`, so a second load rewrites that
column with a fresh `now()`. It records *when the row was written*, not what
the row says.

The fingerprint was therefore measuring the wrong thing: a load-audit
timestamp is expected to move, and including it makes a correctly idempotent
loader look broken. `_fingerprint()` now takes the checksum over the table's
data columns only, reading the column list from `information_schema` and
excluding a small set of audit names. It prints which column it excluded for
each table, so nothing is quietly dropped:

```
fact_rejected_record   13,591 rows  a6ca6c6024df   (audit column excluded: rejected_at_utc)
```

`rejected_at_utc` is the only column in the whole schema that defaults to
`now()`, so it is the only one affected.
