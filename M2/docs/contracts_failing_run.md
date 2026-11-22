# The deliberate failing run

Milestone 2 asks us to *"show the pipeline failing on a deliberately broken
input"*. This is that evidence.

Owner: Ghaydaa (Team Lead).

## What the broken input is

`tests/fixtures/broken_activity.json` — 20 records, committed to the repo so
the run is reproducible. Twelve are valid. Eight are damaged, each in a
different way, so that each of eight different reject reasons is exercised
exactly once.

Reproduce it with:

```bash
pytest tests/test_broken_input.py -v -o addopts=
```

## Result

```
accepted 12 | rejected 8 | total 20 of 20

 line_number record_key                 reason
          13    ev_0013    MALFORMED_TIMESTAMP
          14    ev_0014 MISSING_REQUIRED_FIELD
          15    ev_0015  INVALID_NUMERIC_RANGE
          16    ev_0016     INVALID_EVENT_TYPE
          17    ev_0017       SCHEMA_VIOLATION
          18    ev_0012     DUPLICATE_EVENT_ID
          19    ev_0019       UNKNOWN_AGENT_ID
          20    ev_0020           ORPHAN_EVENT
```

Nothing was silently dropped: 12 accepted + 8 rejected = 20 received.

## What each break is, and which layer caught it

| Line | How it was broken | Reason | Caught by |
|---|---|---|---|
| 13 | `event_time` = `"not-a-time"` | `MALFORMED_TIMESTAMP` | batch — `parse_event_time_one` |
| 14 | `session_id` = `null` | `MISSING_REQUIRED_FIELD` | Pydantic |
| 15 | `sequence_number` = `0`, must be ≥ 1 | `INVALID_NUMERIC_RANGE` | Pydantic |
| 16 | `event_type` = `"llm.chat"` | `INVALID_EVENT_TYPE` | Pydantic — discriminator |
| 17 | an undeclared column with a real value | `SCHEMA_VIOLATION` | Pydantic — `extra="forbid"` |
| 18 | `ev_0012` published a second time | `DUPLICATE_EVENT_ID` | batch — needs every record |
| 19 | `agent_id` = `"ag_ghost"` | `UNKNOWN_AGENT_ID` | batch — needs `dim_agent` |
| 20 | session `ss_9999` has no `session.start` | `ORPHAN_EVENT` | batch — needs every record |

## Why there are two layers

A single record cannot know that its `event_id` appeared earlier in the file,
or that its session never started. Four of the eight reasons above are only
visible with the whole batch in hand, or with the dimension keys loaded. So:

- **`contracts/models.py` → `validate_record()`** judges one record. It runs at
  the file reader and again on every Kafka message.
- **`contracts/quarantine.py` → `validate_batch()`** adds the checks that need
  more than the record: timestamp parsing, duplicates, orphans, and foreign
  keys that must resolve.

The timestamp case is worth stating plainly, because it looks like an
oversight and is not: the Pydantic model deliberately checks only that
`event_time` is *present*. Parsing belongs to `activity.parse_event_time`,
which knows the three shapes this platform exports (ISO-8601, epoch
milliseconds, and day-first `dd/mm/yyyy`). Duplicating that knowledge inside
the model would be a second copy to drift. So `"not-a-time"` passes the model
and is refused one step later.

## Exactly one reason

The brief allows one reason per rejected record, chosen by the documented
precedence order in `common.REASON_PRECEDENCE`. Where a record trips more than
one check, `pick_reason` resolves it and the others are recorded in the
`detail` column rather than thrown away.

Line 18 shows this: `ev_0012` is both a duplicate *and*, being a repeat of an
accepted record, otherwise valid. It is reported as `DUPLICATE_EVENT_ID`,
which sits first in the precedence order.

## What the rejects carry

Every row in `fact_rejected_record` keeps its `source_file`, its
`line_number`, its `record_key` where it has one, and the complete
`raw_payload` as JSON. The test asserts each payload still parses, so a
rejected record can always be inspected or replayed.
