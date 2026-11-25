# Kestrel Milestone 2: Streaming

Owner: Mariam Nehad.

## 1. Topic layout (Dataset Description, Appendix B)

| Topic | Partitions | Key | Holds |
|---|---:|---|---|
| `kestrel.agent.events` (raw) | 3 | `session_id` | every element of `stream_events.json`, as published |
| `kestrel.agent.events.curated` | 1 | `session_id` | accepted, normalised, deduplicated records |
| `kestrel.agent.events.rejected` | 1 | `session_id` | refused records, each with exactly one enum reason |

The topics are created by the `kafka-init` service on every `docker compose up`
(`--if-not-exists`), so a clean clone recreates them from nothing.
Curated and rejected use 1 partition: they are small (under 10,000 records) and a single partition
keeps one global order, which is enough for this volume.

**Why keyed by `session_id`:** Kafka guarantees order only within a partition, and the key decides the
partition. Keying on `session_id` means every event of one session lands in the same partition and
therefore arrives in the order it was produced, which is what makes sequence-number gap detection
meaningful.

## 2. Producer (`kestrel/stream/producer.py`)

- Reads `data/raw/stream_events.json` (a JSON array ordered by `ingest_time`) and publishes one element
  per message, in file order, at a fixed pace of 50 messages per second (`--pace`).
- Stops after publishing the `EOS` control record. EOS has no `session_id`, so it gets the fixed key
  `__eos__` and is not validated as an activity event.
- `acks="all"`: a send counts only once the broker has stored it.
- The source file and the record's position in the array (from 1) travel as Kafka headers
  `source_file` / `source_line`, so a rejected record can point back at exactly which element it was.
- Broken elements (JSON cut off mid-record) are still published, as `{"unparseable_text": ...}`, so the
  consumer can reject them as `UNPARSEABLE_RECORD`. Nothing is silently dropped.

## 3. What may go on the stream

**Rule:** raw prompt or response text never goes on the stream; operational metadata and indicators only.
The producer publishes an explicit allowlist, `PUBLISH_FIELDS` in `common.py`: a field not on the list
never leaves the producer, so a field added to the feed later is excluded by default.
**Excluded field: `stated_goal`**, the only model-produced free text in the feed. Nothing is lost:
it is used by none of the eleven required metrics and none of the ten Appendix C analyses (goal drift
is computed from `expected_tool_categories` and the tool calls). The warehouse still keeps it from the
batch file. Broken records are also cut before any `stated_goal` key.
Enforced by `tests/test_stream_contains_no_free_text.py`.

## 4. Consumer (`kestrel/stream/consumer.py`)

Five jobs per message, in this order: **validate, normalise, deduplicate, route, commit.**

| Job | What it does |
|---|---|
| Validate | The shared Pydantic contract `contracts.models.validate_record` (the same door as the batch reader), plus the batch field rules from `activity.py`: required fields per event type, non-negative counts, allowed status per event type, known `(agent_id, release_version)` and `tenant_id` from the same reference files. Broken JSON → `UNPARSEABLE_RECORD`. |
| Normalise | `event_time` with `activity.parse_event_time_one` (the batch parser's twin: ISO, epoch-ms, `dd/mm/yyyy` as UTC); `ingest_time` / `finished_at` ISO only. Same safe repairs as batch: `succeeded`→`success`, leading `v` removed from versions, tool names → `tool_id`. Same quality flags (`ts_epoch_ms`, `ts_dmy_format`, `status_normalised`, `version_normalised`, `tool_id_resolved`, `late_event` when lateness > 10 s, `missing_output_tokens`). |
| Deduplicate | On `event_id`. The first copy seen is kept: one session = one partition, and a partition keeps file order, which is `ingest_time` order, so the first copy seen is the earliest `ingest_time` (the batch rule). Later copies → `DUPLICATE_EVENT_ID`. The database enforces it as well: `event_id` is the primary key of `stream_curated_event`. |
| Route | Accepted → topic `kestrel.agent.events.curated` and table `stream_curated_event`. Rejected → topic `kestrel.agent.events.rejected` and `fact_rejected_record` (`ingest_channel = 'stream'`, `source_file = 'stream_events.json'`, `line_number` = the `source_line` header). |
| Commit | The Kafka offset is committed only after the database write and the topic write have succeeded. |

**Exactly one reason.** Every check that applies is collected, then `common.pick_reason` keeps the
first in the official order, exactly as `activity.load_activity` does for the parquet.

**Why commit after the write.** If we committed first and then crashed before writing, the record
would be lost for ever (at-most-once). Committing after the write means a crash replays the
record instead (at-least-once), and that is exactly why deduplication is mandatory. A replayed
message is harmless: all writes are upserts on the natural key (`event_id` for curated rows,
`(source_file, line_number)` for rejects), and on restart the consumer reloads what it already
wrote from PostgreSQL, so a replayed line is recognised and skipped.

**Events that arrive before their session.start.** The feed is ordered by `ingest_time`, so 38
events arrive a moment before their own `session.start`. Rejecting them at once as `ORPHAN_EVENT`
would be wrong, because their start does exist. They are held back ("parked") until their start
is accepted, then judged; anything still parked at EOS becomes `ORPHAN_EVENT`. This is the batch
definition (a non-start event whose session has no accepted `session.start`). Offsets are never
committed past a parked message, so a crash cannot lose it.

**EOS.** The EOS record sits on one partition only, while the other partitions may still hold
unread messages. When EOS arrives the consumer records each partition's end offset and stops only
after every partition has been read to its end.

**Checked against batch.** `tests/test_consumer_matches_batch.py` runs the same records through the
consumer's decision logic and through the batch `load_activity`: identical outcome for all 9,506
records the batch can read, and identical quality flags on every accepted record. The 68 broken
JSON strings are the only records batch cannot read; the stream rejects them as `UNPARSEABLE_RECORD`.

### Result of one full run

| Outcome | Records |
|---|---:|
| accepted | 8,929 |
| ORPHAN_EVENT | 97 |
| INVALID_NUMERIC_RANGE | 68 |
| UNKNOWN_TENANT_ID | 68 |
| INVALID_EVENT_TYPE | 68 |
| UNKNOWN_AGENT_ID | 68 |
| UNPARSEABLE_RECORD | 68 |
| DUPLICATE_EVENT_ID | 66 |
| MISSING_REQUIRED_FIELD | 66 |
| SCHEMA_VIOLATION | 43 |
| MALFORMED_TIMESTAMP | 33 |
| **total** | **9,574** (read = accepted + rejected) |

## 5. How to run

```bash
docker compose up -d
docker compose exec -T postgres psql -U kestrel -d kestrel < kestrel/warehouse/ddl.sql   # once
python -m kestrel.stream.producer
python -m kestrel.stream.consumer --fresh
```
`--fresh` deletes earlier stream rows from the database first. Without it, a re-run with a new group
re-reads everything and skips it all as already written (the tables do not change).

## 6. The late-start test

**Test:** the producer was run to completion first (all 9,574 records and EOS on the raw topic),
and only then was the consumer started. Three runs, 20 s idle timeout each:

| Run | Consumer group | `auto_offset_reset` | Committed offset before the run? | Records read | Result |
|---|---|---|---|---:|---|
| 1 | `late-earliest` (new) | `earliest` | no | 9,574 | 8,929 accepted, 645 rejected, EOS seen |
| 2 | `late-latest` (new) | `latest` | no | 0 | waited 20 s, nothing to read, EOS not seen |
| 3 | `late-earliest` (same as run 1) | `earliest` | yes, at the end of every partition | 0 | waited 20 s, nothing to read |

**What `auto_offset_reset` did.** It only decides where a consumer group starts when that group has
no committed offset yet. In run 1 the group was new, so `earliest` started at the oldest message
still in the topic and the late consumer read the whole feed: nothing was lost by starting late,
because Kafka keeps the messages. In run 2 the group was also new, but `latest` started at the end
of the topic; everything had already been published before it, so it read nothing and just waited.
Run 3 used the same group as run 1 with `earliest` again and still read nothing: the group now had
a committed offset (at the end of each partition, committed after the writes in run 1), and **a
committed offset always wins, so the setting was ignored entirely**. To re-read from the start you
need a new group id (or delete the group's offsets); `--fresh` only empties our tables.

**What we use.** The team consumer uses `earliest`: a consumer that starts late, or restarts after a
crash with no committed offset, must still see every record. After that, the committed offsets
decide, and committing only after the write is what makes a restart continue exactly where the last
successful write ended.

## 7. BONUS: watermark and one-minute tenant windows

Switched on with `--watermark`; the core run above is unchanged without it.
Code: `kestrel/stream/windows.py`; table: `stream_tenant_minute` (in `ddl.sql`).

```bash
python -m kestrel.stream.consumer --group bonus-watermark --fresh --watermark --idle-timeout 20
```

**Watermark (60 s, on `event_time`, never `ingest_time`).** The consumer keeps the newest
`event_time` it has **accepted**, and rejects a record more than 60 s behind it as
`LATE_BEYOND_WATERMARK`. Only accepted records move it, so a broken record with a wild timestamp
cannot push it forward. Every catch is printed with how late it was. From the real run:

```
watermark caught line 122 (ev_0933714): event_time 00:10:08 is 1,067.2 s behind 00:27:55,
    the newest event_time every partition has reached (limit 60 s)
watermark caught line 1786 (ev_0931758): event_time 00:26:21 is 219.7 s behind 00:30:00, ...
```

### Result of the real run (Kafka, 3 partitions, started after the producer finished)

| Outcome | Records |
|---|---:|
| accepted | 8,852 |
| LATE_BEYOND_WATERMARK | 77 |
| all other reasons (same counts as the core run in section 4) | 645 |
| **total** | **9,574** |
| one-minute tenant windows published to `stream_tenant_minute` | 43 |

All 77 come out of the accepted records (8,929 in the core run, 8,852 here); every other reason keeps
exactly its core-run count. They are far behind, not borderline: the smallest gap in the printed
examples is 219.7 s, against a 60 s limit.

**One maximum per partition.** The consumer reads the three partitions in batches, so one partition
can be read minutes ahead of the others. With one shared maximum, every record of a slower partition
would then look late when it is not. So each partition keeps its own maximum, and the watermark
follows the **slowest** one (the usual Kafka Streams / Flink rule). There is no watermark until every
partition has delivered a record. The price is that the watermark is cautious: it never rejects an
on-time record, but when the partitions are read far apart it can let a late one through.

How many it catches depends on how far apart the partitions are read. Checked on the same feed with a
simulated broker (real database), and against the real run:

| How the partitions are read | Records caught | Also late when the file is read in order? |
|---|---:|---|
| the file in order (one partition): the reference | 102 | n/a |
| simulated: 3 partitions, 7 records at a time from each | 101 | all 101 |
| simulated: 3 partitions, 2,500 at a time from each (a backlog) | 50 | all 50 |
| **real Kafka run** (consumer started after the producer finished) | **77** | between the two simulated cases, as expected |

**Windows.** One-minute, non-overlapping windows per tenant over the accepted records, counting
events and denied tool calls (`tool.call` with status `denied`). A window is published to
`stream_tenant_minute` once the watermark has passed its end; windows still open at EOS are closed
then (`closed_by = 'eos'`).

**How the window handles late data.** A window is published only after the watermark has passed its
end, and the watermark rejects anything more than 60 s behind. So a record that would land in an
already-published window is always rejected as `LATE_BEYOND_WATERMARK`: it never changes a count
that was already published. The code asserts this, and `tests/test_windows.py` checks it. The check
runs at the moment of the decision, so an event that was parked waiting for its `session.start` and
fell behind the watermark in the meantime is rejected too, rather than reopening a closed window.

**Limitation.** The open windows live in memory. After a crash, the records written before the crash
are skipped on replay and are not counted again, so the windows open at that moment undercount.
`--fresh` rebuilds everything from the start.
