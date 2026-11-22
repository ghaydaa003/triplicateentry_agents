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
