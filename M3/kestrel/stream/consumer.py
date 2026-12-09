"""Kafka consumer: validate -> normalise -> deduplicate -> route -> commit.

Owner: Mariam Nehad.

Reads kestrel.agent.events and, for every message:
  1. VALIDATE   with the shared Pydantic contract (contracts.models.validate_record)
                plus the same field rules the batch pipeline uses (activity.py)
  2. NORMALISE  timestamps to UTC (activity.parse_event_time_one, the batch parser's twin),
                and the same safe repairs as batch: 'succeeded'->'success', leading 'v' in
                versions, tool names -> tool_id
  3. DEDUPLICATE on event_id: the first copy seen is the earliest ingest_time (one session =
                one partition = file order), later copies are DUPLICATE_EVENT_ID
  4. ROUTE      accepted -> curated topic + stream_curated_event table
                rejected -> rejected topic + fact_rejected_record, with exactly ONE reason
  5. COMMIT     the Kafka offset only AFTER the writes succeeded (at-least-once)

The decisions are made by StreamJudge, which has no Kafka or database code, so it can be
tested on the plain file (tests/test_consumer_matches_batch.py).

Run:  python -m kestrel.stream.consumer                       (team group, earliest)
      python -m kestrel.stream.consumer --fresh               (empty the stream tables first)
      python -m kestrel.stream.consumer --group test-latest --offset-reset latest --idle-timeout 30
      python -m kestrel.stream.consumer --fresh --watermark   (BONUS: 60 s watermark +
                                                               1-minute windows, see windows.py)
"""
from __future__ import annotations

import argparse
import json
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone

from kestrel.activity import (ALLOWED_STATUS, NON_NEGATIVE, REJECT_DETAIL, REQUIRED_ALL,
                              REQUIRED_BY_TYPE, SHAPE_QUALITY_FLAG, VALID_EVENT_TYPES,
                              parse_event_time_one)
from kestrel.common import (CONSUMER_GROUP, DATABASE_URL, EOS_KEY, KAFKA_BOOTSTRAP,
                            LATE_THRESHOLD_S, RAW_DIR, TOPIC_CURATED, TOPIC_RAW,
                            TOPIC_REJECTED, RejectReason, pick_reason)
from kestrel.contracts.models import validate_record

SOURCE_FILE = "stream_events.json"
SOURCE_FORMAT = "json"

# Reasons that are decided BEFORE ORPHAN_EVENT in the official order. If one of these
# applies we can reject at once; otherwise ORPHAN might still win (it outranks the rest).
BEFORE_ORPHAN = {"DUPLICATE_EVENT_ID", "UNKNOWN_AGENT_ID", "UNKNOWN_TENANT_ID",
                 "MALFORMED_TIMESTAMP"}

DETAIL = dict(REJECT_DETAIL,
              UNPARSEABLE_RECORD="message is not a complete JSON object (cut off mid-record)")


# =====================================================================================
# 1. Small helpers
# =====================================================================================
def parse_iso_one(value) -> datetime | None:
    """ingest_time / finished_at only use the ISO shape (same as activity.parse_iso)."""
    if value is None:
        return None
    t, shape = parse_event_time_one(value)
    return t if shape == "iso" else None


def norm_version(v):
    """'v2.2.0' -> '2.2.0', same rule as activity._norm_version (L-18)."""
    return re.sub(r"^[vV]", "", str(v).strip()) if v is not None else None


def load_reference_sets():
    """Known (agent_id, version) pairs, tenants and the tool-name map, from the same
    reference files and the same loaders the batch pipeline uses."""
    from kestrel import reference
    from kestrel.activity import known_agent_versions, tool_name_to_id
    tenants, _ = reference.load_tenants(RAW_DIR / "tenants.csv")
    tools, _ = reference.load_tools(RAW_DIR / "tools.csv")
    agents, _ = reference.load_agents(RAW_DIR / "agents.csv",
                                      known_tenants=tenants["tenant_id"])
    return (known_agent_versions(agents), set(tenants["tenant_id"].astype(str)),
            tool_name_to_id(tools))


# =====================================================================================
# 2. The judge: decides accept / reject for each record, no Kafka, no database
# =====================================================================================
class StreamJudge:
    """Holds the state a stream needs, and decides one record at a time.

    State:
      seen_event_ids       every event_id already seen (for DUPLICATE_EVENT_ID)
      sessions_with_start  sessions whose session.start was ACCEPTED (for ORPHAN_EVENT)
      parked               events whose session.start has not arrived YET

    Why parking: the feed is ordered by ingest_time, so a few events arrive a moment
    before their own session.start. Rejecting them at once as ORPHAN_EVENT would be
    wrong (their start does exist). So they wait; when the start is accepted they are
    judged again, and anything still waiting at EOS becomes ORPHAN_EVENT. This gives
    the same answer as the batch rule "no accepted session.start in the whole input".
    """

    def __init__(self, agent_pairs, tenant_ids, tool_map, watermark=None, windows=None):
        self.agent_pairs = agent_pairs
        self.tenant_ids = tenant_ids
        self.tool_map = tool_map
        self.seen_event_ids: set[str] = set()
        self.sessions_with_start: set[str] = set()
        self.parked: dict[str, list] = defaultdict(list)   # session_id -> [(item, reasons)]
        # BONUS (kestrel/stream/windows.py). None = off, the core pipeline.
        self.watermark = watermark
        self.windows = windows

    # ---- the checks -------------------------------------------------------------
    def _repair(self, rec: dict) -> tuple[dict, list[str]]:
        """Safe repairs, identical to the batch pipeline. Returns (record, quality flags)."""
        rec, flags = dict(rec), []
        if rec.get("status") == "succeeded":                                    # L-05
            rec["status"] = "success"
            flags.append("status_normalised")
            if rec.get("error_class") is not None:
                flags.append("status_conflict")                                 # L-15
        if rec.get("release_version") is not None:                              # L-18
            v = norm_version(rec["release_version"])
            if v != rec["release_version"]:
                flags.append("version_normalised")
            rec["release_version"] = v
        tid = rec.get("tool_id")                                                # L-20
        if tid is not None and self.tool_map.get(tid, tid) != tid:
            rec["tool_id"] = self.tool_map[tid]
            flags.append("tool_id_resolved")
        return rec, flags

    def _reasons(self, rec: dict) -> tuple[list[str], dict]:
        """Every reason that applies to this record (except ORPHAN_EVENT, decided later),
        plus the parsed times. Mirrors the reason columns in activity.load_activity."""
        found: list[str] = []
        etype = rec.get("event_type")

        eid = rec.get("event_id")
        if eid is not None and eid in self.seen_event_ids:
            found.append("DUPLICATE_EVENT_ID")
        if (str(rec.get("agent_id")), str(rec.get("release_version"))) not in self.agent_pairs:
            found.append("UNKNOWN_AGENT_ID")
        if str(rec.get("tenant_id")) not in self.tenant_ids:
            found.append("UNKNOWN_TENANT_ID")

        event_t, shape = parse_event_time_one(rec.get("event_time"))
        ingest_t = parse_iso_one(rec.get("ingest_time"))
        finished_t = parse_iso_one(rec.get("finished_at"))
        if (event_t is None or ingest_t is None
                or (rec.get("finished_at") is not None and finished_t is None)):
            found.append("MALFORMED_TIMESTAMP")

        if etype not in VALID_EVENT_TYPES:
            found.append("INVALID_EVENT_TYPE")
        required = REQUIRED_ALL + REQUIRED_BY_TYPE.get(etype, [])
        if any(rec.get(c) is None for c in required):
            found.append("MISSING_REQUIRED_FIELD")
        nums = [rec.get(c) for c in NON_NEGATIVE]
        seq = rec.get("sequence_number")
        if any(isinstance(n, (int, float)) and n < 0 for n in nums) or (
                isinstance(seq, (int, float)) and seq < 1):
            found.append("INVALID_NUMERIC_RANGE")
        if (etype in VALID_EVENT_TYPES and rec.get("status") is not None
                and rec["status"] not in ALLOWED_STATUS[etype]):
            found.append("SCHEMA_VIOLATION")

        # the shared Pydantic contract: the same door as the batch reader
        _, model_reason = validate_record(rec)
        if model_reason is not None:
            found.append(model_reason.value)

        times = {"event_time_utc": event_t, "ingest_time_utc": ingest_t,
                 "finished_at_utc": finished_t, "shape": shape}
        return found, times

    # ---- the decision -----------------------------------------------------------
    def judge(self, item: dict) -> list[dict]:
        """Decide one message. item = {"value": dict | None, "text": str | None,
        "line": int, ...}. Returns a list of decisions (usually one; accepting a
        session.start can also release events that were parked waiting for it)."""
        out = self._judge(item)
        self._after(out)
        return out

    def _after(self, decisions: list[dict]) -> None:
        """BONUS only: accepted records move the watermark and fill the windows;
        a record the watermark rejected is logged with how late it was."""
        if self.watermark is None:
            return
        for d in decisions:
            if d["decision"] == "accepted":
                self.watermark.observe(d["row"]["event_time_utc"], d["item"].get("partition", 0))
                if self.windows is not None:
                    self.windows.add(d["row"])
            elif d["reason"] == "LATE_BEYOND_WATERMARK":
                t = d["item"]["times"]["event_time_utc"]
                c = self.watermark.record_catch(d["item"]["line"], d["row"]["record_key"], t)
                if len(self.watermark.caught) <= 5:                 # show the first few
                    print(f"  watermark caught line {c['line']} ({c['event_id']}): event_time "
                          f"{t:%H:%M:%S} is {c['behind_s']:,.1f} s behind {c['max_event_time_utc']:%H:%M:%S}, "
                          f"the newest event_time every partition has reached (limit "
                          f"{self.watermark.delay.seconds} s)", flush=True)

    def _judge(self, item: dict) -> list[dict]:
        if item.get("value") is None:                       # broken JSON
            return [self._reject(item, "UNPARSEABLE_RECORD")]

        rec, flags = self._repair(item["value"])
        reasons, times = self._reasons(rec)
        if rec.get("event_id") is not None:
            self.seen_event_ids.add(rec["event_id"])       # every copy counts, like batch
        item = dict(item, record=rec, flags=flags, times=times)

        if any(r in BEFORE_ORPHAN for r in reasons):       # these outrank ORPHAN_EVENT
            return [self._reject(item, pick_reason(reasons))]

        sid = rec.get("session_id")
        if rec.get("event_type") != "session.start" and sid not in self.sessions_with_start:
            self.parked[sid].append((item, reasons))       # wait for its start
            return []

        out = [self._finalise(item, reasons)]
        if rec.get("event_type") == "session.start" and not reasons:
            self.sessions_with_start.add(sid)              # an ACCEPTED start
            for p_item, p_reasons in self.parked.pop(sid, []):
                out.append(self._finalise(p_item, p_reasons))
        return out

    def finish(self) -> list[dict]:
        """At EOS: everything still waiting never got an accepted start -> ORPHAN_EVENT."""
        out = [self._reject(item, "ORPHAN_EVENT")
               for waiting in self.parked.values() for item, _ in waiting]
        self.parked.clear()
        return out

    def parked_lines(self) -> list[dict]:
        return [item for waiting in self.parked.values() for item, _ in waiting]

    # ---- building the outputs ---------------------------------------------------
    def _finalise(self, item, reasons) -> dict:
        # BONUS: checked HERE, at the moment of the decision, not on arrival: an event
        # parked waiting for its start may have fallen behind the watermark meanwhile,
        # and accepting it then would change a window that is already published.
        t = item["times"]["event_time_utc"]
        if self.watermark is not None and t is not None and self.watermark.is_too_late(t):
            reasons = reasons + ["LATE_BEYOND_WATERMARK"]
        if reasons:
            return self._reject(item, pick_reason(reasons))
        return self._accept(item)

    @staticmethod
    def _reject(item, reason: str) -> dict:
        assert reason in RejectReason.__members__, reason
        value = item.get("value")
        key = value.get("event_id") if isinstance(value, dict) else None
        if key is None and item.get("text"):
            m = re.search(r'"event_id"\s*:\s*"([^"]+)"', item["text"])
            key = m.group(1) if m else None
        return {"decision": "rejected", "item": item, "reason": reason, "row": {
            "source_file": SOURCE_FILE, "source_format": SOURCE_FORMAT,
            "line_number": item["line"], "record_key": key, "reason": reason,
            "detail": DETAIL.get(reason, ""),
            "raw_payload": json.dumps(value if value is not None else item.get("text")),
            "ingest_channel": "stream"}}

    @staticmethod
    def _accept(item) -> dict:
        rec, t = item["record"], item["times"]
        flags = list(item["flags"])
        if t["shape"] in SHAPE_QUALITY_FLAG:
            flags.insert(0, SHAPE_QUALITY_FLAG[t["shape"]])
        lateness = (t["ingest_time_utc"] - t["event_time_utc"]).total_seconds()
        if lateness > LATE_THRESHOLD_S:
            flags.append("late_event")                                          # L-25
        if rec["event_type"] == "llm.turn" and rec.get("output_tokens") is None:
            flags.append("missing_output_tokens")                               # L-14
        row = {c: rec.get(c) for c in CURATED_FIELDS}
        row.update(event_time_utc=t["event_time_utc"], ingest_time_utc=t["ingest_time_utc"],
                   finished_at_utc=t["finished_at_utc"], lateness_s=lateness,
                   quality_flags="|".join(flags) or None,
                   source_file=SOURCE_FILE, source_line=item["line"],
                   kafka_partition=item.get("partition"), kafka_offset=item.get("offset"))
        return {"decision": "accepted", "item": item, "row": row}


# =====================================================================================
# 3. The curated table (one row per accepted stream event)
#    Defined in kestrel/warehouse/ddl.sql as stream_curated_event (PK event_id,
#    UNIQUE (source_file, source_line)). These are the columns the consumer fills.
# =====================================================================================
CURATED_FIELDS = [
    "event_id", "session_id", "tenant_id", "agent_id", "release_version",
    "sandbox_instance_id", "event_type", "status", "sequence_number", "latency_ms",
    "turn_index", "model_id", "content_source", "finish_reason", "injection_indicators",
    "input_tokens", "output_tokens", "tool_id", "tool_version", "retry_number",
    "error_class", "target_resource", "bytes_out", "task_id", "task_category",
    "expected_tool_categories",
]


REJECT_COLS = ["source_file", "source_format", "line_number", "record_key", "reason",
               "detail", "raw_payload", "ingest_channel"]


# =====================================================================================
# 4. Database (idempotent writes) and Kafka glue
# =====================================================================================
class Store:
    """Writes decisions to PostgreSQL. Every write is an upsert on the natural key, so a
    message replayed after a crash (at-least-once) changes nothing."""

    def __init__(self, url: str = DATABASE_URL, windows: bool = False):
        import psycopg2
        self.conn = psycopg2.connect(url.replace("postgresql+psycopg2://", "postgresql://"))
        needed = ["stream_curated_event", "fact_rejected_record"]       # all in ddl.sql
        if windows:
            needed.append("stream_tenant_minute")
        with self.conn, self.conn.cursor() as cur:
            for table in needed:
                cur.execute("SELECT to_regclass(%s)", (table,))
                if cur.fetchone()[0] is None:
                    raise SystemExit(f"{table} does not exist: apply ddl.sql first "
                                     "(see docs/streaming.md, 'How to run').")

    def wipe_stream_rows(self):
        with self.conn, self.conn.cursor() as cur:
            cur.execute("TRUNCATE stream_curated_event")
            cur.execute("DELETE FROM fact_rejected_record WHERE ingest_channel = 'stream'")
            cur.execute("SELECT to_regclass('stream_tenant_minute')")
            if cur.fetchone()[0] is not None:
                cur.execute("TRUNCATE stream_tenant_minute")

    def write_windows(self, rows: list[dict]):
        """BONUS: published one-minute windows, upserted on (tenant_id, window_start_utc)."""
        if not rows:
            return
        from psycopg2.extras import execute_values
        cols = ["tenant_id", "window_start_utc", "window_end_utc", "event_count",
                "denied_tool_calls", "closed_by"]
        with self.conn, self.conn.cursor() as cur:
            execute_values(cur, f"INSERT INTO stream_tenant_minute ({','.join(cols)}) VALUES %s "
                                "ON CONFLICT (tenant_id, window_start_utc) DO UPDATE SET "
                                "window_end_utc = EXCLUDED.window_end_utc, "
                                "event_count = EXCLUDED.event_count, "
                                "denied_tool_calls = EXCLUDED.denied_tool_calls, "
                                "closed_by = EXCLUDED.closed_by",
                           [[r[c] for c in cols] for r in rows])

    def restore_state(self, judge: StreamJudge) -> set[int]:
        """After a restart, rebuild what the judge already knew, and return the source
        lines that were already written (a replayed message is then skipped)."""
        with self.conn.cursor() as cur:
            cur.execute("SELECT event_id, session_id, event_type, source_line "
                        "FROM stream_curated_event")
            done = set()
            for eid, sid, etype, line in cur.fetchall():
                judge.seen_event_ids.add(eid)
                if etype == "session.start":
                    judge.sessions_with_start.add(sid)
                done.add(line)
            cur.execute("SELECT record_key, line_number FROM fact_rejected_record "
                        "WHERE ingest_channel = 'stream'")
            for key, line in cur.fetchall():
                if key:
                    judge.seen_event_ids.add(key)
                done.add(line)
        return done

    def write(self, decisions: list[dict]):
        from psycopg2.extras import execute_values
        acc = [d["row"] for d in decisions if d["decision"] == "accepted"]
        rej = [d["row"] for d in decisions if d["decision"] == "rejected"]
        with self.conn, self.conn.cursor() as cur:            # one transaction
            if acc:
                cols = list(acc[0])
                execute_values(cur, f"INSERT INTO stream_curated_event ({','.join(cols)}) "
                                    f"VALUES %s ON CONFLICT (event_id) DO NOTHING",
                               [[r[c] for c in cols] for r in acc])
            if rej:
                execute_values(cur, f"INSERT INTO fact_rejected_record ({','.join(REJECT_COLS)}) "
                                    "VALUES %s ON CONFLICT (source_file, line_number) DO UPDATE SET "
                                    "reason = EXCLUDED.reason, detail = EXCLUDED.detail, "
                                    "record_key = EXCLUDED.record_key, "
                                    "raw_payload = EXCLUDED.raw_payload, "
                                    "ingest_channel = EXCLUDED.ingest_channel",
                               [[r[c] for c in REJECT_COLS] for r in rej])


def decode(msg) -> dict:
    """Kafka message -> item for the judge. Broken JSON gives value=None."""
    headers = {k: v.decode() for k, v in (msg.headers or [])}
    item = {"line": int(headers.get("source_line", -1)), "partition": msg.partition,
            "offset": msg.offset, "key": msg.key.decode() if msg.key else None,
            "value": None, "text": None}
    try:
        value = json.loads(msg.value.decode())
    except (ValueError, UnicodeDecodeError):
        item["text"] = msg.value.decode(errors="replace")
        return item
    if isinstance(value, dict) and "unparseable_text" in value:
        item["text"] = value["unparseable_text"]
    elif isinstance(value, dict):
        item["value"] = value
    else:
        item["text"] = json.dumps(value)
    return item


def to_wire(decision: dict) -> tuple[str | None, bytes]:
    """What goes on the curated / rejected topic (metadata only, never free text)."""
    row = decision["row"]
    key = decision["item"].get("key")
    safe = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in row.items()}
    return key, json.dumps(safe).encode()


def run(group: str, offset_reset: str, idle_timeout_s: int, fresh: bool,
        watermark: bool = False) -> dict:
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.structs import OffsetAndMetadata

    wm = windows = None
    if watermark:                                       # BONUS
        from kestrel.stream.windows import TumblingWindows, Watermark
        n_parts = len(KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
                      .partitions_for_topic(TOPIC_RAW) or {0})
        wm, windows = Watermark(partitions=n_parts), TumblingWindows()
    judge = StreamJudge(*load_reference_sets(), watermark=wm, windows=windows)
    store = Store(windows=watermark)
    if fresh:
        store.wipe_stream_rows()
    already_done = store.restore_state(judge)

    consumer = KafkaConsumer(
        TOPIC_RAW, bootstrap_servers=KAFKA_BOOTSTRAP, group_id=group,
        enable_auto_commit=False,               # we commit ourselves, AFTER the write
        auto_offset_reset=offset_reset,         # only used when the group has no offset yet
        consumer_timeout_ms=idle_timeout_s * 1000)
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all",
                             key_serializer=lambda k: (k or "").encode())

    counts, read, skipped = Counter(), 0, 0
    processed = defaultdict(lambda: -1)        # partition -> highest offset handled
    eos_targets = None                         # partition -> end offset, once EOS is seen
    n_windows = [0]                            # BONUS: windows published so far

    def commit():
        """Commit, per partition, up to (not past) the oldest message still parked:
        a parked message is not written yet, so a crash must replay it."""
        waiting = defaultdict(list)
        for it in judge.parked_lines():
            waiting[it["partition"]].append(it["offset"])
        offsets = {}
        for p, last in processed.items():
            nxt = min(waiting[p]) if waiting[p] else last + 1
            offsets[TopicPartition(TOPIC_RAW, p)] = OffsetAndMetadata(nxt, "", -1)
        if offsets:
            consumer.commit(offsets)

    def route(decisions):
        if not decisions:
            return
        store.write(decisions)                                 # 1. database
        for d in decisions:                                    # 2. topics
            key, value = to_wire(d)
            topic = TOPIC_CURATED if d["decision"] == "accepted" else TOPIC_REJECTED
            producer.send(topic, key=key, value=value)
            counts[d["reason"] if d["decision"] == "rejected" else "accepted"] += 1
        producer.flush()
        if windows is not None:                                # BONUS: publish closed windows
            published = windows.close_ready(wm.current)
            store.write_windows(published)
            n_windows[0] += len(published)

    for msg in consumer:
        processed[msg.partition] = max(processed[msg.partition], msg.offset)
        if msg.key == EOS_KEY.encode():
            # EOS sits on ONE partition; the others may still hold unread messages,
            # so remember where each partition ends and stop only when all are read.
            eos_targets = {tp.partition: off for tp, off in
                           consumer.end_offsets(list(consumer.assignment())).items()}
        else:
            read += 1
            item = decode(msg)
            if item["line"] in already_done:
                skipped += 1                                   # replay of a written record
            else:
                route(judge.judge(item))
        commit()                                               # 3. AFTER the writes
        if eos_targets and all(processed[p] + 1 >= end for p, end in eos_targets.items()):
            route(judge.finish())                              # still waiting -> ORPHAN
            if windows is not None:                            # BONUS: stream over
                last = windows.close_all()
                store.write_windows(last)
                n_windows[0] += len(last)
            commit()
            break

    rejected = sum(v for k, v in counts.items() if k != "accepted")
    print(f"group={group} auto_offset_reset={offset_reset} | read {read:,} records "
          f"(skipped {skipped:,} already written) | accepted {counts['accepted']:,} "
          f"| rejected {rejected:,} | EOS seen: {eos_targets is not None}")
    for reason, n in sorted(counts.items(), key=lambda kv: -kv[1]):
        if reason != "accepted":
            print(f"  {reason:<24}{n:>6,}")
    if wm is not None:
        print(f"watermark (60 s on event_time): caught {len(wm.caught):,} records | "
              f"one-minute tenant windows published: {n_windows[0]:,} -> stream_tenant_minute")
    if eos_targets is not None:
        assert read == counts["accepted"] + rejected + skipped, "records lost or doubled!"
    consumer.close()
    producer.close()
    # M3: return the run's numbers so the Airflow task can check EOS and log them
    return {"group": group, "read": read, "skipped": skipped,
            "accepted": counts["accepted"], "rejected": rejected,
            "by_reason": {k: v for k, v in counts.items() if k != "accepted"},
            "eos_seen": eos_targets is not None}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", default=CONSUMER_GROUP)
    ap.add_argument("--offset-reset", choices=["earliest", "latest"], default="earliest")
    ap.add_argument("--idle-timeout", type=int, default=60,
                    help="stop after this many seconds with no new message")
    ap.add_argument("--fresh", action="store_true",
                    help="delete earlier stream rows from the database first")
    ap.add_argument("--watermark", action="store_true",
                    help="BONUS: 60 s watermark on event_time + 1-minute windows per tenant")
    a = ap.parse_args()
    run(a.group, a.offset_reset, a.idle_timeout, a.fresh, a.watermark)


if __name__ == "__main__":
    main()
