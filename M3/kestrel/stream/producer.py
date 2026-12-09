"""Replays stream_events.json into the raw Kafka topic.

Owner: Mariam Nehad.

- one JSON element = one Kafka message, in file order (the file is ordered by ingest_time)
- key = session_id, so every event of a session lands on the same partition and keeps its order
- fixed pace (default 50 messages per second)
- stops after publishing the EOS control record
- only the fields in PUBLISH_FIELDS are published (allowlist): stated_goal never leaves this process
- the source file and position of every record travel in Kafka headers, so a reject can point
  back at exactly which element of stream_events.json it came from

Run:  python -m kestrel.stream.producer            (publish to Kafka)
      python -m kestrel.stream.producer --dry-run  (no Kafka, just count what would be sent)
"""
from __future__ import annotations

import argparse
import json
import re
import time

from kestrel.common import EOS_KEY, KAFKA_BOOTSTRAP, PUBLISH_FIELDS, RAW_DIR, TOPIC_RAW

SOURCE_FILE = "stream_events.json"
_SESSION_RE = re.compile(r'"session_id"\s*:\s*"([^"]+)"')


def to_message(rec: dict) -> dict:
    """Project a raw record onto the allowlist.
    A field that is not listed in PUBLISH_FIELDS never leaves this process,
    so a field added to the feed later is excluded by default, not leaked by default."""
    return {k: rec.get(k) for k in PUBLISH_FIELDS if k in rec}


def unparseable_message(text: str) -> tuple[str | None, dict]:
    """Some elements of the array are broken JSON strings (cut off mid-record).
    We still publish them, so the consumer can reject them as UNPARSEABLE_RECORD
    (nothing is silently dropped). To be safe we cut the text before any
    stated_goal key, so no free text can reach the wire even in a broken record."""
    cut = text.split('"stated_goal"')[0]
    m = _SESSION_RE.search(cut)
    return (m.group(1) if m else None), {"unparseable_text": cut}


def build_messages(records: list):
    """Turn the file into (key, value, headers) tuples, stopping after EOS.
    Kept separate from the Kafka code so it can be tested without a broker."""
    for line, rec in enumerate(records, start=1):        # line = position in the array, from 1
        headers = [("source_file", SOURCE_FILE.encode()), ("source_line", str(line).encode())]
        if isinstance(rec, dict) and rec.get("event_type") == "EOS":
            yield EOS_KEY, rec, headers                    # control record: fixed key, then stop
            return
        if isinstance(rec, dict):
            yield rec.get("session_id"), to_message(rec), headers
        else:
            key, value = unparseable_message(str(rec))
            yield key, value, headers


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pace", type=int, default=50, help="messages per second")
    ap.add_argument("--dry-run", action="store_true", help="do not connect to Kafka")
    args = ap.parse_args()

    records = json.load(open(RAW_DIR / SOURCE_FILE, encoding="utf-8"))
    messages = list(build_messages(records))
    data = [m for m in messages if m[0] != EOS_KEY]
    broken = sum("unparseable_text" in m[1] for m in data)
    print(f"read {len(records):,} elements | to publish: {len(data):,} records "
          f"({broken} unparseable) + EOS")
    if args.dry_run:
        return

    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: (k or "").encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        acks="all",                      # wait until the broker has stored it
    )
    start = time.time()
    for sent, (key, value, headers) in enumerate(messages, start=1):
        producer.send(TOPIC_RAW, key=key, value=value, headers=headers)
        if sent % args.pace == 0:
            time.sleep(1)                # fixed pace
    producer.flush()                     # make sure everything really reached the broker
    print(f"published {len(data):,} records then EOS to {TOPIC_RAW} in {time.time() - start:.0f} s")


if __name__ == "__main__":
    main()
