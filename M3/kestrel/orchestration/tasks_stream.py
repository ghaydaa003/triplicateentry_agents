"""The stream_analytics task group. Owner: Mariam Nehad.

Wired to Airflow by kestrel/orchestration/cli.py:

    stream_analytics.create_topics   -> create_topics()
    stream_analytics.replay_stream   -> replay_stream()
    stream_analytics.run_consumer    -> run_consumer()
    stream_analytics.spark_analyses  -> spark_analyses()

Each one calls the existing M2 code. Data moves through Kafka topics and
PostgreSQL tables only, never XCom.

IDEMPOTENCE (running the whole DAG twice leaves the warehouse unchanged)
------------------------------------------------------------------------
1. create_topics deletes and recreates the three topics, so every run replays
   into an empty log. replay_stream does the same if it finds the raw topic
   already holds messages (a retry after a half-finished replay), so a retry
   never doubles the log.
2. run_consumer uses a NEW consumer group for every attempt (the Airflow run
   id plus a short random suffix), with auto_offset_reset=earliest, so it
   always reads the whole log, including on a retry after offsets were
   committed.
3. It does NOT pass --fresh. The consumer's restore_state() reads which source
   lines are already in stream_curated_event / fact_rejected_record and skips
   them, and every write is an upsert on the natural key. So on run 2 every
   record is "already written" and the tables do not change at all.
   (--fresh would delete and re-insert the stream rejects, which gives them a
   new rejected_at_utc - fact_rejected_record is in checks(), so its checksum
   would move and the run-twice check would fail.)
4. stream_replay_summary is computed FROM THE TABLES after the consumer ends,
   not from what this run happened to write, and upserted on run_id. It
   therefore describes the stream data the warehouse holds: 8,929 accepted and
   645 rejected on every run.
5. The Spark steps write their results with if_exists="replace" (same input,
   same tables).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid

# Appendix B topic layout (M2): raw is keyed by session_id over 3 partitions.
TOPIC_PARTITIONS = {"raw": 3, "curated": 1, "rejected": 1}
EXPECTED_READ = 9_574          # records before EOS in stream_events.json


def _topics() -> dict[str, int]:
    from kestrel.common import TOPIC_CURATED, TOPIC_RAW, TOPIC_REJECTED
    return {TOPIC_RAW: TOPIC_PARTITIONS["raw"],
            TOPIC_CURATED: TOPIC_PARTITIONS["curated"],
            TOPIC_REJECTED: TOPIC_PARTITIONS["rejected"]}


def _admin():
    from kafka.admin import KafkaAdminClient
    from kestrel.common import KAFKA_BOOTSTRAP
    return KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="kestrel-m3")


def _recreate_topics(timeout_s: int = 90) -> None:
    """Delete the three topics (if present), wait until Kafka has really removed
    them, then create them again empty. Kafka deletes asynchronously, so a create
    straight after a delete can fail with TopicAlreadyExists: retry until it works."""
    from kafka.admin import NewTopic
    from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

    wanted = _topics()
    admin = _admin()
    try:
        present = [t for t in wanted if t in set(admin.list_topics())]
        if present:
            try:
                admin.delete_topics(present)
            except UnknownTopicOrPartitionError:
                pass
            print(f"deleted {present}", flush=True)

        deadline = time.time() + timeout_s
        while any(t in set(admin.list_topics()) for t in wanted):
            if time.time() > deadline:
                raise RuntimeError(f"Kafka did not delete {list(wanted)} within {timeout_s}s")
            time.sleep(1)

        todo = dict(wanted)
        while todo:
            try:
                admin.create_topics([NewTopic(name=t, num_partitions=p, replication_factor=1)
                                     for t, p in todo.items()])
                todo = {}
            except TopicAlreadyExistsError:
                todo = {t: p for t, p in todo.items() if t not in set(admin.list_topics())}
                if time.time() > deadline:
                    raise
                time.sleep(1)
        print("created " + ", ".join(f"{t} ({p} partition{'s' if p > 1 else ''})"
                                     for t, p in wanted.items()), flush=True)
    finally:
        admin.close()


def _raw_topic_message_count() -> int:
    """Messages currently in the raw topic (end offset minus beginning, per partition)."""
    from kafka import KafkaConsumer, TopicPartition
    from kestrel.common import KAFKA_BOOTSTRAP, TOPIC_RAW

    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        parts = consumer.partitions_for_topic(TOPIC_RAW) or set()
        tps = [TopicPartition(TOPIC_RAW, p) for p in parts]
        if not tps:
            return 0
        end = consumer.end_offsets(tps)
        begin = consumer.beginning_offsets(tps)
        return sum(end[tp] - begin[tp] for tp in tps)
    finally:
        consumer.close()


def _run_module(module: str, *args: str) -> None:
    """python -m <module> in this venv, from the package root; fail the task on error."""
    from kestrel.common import M2_DIR
    print(f"$ python -m {module} {' '.join(args)}".rstrip(), flush=True)
    result = subprocess.run([sys.executable, "-m", module, *args], cwd=str(M2_DIR))
    if result.returncode != 0:
        raise RuntimeError(f"{module} exited with code {result.returncode}")


# ======================================================================== tasks
def create_topics() -> None:
    """Delete and recreate the three Appendix B topics, so the replay starts from an
    empty log on every run."""
    _recreate_topics()


def replay_stream() -> None:
    """Replay data/raw/stream_events.json into the raw topic at a fixed pace,
    through to the EOS control record. M2: python -m kestrel.stream.producer"""
    leftover = _raw_topic_message_count()
    if leftover:
        print(f"raw topic already holds {leftover:,} messages (a retry after a partial "
              "replay?): recreating the topics so the log is not doubled", flush=True)
        _recreate_topics()
    pace = os.environ.get("STREAM_PACE", "50")        # messages per second, M2 default
    _run_module("kestrel.stream.producer", "--pace", pace)


def run_consumer() -> None:
    """Validate, normalise, deduplicate and route the stream with the M2 consumer,
    then write stream_replay_summary for the stream monitor page."""
    from kestrel.stream.consumer import run

    run_id = os.environ.get("AIRFLOW_RUN_ID", "manual")
    try_number = os.environ.get("TRY_NUMBER", "1")
    group = f"m3-{run_id}-try{try_number}-{uuid.uuid4().hex[:6]}"
    idle = int(os.environ.get("STREAM_IDLE_TIMEOUT", "30"))

    stats = run(group=group, offset_reset="earliest", idle_timeout_s=idle,
                fresh=False, watermark=False)
    if not stats["eos_seen"]:
        raise RuntimeError(f"consumer stopped after {idle}s idle without seeing EOS "
                           f"(read {stats['read']:,}): the replay did not finish")
    if stats["read"] != EXPECTED_READ:
        print(f"WARNING: read {stats['read']:,} records, expected {EXPECTED_READ:,}",
              flush=True)

    summary = _write_replay_summary(run_id, stats)
    print("stream_replay_summary: " + json.dumps(summary, default=str), flush=True)


def _write_replay_summary(run_id: str, stats: dict) -> dict:
    """Count what the warehouse holds for the stream and upsert one row per run."""
    from sqlalchemy import text
    from kestrel.warehouse.load_facts import make_engine

    engine = make_engine()
    with engine.begin() as conn:
        accepted = conn.execute(text("SELECT count(*) FROM stream_curated_event")).scalar_one()
        by_reason = {r.reason: int(r.n) for r in conn.execute(text(
            "SELECT reason, count(*) AS n FROM fact_rejected_record "
            "WHERE ingest_channel = 'stream' GROUP BY reason ORDER BY n DESC"))}
        rejected = sum(by_reason.values())
        row = {"run_id": run_id, "read": stats["read"], "accepted": int(accepted),
               "rejected": rejected, "by_reason": json.dumps(by_reason)}
        conn.execute(text(
            "INSERT INTO stream_replay_summary "
            "(run_id, read, accepted, rejected, by_reason, finished_at) "
            "VALUES (:run_id, :read, :accepted, :rejected, CAST(:by_reason AS jsonb), now()) "
            "ON CONFLICT (run_id) DO UPDATE SET read = EXCLUDED.read, "
            "accepted = EXCLUDED.accepted, rejected = EXCLUDED.rejected, "
            "by_reason = EXCLUDED.by_reason, finished_at = EXCLUDED.finished_at"), row)
    print(f"this run: read {stats['read']:,} | newly accepted {stats['accepted']:,} | "
          f"newly rejected {stats['rejected']:,} | already written {stats['skipped']:,}",
          flush=True)
    return {**row, "by_reason": by_reason}


def spark_analyses() -> None:
    """Detection first (it freezes detection_predictions, which analyses_nehad and
    metric 10 read), then the ten Spark analyses. Spark runs in local mode inside the
    Airflow container (Dockerfile.airflow installs the JRE)."""
    for module in ("kestrel.spark.detection",
                   "kestrel.spark.analyses_df",
                   "kestrel.spark.analyses_sql",
                   "kestrel.spark.analyses_hesham",
                   "kestrel.spark.analyses_nehad"):
        _run_module(module)
