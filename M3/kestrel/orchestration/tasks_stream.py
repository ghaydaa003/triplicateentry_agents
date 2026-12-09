"""The stream_analytics task group. Owner: Mariam Nehad.

Ghaydaa wrote these four stubs so the DAG has every box from Wednesday night.
Nehad fills the bodies; nobody else edits this file.

Each function is already wired to its Airflow task id through
kestrel/orchestration/cli.py, so filling a body is the only change needed -
the DAG does not have to be touched.

    stream_analytics.create_topics   -> create_topics()
    stream_analytics.replay_stream   -> replay_stream()
    stream_analytics.run_consumer    -> run_consumer()
    stream_analytics.spark_analyses  -> spark_analyses()

The M2 equivalents these replace, from M2/README.md sections 6 and 7:

    python -m kestrel.stream.producer
    python -m kestrel.stream.consumer --fresh
    python -m kestrel.spark.detection          <-- before the analyses
    python -m kestrel.spark.analyses_df
    python -m kestrel.spark.analyses_sql
    python -m kestrel.spark.analyses_hesham
    python -m kestrel.spark.analyses_nehad

Two notes from Ghaydaa, both worth reading before you start.

IDEMPOTENCE. The whole DAG has to be runnable twice with no change to the
warehouse. For the stream that means the replay cannot simply append: either
delete and recreate the three topics at the start of every run, or use a
consumer group named after the Airflow run id so each run reads the log from
the beginning into tables that are replaced rather than added to.

DETECTION FIRST. M2/README.md and M2/docs/detection.md are explicit that
kestrel.spark.detection must run before analyses_nehad and before metric 10:
it freezes one row per session into detection_predictions, and the scoring
reads those frozen rows rather than recomputing the rule. Scoring a rule
against predictions made by the same call would not be a measurement. If
detection has not run, analyses_nehad stops with "detection_predictions does
not exist". So either call detection first inside spark_analyses(), or split
it into its own task in the group - splitting it makes the dependency visible
in the Graph view, which is worth a mark or two on its own.
"""
from __future__ import annotations


def create_topics() -> None:
    """Create the three Appendix B topics, so a re-run starts from a clean log.

    kestrel.common has the names: TOPIC_RAW (3 partitions, keyed by
    session_id), TOPIC_CURATED and TOPIC_REJECTED (1 partition each).
    """
    raise NotImplementedError(
        "stream_analytics.create_topics - Mariam Nehad. "
        "Set KESTREL_STUB=1 to run the skeleton green until this is filled in.")


def replay_stream() -> None:
    """Replay data/raw/stream_events.json to Kafka, through to the EOS record.

    M2 equivalent: python -m kestrel.stream.producer
    Expect about 3 minutes and 9,574 records, keyed by session_id, ending with
    the control record under common.EOS_KEY.
    """
    raise NotImplementedError(
        "stream_analytics.replay_stream - Mariam Nehad. "
        "Set KESTREL_STUB=1 to run the skeleton green until this is filled in.")


def run_consumer() -> None:
    """Consume, validate, dedup and route, then write stream_replay_summary.

    M2 equivalent: python -m kestrel.stream.consumer --fresh
    Expect read 9,574 | accepted 8,929 | rejected 645 | EOS seen: True.
    Accepted rows land in stream_curated_event, rejects in
    fact_rejected_record with ingest_channel = 'stream'.

    New in M3: write one row into stream_replay_summary
    (run_id, read, accepted, rejected, by_reason, finished_at) - the stream
    monitor page reads it.
    """
    raise NotImplementedError(
        "stream_analytics.run_consumer - Mariam Nehad. "
        "Set KESTREL_STUB=1 to run the skeleton green until this is filled in.")


def spark_analyses() -> None:
    """Run detection first, then the ten Spark analyses.

    Order, from M2/README.md:
        kestrel.spark.detection        freezes detection_predictions
        kestrel.spark.analyses_df
        kestrel.spark.analyses_sql
        kestrel.spark.analyses_hesham
        kestrel.spark.analyses_nehad   reads the frozen predictions

    Spark runs in local mode inside the Airflow container, which is why
    Dockerfile.airflow installs a JRE and sets JAVA_HOME.
    """
    raise NotImplementedError(
        "stream_analytics.spark_analyses - Mariam Nehad. "
        "Set KESTREL_STUB=1 to run the skeleton green until this is filled in.")
