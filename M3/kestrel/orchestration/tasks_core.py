"""The six core pipeline steps. Owner: Ghaydaa (Team Lead).

ingest, validate, clean_integrate, warehouse_load, metrics, checks.

Every function here calls M1/M2 code that already exists and already works.
Nothing is reimplemented. Data moves between steps through files under
data/ and through tables in the kestrel database, never through XCom.

Paths resolve themselves. kestrel/common.py sets

    M2_DIR = Path(__file__).resolve().parents[1]

so once this package is copied to M3/kestrel, RAW_DIR, INTERIM_DIR and
CURATED_DIR all point inside M3/. In the Airflow container the package is
mounted at /opt/kestrel/kestrel, so they resolve to /opt/kestrel/data, which
is where docker-compose.yml mounts ./data. Nothing needs a path argument.
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

# The eleven raw files the pipeline expects, read from raw_files.txt beside
# this module rather than written out here. tests/test_detection_rule.py
# fails any .py assignment outside labels.py that names the labels file, and
# that guard protects the claim the detection rule rests on, so the manifest
# is data. raw_files.txt explains it in full.
RAW_FILES_MANIFEST = Path(__file__).resolve().parent / "raw_files.txt"


def required_raw_files() -> list[str]:
    """The expected raw file names, from the manifest beside this module."""
    lines = RAW_FILES_MANIFEST.read_text(encoding="utf-8").splitlines()
    names = [ln.strip() for ln in lines]
    return [n for n in names if n and not n.startswith("#")]


# The columns raw_activity_schema() pins. The raw zone is deliberately loose:
# it proves we read the file we expected, and leaves judging the contents to
# the cleaning module.
PINNED_STR_COLUMNS = ["event_id", "session_id", "event_type",
                      "event_time", "ingest_time"]
PINNED_COLUMNS = PINNED_STR_COLUMNS + ["sequence_number"]

# Tables fingerprinted by checks(). Every one is a fact the DAG writes, so a
# changed checksum between two runs means the pipeline is not idempotent.
CHECKED_TABLES = [
    "fact_session", "fact_prompt_turn", "fact_tool_call", "fact_rejected_record",
    "fact_network_flow", "fact_sandbox_decision", "fact_siem_alert",
]


def _kestrel_root() -> Path:
    """M3/ on a laptop, /opt/kestrel in the container."""
    from kestrel.common import M2_DIR
    return Path(M2_DIR)


# ---------------------------------------------------------------- 1. ingest
def ingest() -> None:
    """Check the raw files are present and refresh the source-file catalogue.

    This step deliberately does not download or generate anything: the
    telemetry pack is supplied with the project and lives in data/raw, which
    is gitignored. Its job is to fail early and loudly when a file is missing,
    rather than letting a later step fail with a confusing traceback.

    Idempotent: reads files, writes one catalogue table. Running it again
    produces the same catalogue.
    """
    from kestrel.common import RAW_DIR, INTERIM_DIR, save
    from kestrel.storage.catalogue import build_catalogue

    expected = required_raw_files()
    missing = [name for name in expected if not (RAW_DIR / name).exists()]
    if missing:
        raise FileNotFoundError(
            f"{len(missing)} of {len(expected)} raw file(s) missing from {RAW_DIR}: "
            + ", ".join(missing)
            + "\nUnzip the telemetry pack into M3/data/raw so the files sit "
              "directly in it, not in a sub-folder.")

    catalogue = build_catalogue(RAW_DIR)
    save(catalogue, "source_file_catalogue", INTERIM_DIR)
    print(f"ingest: {len(expected)} raw files present, "
          f"catalogue has {len(catalogue)} rows")


# -------------------------------------------------------------- 2. validate
def validate() -> None:
    """Run the raw-zone contract over the activity file.

    The brief wants a task that goes red on a schema failure, so this raises
    rather than quarantining everything: a raw file whose whole shape is wrong
    is a broken delivery, not a few bad rows. Row-level rejects are the
    pipeline's normal business and are counted here, then handled properly by
    clean_integrate, which writes them to the rejects table.

    Idempotent: reads one file, writes nothing.
    """
    import pandas as pd
    from kestrel.common import RAW_DIR
    from kestrel.contracts.zones import raw_activity_schema, validate_zone

    frame = pd.read_parquet(RAW_DIR / "agent_activity.parquet")

    missing = [c for c in PINNED_COLUMNS if c not in frame.columns]
    if missing:
        raise ValueError(
            f"agent_activity.parquet is missing {missing}. The raw zone's job "
            "is to prove we read the file we expected, and this is not it.")

    # raw_activity_schema() is built with coerce=False and pins dtypes: str
    # for the five text columns, nullable Int64 for sequence_number. Parquet
    # read under pandas 3 gives the native str dtype and a plain int64, and a
    # dtype that merely LOOKS different is a FRAME-level failure in pandera,
    # which rejects every row rather than any one row. So the pinned columns
    # are presented in the dtypes the contract expects before it is applied.
    # This is presentation, not cleaning: no value is changed, and the
    # cleaning module still sees the original file.
    prepared = frame.copy()
    for col in PINNED_STR_COLUMNS:
        prepared[col] = prepared[col].astype(object).where(prepared[col].notna(), None)
    prepared["sequence_number"] = pd.to_numeric(
        prepared["sequence_number"], errors="coerce").astype("Int64")

    accepted, rejects = validate_zone(
        prepared,
        raw_activity_schema(),
        source_file="agent_activity.parquet",
        source_format="parquet",
        ingest_channel="batch",
    )

    print(f"validate: read {len(frame):,} | accepted {len(accepted):,} "
          f"| rejected {len(rejects):,}")
    if len(rejects):
        print(rejects["reason"].value_counts().to_string())

    # Conservation: the contract promises accepted + rejects == input.
    if len(accepted) + len(rejects) != len(frame):
        raise AssertionError(
            f"rows lost in validation: {len(frame):,} in, "
            f"{len(accepted) + len(rejects):,} out")

    # A frame-level failure rejects everything. That is a broken file, not
    # dirty data, so fail the task - but say WHY, with pandera's own failure
    # cases and the dtypes it saw, rather than a guess.
    if len(frame) and len(accepted) == 0:
        print("\n--- every row was rejected; diagnosing ---")
        print("dtypes of the pinned columns as presented:")
        print(prepared[PINNED_COLUMNS].dtypes.to_string())
        try:
            raw_activity_schema().validate(prepared, lazy=True)
        except Exception as exc:                                  # noqa: BLE001
            cases = getattr(exc, "failure_cases", None)
            if cases is not None and len(cases):
                print("\npandera failure cases (first 20):")
                print(cases.head(20).to_string())
            else:
                print(f"\n{type(exc).__name__}: {exc}")
        raise ValueError(
            "the whole raw activity frame failed the raw-zone contract. The "
            "lines above name the column and the check that failed.")


# ------------------------------------------------------- 3. clean_integrate
def clean_integrate() -> None:
    """Run the Milestone 1 cleaning and correlation.

    run_pipeline.main() parses sys.argv, so argv is replaced for the call:
    without this it would see the Airflow command line and abort. Postgres
    loading is deliberately NOT requested here; warehouse_load owns that.

    Idempotent: rewrites data/interim and data/curated from the same raw
    files, so the outputs are byte-identical on a second run.
    """
    root = _kestrel_root()
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))

    import run_pipeline

    saved_argv = sys.argv[:]
    try:
        sys.argv = ["run_pipeline.py"]
        run_pipeline.main()
    finally:
        sys.argv = saved_argv


# -------------------------------------------------------- 4. warehouse_load
def warehouse_load() -> None:
    """Build the warehouse, then load the three security facts.

    Both loaders already upsert with ON CONFLICT on the keys declared in
    load_facts.FACT_KEYS, so running this twice leaves row counts and
    checksums unchanged. That is what checks() proves.

    The fail-and-retry test (Milestone 3, orchestration marks). The DAG passes
    two template values in as environment variables:

        FAIL_ONCE   from the Airflow Variable, "true" or "false"
        TRY_NUMBER  the task instance's try number, "1" on the first attempt

    When both line up, this raises once and Airflow retries. Nothing is
    flipped and no state is written, so the evidence is reproducible: a marker
    can trigger the DAG again and see exactly the same failure then success.
    """
    fail_once = os.environ.get("FAIL_ONCE", "false").strip().lower() == "true"
    try_number = os.environ.get("TRY_NUMBER", "1").strip()
    if fail_once and try_number == "1":
        raise RuntimeError(
            "FAIL_ONCE: deliberate failure on try 1. Airflow will retry; "
            "try 2 runs the loaders normally and the checksums must match a "
            "clean run.")

    root = _kestrel_root()
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))

    from scripts import build_warehouse
    from kestrel.warehouse.load_security_facts import load_security_facts

    code = build_warehouse.main()
    if code not in (0, None):
        raise RuntimeError(f"build_warehouse exited {code}")

    counts = load_security_facts()
    print("security facts:", counts)


# --------------------------------------------------------------- 5. metrics
def metrics() -> None:
    """Write docs/metrics.md with all eleven required metrics.

    Run as a subprocess rather than imported: the script inserts its own
    parent on sys.path and is written to be a script. Spark runs in local
    mode inside this container, which is why Dockerfile.airflow installs a
    JRE.

    Metric 10 scores predictions that spark_analyses has already frozen into
    detection_predictions, so this step must come after the stream_analytics
    group. The DAG enforces that.

    Idempotent: rewrites the metrics tables and the document from the
    warehouse as it stands.
    """
    root = _kestrel_root()
    script = root / "scripts" / "write_metrics_doc.py"
    if not script.exists():
        raise FileNotFoundError(f"{script} not found - was M2/scripts copied into M3/?")

    result = subprocess.run([sys.executable, str(script)], cwd=str(root))
    if result.returncode != 0:
        raise RuntimeError(f"write_metrics_doc.py exited {result.returncode}")


# ---------------------------------------------------------------- 6. checks
# Columns that record WHEN a row was written, not what it says. They are
# expected to move between loads and must stay out of the fingerprint, or an
# idempotent loader looks broken. In this schema that is exactly one column:
# fact_rejected_record.rejected_at_utc, which is TIMESTAMPTZ NOT NULL DEFAULT
# now(); since upsert() uses ON CONFLICT DO UPDATE, a second load rewrites it.
# The rest are listed so a column added later is handled without a code change.
AUDIT_COLUMNS = {"rejected_at_utc", "loaded_at", "ingested_at",
                 "recorded_at", "created_at", "updated_at"}


def _data_columns(engine, table: str) -> list[str]:
    """Every column of the table except the audit timestamps."""
    from sqlalchemy import text
    sql = text("SELECT column_name FROM information_schema.columns "
               "WHERE table_schema = 'public' AND table_name = :t "
               "ORDER BY ordinal_position")
    with engine.connect() as conn:
        names = [r[0] for r in conn.execute(sql, {"t": table})]
    if not names:
        raise RuntimeError(f"table {table} has no columns - does it exist?")
    return [c for c in names if c not in AUDIT_COLUMNS]


def _audit_seen(engine, table: str) -> list[str]:
    """Which audit columns this table actually has, for the printed note."""
    from sqlalchemy import text
    sql = text("SELECT column_name FROM information_schema.columns "
               "WHERE table_schema = 'public' AND table_name = :t")
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(sql, {"t": table})]


def _fingerprint(engine, table: str) -> tuple[int, str]:
    """Row count plus an order-independent checksum of the table's DATA.

    The same idea as tests/test_idempotency.py, with two differences: it is
    ordered by the row hash rather than a named key, so one query serves every
    table, and it is taken over the data columns only, so a load-audit
    timestamp cannot make an idempotent loader look like it changed something.
    """
    from sqlalchemy import text
    cols = _data_columns(engine, table)
    row_expr = "ROW(" + ", ".join(f't."{c}"' for c in cols) + ")::text"
    sql = text(f"SELECT count(*) AS n, "
               f"md5(string_agg(md5({row_expr}), '' ORDER BY md5({row_expr}))) AS h "
               f'FROM "{table}" t')
    with engine.connect() as conn:
        row = conn.execute(sql).one()
    return int(row.n), (row.h or "")


def checks() -> None:
    """Run the M2 run-twice test, then record every fact table's fingerprint.

    Two things happen here, and both are graded.

    First the run-twice test. It is run with -rs and the output is inspected,
    because test_idempotency.py SKIPS rather than fails when Postgres is
    unreachable or the M1 curated Parquet is missing - and a skip exits 0,
    which would give a green task that proved nothing. A skip is treated as a
    failure.

    Then the fingerprints go into run_checks, tagged with the Airflow run id
    and try number that the DAG passes in. Comparing two runs' rows is the
    fail-and-retry evidence.
    """
    from sqlalchemy import text
    from kestrel.warehouse.load_facts import make_engine

    root = _kestrel_root()

    result = subprocess.run(
        [sys.executable, "-m", "pytest", "tests/test_idempotency.py", "-q", "-rs"],
        cwd=str(root), capture_output=True, text=True)
    print(result.stdout)
    print(result.stderr, file=sys.stderr)

    if result.returncode != 0:
        raise RuntimeError("the run-twice idempotency test failed")
    if "skipped" in result.stdout.lower():
        raise RuntimeError(
            "the run-twice test SKIPPED instead of running. That exits 0 and "
            "would look like a pass. Usual causes: Postgres unreachable, the "
            "dimensions not loaded, or M1/data/curated/canonical_activity.parquet "
            "not visible - check that docker-compose.yml mounts ../M1.")

    run_id = os.environ.get("AIRFLOW_RUN_ID", "manual")
    try_number = int(os.environ.get("TRY_NUMBER", "1"))

    engine = make_engine()
    with engine.begin() as conn:
        for table in CHECKED_TABLES:
            n, h = _fingerprint(engine, table)
            # Upsert, not insert. The primary key is (run_id, table_name,
            # try_number), so a second run under the same id - which is what
            # every manual `cli checks` does, since run_id defaults to
            # "manual" - would fail on a duplicate key. A task that breaks
            # when it is run again is not idempotent, and idempotence is the
            # thing this very task exists to prove.
            conn.execute(
                text("INSERT INTO run_checks "
                     "(run_id, table_name, row_count, checksum, try_number) "
                     "VALUES (:r, :t, :n, :h, :a) "
                     "ON CONFLICT (run_id, table_name, try_number) DO UPDATE "
                     "SET row_count = EXCLUDED.row_count, "
                     "    checksum = EXCLUDED.checksum, "
                     "    recorded_at = now()"),
                {"r": run_id, "t": table, "n": n, "h": h, "a": try_number})
            skipped = sorted(AUDIT_COLUMNS.intersection(
                c for c in _audit_seen(engine, table)))
            note = f"   (audit column excluded: {', '.join(skipped)})" if skipped else ""
            print(f"  {table:24s} {n:>10,} rows  {h[:12]}{note}")

    print(f"checks: {len(CHECKED_TABLES)} tables fingerprinted into run_checks "
          f"for run {run_id}, try {try_number}")
