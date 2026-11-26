# Kestrel – Milestone 2: Contracts, Warehouse, Storage, Kafka, Spark

Team: **Ghaydaa** (Team Lead), **Mariam Hesham**, **Mariam Nehad**.

Milestone 2 builds on the Milestone 1 cleaning module: contracts at every door, a PostgreSQL star
schema, a live Kafka feed, and the analysis redone in Spark. `M1/` is finished and is not edited.

> Status: complete (26 Nov). Sections 1, 4, 5, 6 and 7 below, in order, rebuild everything from a
> clean clone: warehouse, storage, the ten Spark analyses, the eleven metrics, and the Kafka stream.

---

## 1. Run it from a clean clone

**You need:** Git, Python 3.11+, Java 17+ (for Spark), and Docker Desktop (running).
On Windows, run everything inside WSL Ubuntu (Spark does not run well on native Windows),
or use the `spark` container (section 6).

```bash
git clone https://github.com/ghaydaa003/triplicateentry_agents.git
cd triplicateentry_agents/M2

python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

**Raw data.** Unzip the telemetry pack (the file name may differ, e.g. `dataset.zip`) into `data/raw/`.
If the files land in a sub-folder, move them up so the 11 files sit **directly** in `data/raw/`:
```bash
unzip "<path>/dataset_project.zip" -d data/raw
mv data/raw/kestrel-telemetry-pack-v1/* data/raw/ && rmdir data/raw/kestrel-telemetry-pack-v1
# any other folder name:  for d in data/raw/*/; do mv "$d"* data/raw/ && rmdir "$d"; done
ls data/raw        # 11 files, including stream_events.json and incident_labels.csv
```

**Services** (Postgres, Adminer, Kafka, and the three Kafka topics):
```bash
docker compose up -d
docker compose ps                 # postgres + kafka (healthy), kafka-init exited (0)
docker compose logs kafka-init    # lists the three topics
```

**Milestone 1 cleaning** (rebuilds `data/interim/` and `data/curated/`, about 1 minute):
```bash
python run_pipeline.py
```

**Adminer:** http://localhost:8080 — System `PostgreSQL`, Server `postgres`, user / password / database `kestrel`.

---

## 2. Services and connections

| Service | From your machine | From another container |
|---|---|---|
| PostgreSQL | `localhost:5432` | `postgres:5432` |
| Kafka | `localhost:9092` | `kafka:29092` |
| Adminer | http://localhost:8080 | – |

`kestrel/common.py` reads `DATABASE_URL` and `KAFKA_BOOTSTRAP` from the environment and falls
back to the `localhost` addresses above.

Kafka topics (Dataset Description, Appendix B), created automatically by `kafka-init`:

| Topic | Partitions | Key |
|---|---:|---|
| `kestrel.agent.events` (raw) | 3 | `session_id` |
| `kestrel.agent.events.curated` | 1 | `session_id` |
| `kestrel.agent.events.rejected` | 1 | `session_id` |

To start from empty (database and topics): `docker compose down -v` then `docker compose up -d`.

---

## 3. Code layout and owners

| Path | What it does | Owner |
|---|---|---|
| `kestrel/common.py` | M1 helpers + reject Enum, constants, topics, `PUBLISH_FIELDS` | Ghaydaa |
| `kestrel/*.py` (activity, network, policy, …) | Milestone 1 cleaning modules, copied unchanged | as in M1 |
| `run_pipeline.py` | Milestone 1 pipeline, copied unchanged | Ghaydaa |
| `kestrel/contracts/` | Pydantic models, Pandera zone schemas, quarantine writer | Ghaydaa |
| `kestrel/warehouse/ddl.sql`, `load_facts.py` | Star schema; session, prompt-turn, tool-call, rejected facts | Ghaydaa |
| `kestrel/warehouse/load_dims.py` | The six dimensions | Mariam Hesham |
| `kestrel/warehouse/load_security_facts.py` | Network-flow, sandbox-decision, SIEM-alert facts | Mariam Nehad |
| `kestrel/storage/` | Partitioned Parquet, CSV benchmark, DuckDB policy flatten (`duckdb_policies.py`), DuckDB lake queries (`duckdb_queries.py` + `.sql`), source catalogue | Mariam Hesham |
| `kestrel/stream/` | Kafka producer and consumer (+ bonus windows) | Mariam Nehad |
| `docs/bonus_window_check.md` | Bonus (+1): DF 4's window version checked against a non-window version | Ghaydaa |
| `kestrel/spark/` | Ten analyses, eleven metrics, explain() notes | all three |
| `tests/` | Broken-input demo, run-twice idempotency test, no-free-text-on-stream test | Ghaydaa / Nehad |

**Git:** one branch per person (`ghaydaa/warehouse`, `hesham/dims`, `nehad/stream`), merged into
`main` every evening. Only edit your own files; ask before changing `common.py` or `ddl.sql`.

---

## 4. Build the warehouse

One command, from `M2/`, with the containers up:

```bash
python scripts/build_warehouse.py
```

It applies `ddl.sql`, loads the dimensions (including `dim_date`, `dim_time` and
the source-file catalogue), loads the four activity facts and the three security
facts (`fact_network_flow`, `fact_sandbox_decision`, `fact_siem_alert`), and
exports the whole warehouse to Parquet for Spark. Every step is idempotent: run
it again and the row counts do not move.

Expected on an empty database:

| Step | Rows |
|---|---|
| 2/5 dimensions | 9 entries, ending `source_file_catalogue: 11` |
| 3/5 activity facts | 100,000 / 407,462 / 319,361 / 13,591 |
| 4/5 security facts | 42,308 / 183,477 / 3,754 |
| 5/5 parquet for Spark | 1,070,151 rows |

---

## 5. Analytical storage: Parquet and DuckDB

Run after the warehouse exists. Each writes under `data/` and prints its own
summary.

```bash
python -m kestrel.storage.parquet_write          # -> data/parquet/activity_by_date
python -m kestrel.storage.duckdb_queries         # SQL straight over those files
python -m kestrel.storage.benchmark_csv_vs_parquet   # size, query time, file count
```

The source-file catalogue is not a separate step: `load_dimensions()` loads it as
part of `build_warehouse.py`.

---

## 6. Spark without a local Java install

Spark does not run on native Windows: it needs a Hadoop helper (`winutils.exe`
and `hadoop.dll`) that pip does not ship, and reading a local file fails with
`UnsatisfiedLinkError: NativeIO$Windows.access0`. Use the container.

In WSL Ubuntu (or any Linux / macOS with Java 17+), the same commands also run
directly as `python -m ...` from the activated `.venv`.

**Run `detection` first.** It freezes the session predictions into the warehouse
(table `detection_predictions`), and metric 10 and `analyses_nehad` (SQL 5) read
those frozen rows rather than recomputing the rule; they stop with a clear
message if the table is missing. Scoring a rule against predictions made by the
same call would not be a measurement.

```bash
docker compose --profile spark build spark
docker compose --profile spark run --rm spark python -m kestrel.spark.detection
docker compose --profile spark run --rm spark python -m kestrel.spark.analyses_df
docker compose --profile spark run --rm spark python -m kestrel.spark.analyses_sql
docker compose --profile spark run --rm spark python -m kestrel.spark.analyses_hesham
docker compose --profile spark run --rm spark python -m kestrel.spark.analyses_nehad
docker compose --profile spark run --rm spark python scripts/explain_plan.py
docker compose --profile spark run --rm spark python scripts/write_metrics_doc.py
```

If `analyses_nehad`, `write_metrics_doc.py` or `metrics_nehad` stops with
"detection_predictions does not exist", `detection` has not been run on this database:
run `python -m kestrel.spark.detection`, then those three again.

`write_metrics_doc.py` builds `docs/metrics.md` from all three metric modules
at once, so there is no need to run `metrics`, `metrics_hesham` or
`metrics_nehad` separately unless you want one owner's rows on their own.
```bash
docker compose --profile spark run --rm spark python -m kestrel.spark.metrics
docker compose --profile spark run --rm spark python -m kestrel.spark.metrics_hesham
docker compose --profile spark run --rm spark python -m kestrel.spark.metrics_nehad
```

`WARN` lines from Spark, `FutureWarning: PySpark does not yet fully support pandas >= 3.0.0`
and `DeprecationWarning: key_serializer ...` from Kafka are expected and harmless.

---

## 7. The Kafka stream

Needs the containers up (section 1); the topics already exist (`kafka-init`). Full
write-up: `docs/streaming.md`.

```bash
python -m kestrel.stream.producer                  # ~3 min: 9,574 records + EOS, keyed by session_id
python -m kestrel.stream.consumer --fresh          # validate, dedup, route, commit after write
```

Expected: `read 9,574 records | accepted 8,929 | rejected 645 | EOS seen: True`.
Accepted rows land in `stream_curated_event`, rejects in `fact_rejected_record`
(`ingest_channel = 'stream'`), each with exactly one reason.

**Late-start test** (the producer has already finished):
```bash
python -m kestrel.stream.consumer --group late-earliest --offset-reset earliest --fresh --idle-timeout 20
python -m kestrel.stream.consumer --group late-latest   --offset-reset latest   --idle-timeout 20
python -m kestrel.stream.consumer --group late-earliest --offset-reset earliest --idle-timeout 20
```
Reads 9,574, then 0, then 0: a committed offset wins over `auto_offset_reset`.

**Bonus (+2): 60 s watermark and one-minute tenant windows:**
```bash
python -m kestrel.stream.consumer --group bonus-watermark --fresh --watermark --idle-timeout 20
```
Catches the late records (77 in our run; the exact count depends on how far apart the
three partitions are read) and writes the windows to `stream_tenant_minute`.

`docker compose down -v` empties Kafka as well: run the producer again after it.

---

## 8. Tests

With the containers up and the warehouse built (sections 1 and 4):
```bash
python -m pytest
```
Expected: 116 tests, 0 failed. A few tests need Spark/Java or the running services and are
skipped when those are missing. "PySpark does not yet fully support pandas >= 3" warnings are
harmless.
