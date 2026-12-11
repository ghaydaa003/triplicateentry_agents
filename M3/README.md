# Kestrel — Milestone 3

Agent-fleet security telemetry: orchestrated, served and queryable.

Milestone 1 cleaned and correlated the telemetry; Milestone 2 modelled it into a
star schema, streamed it through Kafka and analysed it with Spark. Milestone 3
adds no new data. It does three things to what is already there:

- **Orchestration** — the whole pipeline runs as one Airflow DAG, idempotent and
  with retries.
- **A security dashboard** — Streamlit over the warehouse, for someone who has to
  decide which sessions to investigate.
- **A warehouse MCP server** — so an agent can ask the warehouse questions
  without being able to damage it.

| Who | Area |
| --- | --- |
| Ghaydaa | Orchestration: the Airflow stack, the DAG, the core tasks, idempotency and retry evidence, these instructions |
| Mariam Nehad | The `stream_analytics` task group, the MCP server and its guards, three dashboard pages, Bonus 2 |
| Mariam Hesham | The dashboard and its aggregates, `dashboard_prep`, the architecture diagram, Bonus 1 |

---

## Before you start

You need **Docker Desktop**, running, with about **8 GB of memory** available to
it and **15 GB of disk** free. Nothing else — no Python, no Java, no Postgres on
your machine. Everything runs in containers.

**The telemetry pack is not in this repository.** `data/raw/` is gitignored:
the files total about 80 MB and several are far too large for git. Put the
eleven files directly into `M3/data/raw/` before you start — directly in it, not
in a sub-folder:

```
agent_activity.parquet   agents.csv            tenants.csv
tools.csv                model_pricing.csv     sandbox_policies.json
network_flows.csv        sandbox_audit.log     siem_alerts.json
stream_events.json       incident_labels.csv
```

The `ingest` task checks for all eleven and fails with the list of any that are
missing, so you will know immediately if one is in the wrong place.

---

## Quick start

From a clean clone, three steps.

### 1. Start everything

**On Linux or WSL, run this first.** Airflow writes to `logs/`, `data/` and
`docs/`, which are bind-mounted from this folder and belong to you, not to the
container's user. Tell the containers to run as you:

```bash
cd M3
echo "AIRFLOW_UID=$(id -u)" > .env
```

Skip it on Windows and macOS: Docker Desktop handles ownership itself, and
without `.env` the stack falls back to the uid the Airflow image expects.
Without this on Linux, `airflow-scheduler` dies with
`Permission denied: '/opt/airflow/logs/scheduler'`.

```bash
docker compose up -d --build
```

**The first build takes 40–60 minutes.** Almost all of it is one step: pip has to
build a wheel for PySpark, which ships only a ~400 MB source tarball on PyPI,
and Docker Desktop is slow at that kind of disk work. It is not stuck — the
elapsed counter on the `RUN python -m venv` line keeps climbing. Do not cancel
it: that `RUN` is a single Docker layer, so stopping loses all of it.

This cost is paid once. The layer is cached afterwards and every later
`docker compose up -d --build` finishes in seconds.

Check everything came up:

```bash
docker compose ps
```

`postgres`, `kafka`, `airflow-db` and `airflow-webserver` should read *healthy*.
`airflow-init`, `kafka-init` and `kestrel-db-init` are one-shot containers: they
do their work and exit, so they are *not* in the list, which is correct.

### 2. Run the pipeline

Open **http://localhost:8081** and log in as `airflow` / `airflow`.

Under **DAGs**, unpause `kestrel_pipeline` with the toggle on the left, then
click **▶ → Trigger DAG**.

A full run takes about **20 minutes**. Watch it in the **Graph** tab; click the
`stream_analytics` box to expand it into its four tasks.

### 3. Open the dashboard

**http://localhost:8501**

Every page shows "data as of", which is the finish time of the DAG run that last
refreshed the aggregates. Before the first run it will say so rather than show
stale numbers.

---

## What is running where

| | URL | Login |
| --- | --- | --- |
| Airflow | http://localhost:8081 | `airflow` / `airflow` |
| Dashboard | http://localhost:8501 | — |
| Adminer (database browser) | http://localhost:8080 | PostgreSQL · `postgres` · `kestrel` / `kestrel` / `kestrel` |
| Postgres (warehouse) | `localhost:5432` | `kestrel` / `kestrel` |
| Kafka | `localhost:9092` | — |

**Two databases, deliberately.** `postgres` holds the Kestrel warehouse;
`airflow-db` holds Airflow's own metadata. Keeping them apart matters: Airflow's
internal tables in the warehouse would show up in the MCP server's
`list_tables` and in any query an agent writes.

---

## The DAG

```
ingest → validate → clean_integrate → warehouse_load
       → stream_analytics[ create_topics → replay_stream
                           → run_consumer → spark_analyses ]
       → metrics → dashboard_prep → checks
```

| Task | What it does |
| --- | --- |
| `ingest` | Checks the eleven raw files are present; refreshes the source-file catalogue |
| `validate` | Applies the raw-zone contract to the activity file; fails the task if the whole frame is rejected |
| `clean_integrate` | Milestone 1 cleaning and correlation → `data/interim`, `data/curated` |
| `warehouse_load` | Builds the star schema, loads dimensions, activity facts, security facts, and the Parquet copy for Spark |
| `stream_analytics.create_topics` | Recreates the three Kafka topics, so a re-run starts from a clean log |
| `stream_analytics.replay_stream` | Replays `stream_events.json` to Kafka, through to the end-of-stream record |
| `stream_analytics.run_consumer` | Validates, deduplicates and routes; writes `stream_replay_summary` |
| `stream_analytics.spark_analyses` | `detection` first — it freezes `detection_predictions` — then the Spark analyses |
| `metrics` | Rebuilds `docs/metrics.md` with all eleven metrics |
| `dashboard_prep` | Refreshes the four aggregate tables, then stamps `pipeline_run.finished_at` |
| `checks` | Runs the run-twice idempotency test, then fingerprints every fact table into `run_checks` |

### Three things worth knowing about how it is built

**No XCom.** Every task is a `BashOperator` running one subcommand of
`kestrel.orchestration.cli`. Tasks hand data to each other through files under
`data/` and tables in the warehouse. The DAG file imports no pipeline code,
which also keeps Airflow's pinned dependencies away from pandas and PySpark —
the pipeline lives in its own virtualenv at `/opt/kestrel-venv` inside the image.

**Idempotent.** Run the DAG twice and the warehouse is unchanged. The loaders
upsert with `ON CONFLICT` on the keys in `load_facts.FACT_KEYS`; the aggregates
are rebuilt rather than appended to; the stream topics are recreated before each
replay. The `checks` task proves it, and `docs/evidence/fail_and_retry/` records
a before-and-after comparison where all seven fact tables match on both row
count and checksum.

**Retries.** Every task has `retries=2` and a 30-second `retry_delay`. See
`docs/evidence/fail_and_retry/README.md` for how a deliberate failure is
triggered and what it proved.

---

## The dashboard

Seven pages, reading the aggregate tables that `dashboard_prep` refreshes, and
the facts directly where a page needs filters finer than an aggregate's grain.

| Page | The question it answers |
| --- | --- |
| Home | Fleet at a glance, and "data as of" |
| Fleet overview | Sessions, errors, duration, tokens and cost per tenant |
| Agents and versions | How behaviour differs by agent and by release version |
| Goal drift | Sessions using tools outside their task's expected categories |
| Data quality | Rejects by reason, late events, correlation coverage |
| Violations over time | Policy and egress violations, by day |
| Stream monitor | Accepted against rejected events in the last replay |
| Session timeline | One suspect session: prompt turns, tool calls, network flows and sandbox denials on a single time axis |

The session timeline is the one to look at first. It puts everything on one axis
so you can see the moment: injected content arrives, then the first violation.

---

## The MCP server

Three tools over the warehouse — `list_tables`, `describe_table`, `run_query` —
with the guards in `mcp_server/guards.py`. Full detail in
`mcp_server/README.md`. The short version:

- A **read-only PostgreSQL role** (`kestrel_ro`), so a write is refused by the
  database itself, not by Python. `sql/readonly_role.sql` is applied
  automatically by the `kestrel-db-init` service on every `docker compose up`.
- **Exactly one SELECT**, checked by a **parser** (sqlglot), not a regex, so a
  write hidden inside a CTE is caught.
- A **row cap** and a **statement timeout**.
- **Every call logged** to `mcp_server/logs/calls.jsonl`.

To see the guards refuse things, with no model involved:

```bash
docker compose exec -w /opt/kestrel airflow-scheduler \
  /opt/kestrel-venv/bin/python -m pytest -q tests/test_mcp_guards.py

docker compose exec -w /opt/kestrel airflow-scheduler \
  /opt/kestrel-venv/bin/python -m mcp_server.demo_guards
```

Both run in the container, so neither needs Python on your machine. The image
installs the MCP server's own dependencies (`mcp_server/requirements.txt`) in a
layer of its own, and `docker-compose.yml` mounts `mcp_server/` alongside the
pipeline.

The recorded output is in `docs/evidence/mcp_guard_demo.txt`, and
`docs/evidence/readonly_role_refuses_write.txt` shows the database refusing a
write to the read-only role.

---

## Evidence

### Required

| Path | What it shows |
| --- | --- |
| `docs/architecture.md` | The architecture, matching the code as it stands |
| `docs/evidence/airflow_graph_success.png` | The Graph view of a **successful run**, `stream_analytics` expanded, all eleven tasks green |
| `docs/evidence/fail_and_retry/README.md` | How the deliberate failure is triggered, what happened, and the `rejected_at_utc` finding |
| `docs/evidence/fail_and_retry/warehouse_load_attempt*.log` | Attempt 1 failing on purpose; attempt 2 succeeding after the 30-second retry delay |
| `docs/evidence/fail_and_retry/idempotency_two_dag_runs.txt` | Two complete DAG runs compared: all seven fact tables identical on row count and checksum |
| `docs/evidence/dashboard/` | Each dashboard page, the session timeline, and an empty state |
| `docs/evidence/mcp_guard_demo.txt` | `DROP TABLE`, two statements in one call, and a write inside a CTE, all refused |
| `docs/evidence/readonly_role_refuses_write.txt` | The database itself refusing a write to `kestrel_ro` |
| `docs/metrics.md` | All eleven metrics, rebuilt by the `metrics` task |

Re-run the idempotency comparison yourself at any time — it finds the two most
recent DAG runs on its own:

```bash
docker compose exec -T postgres psql -U kestrel -d kestrel < sql/idempotency_check.sql
```

### Bonus

Both bonus tasks were attempted and are complete.

| Path | What it shows |
| --- | --- |
| `bonus/agent_eval/RESULTS.md` | **Bonus 1**: a local model answering ten questions through the MCP server, with gold SQL, pass rates across three runs, one change tried and measured, and a Lab 10 failure tag on every failure |
| `bonus/agent_eval/eval_set.yaml` | The ten questions and their gold SQL |
| `bonus/agent_eval/results/` | The raw run output behind each pass rate |
| `bonus/synthetic_day/out/seed42/report.md` | **Bonus 2**: a seeded synthetic day compared with the real data, with planted rogue sessions and what the detection rule caught |
| `bonus/synthetic_day/out/seed42/` | The generated day itself, the planted sessions, and the detection results |

---

## Running one piece at a time

Any task can be run on its own, without Airflow. Useful for marking a single
stage, or for debugging.

```bash
docker compose exec airflow-scheduler \
  /opt/kestrel-venv/bin/python -m kestrel.orchestration.cli ingest
```

Swap `ingest` for any task id. To list them:

```bash
docker compose exec airflow-scheduler \
  /opt/kestrel-venv/bin/python -m kestrel.orchestration.cli --list
```

The tests:

```bash
docker compose exec -w /opt/kestrel airflow-scheduler \
  /opt/kestrel-venv/bin/python -m pytest -q
```

That is the whole suite: the Milestone 1 and 2 tests, the run-twice idempotency
test, and the MCP guard tests. Expect every test to pass and **none to be
skipped** — a skipped test here means something is not reachable, not that the
test did not apply.

### Without Docker

Everything above runs in containers and needs nothing installed. If you would
rather run the pipeline directly:

```bash
cd M3
python3.12 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
python run_pipeline.py
python scripts/build_warehouse.py
```

This still needs `postgres` and `kafka` from the compose stack, and a Java
runtime for the Spark steps. The container route avoids both.

---

## If something goes wrong

**The build times out pulling the Airflow image.** Docker Hub rate-limits
anonymous pulls per IP address, which a shared university network exhausts
quickly. Pull it on its own first — a direct pull has no deadline and shows
progress:

```bash
docker pull apache/airflow:2.10.5-python3.11
```

If that returns `toomanyrequests` or 401, `docker login` with a free account.

**On Linux or WSL, Airflow crashes with `Permission denied:
'/opt/airflow/logs/scheduler'` or `Unable to configure handler 'processor'`.**
The containers are running as a user that cannot write to the bind-mounted
folders. Create the `.env` file from the Quick start, then bring the stack up
again:

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d
```

If that is not an option, `chmod -R a+rwX logs data docs` works too.

**The webserver says `You need to initialize the database`.** The `airflow-init`
container failed and the services started against an empty metadata database.
Read why:

```bash
docker compose logs airflow-init
```

It runs with `set -e`, so it stops at the first error rather than reporting
success — the last lines name the cause. Fix that, then `docker compose up -d`.

**`ingest` fails with missing raw files.** The eleven files must sit directly in
`M3/data/raw/`, not in a sub-folder. The error lists exactly which are missing.

**`checks` reports that the idempotency test skipped.** The test skips rather
than fails when Postgres is unreachable or `M1/data/curated/canonical_activity.parquet`
is not visible — and a skip exits 0, which would be a green task that proved
nothing, so the task treats a skip as a failure. `docker-compose.yml` mounts
`../M1` read-only for exactly this reason; the usual cause is running from
somewhere the `M1/` folder is not beside `M3/`.

**A task fails on its first try and then succeeds.** Check whether the Airflow
Variable `FAIL_ONCE` is set to `true` — that is the deliberate retry
demonstration, and it should be `false` or absent for a normal run.

**Everything is slow or Spark runs out of memory.** Give Docker Desktop more
memory under Settings → Resources. Spark runs in local mode inside the Airflow
container and is the heaviest step.

---

## Stopping

```bash
docker compose stop     # keeps the data
docker compose down     # removes the containers, keeps the volumes
docker compose down -v  # removes the warehouse too; the next run rebuilds it
```
