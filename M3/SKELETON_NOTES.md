# M3 skeleton — what's in here and what to do with it

Nothing has been committed. Unzip this into `M3/` after you've run Mariam's
Step 1.1 copy commands, then commit it yourself from the VS Code terminal.

## Files

| File | Owner | Notes |
|---|---|---|
| `dags/kestrel_pipeline.py` | Ghaydaa | 11 tasks, `stream_analytics` TaskGroup, retries, FAIL_ONCE wiring |
| `kestrel/orchestration/cli.py` | Ghaydaa | One subcommand per task id |
| `kestrel/orchestration/tasks_core.py` | Ghaydaa | Your 5 steps + `checks`, **already written against the real M2 functions** |
| `kestrel/orchestration/tasks_stream.py` | Nehad | 4 stubs with notes |
| `kestrel/orchestration/tasks_dashboard.py` | Hesham | 1 stub with notes |
| `kestrel/orchestration/__init__.py` | Ghaydaa | — |
| `Dockerfile.airflow` | Ghaydaa | Airflow 2.10.5 + JRE 17 + the pipeline venv |
| `docker-compose.yml` | Ghaydaa | M2 services + Airflow + `kestrel-db-init` |
| `sql/m3_tables.sql` | Ghaydaa | `pipeline_run`, `run_checks`, `stream_replay_summary` |

## Tonight, in order

```bash
cd ~/csen1095/triplicateentry_agents
git switch main && git pull
git switch -c ghaydaa/m3-airflow

mkdir M3 && cp -r M2/kestrel M2/tests M2/scripts M2/requirements.txt M2/.gitignore M3/
cp M2/run_pipeline.py M2/pytest.ini M3/
mkdir -p M3/dags M3/sql M3/dashboard/pages M3/mcp_server/logs M3/bonus \
         M3/docs/evidence M3/data/raw

# unzip this pack into M3/ (it will merge into kestrel/orchestration)

cd M3
cp -r ../M2/data/raw/. data/raw/     # or unzip the telemetry pack here

docker compose up -d --build          # first build ~5-10 min
```

Then open http://localhost:8081, log in as `airflow` / `airflow`.

**To get all boxes green tonight**, set one Airflow Variable in
Admin → Variables:

```
KESTREL_STUB = 1
```

Every step then prints its name and succeeds. Trigger `kestrel_pipeline`,
screenshot the Graph view with `stream_analytics` expanded, push, tell the
group. Delete the Variable on Thursday when the real bodies go in.

## Three things I changed from the guide, and why

**1. `FAIL_ONCE` doesn't flip anything.** The guide flips the Variable from
inside the task, but the venv can't import Airflow. Instead the DAG passes
both the Variable and `{{ task_instance.try_number }}` in as environment
variables, and `warehouse_load()` raises only when `FAIL_ONCE == "true"` *and*
`TRY_NUMBER == "1"`. No state is written, so the evidence is reproducible —
a marker can trigger it again and get the same failure then success.

**2. `checks()` treats a skip as a failure.** `tests/test_idempotency.py`
*skips* when Postgres is unreachable or the M1 curated Parquet is missing, and
a skip exits 0. Bare `pytest` would have given you a green task that proved
nothing — and that's where a chunk of the 12 orchestration marks lives. It now
runs with `-rs` and raises if the output contains `skipped`.

**3. `docker-compose.yml` mounts `../M1:/opt/M1:ro`.** This is what makes the
point above actually work. `kestrel/common.py` sets
`M1_CURATED_DIR = <package parent>/../M1/data/curated`, which inside the
container is `/opt/M1/data/curated`. Without the mount, every idempotency test
silently skips. `M1/data/curated/canonical_activity.parquet` is committed
(34 MB), so the mount is all that's needed.

## Smaller things worth knowing

- **Paths need no arguments.** `common.py` sets `M2_DIR = parents[1]`, so once
  the package sits in `M3/kestrel` everything resolves inside `M3/`. In the
  container it resolves to `/opt/kestrel`, which is where `./data` is mounted.
- **Two databases.** `postgres` is the warehouse, `airflow-db` is Airflow's
  metadata. Keeping them apart matters: Airflow's tables in the kestrel
  database would show up in the MCP server's `list_tables`.
- **The dashboard service is behind a profile** so `docker compose up` doesn't
  fail before Hesham writes `dashboard/Dockerfile`. Drop the `profiles:` line
  once it exists.
- **`load_postgres.py` isn't broken.** Line 51 already reads
  `os.environ.get("DATABASE_URL", LOCAL_URL)`, so the env var already wins in
  containers. Tidying it is cosmetic — not a tonight job.

## Tell the group

- Nehad: `detection` must run before the analyses (`M2/README.md`,
  `M2/docs/detection.md`). Either call it first inside `spark_analyses()`, or
  split it into its own task in the group — splitting makes the dependency
  visible in the Graph view.
- Hesham: the four aggregate tables are real TODOs at
  `M2/kestrel/warehouse/ddl.sql` lines 616–619. Put their DDL in a file you
  own, not in `sql/m3_tables.sql`, so we never edit the same file.
