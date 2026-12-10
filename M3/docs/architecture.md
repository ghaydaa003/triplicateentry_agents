# Kestrel M3 — architecture

Owner: Mariam Hesham. Every name below is the name used in the code: the
services in `docker-compose.yml`, the task ids in `dags/kestrel_pipeline.py`
and `kestrel/orchestration/cli.py`, the tables in `kestrel/warehouse/ddl.sql`
and `sql/*.sql`. If one of them changes, change it here too.

## 1. The system: containers and data flow

```mermaid
flowchart LR
    subgraph host["Host: the M3 folder"]
        raw[("data/raw/<br/>11 telemetry files")]
        m1[("../M1/data/curated<br/>read-only, for the idempotency test")]
        docs[["docs/metrics.md<br/>docs/evidence/"]]
        mcp["mcp_server/server.py<br/>list_tables · describe_table · run_query<br/>guards.py: one SELECT, sqlglot parser,<br/>1,000-row cap, 5 s timeout"]
        log[["mcp_server/logs/calls.jsonl"]]
        agent(["MCP client / agent"])
    end

    subgraph compose["docker compose"]
        subgraph airflow["Airflow (image: Dockerfile.airflow)"]
            web["airflow-webserver<br/>localhost:8081"]
            sched["airflow-scheduler<br/>LocalExecutor: one BashOperator per task,<br/>/opt/kestrel-venv/bin/python -m kestrel.orchestration.cli &lt;step&gt;"]
            ainit["airflow-init<br/>one-shot: db migrate, admin user"]
        end
        adb[("airflow-db<br/>Airflow metadata only")]

        kafka{{"kafka · localhost:9092<br/>kestrel.agent.events (3 partitions)<br/>kestrel.agent.events.curated<br/>kestrel.agent.events.rejected"}}
        kinit["kafka-init<br/>one-shot: creates the 3 topics"]

        pg[("postgres · localhost:5432<br/>Kestrel warehouse (volume pgdata)")]
        dbinit["kestrel-db-init<br/>one-shot: sql/m3_tables.sql,<br/>sql/readonly_role.sql (kestrel_ro)"]
        adminer["adminer<br/>localhost:8080"]

        dash["dashboard (Streamlit)<br/>localhost:8501<br/>Home + 7 pages"]
    end

    user(["Analyst"])

    raw -- "mounted at /opt/kestrel/data" --> sched
    m1 -- "mounted at /opt/M1" --> sched
    sched -- "writes" --> docs
    web --- adb
    sched --- adb
    ainit --> adb
    kinit --> kafka
    sched -- "replay_stream: produce" --> kafka
    kafka -- "run_consumer: consume" --> sched
    sched -- "load, upsert, refresh<br/>as kestrel" --> pg
    dbinit --> pg
    adminer --> pg
    dash -- "SELECT as kestrel<br/>(DATABASE_URL)" --> pg
    user --> dash
    user --> web
    agent -- "stdio" --> mcp
    mcp -- "SELECT as kestrel_ro<br/>(RO_DATABASE_URL), read-only session" --> pg
    mcp --> log
```

**Two Postgres databases, on purpose.** `postgres` is the Kestrel warehouse.
`airflow-db` holds only Airflow's own metadata, so Airflow's internal tables
never appear in the MCP server's `list_tables` or in a query an agent writes.

**The MCP server is not a compose service.** It runs from `M3/` as
`python -m mcp_server.server`, a stdio server an MCP client starts. It connects
as the read-only role `kestrel_ro`, so a write is refused by the database
itself, not only by the Python guards.

## 2. The pipeline: one Airflow DAG, `kestrel_pipeline`

```mermaid
flowchart LR
    ingest["ingest"] --> validate["validate"] --> clean["clean_integrate"] --> load["warehouse_load"]
    load --> topics
    subgraph sa["TaskGroup stream_analytics"]
        topics["create_topics"] --> replay["replay_stream"] --> consumer["run_consumer"] --> spark["spark_analyses"]
    end
    spark --> metrics["metrics"] --> prep["dashboard_prep"] --> checks["checks"]

    classDef core fill:#E8EEF9,stroke:#3B6FD8;
    classDef stream fill:#FDF1E1,stroke:#E8A33D;
    classDef dash fill:#E6F4EC,stroke:#2E9E5B;
    class ingest,validate,clean,load,metrics,checks core;
    class topics,replay,consumer,spark stream;
    class prep dash;
```

Blue: `kestrel/orchestration/tasks_core.py` (Ghaydaa). Orange:
`tasks_stream.py` (Mariam Nehad). Green: `tasks_dashboard.py` (Mariam Hesham).
Every task is `retries=2`, `retry_delay` 30 s.

| Task id | Reads | Writes |
| --- | --- | --- |
| `ingest` | `data/raw/` (fails if any of the 11 files is missing) | `source_file_catalogue` |
| `validate` | `data/raw/agent_activity.parquet` | raw-zone contract result (fails if the whole frame is rejected) |
| `clean_integrate` | `data/raw/` | `data/interim/`, `data/curated/` (M1 cleaning and correlation) |
| `warehouse_load` | `data/curated/` | dimensions `dim_*`, facts `fact_*`, `fact_rejected_record`, the Parquet copy for Spark |
| `stream_analytics.create_topics` | — | recreates the 3 Kafka topics, so a re-run starts from a clean log |
| `stream_analytics.replay_stream` | `data/raw/stream_events.json` | `kestrel.agent.events`, through the end-of-stream record |
| `stream_analytics.run_consumer` | `kestrel.agent.events` | `.curated` / `.rejected` topics, `stream_curated_event`, stream rows in `fact_rejected_record`, `stream_replay_summary` |
| `stream_analytics.spark_analyses` | warehouse + Parquet copy | `detection_predictions` (first), then the Spark analysis tables (`df1_…` to `df5_…`, `sql1_…` to `sql5_…`) |
| `metrics` | warehouse | `docs/metrics.md` (all eleven metrics) |
| `dashboard_prep` | facts, `dim_*`, `detection_predictions` | runs `sql/m3_aggregates.sql` and `sql/m3_aggregates_refresh.sql`: `tenant_risk_metrics`, `agent_daily_behaviour`, `policy_violation_metrics`, `data_quality_metrics`; then upserts `pipeline_run` (`finished_at` = "data as of") |
| `checks` | warehouse, `../M1/data/curated` | run-twice idempotency test, fingerprints of every fact table in `run_checks` |

**No XCom.** The DAG file imports no pipeline code. Each task runs one
subcommand of `kestrel.orchestration.cli` in its own virtualenv
(`/opt/kestrel-venv`, built by `Dockerfile.airflow`), and tasks hand work to
each other only through files under `data/` and tables in the warehouse.

**Idempotent.** Facts are upserted with `ON CONFLICT` on their natural keys,
the aggregates are deleted and refilled in one transaction, `pipeline_run` is
upserted on `run_id`, and the topics are recreated before each replay. Running
the DAG twice leaves every fact table identical (`sql/idempotency_check.sql`,
`docs/evidence/fail_and_retry/`).

## 3. Who reads what

```mermaid
flowchart TB
    subgraph wh["postgres: Kestrel warehouse"]
        facts[("facts: fact_session, fact_prompt_turn, fact_tool_call,<br/>fact_network_flow, fact_sandbox_decision, fact_siem_alert,<br/>fact_rejected_record, stream_curated_event")]
        dims[("dimensions: dim_tenant, dim_agent, dim_tool,<br/>dim_policy, dim_date, dim_time")]
        aggs[("aggregates: tenant_risk_metrics, agent_daily_behaviour,<br/>policy_violation_metrics, data_quality_metrics")]
        run[("pipeline_run · run_checks")]
        det[("detection_predictions · stream_replay_summary")]
    end

    prep["dashboard_prep"] -- "refills" --> aggs
    prep -- "upserts finished_at" --> run
    facts --> prep
    det --> prep

    subgraph pages["dashboard pages"]
        p1["Fleet overview"]
        p2["Agents and versions"]
        p3["Goal drift"]
        p4["Data quality"]
        p5["Violations over time"]
        p6["Stream monitor"]
        p7["Session timeline"]
    end

    aggs --> p1 & p2 & p4
    facts --> p1 & p3 & p5 & p7
    det --> p6
    run -- "data as of, on every page" --> pages
```

| Page | Owner | Reads |
| --- | --- | --- |
| Home | Hesham | `pipeline_run`, `fact_session` |
| Fleet overview | Hesham | `tenant_risk_metrics`, `dim_tenant`; duration percentiles from `fact_session` (percentiles cannot be pre-aggregated) |
| Agents and versions | Hesham | `agent_daily_behaviour` joined to `dim_agent` for the tenant |
| Goal drift | Hesham | `fact_session`, `fact_tool_call`, `dim_tool` (needs each session's tool set) |
| Data quality | Hesham | `data_quality_metrics` |
| Violations over time | Nehad | the facts directly, so tenant, agent, tool and verdict filters apply |
| Stream monitor | Nehad | the last replay of the stream |
| Session timeline | Nehad | one session across `fact_prompt_turn`, `fact_tool_call`, `fact_network_flow`, `fact_sandbox_decision` |

All pages share `dashboard/helpers.py`: one cached connection, `st.cache_data`
on every query (10 minutes), the seven sidebar filters, `build_where` with
bound parameters, a caption under each chart naming the filters it used, and
an empty state when a filter matches nothing.

## 4. Bonus work

| Folder | What it is |
| --- | --- |
| `bonus/synthetic_day/` | Bonus 2 (Nehad): a seeded, Poisson-fitted synthetic day with planted rogue sessions, run through the M2 detection rules; outputs in `out/seed42/` |
