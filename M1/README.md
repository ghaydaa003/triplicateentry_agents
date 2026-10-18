# Kestrel – Milestone 1: Batch cleaning, canonical model and metrics

Team: **Ghaydaa** (Team Lead), **Mariam Hesham**, **Mariam Nehad**.

This project cleans the 9 Kestrel batch files (parquet, CSV, nested JSON, syslog). It rejects bad records with one reason each, combines every source into one **canonical activity table**, computes the Milestone 1 metrics, and loads the results into **PostgreSQL**.

---

## 1. Run it from a clean clone

**You need:** Git, Python 3.11+, and Docker Desktop (running).

```bash
git clone <this repo>
cd M1

# 1. virtual environment + packages
python -m venv .venv
#   Windows:   .venv\Scripts\activate
#   Mac/Linux: source .venv/bin/activate
pip install -r requirements.txt

# 2. raw data: unzip kestrel-telemetry-pack-v1.zip so the files sit directly in data/raw/
#    (data/raw/agent_activity.parquet, data/raw/agents.csv, ...)

# 3. database
docker compose up -d postgres adminer

# 4. pipeline: clean all sources, build the tables, load PostgreSQL
python run_pipeline.py --load-postgres
```

To run without a database, use `python run_pipeline.py`. To run the pipeline inside Docker, use `docker compose --profile pipeline up pipeline`.

The full run takes about 2–3 minutes. To produce `docs/metrics.md`, run `notebooks/02_metrics.ipynb` after the pipeline.

**Adminer:** http://localhost:8080. Log in with System `PostgreSQL`, Server `postgres`, and user / password / database `kestrel`.

---

## 2. What a correct run prints

Every source is checked for conservation: **read = accepted + rejected**.

| Source | Accepted | Rejected |
|---|---:|---:|
| agent_activity.parquet | 924,775 | 12,977 |
| network_flows.csv | 42,308 | 84 |
| sandbox_audit.log | 183,477 | 528 |
| siem_alerts.json | 3,754 | 0 |
| reference files + policies | see run output | 2 |
| **All sources** | | **13,591** of 1,167,964 read (1.16%) |

- `canonical_activity`: **1,154,314 rows**. The activity_id is unique across all sources.
- `rejects`: **13,591 rows**. Each row has exactly one enum reason.
- PostgreSQL: 10 tables. After writing, each table's row count is checked inside the database.

---

## 3. Outputs

| Output | Where |
|---|---|
| Canonical activity table | `data/curated/canonical_activity.parquet` and PostgreSQL `canonical_activity` |
| Rejects table | `data/curated/rejects.parquet` and PostgreSQL `rejects` |
| Sessions, dim_agent (Type-2), tenants, tools, model_pricing, policy_versions / tools / egress | `data/interim/` and PostgreSQL |
| Cleaned flows, sandbox log, SIEM + matches | `data/interim/` |

`data/raw/` and `data/interim/` are not committed (see `.gitignore`). Both are rebuilt by the pipeline.

---

## 4. Documentation

| Document | Contents |
|---|---|
| `docs/dq_findings.md` | Every data-quality problem: how it was detected, the decision, and the row count (IDs L-, H-, N-) |
| `docs/data_dictionary.md` | Every table and column, and all cleaning policies |
| `docs/metrics.md` | Metrics 1, 2, 8 and 9, each with the policy behind its numbers |
| `docs/parts/*.md` | Each member's own findings and policies |
| `notebooks/01a–01c_*.ipynb` | Profiling of each source (the evidence behind the findings) |
| `notebooks/02_metrics.ipynb` | Computes the metrics and writes `docs/metrics.md` |

### Headline metrics
| Metric | Value |
|---|---|
| Terminal sessions | 97,952 |
| Success / error rate | 92.51% / 7.49% |
| Session duration p50 / p95 | 17.646 s / 39.56 s |
| Trace completeness | 95.88% |
| SIEM correlation coverage (window ±60 s) | 64.86% (97.28% excluding external source IPs) |
| Rejected-record rate (all sources) | 1.16% |
| Late-event rate (agent activity, > 10 s) | 1.5% |

---

## 5. Code layout and owners

| File | What it does | Owner |
|---|---|---|
| `run_pipeline.py` | Runs everything in order | Ghaydaa |
| `kestrel/common.py` | Shared paths, rejection reasons in priority order, canonical columns, UTC parsing | Ghaydaa |
| `kestrel/activity.py` | Cleans agent_activity: 5 time formats, dedup, repairs, rejects, flags | Ghaydaa |
| `kestrel/sessions.py` | One row per session: terminal, trace-complete, duration | Ghaydaa |
| `kestrel/metrics.py` | Metrics 1, 2, 8, 9 (Appendix A definitions) | Ghaydaa |
| `kestrel/canonical.py` | Builds the canonical and rejects tables | Ghaydaa |
| `kestrel/reference.py` | Tenants, agents (Type-2 dim_agent), tools, model pricing | Mariam Hesham |
| `kestrel/policy.py` | Policy versions by validity window, tool and egress violations | Mariam Hesham |
| `kestrel/pricing.py` | Cost per LLM turn (missing tokens → null cost) | Mariam Hesham |
| `kestrel/load_postgres.py` | Loads PostgreSQL and checks row counts | Mariam Hesham |
| `kestrel/network.py` | Network flows | Mariam Nehad |
| `kestrel/sandbox_log.py` | Parses the sandbox syslog, fixes the +2 h host clock | Mariam Nehad |
| `kestrel/siem.py`, `kestrel/correlate.py` | SIEM alerts, and alert ↔ flow correlation | Mariam Nehad |

### Key policies (full list in `docs/data_dictionary.md`)
- **Time:** all timestamps are normalised to UTC. Epoch-ms and day-first formats are repaired and flagged. Impossible or unparseable times are rejected.
- **Dedup:** on `event_id`, keeping the earliest `ingest_time`. Later copies are rejected as `DUPLICATE_EVENT_ID`.
- **One reason per reject**, chosen in the official priority order. `ORPHAN_EVENT` is decided last.
- **Repair vs reject:** a value is repaired (and flagged in `quality_flags`) only when its meaning is certain: `succeeded`→`success`, a leading `v` in versions, and tool-name aliases. Anything else is rejected.
- **Late events** (> 10 s) are kept and flagged `late_event`. The watermark rule applies only in Milestone 2.
