# Kestrel – Milestone 1: Batch cleaning, canonical model and metrics

Team: **Ghaydaa** (Team Lead), **Mariam Hesham**, **Mariam Nehad**.

This project cleans the 9 Kestrel batch files (parquet, CSV, nested JSON, syslog). It rejects bad records with one reason each, combines every source into one **canonical activity table**, computes the Milestone 1 metrics, and loads the results into **PostgreSQL**.

---

## 1. Run it from a clean clone

**You need:** Git, Python 3.11+, and Docker Desktop (running).

```bash
git clone https://github.com/ghaydaa003/triplicateentry_agents.git
cd triplicateentry_agents/M1

# 1. virtual environment + packages
python -m venv .venv
#   Windows: if `python` is not found or is not 3.11+, use:  py -3.11 -m venv .venv
#   Windows:   .venv\Scripts\activate
#   Mac/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt
```

> Use `python -m pip`, not plain `pip`: on some Windows machines the `pip.exe` shortcut fails with
> `ERROR: unknown command ...\.venv\Scripts\pip.exe`.

**2. Raw data.** The zip `kestrel-telemetry-pack-v1.zip` contains one folder, `kestrel-telemetry-pack-v1/`.
The pipeline needs the files **directly** in `data/raw/` (e.g. `data/raw/agent_activity.parquet`), so move them up one level:

```powershell
# Windows (PowerShell), from the M1 folder
Expand-Archive "<path>\kestrel-telemetry-pack-v1.zip" -DestinationPath data\raw -Force
Move-Item data\raw\kestrel-telemetry-pack-v1\* data\raw\
Remove-Item data\raw\kestrel-telemetry-pack-v1
dir data\raw
```
```bash
# Mac/Linux, from the M1 folder
unzip "<path>/kestrel-telemetry-pack-v1.zip" -d data/raw
mv data/raw/kestrel-telemetry-pack-v1/* data/raw/ && rmdir data/raw/kestrel-telemetry-pack-v1
ls data/raw
```

**3. Database** (Docker Desktop must be running):
```bash
docker compose up -d postgres adminer
docker compose ps        # wait until postgres shows (healthy)
```

**4. Pipeline:** clean all sources, build the tables, load PostgreSQL:
```bash
python run_pipeline.py --load-postgres
```

To run without a database, use `python run_pipeline.py`. To run the pipeline inside Docker, use `docker compose --profile pipeline up pipeline`.

The full run takes about 2–3 minutes. To start from an empty database (e.g. when re-testing), run `docker compose down -v` first; it deletes only the loaded tables, which the pipeline rebuilds. To produce `docs/metrics.md`, run `notebooks/02_metrics.ipynb` after the pipeline.

**Adminer:** http://localhost:8080. Log in with System `PostgreSQL`, Server `postgres`, and user / password / database `kestrel`.

---

## 2. What a correct run prints

Verified by a clean-clone test (fresh clone, new virtual environment, empty database) on 18 Oct 2026: all numbers below were reproduced exactly.

Every source is checked for conservation: **read = accepted + rejected**.

| Source | Accepted | Rejected |
|---|---:|---:|
| agent_activity.parquet | 924,775 | 12,977 |
| network_flows.csv | 42,308 | 84 |
| sandbox_audit.log | 183,477 | 528 |
| siem_alerts.json | 3,754 | 0 |
| tools.csv / agents.csv | 17 / 21 | 1 / 1 |
| tenants.csv / model_pricing.csv / sandbox_policies.json | 6 / 5 / 10 | 0 |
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
