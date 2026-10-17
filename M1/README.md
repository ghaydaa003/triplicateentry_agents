# Kestrel - Milestone 1

## Run from a clean clone
1. Install Git, Python 3.11+, Docker Desktop.
2. `cd M1`
3. Create a virtual environment and install packages:
   - Windows: `python -m venv .venv` then `.venv\Scripts\activate`
   - Mac/Linux: `python3 -m venv .venv` then `source .venv/bin/activate`
   - `pip install -r requirements.txt`
4. Unzip `kestrel-telemetry-pack-v1.zip` into `M1/data/raw/` (the 11 files sit directly in that folder).
5. Start the database: `docker compose up -d postgres adminer`
6. Adminer: http://localhost:8080 (System PostgreSQL, Server `postgres`, user/password/database `kestrel`).
7. Run the pipeline: `python run_pipeline.py --load-postgres`
   (or inside Docker: `docker compose --profile pipeline up pipeline`)

Outputs: `data/curated/canonical_activity.parquet`, `data/curated/rejects.parquet`.
Docs: `docs/data_dictionary.md`, `docs/dq_findings.md`, `docs/metrics.md`.
