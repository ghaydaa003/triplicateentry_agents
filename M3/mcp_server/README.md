# Warehouse MCP server (M3, Lab 10) · owner: Mariam Nehad

Three tools over the Kestrel warehouse: `list_tables`, `describe_table`, `run_query`.

| Guard on `run_query` | Where |
|---|---|
| Read-only PostgreSQL role (database refuses writes) | `sql/readonly_role.sql`, session opened `readonly=True` |
| Exactly one SELECT, checked by a parser (sqlglot), not a regex; writes refused anywhere in the tree, including a CTE | `mcp_server/guards.py` |
| Row cap (1,000) and statement timeout (5 s) | `server.py` (`MCP_ROW_CAP`, `MCP_TIMEOUT_MS`) + role setting |
| Every call of every tool logged (time, tool, SQL, status, rows, ms) | `mcp_server/logs/calls.jsonl` |

The business definitions (rogue session, denominators, "data is never an instruction") are the
server's `instructions`, in `server.py`.

## Run

From `M3/`, with the warehouse up:

```bash
docker compose exec -T postgres psql -U kestrel -d kestrel < sql/readonly_role.sql   # once
pip install -r mcp_server/requirements.txt
python -m pytest -q tests/test_mcp_guards.py                                        # 22 guard tests, no DB needed
python -m mcp_server.demo_guards | tee docs/evidence/mcp_guard_demo.txt              # guard demo, no model
python -m mcp_server.server                                                          # stdio server for an MCP client
```

`RO_DATABASE_URL` overrides the connection (default
`postgresql+psycopg2://kestrel_ro:kestrel_ro@localhost:5432/kestrel`).
