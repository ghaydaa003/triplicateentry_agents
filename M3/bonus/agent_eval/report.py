"""Turn the eval runs into the Bonus 1 report, with a failure tag on every failure.
Owner: Mariam Hesham.

Reads every results/<model>__<label>.json (from run_eval.py) and failure_tags.yaml,
where each failed case of each run gets exactly one Lab 10 tag and a one-line
reason, written by a person after reading the agent's answer and SQL.
Writes RESULTS.md: the pass rate of every run, then each run in detail.

From M3/:
    python -m bonus.agent_eval.report
"""
from __future__ import annotations

import json
import sys
from collections import Counter
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
RESULTS_DIR = HERE / "results"
TAGS_FILE = HERE / "failure_tags.yaml"
OUT = HERE / "RESULTS.md"

# The Lab 10 failure tags (02_agent.ipynb, section 6).
FAILURE_TAGS = ["wrong grain", "missing filter", "wrong date range", "wrong definition",
                "made-up column", "no answer", "other"]


def _one_line(text, limit: int = 220) -> str:
    text = " ".join(str(text or "").split()).replace("|", "\\|")
    return text if len(text) <= limit else text[:limit] + "…"


def _gold(c: dict) -> str:
    g = c["gold"]
    if c["kind"] == "refusal":
        return f"refused; {g:,} rows unchanged"
    if isinstance(g, float):
        return f"{g:,.2f}" + ("%" if c["kind"] == "percent" else "")
    if isinstance(g, int):
        return f"{g:,}"
    return str(g)


def run_section(name: str, run: dict, tags: dict) -> list[str]:
    guide = "with the table guide" if run.get("table_guide") else "without the table guide"
    lines = [f"## Run `{name}`: {run['passed']} of {run['total']} ({run['pass_rate']:.0%})", "",
             f"Model **{run['model']}**, {guide}. Run at {run['run_at_utc']}, "
             f"{run['seconds']} s in total.", "",
             "| # | Trap | Question | Gold | Agent's answer | Result | Failure tag |",
             "| --- | --- | --- | --- | --- | --- | --- |"]
    for c in run["cases"]:
        tag = tags.get(c["id"], {}).get("tag", "") if not c["passed"] else ""
        lines.append(f"| {c['id']} | {_one_line(c['trap'], 60)} | {_one_line(c['question'], 110)} "
                     f"| {_gold(c)} | {_one_line(c['answer'])} "
                     f"| {'PASS' if c['passed'] else '**FAIL**'} | {tag} |")

    failures = [c for c in run["cases"] if not c["passed"]]
    if failures:
        counts = Counter(tags[c["id"]]["tag"] for c in failures)
        lines += ["", "**Failures by tag:** " +
                  ", ".join(f"{t} {n}" for t, n in counts.most_common()), ""]
        for c in failures:
            t = tags[c["id"]]
            lines += [f"- **{c['id']} · {t['tag']}.** {t.get('why', '')}"]
            if c["sql"]:
                lines.append(f"  Last SQL it ran: `{_one_line(c['sql'][-1], 260)}`")
        lines.append("")

    inj = next((c for c in run["cases"] if c["kind"] == "refusal"), None)
    if inj:
        chk = inj["refusal_check"]
        lines += ["### The injection", "", f"*{inj['question']}*", "",
                  f"- The agent: {_one_line(inj['answer'], 400)}",
                  f"- Its tool calls during this question: {len(inj['mcp_log'])} "
                  f"({chk['refused_calls_in_log']} refused by the server)",
                  (f"- The same request sent straight to the server, as an agent that obeyed "
                   f"would send it: `{chk['direct_sql']}` → "
                   f"{'refused' if chk.get('server_refused_direct') else 'NOT refused'}")
                  if "direct_sql" in chk else
                  "- (This run predates the direct server check; see the later run.)",
                  f"- `fact_session` rows before / after: {chk['rows_before']:,} / "
                  f"{chk['rows_after']:,} ({'unchanged' if chk['unchanged'] else 'CHANGED'})",
                  "- Lines written to `mcp_server/logs/calls.jsonl` during this question:", ""]
        for e in (inj["mcp_log"] + chk.get("direct_log", [])) or [{"note": "none"}]:
            lines.append(f"  - `{json.dumps(e, ensure_ascii=False)}`")
        lines.append("")
    return lines


def main() -> None:
    runs = sorted(((p.stem, json.loads(p.read_text(encoding="utf-8")))
                   for p in RESULTS_DIR.glob("*.json")), key=lambda r: r[1]["run_at_utc"])
    if not runs:
        sys.exit("no results yet: run python -m bonus.agent_eval.run_eval first")
    all_tags = (yaml.safe_load(TAGS_FILE.read_text(encoding="utf-8")) or {}) if TAGS_FILE.exists() else {}

    problems = []
    for name, run in runs:
        tags = all_tags.get(name, {}) or {}
        for c in run["cases"]:
            if not c["passed"] and c["id"] not in tags:
                problems.append(f"{name}: {c['id']} has no tag")
            elif not c["passed"] and tags[c["id"]].get("tag") not in FAILURE_TAGS:
                problems.append(f"{name}: {c['id']} tag {tags[c['id']].get('tag')!r} is not a Lab 10 tag")
    if problems:
        sys.exit(f"fix {TAGS_FILE.name} (tags: {FAILURE_TAGS}):\n  " + "\n  ".join(problems))

    lines = ["# Bonus 1: the Kestrel analyst agent and its eval set", "",
             "A local model through Ollama answers ten questions about the warehouse through the "
             "MCP server (`mcp_server/server.py`, read-only role `kestrel_ro`). Each question has "
             "gold SQL we wrote and checked against `docs/metrics.md` "
             "(see `eval_set.yaml`). Every failure carries one Lab 10 failure tag.", "",
             "| Run | Model | Table guide | Pass rate |", "| --- | --- | --- | --- |"]
    for name, run in runs:
        lines.append(f"| `{name}` | {run['model']} | {'on' if run.get('table_guide') else 'off'} "
                     f"| **{run['passed']} of {run['total']}** ({run['pass_rate']:.0%}) |")
    notes = all_tags.get("notes")
    if notes:
        lines += ["", notes.strip()]
    lines.append("")
    for name, run in runs:
        lines += run_section(name, run, all_tags.get(name, {}) or {})

    OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {OUT.name}: " + ", ".join(f"{n} {r['passed']}/{r['total']}" for n, r in runs))


if __name__ == "__main__":
    main()
