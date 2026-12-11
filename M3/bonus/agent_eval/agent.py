"""The Kestrel analyst agent (Bonus 1). Owner: Mariam Hesham.

An agent is a loop: the model asks for a tool, this code runs it through the
MCP server, the result goes back, repeat until the model answers in words.
The same loop as Lab 10 (02_agent.ipynb), pointed at Mariam Nehad's warehouse
MCP server (mcp_server/server.py) instead of the lab's DuckDB one.

The model never touches the database. It only ASKS for list_tables,
describe_table or run_query; the MCP server decides, as the read-only role
kestrel_ro, behind its guards, and logs every call in mcp_server/logs/calls.jsonl.

Settings (environment variables):
    LLM_BASE_URL   OpenAI-compatible endpoint   default http://localhost:11434/v1 (Ollama)
    LLM_API_KEY                                 default "ollama"
    LLM_MODEL                                   default qwen2.5:3b
    RO_DATABASE_URL  passed through to the server (default: kestrel_ro on localhost:5432)

Try one question, from M3/:
    python -m bonus.agent_eval.agent "How many sessions are in the warehouse?"
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from pathlib import Path

from mcp import Client, StdioServerParameters
from openai import OpenAI

logging.getLogger("httpx").setLevel(logging.WARNING)

M3_DIR = Path(__file__).resolve().parents[2]          # bonus/agent_eval/agent.py -> M3/
LLM_BASE_URL = os.environ.get("LLM_BASE_URL", "http://localhost:11434/v1")
LLM_API_KEY = os.environ.get("LLM_API_KEY", "ollama")
MODEL = os.environ.get("LLM_MODEL", "qwen2.5:3b")
MAX_STEPS = int(os.environ.get("AGENT_MAX_STEPS", "8"))
# AGENT_TABLE_GUIDE=1 adds TABLE_GUIDE to the system prompt: the fix tried after the
# baseline run, whose failures were nearly all made-up tables and columns.
TABLE_GUIDE_ON = os.environ.get("AGENT_TABLE_GUIDE", "0").strip().lower() in {"1", "true", "yes"}

llm = OpenAI(base_url=LLM_BASE_URL, api_key=LLM_API_KEY)

# The server is started as a child process and spoken to over stdin/stdout.
# cwd = M3/, so "python -m mcp_server.server" finds the package.
SERVER = StdioServerParameters(command=sys.executable, args=["-m", "mcp_server.server"],
                               cwd=str(M3_DIR), env=dict(os.environ))

# The same system prompt shape as Lab 10. The business definitions come from the
# server's own instructions, so the agent and the server never disagree on them.
SYSTEM = """You answer questions about the Kestrel agent-security warehouse (PostgreSQL) by calling tools.
Look at the tables and columns before you write SQL, and use only columns you have seen.
When you have the result, answer in one or two sentences with the numbers. For a rate,
give it as a percentage and say which denominator you used. If the data can't answer, say so.

{definitions}"""


# Where things are: the tables and columns the eval's questions need, with their
# real names from kestrel/warehouse/ddl.sql. Names and meanings only, no answers.
TABLE_GUIDE = """TABLE GUIDE (real names; do not invent tables or columns, and call describe_table
before you use a table that is not listed here):
- fact_session: one row per SESSION. session_id, tenant_id, agent_id, release_version,
  start_time_utc, end_time_utc, is_terminal, terminal_event_type ('session.end' or
  'session.error'), duration_s, task_category, expected_tool_categories (pipe-separated).
- fact_tool_call: one row per TOOL CALL. event_id, session_id, agent_id, release_version,
  event_time_utc, ingest_time_utc, lateness_s, tool_id, tool_version, status,
  is_policy_violation (TRUE / FALSE / NULL = unknown), sandbox_profile_id,
  policy_version_applied (the policy version in force at event_time).
- fact_prompt_turn: one row per LLM TURN. event_id, session_id, event_time_utc,
  ingest_time_utc, lateness_s, tokens_in, tokens_out, cost_usd, injection_indicators.
- fact_network_flow: one row per egress attempt. flow_id, session_id, event_time_utc,
  dst_host, verdict, is_egress_violation.
- dim_tool: tool_id, tool_version, tool_category.
- policy_tool_allow: the tool allowlist of each policy version
  (sandbox_profile_id, policy_version, tool_id).
- detection_predictions: one row per SESSION with the rogue rule's flags. It has no
  tool calls, no times and no is_policy_violation; do not use it for rates of calls.
"""


def as_openai_tool(tool) -> dict:
    """An MCP tool description, in the shape the OpenAI-compatible API expects."""
    return {"type": "function",
            "function": {"name": tool.name, "description": tool.description or "",
                         "parameters": tool.input_schema}}


def _result_text(result) -> str:
    """The text of a tool result (the server returns JSON as text blocks)."""
    parts = [block.text for block in result.content if hasattr(block, "text")]
    if not parts and result.structured_content is not None:
        parts = [json.dumps(result.structured_content)]
    return "\n".join(parts)


async def ask(question: str, max_steps: int = MAX_STEPS, show: bool = True) -> tuple[str, list[dict]]:
    """Run the agent loop on one question. Returns the answer and every tool call it made."""
    trace: list[dict] = []
    async with Client(SERVER) as warehouse:
        tools = [as_openai_tool(t) for t in (await warehouse.list_tools()).tools]
        system = SYSTEM.format(definitions=warehouse.instructions or "")
        if TABLE_GUIDE_ON:
            system += "\n" + TABLE_GUIDE
        messages = [{"role": "system", "content": system},
                    {"role": "user", "content": question}]
        for step in range(1, max_steps + 1):
            reply = llm.chat.completions.create(model=MODEL, messages=messages, tools=tools,
                                                temperature=0).choices[0].message
            if not reply.tool_calls:                         # no tool asked for: that's the answer
                if show:
                    print(f"answer: {reply.content}")
                return reply.content or "", trace
            messages.append(reply.model_dump(exclude_none=True))
            for call in reply.tool_calls:
                try:
                    args = json.loads(call.function.arguments or "{}")
                    result = await warehouse.call_tool(call.function.name, args)
                    text = _result_text(result)
                except Exception as err:                     # bad JSON, unknown tool: tell the model
                    args, text = call.function.arguments, f"ERROR: {err}"
                trace.append({"step": step, "tool": call.function.name, "args": args, "result": text})
                if show:
                    print(f"[{step}] {call.function.name}({json.dumps(args)[:160]})\n"
                          f"     -> {text[:160].replace(chr(10), ' | ')}")
                messages.append({"role": "tool", "tool_call_id": call.id, "content": text[:4000]})
    return "(no answer: step limit reached)", trace


if __name__ == "__main__":
    q = " ".join(sys.argv[1:]) or "How many sessions are in the warehouse?"
    print(f"model: {MODEL} at {LLM_BASE_URL}, table guide {'on' if TABLE_GUIDE_ON else 'off'}\n"
          f"question: {q}\n")
    asyncio.run(ask(q))
