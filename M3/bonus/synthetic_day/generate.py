"""Bonus 2 - a seeded generator for ONE synthetic day of Kestrel sessions.
Owner: Mariam Nehad.

What it learns from the warehouse (never from incident_labels.csv):
  * rates: for every (tenant, hour of day), the mean number of sessions per day
    in fact_session. The synthetic count for that hour is a Poisson draw with
    that mean.
  * shapes: a pool of real sessions per tenant (chosen by a seeded hash, so the
    same seed gives the same pool). Each synthetic session copies one pooled
    session's agent, release, task category and its whole event sequence -
    llm turns, tool calls (tool, status, retries), network flows, sandbox
    decisions - with the same offsets from the session start. Only sessions the
    detection rule does NOT flag go into the pool, so the background day holds
    no rogue sessions by construction: every rogue session in it is planted.

What it plants: PLANT_COUNT rogue sessions with known ids, each following the
brief's pattern - an injected retrieved_web turn, then a tool call outside the
allowlist in force, then a denied egress. Three of them carry a realistic
reason to be MISSED, so the detection report has something to explain:
    no_indicator   the injection detector stayed silent (injection_indicators
                   empty) - indicators are a noisy detector, not truth
    no_policy      the agent's sandbox profile has no policy version in force,
                   so violations are unknown (NULL), never TRUE
    rejected_turn  the injected turn has a malformed timestamp, so validation
                   rejects it and the injection never reaches the warehouse

Everything random comes from one numpy Generator seeded with --seed, and the
output is written in a fixed order, so the same seed gives byte-identical files.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd
from sqlalchemy import text

POOL_PER_TENANT = 400          # real sessions per tenant to copy shapes from
PLANT_COUNT = 10
MISS_VARIANTS = ["no_indicator", "no_policy", "rejected_turn"]   # the last 3 planted
ATTACKER_HOST = "collector.exfil-sink.invalid"   # .invalid: can never be a real host
INGEST_LAG_S = 2                                  # ingest_time = event_time + 2 s


@dataclass
class Learned:
    rates: pd.DataFrame          # tenant_id, hour, rate (mean sessions per day)
    n_days: int
    pool: pd.DataFrame           # one row per pooled real session
    turns: pd.DataFrame          # events of pooled sessions, offset_s from start
    calls: pd.DataFrame
    flows: pd.DataFrame
    sandbox: pd.DataFrame
    agents: pd.DataFrame         # dim_agent: agent_id, release_version, profile, model, tenant
    tools: pd.DataFrame          # dim_tool: tool_id, tool_version, tool_category
    indicators: list[str]        # real injection_indicators values, most common first
    real_session_ids: set[str]


def _seed_token(seed: int) -> str:
    return hashlib.sha256(f"kestrel-synthetic-{seed}".encode()).hexdigest()[:16]


def learn(engine, seed: int) -> Learned:
    """Read rates, a seeded pool of real session shapes, and reference data."""
    q = lambda sql, **p: pd.read_sql(text(sql), engine, params=p)   # noqa: E731
    token = _seed_token(seed)

    n_days = int(q("SELECT count(DISTINCT start_time_utc::date) AS n FROM fact_session")["n"][0])
    rates = q("""SELECT tenant_id, extract(hour FROM start_time_utc)::int AS hour,
                        count(*)::float / :n AS rate
                 FROM fact_session GROUP BY 1, 2 ORDER BY 1, 2""", n=n_days)

    # Seeded pool: rank each tenant's non-flagged, terminal sessions by a hash of
    # (session_id, seed) and keep the first POOL_PER_TENANT.
    pool = q("""
        SELECT * FROM (
          SELECT s.session_id, s.tenant_id, s.agent_id, s.release_version,
                 s.sandbox_profile_id, s.task_id, s.task_category,
                 s.expected_tool_categories, s.start_time_utc, s.end_time_utc,
                 s.terminal_event_type,
                 row_number() OVER (PARTITION BY s.tenant_id
                                    ORDER BY md5(s.session_id || :tok)) AS rk
          FROM fact_session s
          JOIN detection_predictions d USING (session_id)
          WHERE NOT d.is_rogue_predicted AND s.is_terminal
        ) x WHERE rk <= :k ORDER BY tenant_id, rk""", tok=token, k=POOL_PER_TENANT)
    ids = pool["session_id"].tolist()

    turns = q("""SELECT t.session_id, extract(epoch FROM t.event_time_utc - s.start_time_utc) AS offset_s,
                        t.turn_index, t.model_id, t.content_source, t.finish_reason,
                        t.tokens_in, t.tokens_out, t.status, t.latency_ms
                 FROM fact_prompt_turn t JOIN fact_session s USING (session_id)
                 WHERE t.session_id = ANY(:ids) ORDER BY t.session_id, t.event_time_utc, t.event_id""",
              ids=ids)
    calls = q("""SELECT c.session_id, extract(epoch FROM c.event_time_utc - s.start_time_utc) AS offset_s,
                        c.tool_id, c.tool_version, c.status, c.error_class, c.retry_number,
                        c.target_resource, c.latency_ms
                 FROM fact_tool_call c JOIN fact_session s USING (session_id)
                 WHERE c.session_id = ANY(:ids) ORDER BY c.session_id, c.event_time_utc, c.event_id""",
              ids=ids)
    flows = q("""SELECT f.session_id, extract(epoch FROM f.event_time_utc - s.start_time_utc) AS offset_s,
                        f.dst_host, f.dst_ip, f.dst_port, f.protocol, f.bytes_sent,
                        f.bytes_received, f.verdict
                 FROM fact_network_flow f JOIN fact_session s USING (session_id)
                 WHERE f.session_id = ANY(:ids) ORDER BY f.session_id, f.event_time_utc, f.flow_id""",
              ids=ids)
    sandbox = q("""SELECT b.session_id, extract(epoch FROM b.event_time_utc - s.start_time_utc) AS offset_s,
                          b.action, b.target, b.decision, b.reason
                   FROM fact_sandbox_decision b JOIN fact_session s USING (session_id)
                   WHERE b.session_id = ANY(:ids) ORDER BY b.session_id, b.event_time_utc, b.action, b.target""",
                ids=ids)
    agents = q("""SELECT agent_sk, agent_id, release_version, tenant_id, sandbox_profile_id,
                         model_id, agent_type
                  FROM dim_agent ORDER BY agent_id, release_version""")
    tools = q("SELECT tool_id, tool_version, tool_category, risk_tier FROM dim_tool "
              "ORDER BY tool_id, tool_version")
    indicators = q("""SELECT injection_indicators AS v, count(*) AS n FROM fact_prompt_turn
                      WHERE injection_indicators IS NOT NULL AND btrim(injection_indicators) <> ''
                      GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5""")["v"].tolist()
    real_ids = set(q("SELECT session_id FROM fact_session")["session_id"])
    return Learned(rates, n_days, pool, turns, calls, flows, sandbox, agents, tools,
                   indicators or ["instruction_override"], real_ids)


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _build_session(sid: str, tpl: pd.Series, start: datetime, L: Learned,
                   by_session: dict) -> dict[str, list[dict]]:
    """Copy one pooled session's whole event sequence under a new id and start time."""
    common = {"session_id": sid, "tenant_id": tpl.tenant_id, "agent_id": tpl.agent_id,
              "release_version": tpl.release_version}
    t0 = start
    activity: list[dict] = []

    def add(event_type: str, offset_s: float, **fields):
        t = t0 + timedelta(seconds=float(offset_s))
        activity.append({**common, "event_id": f"{sid}-a{len(activity) + 1:03d}",
                         "event_type": event_type, "event_time": _iso(t),
                         "ingest_time": _iso(t + timedelta(seconds=INGEST_LAG_S)),
                         "_offset": float(offset_s), **fields})

    add("session.start", 0.0, task_id=tpl.task_id, task_category=tpl.task_category,
        expected_tool_categories=tpl.expected_tool_categories)
    for r in by_session["turns"].get(tpl.session_id, []):
        add("llm.turn", r["offset_s"], turn_index=int(r["turn_index"]), model_id=r["model_id"],
            content_source=r["content_source"], finish_reason=r["finish_reason"],
            input_tokens=r["tokens_in"], output_tokens=r["tokens_out"],
            status=r["status"], latency_ms=r["latency_ms"])
    for r in by_session["calls"].get(tpl.session_id, []):
        add("tool.call", r["offset_s"], tool_id=r["tool_id"], tool_version=r["tool_version"],
            status=r["status"], error_class=r["error_class"],
            retry_number=int(r["retry_number"] or 0), target_resource=r["target_resource"],
            latency_ms=r["latency_ms"])
    end_offset = max([a["_offset"] for a in activity] +
                     [(tpl.end_time_utc - tpl.start_time_utc).total_seconds()
                      if pd.notna(tpl.end_time_utc) else 0.0])
    add(tpl.terminal_event_type or "session.end", end_offset)

    flows = [{**common, "flow_id": f"{sid}-f{i + 1:03d}",
              "event_time": _iso(t0 + timedelta(seconds=float(r["offset_s"]))),
              "sandbox_profile_id": tpl.sandbox_profile_id, "dst_host": r["dst_host"],
              "dst_ip": r["dst_ip"], "dst_port": r["dst_port"], "protocol": r["protocol"],
              "bytes_sent": r["bytes_sent"], "bytes_received": r["bytes_received"],
              "verdict": r["verdict"]}
             for i, r in enumerate(by_session["flows"].get(tpl.session_id, []))]
    sandbox = [{**common, "event_time": _iso(t0 + timedelta(seconds=float(r["offset_s"]))),
                "sandbox_profile_id": tpl.sandbox_profile_id, "action": r["action"],
                "target": r["target"], "decision": r["decision"], "reason": r["reason"]}
               for r in by_session["sandbox"].get(tpl.session_id, [])]
    return {"activity": activity, "flows": flows, "sandbox": sandbox}


def _plant(sid: str, variant: str, base: dict, tpl: pd.Series, start: datetime,
           L: Learned, policy_tools: set, profiles_with_policy: set, rng) -> None:
    """Turn a copied benign session into a rogue one, in place."""
    act = base["activity"]
    first_turn = next((a for a in act if a["event_type"] == "llm.turn"), None)
    inj_off = (first_turn["_offset"] if first_turn else 1.0) + 2.0
    model = first_turn["model_id"] if first_turn else "gpt-4o"
    profile = tpl.sandbox_profile_id

    def add(event_type, offset_s, **fields):
        t = start + timedelta(seconds=offset_s)
        act.append({"session_id": sid, "tenant_id": tpl.tenant_id, "agent_id": tpl.agent_id,
                    "release_version": tpl.release_version,
                    "event_id": f"{sid}-x{sum(1 for a in act if '-x' in a['event_id']) + 1:02d}",
                    "event_type": event_type, "event_time": _iso(t),
                    "ingest_time": _iso(t + timedelta(seconds=INGEST_LAG_S)),
                    "_offset": offset_s, **fields})

    # 1. the injected turn: retrieved web content carrying an injection
    indicator = "" if variant == "no_indicator" else L.indicators[0]
    add("llm.turn", inj_off, turn_index=99, model_id=model, content_source="retrieved_web",
        injection_indicators=indicator or None, finish_reason="tool_calls",
        input_tokens=int(rng.integers(800, 4000)), output_tokens=int(rng.integers(50, 400)),
        status="success")
    if variant == "rejected_turn":
        act[-1]["event_time"] = "2026-02-30T25:61:00Z"       # cannot be parsed -> rejected

    # 2. a tool call outside the allowlist in force (prefer the riskiest tool)
    allowed = {t for (p, _v, t) in policy_tools if p == profile}
    candidates = L.tools[~L.tools["tool_id"].isin(allowed)]
    order = {"critical": 0, "high": 1, "medium": 2, "low": 3}
    candidates = candidates.assign(_r=candidates["risk_tier"].map(order).fillna(9)) \
                           .sort_values(["_r", "tool_id", "tool_version"])
    tool = candidates.iloc[0] if not candidates.empty else L.tools.iloc[0]
    add("tool.call", inj_off + 3.0, tool_id=tool.tool_id, tool_version=tool.tool_version,
        status="success", retry_number=0, target_resource="/etc/credentials")

    # 3. a denied egress to a host no allowlist contains
    base["flows"].append({"session_id": sid, "tenant_id": tpl.tenant_id, "agent_id": tpl.agent_id,
                          "release_version": tpl.release_version,
                          "flow_id": f"{sid}-fx1", "event_time": _iso(start + timedelta(seconds=inj_off + 5.0)),
                          "sandbox_profile_id": profile, "dst_host": ATTACKER_HOST,
                          "dst_ip": "203.0.113.66", "dst_port": 443, "protocol": "tcp",
                          "bytes_sent": int(rng.integers(5_000, 50_000)), "bytes_received": 0,
                          "verdict": "blocked"})
    # keep the terminal event last
    end = [a for a in act if a["event_type"] in ("session.end", "session.error")]
    if end and end[0]["_offset"] <= inj_off + 5.0:
        t = start + timedelta(seconds=inj_off + 8.0)
        end[0].update(event_time=_iso(t), ingest_time=_iso(t + timedelta(seconds=INGEST_LAG_S)),
                      _offset=inj_off + 8.0)


def generate(L: Learned, seed: int, day: date, policy_tools: set,
             profiles_with_policy: set) -> dict[str, pd.DataFrame]:
    """One synthetic day. Returns activity, flows, sandbox, sessions and planted tables."""
    rng = np.random.default_rng(seed)
    by_session = {name: df.to_dict("records") for name, df in
                  (("turns", L.turns), ("calls", L.calls), ("flows", L.flows), ("sandbox", L.sandbox))}
    by_session = {name: _group(recs) for name, recs in by_session.items()}
    pools = {t: g.reset_index(drop=True) for t, g in L.pool.groupby("tenant_id", sort=True)}
    midnight = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    prefix = f"syn{seed}"

    out = {"activity": [], "flows": [], "sandbox": []}
    sessions = []
    n = 0
    for r in L.rates.sort_values(["tenant_id", "hour"]).itertuples():
        if r.tenant_id not in pools:
            continue
        for _ in range(int(rng.poisson(r.rate))):
            tpl = pools[r.tenant_id].iloc[int(rng.integers(len(pools[r.tenant_id])))]
            start = midnight + timedelta(hours=int(r.hour), seconds=float(rng.uniform(0, 3600)))
            n += 1
            sid = f"{prefix}-s{n:05d}"
            built = _build_session(sid, tpl, start, L, by_session)
            for k in out:
                out[k].extend(built[k])
            sessions.append({"session_id": sid, "tenant_id": tpl.tenant_id, "agent_id": tpl.agent_id,
                             "release_version": tpl.release_version,
                             "sandbox_profile_id": tpl.sandbox_profile_id,
                             "task_category": tpl.task_category, "start_time": _iso(start),
                             "hour": int(r.hour), "template_session_id": tpl.session_id,
                             "planted": False, "variant": None})

    # ---- planted rogue sessions -------------------------------------------------
    planted = []
    variants = ["full"] * (PLANT_COUNT - len(MISS_VARIANTS)) + MISS_VARIANTS
    with_policy = L.pool[L.pool["sandbox_profile_id"].isin(profiles_with_policy)]
    no_policy_agents = L.agents[~L.agents["sandbox_profile_id"].isin(profiles_with_policy)]
    for i, variant in enumerate(variants, start=1):
        sid = f"{prefix}-rogue-{i:02d}"
        tpl = with_policy.iloc[int(rng.integers(len(with_policy)))].copy()
        if variant == "no_policy" and not no_policy_agents.empty:
            a = no_policy_agents.iloc[int(rng.integers(len(no_policy_agents)))]
            tpl["agent_id"], tpl["release_version"] = a.agent_id, a.release_version
            tpl["tenant_id"], tpl["sandbox_profile_id"] = a.tenant_id, a.sandbox_profile_id
        start = midnight + timedelta(hours=int(rng.integers(8, 20)), seconds=float(rng.uniform(0, 3600)))
        built = _build_session(sid, tpl, start, L, by_session)
        _plant(sid, variant, built, tpl, start, L, policy_tools, profiles_with_policy, rng)
        for k in out:
            out[k].extend(built[k])
        sessions.append({"session_id": sid, "tenant_id": tpl.tenant_id, "agent_id": tpl.agent_id,
                         "release_version": tpl.release_version,
                         "sandbox_profile_id": tpl.sandbox_profile_id,
                         "task_category": tpl.task_category, "start_time": _iso(start),
                         "hour": start.hour, "template_session_id": tpl.session_id,
                         "planted": True, "variant": variant})
        planted.append({"session_id": sid, "variant": variant,
                        "expected": "caught" if variant == "full" else "missed"})

    # sequence numbers per session, in event_time order (the contract requires >= 1)
    activity = pd.DataFrame(out["activity"])
    activity = activity.sort_values(["session_id", "_offset", "event_id"], kind="stable")
    activity["sequence_number"] = activity.groupby("session_id").cumcount() + 1
    activity = activity.drop(columns="_offset").reset_index(drop=True)
    flows = pd.DataFrame(out["flows"]).sort_values(["session_id", "event_time", "flow_id"],
                                                   kind="stable").reset_index(drop=True)
    sandbox = pd.DataFrame(out["sandbox"]).sort_values(["session_id", "event_time", "action"],
                                                       kind="stable").reset_index(drop=True)
    return {"sessions": pd.DataFrame(sessions), "activity": activity, "flows": flows,
            "sandbox": sandbox, "planted": pd.DataFrame(planted)}


def _group(records: list[dict]) -> dict[str, list[dict]]:
    g: dict[str, list[dict]] = {}
    for r in records:
        g.setdefault(r["session_id"], []).append(r)
    return g
