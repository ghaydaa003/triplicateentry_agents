"""The stream consumer must decide every record exactly like the batch pipeline.

Owner: Mariam Nehad.

Differential test: the same records go through StreamJudge (one at a time, in stream
order, as the consumer sees them) and through activity.load_activity (all at once, as
the batch pipeline sees them). Every record must get the same outcome (accepted, or the
same single reject reason) and every accepted record the same quality flags.
No Kafka and no database needed. Skipped if the raw data is not in data/raw/.
"""
import json
from collections import Counter

import pandas as pd
import pytest

from kestrel.common import RAW_DIR

STREAM = RAW_DIR / "stream_events.json"
pytestmark = pytest.mark.skipif(not STREAM.exists(), reason="raw data not in data/raw/")

SESSION_FLAGS = {"no_terminal", "sequence_gap"}   # whole-session flags: batch only


def _stream_decisions():
    from kestrel.stream.consumer import StreamJudge, load_reference_sets
    from kestrel.stream.producer import build_messages
    judge, out = StreamJudge(*load_reference_sets()), {}
    for key, value, headers in build_messages(json.load(open(STREAM, encoding="utf-8"))):
        if key == "__eos__":
            break
        line = int(dict(headers)["source_line"])
        broken = "unparseable_text" in value
        item = {"line": line, "value": None if broken else value,
                "text": value.get("unparseable_text"), "partition": 0, "offset": line}
        for d in judge.judge(item):
            out[d["item"]["line"]] = d
    for d in judge.finish():
        out[d["item"]["line"]] = d
    return out


def _batch_decisions(tmp_path):
    from kestrel import reference
    from kestrel.activity import load_activity
    raw = json.load(open(STREAM, encoding="utf-8"))
    rows = [dict(x, _pos=i) for i, x in enumerate(raw, 1)
            if isinstance(x, dict) and x.get("event_type") != "EOS"]
    df = pd.DataFrame(rows)
    pos = df.pop("_pos").tolist()
    df["event_time"] = df["event_time"].map(lambda v: None if v is None else str(v))
    path = tmp_path / "stream_as_batch.parquet"
    df.to_parquet(path, index=False)
    tenants, _ = reference.load_tenants(RAW_DIR / "tenants.csv")
    tools, _ = reference.load_tools(RAW_DIR / "tools.csv")
    agents, _ = reference.load_agents(RAW_DIR / "agents.csv", known_tenants=tenants["tenant_id"])
    acc, rej = load_activity(path, agents, tenants, tools)
    outcome = {pos[int(r.line_number) - 1]: r.reason for r in rej.itertuples()}
    flags = {}
    for raw_line, qf in zip(acc["_line"], acc["quality_flags"]):   # _line: row position from 1
        line = pos[int(raw_line) - 1]
        outcome[line] = "accepted"
        kept = [f for f in str(qf).split("|") if pd.notna(qf) and f not in SESSION_FLAGS]
        flags[line] = "|".join(kept) or None
    return outcome, flags


def test_every_message_gets_exactly_one_decision():
    stream = _stream_decisions()
    n_messages = sum(1 for x in json.load(open(STREAM, encoding="utf-8"))
                     if not (isinstance(x, dict) and x.get("event_type") == "EOS"))
    assert len(stream) == n_messages                     # nothing dropped, nothing doubled


def test_stream_and_batch_agree(tmp_path):
    stream = _stream_decisions()
    batch, batch_flags = _batch_decisions(tmp_path)
    label = lambda d: d["reason"] if d["decision"] == "rejected" else "accepted"
    diff = Counter((batch[l], label(stream[l])) for l in batch if batch[l] != label(stream[l]))
    assert not diff, f"stream and batch disagree: {diff}"
    flag_diff = [l for l, f in batch_flags.items() if stream[l]["row"]["quality_flags"] != f]
    assert not flag_diff, f"quality_flags differ on lines {flag_diff[:10]}"
    # the only records batch cannot read are the broken-JSON strings
    only_stream = {label(stream[l]) for l in stream if l not in batch}
    assert only_stream <= {"UNPARSEABLE_RECORD"}
