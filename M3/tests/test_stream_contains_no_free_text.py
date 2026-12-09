"""stated_goal must never reach the Kafka wire. Owner: Mariam Nehad."""
from kestrel.common import PUBLISH_FIELDS
from kestrel.stream.producer import to_message, unparseable_message


def test_stated_goal_never_reaches_the_wire():
    rec = {"event_id": "ev_1", "session_id": "ss_1", "event_type": "llm.turn",
           "stated_goal": "compile sector news digest", "input_tokens": 10}
    assert "stated_goal" in rec                      # it IS in the source record
    assert "stated_goal" not in PUBLISH_FIELDS       # it is not on the allowlist
    assert "stated_goal" not in to_message(rec)      # so it is not in the message


def test_broken_record_is_cut_before_stated_goal():
    text = '{"event_id":"ev_2","session_id":"ss_9","stated_goal":"secret plan","input'
    key, value = unparseable_message(text)
    assert key == "ss_9"
    assert "secret plan" not in value["unparseable_text"]
