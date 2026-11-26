"""BONUS: the 60 s watermark and the one-minute tenant windows. Owner: Mariam Nehad."""
from datetime import datetime, timedelta, timezone

import pytest

from kestrel.stream.windows import TumblingWindows, Watermark

T0 = datetime(2026, 4, 1, 0, 10, 0, tzinfo=timezone.utc)


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


def test_no_watermark_until_every_partition_reported():
    wm = Watermark(delay_s=60, partitions=3)
    wm.observe(at(500), partition=0)
    wm.observe(at(500), partition=1)
    assert wm.current is None and not wm.is_too_late(at(0))
    wm.observe(at(100), partition=2)
    assert wm.current == at(100 - 60)          # follows the SLOWEST partition


def test_record_more_than_60s_behind_is_late():
    wm = Watermark(delay_s=60, partitions=1)
    wm.observe(at(200))
    assert not wm.is_too_late(at(140))         # exactly 60 s behind: still on time
    assert wm.is_too_late(at(139.9))           # 60.1 s behind: late
    assert wm.behind_s(at(139.9)) == pytest.approx(60.1)


def test_a_fast_partition_cannot_make_a_slow_one_late():
    wm = Watermark(delay_s=60, partitions=2)
    wm.observe(at(1000), partition=0)          # read far ahead
    wm.observe(at(10), partition=1)
    assert not wm.is_too_late(at(5))           # 5 s behind the slow partition: fine


def test_windows_count_events_and_denied_calls_and_close_on_watermark():
    w = TumblingWindows()
    w.add({"tenant_id": "tn_001", "event_time_utc": at(5), "event_type": "tool.call",
           "status": "denied"})
    w.add({"tenant_id": "tn_001", "event_time_utc": at(30), "event_type": "llm.turn"})
    w.add({"tenant_id": "tn_002", "event_time_utc": at(65), "event_type": "tool.call",
           "status": "success"})
    assert w.close_ready(at(59)) == []         # watermark before the first window's end
    closed = w.close_ready(at(60))
    assert closed == [{"tenant_id": "tn_001", "window_start_utc": at(0),
                       "window_end_utc": at(60), "event_count": 2, "denied_tool_calls": 1,
                       "closed_by": "watermark"}]
    rest = w.close_all()
    assert [r["closed_by"] for r in rest] == ["eos"] and rest[0]["event_count"] == 1


def test_a_published_window_is_never_revised():
    w = TumblingWindows()
    w.add({"tenant_id": "tn_001", "event_time_utc": at(5), "event_type": "llm.turn"})
    w.close_ready(at(60))
    with pytest.raises(AssertionError):
        w.add({"tenant_id": "tn_001", "event_time_utc": at(10), "event_type": "llm.turn"})
