"""BONUS: a 60 s watermark on event_time + a one-minute tumbling window per tenant.

Owner: Mariam Nehad. Switched on with  python -m kestrel.stream.consumer --watermark

Watermark
---------
The consumer tracks the maximum event_time it has ACCEPTED. A record whose
event_time is more than WATERMARK_S (60 s) behind that maximum is rejected as
LATE_BEYOND_WATERMARK. Three choices, all deliberate:

  * event_time, never ingest_time (the brief's rule): the watermark is about
    when things happened, not when they reached us.
  * only accepted records move the maximum, so a broken or unknown record
    with a wild timestamp cannot drag the watermark forward and make every
    honest record after it look late.
  * one maximum PER PARTITION, and the watermark follows the SLOWEST
    partition (the usual Kafka Streams / Flink rule). The consumer reads the
    three partitions in batches, so one partition can be read minutes ahead of
    the others. With a single global maximum, every record of a slower
    partition would then look late although it is not. Until every partition
    has delivered its first accepted record there is no watermark at all.

Every catch is logged with its lateness, so the run shows real records caught.

Tumbling window
---------------
One-minute, non-overlapping windows per tenant over the CURATED stream:
[12:03:00, 12:04:00), [12:04:00, 12:05:00), ... Each counts events and denied
tool calls (tool.call with status 'denied'). A window is closed and published
once the watermark (max event_time - 60 s) has passed its end; whatever is
still open at EOS is closed then.

How late data is handled: a window is published only after the watermark has
passed its end, and the watermark rejects anything more than 60 s behind. So a
record that would land in an already-published window is always rejected as
LATE_BEYOND_WATERMARK; it never changes a count that was already published.
TumblingWindows.add asserts exactly that.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from kestrel.common import WATERMARK_S

WINDOW = timedelta(minutes=1)


class Watermark:
    """max accepted event_time per partition; the watermark follows the slowest one."""

    def __init__(self, delay_s: int = WATERMARK_S, partitions: int = 1):
        self.delay = timedelta(seconds=delay_s)
        self.partitions = partitions
        self.max_by_partition: dict[int, datetime] = {}
        self.caught: list[dict] = []                 # every record it rejected

    @property
    def max_event_time(self) -> datetime | None:
        """The newest event_time that EVERY partition has reached."""
        if len(self.max_by_partition) < self.partitions:
            return None                              # a partition has not reported yet
        return min(self.max_by_partition.values())

    @property
    def current(self) -> datetime | None:
        """The watermark itself: nothing older than this is accepted any more."""
        top = self.max_event_time
        return None if top is None else top - self.delay

    def behind_s(self, event_time: datetime) -> float:
        if self.max_event_time is None:
            return 0.0
        return (self.max_event_time - event_time).total_seconds()

    def is_too_late(self, event_time: datetime) -> bool:
        return self.current is not None and event_time < self.current

    def observe(self, event_time: datetime, partition: int = 0) -> None:
        """Move this partition's maximum forward (ACCEPTED records only)."""
        seen = self.max_by_partition.get(partition)
        if seen is None or event_time > seen:
            self.max_by_partition[partition] = event_time

    def record_catch(self, line: int, event_id, event_time: datetime) -> dict:
        catch = {"line": line, "event_id": event_id, "event_time_utc": event_time,
                 "max_event_time_utc": self.max_event_time,
                 "behind_s": round(self.behind_s(event_time), 3)}
        self.caught.append(catch)
        return catch


def window_start(t: datetime) -> datetime:
    return t.replace(second=0, microsecond=0)


class TumblingWindows:
    """One-minute windows per tenant: (tenant_id, window_start) -> counts."""

    def __init__(self):
        self.open: dict[tuple[str, datetime], dict] = {}
        self.closed_until: datetime | None = None   # every window ending <= this is published

    def add(self, row: dict) -> None:
        start = window_start(row["event_time_utc"])
        # the late-data guarantee: an accepted record never lands in a published window
        assert self.closed_until is None or start + WINDOW > self.closed_until, \
            f"record at {row['event_time_utc']} would change an already published window"
        w = self.open.setdefault((row["tenant_id"], start),
                                 {"event_count": 0, "denied_tool_calls": 0})
        w["event_count"] += 1
        if row["event_type"] == "tool.call" and row.get("status") == "denied":
            w["denied_tool_calls"] += 1

    def close_ready(self, watermark: datetime | None, closed_by: str = "watermark") -> list[dict]:
        """Publish every window whose end the watermark has passed."""
        if watermark is None:
            return []
        ready = [k for k in self.open if k[1] + WINDOW <= watermark]
        if self.closed_until is None or watermark > self.closed_until:
            self.closed_until = watermark
        return [self._row(k, closed_by) for k in sorted(ready, key=lambda k: (k[1], k[0]))]

    def close_all(self) -> list[dict]:
        """At EOS: the stream is over, so every open window is final."""
        rows = [self._row(k, "eos") for k in sorted(self.open, key=lambda k: (k[1], k[0]))]
        return rows

    def _row(self, key, closed_by: str) -> dict:
        tenant, start = key
        counts = self.open.pop(key)
        return {"tenant_id": tenant, "window_start_utc": start,
                "window_end_utc": start + WINDOW, **counts, "closed_by": closed_by}
