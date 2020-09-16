"""Watermarks: how far event time has progressed.

A watermark ``w`` is a promise that no record with a timestamp ``<= w`` is still to
come. Rivulet derives it from the largest timestamp seen so far, minus the
out-of-orderness the input is allowed to have.
"""

import time
from typing import Any, Callable, Dict, Iterable, Optional

from .timeutil import MIN_TIMESTAMP, Duration, parse_duration

Clock = Callable[[], float]


class WatermarkTracker:
    """Bounded out-of-orderness: records may arrive up to ``max_delay`` late.

    After seeing a record at ``t`` the watermark is ``t - max_delay - 1``. With no
    delay, a record at ``t`` promises that nothing before ``t`` follows, which closes
    every window that ends at or before ``t``.

    Each partition of the input is tracked on its own, and the combined watermark is
    the minimum over partitions: a partition that is behind holds everyone back.
    Partitions listed in ``partitions`` count from the start, even before they have
    produced a record.

    With ``idle_timeout`` set, a partition that has produced nothing for that long
    (in processing time, measured by ``clock`` in seconds) is *idle* and stops
    holding the watermark back until its next record. If every partition is idle the
    watermark stays where it is.
    """

    def __init__(
        self,
        max_delay: Duration = 0,
        *,
        partitions: Iterable[int] = (),
        idle_timeout: Optional[Duration] = None,
        clock: Optional[Clock] = None,
    ) -> None:
        self.max_delay = parse_duration(max_delay)
        self.idle_timeout = (
            None if idle_timeout is None else parse_duration(idle_timeout)
        )
        self.clock = clock or time.monotonic
        self.current = MIN_TIMESTAMP
        self._max_timestamp: Dict[int, Optional[int]] = {p: None for p in partitions}
        now = self.clock()
        self._last_seen: Dict[int, float] = {p: now for p in self._max_timestamp}

    def observe(self, timestamp: int, partition: int = 0) -> None:
        seen = self._max_timestamp.get(partition)
        if seen is None or timestamp > seen:
            self._max_timestamp[partition] = timestamp
        self._last_seen[partition] = self.clock()

    def is_idle(self, partition: int) -> bool:
        if self.idle_timeout is None:
            return False
        elapsed_ms = (self.clock() - self._last_seen[partition]) * 1000
        return elapsed_ms >= self.idle_timeout

    def partition_watermark(self, partition: int) -> int:
        seen = self._max_timestamp.get(partition)
        if seen is None:
            return MIN_TIMESTAMP
        return seen - self.max_delay - 1

    def advance(self) -> Optional[int]:
        """Recompute the watermark. Returns the new value if it moved, else ``None``."""
        active = [p for p in self._max_timestamp if not self.is_idle(p)]
        if not active:
            return None
        candidate = min(self.partition_watermark(p) for p in active)
        if candidate <= self.current:
            return None
        self.current = candidate
        return candidate

    def snapshot(self) -> Dict[str, Any]:
        """The tracker state as plain JSON data. Idleness is not saved: after a
        restore every partition starts out active."""
        return {"current": self.current, "max_timestamp": dict(self._max_timestamp)}

    def restore(self, snapshot: Dict[str, Any]) -> None:
        self.current = snapshot["current"]
        self._max_timestamp = dict(snapshot["max_timestamp"])
        now = self.clock()
        self._last_seen = {p: now for p in self._max_timestamp}
