"""Watermarks: how far event time has progressed.

A watermark ``w`` is a promise that no record with a timestamp ``<= w`` is still to
come. Rivulet derives it from the largest timestamp seen so far, minus the
out-of-orderness the input is allowed to have.
"""

from typing import Dict, Iterable, Optional

from .timeutil import MIN_TIMESTAMP, Duration, parse_duration


class WatermarkTracker:
    """Bounded out-of-orderness: records may arrive up to ``max_delay`` late.

    After seeing a record at ``t`` the watermark is ``t - max_delay - 1``. With no
    delay, a record at ``t`` promises that nothing before ``t`` follows, which closes
    every window that ends at or before ``t``.

    Each partition of the input is tracked on its own, and the combined watermark is
    the minimum over partitions: a partition that is behind holds everyone back.
    Partitions listed in ``partitions`` count from the start, even before they have
    produced a record.
    """

    def __init__(
        self, max_delay: Duration = 0, *, partitions: Iterable[int] = ()
    ) -> None:
        self.max_delay = parse_duration(max_delay)
        self.current = MIN_TIMESTAMP
        self._max_timestamp: Dict[int, Optional[int]] = {p: None for p in partitions}

    def observe(self, timestamp: int, partition: int = 0) -> None:
        seen = self._max_timestamp.get(partition)
        if seen is None or timestamp > seen:
            self._max_timestamp[partition] = timestamp

    def partition_watermark(self, partition: int) -> int:
        seen = self._max_timestamp.get(partition)
        if seen is None:
            return MIN_TIMESTAMP
        return seen - self.max_delay - 1

    def advance(self) -> Optional[int]:
        """Recompute the watermark. Returns the new value if it moved, else ``None``."""
        if not self._max_timestamp:
            return None
        candidate = min(self.partition_watermark(p) for p in self._max_timestamp)
        if candidate <= self.current:
            return None
        self.current = candidate
        return candidate
