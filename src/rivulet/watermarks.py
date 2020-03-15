"""Watermarks: how far event time has progressed.

A watermark ``w`` is a promise that no record with a timestamp ``<= w`` is still to
come. Rivulet derives it from the largest timestamp seen so far, minus the
out-of-orderness the input is allowed to have.
"""

from typing import Optional

from .timeutil import MIN_TIMESTAMP, Duration, parse_duration


class WatermarkTracker:
    """Bounded out-of-orderness: records may arrive up to ``max_delay`` late.

    After seeing a record at ``t`` the watermark is ``t - max_delay - 1``. With no
    delay, a record at ``t`` promises that nothing before ``t`` follows, which closes
    every window that ends at or before ``t``.
    """

    def __init__(self, max_delay: Duration = 0) -> None:
        self.max_delay = parse_duration(max_delay)
        self.current = MIN_TIMESTAMP
        self._max_timestamp: Optional[int] = None

    def observe(self, timestamp: int) -> None:
        if self._max_timestamp is None or timestamp > self._max_timestamp:
            self._max_timestamp = timestamp

    def advance(self) -> Optional[int]:
        """Recompute the watermark. Returns the new value if it moved, else ``None``."""
        if self._max_timestamp is None:
            return None
        candidate = self._max_timestamp - self.max_delay - 1
        if candidate <= self.current:
            return None
        self.current = candidate
        return candidate
