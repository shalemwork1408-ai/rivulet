"""Windows and the assigners that put timestamps into them."""

from dataclasses import dataclass
from typing import List

from .errors import ConfigError
from .timeutil import Duration, format_duration, format_timestamp, parse_duration


@dataclass(frozen=True, order=True)
class Window:
    """The half-open event-time interval ``[start, end)``."""

    start: int
    end: int

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise ValueError(f"empty window: [{self.start}, {self.end})")

    @property
    def max_timestamp(self) -> int:
        """The last timestamp that belongs to the window."""
        return self.end - 1

    def contains(self, timestamp: int) -> bool:
        return self.start <= timestamp < self.end

    def __str__(self) -> str:
        return f"[{format_timestamp(self.start)}, {format_timestamp(self.end)})"


class WindowAssigner:
    """Decides which windows a timestamp belongs to."""

    def assign(self, timestamp: int) -> List[Window]:
        raise NotImplementedError


def _positive(value: Duration, what: str) -> int:
    millis = parse_duration(value)
    if millis <= 0:
        raise ConfigError(f"{what} must be positive, got {value!r}")
    return millis


class Tumbling(WindowAssigner):
    """Fixed-size, non-overlapping windows aligned to the epoch."""

    def __init__(self, size: Duration) -> None:
        self.size = _positive(size, "window size")

    def assign(self, timestamp: int) -> List[Window]:
        start = timestamp - timestamp % self.size
        return [Window(start, start + self.size)]

    def __repr__(self) -> str:
        return f"Tumbling({format_duration(self.size)!r})"


class Sliding(WindowAssigner):
    """Windows of ``size`` that start every ``slide``; a timestamp is in several.

    ``slide`` may be larger than ``size``, in which case some timestamps fall in no
    window at all.
    """

    def __init__(self, size: Duration, slide: Duration) -> None:
        self.size = _positive(size, "window size")
        self.slide = _positive(slide, "window slide")

    def assign(self, timestamp: int) -> List[Window]:
        last_start = timestamp - timestamp % self.slide
        windows = []
        start = last_start
        while start > timestamp - self.size:
            windows.append(Window(start, start + self.size))
            start -= self.slide
        windows.reverse()
        return windows

    def __repr__(self) -> str:
        size, slide = format_duration(self.size), format_duration(self.slide)
        return f"Sliding({size!r}, {slide!r})"
