"""Windows and the assigners that put timestamps into them."""

from dataclasses import dataclass
from typing import Iterable, List

from .errors import ConfigError
from .timeutil import Duration, align, format_duration, format_timestamp, parse_duration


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

    def intersects(self, other: "Window") -> bool:
        """True if the windows share at least one timestamp."""
        return self.start < other.end and other.start < self.end

    def cover(self, other: "Window") -> "Window":
        """The smallest window that contains both."""
        return Window(min(self.start, other.start), max(self.end, other.end))

    def __str__(self) -> str:
        return f"[{format_timestamp(self.start)}, {format_timestamp(self.end)})"


class WindowAssigner:
    """Decides which windows a timestamp belongs to.

    A *merging* assigner (sessions) hands out provisional windows that the window
    operator merges with the overlapping windows it already holds for the same key.
    """

    merging = False

    def assign(self, timestamp: int) -> List[Window]:
        raise NotImplementedError


def _positive(value: Duration, what: str) -> int:
    millis = parse_duration(value)
    if millis <= 0:
        raise ConfigError(f"{what} must be positive, got {value!r}")
    return millis


def _offset(value: Duration, step: int, what: str) -> int:
    millis = parse_duration(value)
    if millis >= step:
        raise ConfigError(f"offset must be shorter than the {what}, got {value!r}")
    return millis


def _offset_repr(offset: int) -> str:
    return f", offset={format_duration(offset)!r}" if offset else ""


class Tumbling(WindowAssigner):
    """Fixed-size, non-overlapping windows aligned to the epoch.

    ``offset`` shifts every boundary: ``Tumbling("1d", offset="5h")`` gives days
    that start at 05:00 UTC, which is midnight in UTC-5.
    """

    def __init__(self, size: Duration, offset: Duration = 0) -> None:
        self.size = _positive(size, "window size")
        self.offset = _offset(offset, self.size, "window size")

    def assign(self, timestamp: int) -> List[Window]:
        start = align(timestamp, self.size, self.offset)
        return [Window(start, start + self.size)]

    def __repr__(self) -> str:
        return f"Tumbling({format_duration(self.size)!r}{_offset_repr(self.offset)})"


class Sliding(WindowAssigner):
    """Windows of ``size`` that start every ``slide``; a timestamp is in several.

    ``slide`` may be larger than ``size``, in which case some timestamps fall in no
    window at all. ``offset`` shifts the start of every window, as for ``Tumbling``.
    """

    def __init__(self, size: Duration, slide: Duration, offset: Duration = 0) -> None:
        self.size = _positive(size, "window size")
        self.slide = _positive(slide, "window slide")
        self.offset = _offset(offset, self.slide, "slide")

    def assign(self, timestamp: int) -> List[Window]:
        last_start = align(timestamp, self.slide, self.offset)
        windows = []
        start = last_start
        while start > timestamp - self.size:
            windows.append(Window(start, start + self.size))
            start -= self.slide
        windows.reverse()
        return windows

    def __repr__(self) -> str:
        size, slide = format_duration(self.size), format_duration(self.slide)
        return f"Sliding({size!r}, {slide!r}{_offset_repr(self.offset)})"


class Session(WindowAssigner):
    """Per-key sessions of activity separated by at least ``gap`` of silence.

    A record at ``t`` starts the provisional window ``[t, t + gap)``; overlapping
    windows of the same key merge. Two records exactly ``gap`` apart are in
    different sessions.
    """

    merging = True

    def __init__(self, gap: Duration) -> None:
        self.gap = _positive(gap, "session gap")

    def assign(self, timestamp: int) -> List[Window]:
        return [Window(timestamp, timestamp + self.gap)]

    def __repr__(self) -> str:
        return f"Session({format_duration(self.gap)!r})"


def merge_windows(windows: Iterable[Window]) -> List[Window]:
    """Merge overlapping windows; the result is sorted and pairwise disjoint."""
    merged: List[Window] = []
    for window in sorted(windows):
        if merged and merged[-1].intersects(window):
            merged[-1] = merged[-1].cover(window)
        else:
            merged.append(window)
    return merged


def parse_window(spec: str) -> WindowAssigner:
    """Build an assigner from a spec such as ``tumbling:1m``, ``tumbling:1d+5h``
    (with an offset), ``sliding:10m/1m`` or ``session:30m``."""
    kind, _, args = spec.partition(":")
    kind = kind.strip().lower()
    if not args:
        raise ConfigError(f"window spec needs a size, e.g. tumbling:1m: {spec!r}")
    args, plus, offset = args.partition("+")
    if plus and kind == "session":
        raise ConfigError(f"session windows take no offset: {spec!r}")
    if kind == "tumbling":
        return Tumbling(args, offset or 0)
    if kind == "sliding":
        size, slash, slide = args.partition("/")
        if not slash:
            raise ConfigError(f"sliding window needs size/slide, e.g. 10m/1m: {spec!r}")
        return Sliding(size, slide, offset or 0)
    if kind == "session":
        return Session(args)
    raise ConfigError(f"unknown window kind {kind!r} in {spec!r}")
