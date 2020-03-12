"""The window operator: keyed window state that fires as the watermark passes."""

from dataclasses import dataclass
from typing import Any, Dict, List

from .aggregates import Aggregate
from .records import Record
from .timeutil import MAX_TIMESTAMP, MIN_TIMESTAMP
from .windows import Window, WindowAssigner


@dataclass(frozen=True)
class WindowResult:
    """The result of one window for one key."""

    key: Any
    window: Window
    value: Any


class WindowOperator:
    """Folds records into per-key windows and emits a window once the watermark
    reaches its last timestamp.

    A watermark ``w`` promises that no more records with a timestamp ``<= w`` will
    arrive, so a window ``[start, end)`` is complete once ``w >= end - 1``.
    """

    def __init__(self, assigner: WindowAssigner, aggregate: Aggregate) -> None:
        self.assigner = assigner
        self.aggregate = aggregate
        self.watermark = MIN_TIMESTAMP
        self._state: Dict[Any, Dict[Window, Any]] = {}

    def process(self, record: Record) -> List[WindowResult]:
        for window in self.assigner.assign(record.timestamp):
            if window.max_timestamp <= self.watermark:
                continue
            slots = self._state.setdefault(record.key, {})
            acc = slots.get(window)
            if acc is None:
                acc = self.aggregate.create()
            slots[window] = self.aggregate.add(acc, record.value)
        return []

    def advance(self, watermark: int) -> List[WindowResult]:
        """Move the watermark forward and return the windows it completes."""
        if watermark <= self.watermark:
            return []
        self.watermark = watermark
        results = []
        for key, slots in list(self._state.items()):
            due = [window for window in slots if window.max_timestamp <= watermark]
            for window in due:
                acc = slots.pop(window)
                results.append(WindowResult(key, window, self.aggregate.result(acc)))
            if not slots:
                del self._state[key]
        return results

    def flush(self) -> List[WindowResult]:
        """Fire every remaining window, as at the end of the input."""
        return self.advance(MAX_TIMESTAMP)

    @property
    def open_windows(self) -> int:
        return sum(len(slots) for slots in self._state.values())
