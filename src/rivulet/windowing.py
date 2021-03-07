"""The window operator: keyed window state that fires as the watermark passes."""

import heapq
import itertools
from dataclasses import dataclass
from typing import Any, Dict, List, Tuple, Union

from .aggregates import Aggregate
from .keys import check_json_key, key_order
from .records import Record
from .timeutil import (
    MAX_TIMESTAMP,
    MIN_TIMESTAMP,
    Duration,
    format_timestamp,
    parse_duration,
)
from .windows import Window, WindowAssigner

ON_TIME = "on_time"
LATE = "late"


@dataclass(frozen=True)
class WindowResult:
    """The result of one window for one key.

    ``kind`` is ``"on_time"`` when the watermark completed the window and ``"late"``
    when a late record changed a window that had already been emitted. ``firing``
    counts the emissions of the window: 0 for the first, 1 for the next, ...
    """

    key: Any
    window: Window
    value: Any
    kind: str = ON_TIME
    firing: int = 0

    def to_dict(self) -> Dict[str, Any]:
        """A JSON-friendly dict; ``start`` and ``end`` are ISO-8601 strings."""
        return {
            "key": self.key,
            "start": format_timestamp(self.window.start),
            "end": format_timestamp(self.window.end),
            "kind": self.kind,
            "firing": self.firing,
            "value": self.value,
        }


@dataclass(frozen=True)
class LateRecord:
    """A record that arrived after every window it belongs to had expired."""

    record: Record
    watermark: int


Output = Union[WindowResult, LateRecord]
Timer = Tuple[int, int, Any, Window]


class _Slot:
    """The state of one window of one key.

    ``pending`` is true while the slot holds data the watermark has not yet emitted.
    """

    __slots__ = ("acc", "firings", "pending")

    def __init__(self, acc: Any, firings: int = 0) -> None:
        self.acc = acc
        self.firings = firings
        self.pending = True


class WindowOperator:
    """Folds records into per-key windows and emits a window once the watermark
    reaches its last timestamp.

    A watermark ``w`` promises that no more records with a timestamp ``<= w`` will
    arrive, so a window ``[start, end)`` is complete once ``w >= end - 1``. Its state
    is kept for ``allowed_lateness`` more: a record that lands in it meanwhile
    re-emits the window as a ``"late"`` result. After that the window expires, and
    records for it come out as ``LateRecord``.
    """

    def __init__(
        self,
        assigner: WindowAssigner,
        aggregate: Aggregate,
        allowed_lateness: Duration = 0,
    ) -> None:
        self.assigner = assigner
        self.aggregate = aggregate
        self.allowed_lateness = parse_duration(allowed_lateness)
        self.watermark = MIN_TIMESTAMP
        self._state: Dict[Any, Dict[Window, _Slot]] = {}
        # Min-heaps of (time, sequence, key, window). Entries are not removed when a
        # session merge replaces a window; they are skipped when they come due.
        self._fire_timers: List[Timer] = []
        self._cleanup_timers: List[Timer] = []
        self._sequence = itertools.count()

    def _new_slot(self, key: Any, window: Window, slot: _Slot) -> _Slot:
        self._state.setdefault(key, {})[window] = slot
        fire_at = window.max_timestamp
        cleanup_at = window.max_timestamp + self.allowed_lateness
        heapq.heappush(self._fire_timers, (fire_at, next(self._sequence), key, window))
        heapq.heappush(
            self._cleanup_timers, (cleanup_at, next(self._sequence), key, window)
        )
        return slot

    def _expired(self, window: Window, watermark: int) -> bool:
        return watermark >= window.max_timestamp + self.allowed_lateness

    def process(self, record: Record) -> List[Output]:
        windows = self.assigner.assign(record.timestamp)
        live = [w for w in windows if not self._expired(w, self.watermark)]
        if not live:
            return [LateRecord(record, self.watermark)] if windows else []
        slots = self._state.setdefault(record.key, {})
        if self.assigner.merging:
            live = [self._merge_into(record.key, slots, window) for window in live]
        out: List[Output] = []
        for window in live:
            slot = slots.get(window)
            if slot is None:
                slot = self._new_slot(
                    record.key, window, _Slot(self.aggregate.create())
                )
            slot.acc = self.aggregate.add(slot.acc, record.value)
            if window.max_timestamp <= self.watermark:
                out.append(self._emit(record.key, window, slot, LATE))
            else:
                slot.pending = True
        return out

    def _merge_into(
        self, key: Any, slots: Dict[Window, _Slot], window: Window
    ) -> Window:
        """Merge ``window`` with every overlapping window in ``slots``.

        The merged slot keeps the highest firing count of the slots it replaces, so
        its next emission continues their numbering.
        """
        overlapping = sorted(w for w in slots if w.intersects(window))
        if not overlapping:
            return window
        merged = window
        acc = self.aggregate.create()
        firings = 0
        for other in overlapping:
            merged = merged.cover(other)
            slot = slots.pop(other)
            acc = self.aggregate.merge(acc, slot.acc)
            firings = max(firings, slot.firings)
        self._new_slot(key, merged, _Slot(acc, firings))
        return merged

    def _emit(self, key: Any, window: Window, slot: _Slot, kind: str) -> WindowResult:
        result = self.aggregate.result(slot.acc)
        emitted = WindowResult(key, window, result, kind, slot.firings)
        slot.firings += 1
        slot.pending = False
        return emitted

    def advance(self, watermark: int) -> List[Output]:
        """Move the watermark forward and return the windows it completes.

        Windows come out ordered by end, then start, then key (see ``key_order``),
        whatever order their records arrived in.
        """
        if watermark <= self.watermark:
            return []
        self.watermark = watermark
        due = {}
        while self._fire_timers and self._fire_timers[0][0] <= watermark:
            _, _, key, window = heapq.heappop(self._fire_timers)
            slot = self._state.get(key, {}).get(window)
            if slot is not None and slot.pending:
                due[(window.end, window.start, key_order(key))] = (key, window, slot)
        out: List[Output] = []
        for order in sorted(due):
            key, window, slot = due[order]
            out.append(self._emit(key, window, slot, ON_TIME))
        while self._cleanup_timers and self._cleanup_timers[0][0] <= watermark:
            _, _, key, window = heapq.heappop(self._cleanup_timers)
            slots = self._state.get(key)
            if slots is not None and window in slots:
                del slots[window]
                if not slots:
                    del self._state[key]
        return out

    def flush(self) -> List[Output]:
        """Fire every remaining window, as at the end of the input."""
        return self.advance(MAX_TIMESTAMP)

    def snapshot(self) -> Dict[str, Any]:
        """The operator state as plain JSON data."""
        windows = []
        for key in sorted(self._state, key=key_order):
            check_json_key(key)
            for window, slot in sorted(self._state[key].items()):
                state = self.aggregate.to_state(slot.acc)
                windows.append([key, window.start, window.end, state, slot.firings])
        return {"watermark": self.watermark, "windows": windows}

    def restore(self, snapshot: Dict[str, Any]) -> None:
        """Replace the operator state with a ``snapshot()``."""
        self.watermark = snapshot["watermark"]
        self._state = {}
        self._fire_timers = []
        self._cleanup_timers = []
        for key, start, end, state, firings in snapshot["windows"]:
            slot = _Slot(self.aggregate.from_state(state), firings)
            self._new_slot(key, Window(start, end), slot)

    @property
    def open_windows(self) -> int:
        return sum(len(slots) for slots in self._state.values())
