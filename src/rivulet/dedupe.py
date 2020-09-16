"""Deduplication by id within an event-time horizon."""

import bisect
from typing import Any, Dict, List

from .aggregates import Field, _getter
from .keys import check_json_key, key_order
from .records import Record
from .timeutil import Duration, parse_duration


class Deduplicator:
    """Keeps the first record for each id and drops the copies that follow.

    A record is a duplicate when a record with the same id and a timestamp less than
    ``within`` away from it has already been kept. Records with the same id that are
    further apart are both kept: ``within`` is how far apart two deliveries of one
    event can be.

    State is bounded by the watermark. Once the watermark is ``w``, a record that is
    not late has a timestamp above ``w``, so a kept timestamp ``t <= w - within`` can
    never match again and is forgotten. A *late* copy of such a record is no longer
    recognized as a duplicate.
    """

    def __init__(self, by: Field, within: Duration) -> None:
        self.by = by
        self._get = _getter(by)
        self.within = parse_duration(within)
        self._kept: Dict[Any, List[int]] = {}

    def keep(self, record: Record) -> bool:
        """True if ``record`` is new, False if it duplicates one already kept."""
        ident = self._get(record.value)
        kept = self._kept.setdefault(ident, [])
        i = bisect.bisect_left(kept, record.timestamp)
        for j in (i - 1, i):
            if 0 <= j < len(kept) and abs(kept[j] - record.timestamp) < self.within:
                return False
        kept.insert(i, record.timestamp)
        return True

    def advance(self, watermark: int) -> None:
        """Forget kept timestamps that no record above ``watermark`` can match."""
        horizon = watermark - self.within
        for ident in list(self._kept):
            kept = self._kept[ident]
            del kept[: bisect.bisect_right(kept, horizon)]
            if not kept:
                del self._kept[ident]

    @property
    def size(self) -> int:
        """How many kept timestamps are held in state."""
        return sum(len(kept) for kept in self._kept.values())

    def snapshot(self) -> List[List[Any]]:
        """The kept timestamps as ``[[id, [timestamps...]], ...]``."""
        return [
            [check_json_key(ident, "id"), list(self._kept[ident])]
            for ident in sorted(self._kept, key=key_order)
        ]

    def restore(self, snapshot: List[List[Any]]) -> None:
        self._kept = {ident: list(kept) for ident, kept in snapshot}
