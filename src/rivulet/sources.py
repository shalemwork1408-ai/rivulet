"""Sources: where records come from."""

from typing import Any, Iterable, Iterator, List

from .aggregates import Field, _getter
from .records import Record


class Source:
    """An ordered, replayable sequence of records."""

    def __iter__(self) -> Iterator[Record]:
        raise NotImplementedError


class ListSource(Source):
    """Records held in memory, read in list order.

    Each record's ``offset`` is its index in the list, unless it already has one.
    """

    def __init__(self, records: Iterable[Record]) -> None:
        self._records: List[Record] = []
        for index, record in enumerate(records):
            if record.offset < 0:
                record = Record(
                    record.value, record.timestamp, record.key, record.partition, index
                )
            self._records.append(record)

    @classmethod
    def from_values(cls, values: Iterable[Any], timestamp: Field) -> "ListSource":
        """Build a source from plain values, reading each timestamp from a field."""
        get = _getter(timestamp)
        return cls(Record(value, get(value)) for value in values)

    def __iter__(self) -> Iterator[Record]:
        return iter(self._records)

    def __len__(self) -> int:
        return len(self._records)
