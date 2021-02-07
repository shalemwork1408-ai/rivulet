"""Sources: where records come from."""

import itertools
import json
import os
from typing import Any, Iterable, Iterator, List, Optional, Sequence, Union

from .aggregates import Field, _getter
from .errors import SourceError
from .records import Record
from .timeutil import coerce_timestamp


class Source:
    """An ordered, replayable sequence of records.

    ``partitions`` lists the partitions the source is known to contain up front, so
    the watermark can wait for each of them. It may be empty.
    """

    partitions: Sequence[int] = ()

    def __iter__(self) -> Iterator[Record]:
        raise NotImplementedError

    def read(self, start: int = 0) -> Iterator[Record]:
        """Iterate from the ``start``-th record (0-based) to the end."""
        return itertools.islice(iter(self), start, None)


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
        self.partitions = sorted({r.partition for r in self._records})

    @classmethod
    def from_values(cls, values: Iterable[Any], timestamp: Field) -> "ListSource":
        """Build a source from plain values, reading each timestamp from a field.

        The field may hold epoch milliseconds, an aware ``datetime`` or an ISO-8601
        string with a UTC offset.
        """
        get = _getter(timestamp)
        return cls(Record(value, coerce_timestamp(get(value))) for value in values)

    def __iter__(self) -> Iterator[Record]:
        return iter(self._records)

    def read(self, start: int = 0) -> Iterator[Record]:
        return iter(self._records[start:])

    def __len__(self) -> int:
        return len(self._records)


class JsonLinesSource(Source):
    """One JSON object per line. Blank lines are skipped.

    ``time`` names the field that holds the event timestamp: epoch milliseconds, or
    an ISO-8601 string with a UTC offset such as ``"2021-02-07T10:00:00Z"``.
    A record's ``offset`` is its 1-based line number in the file.

    Files that interleave several upstream partitions (say, one per producer) can name
    the field that holds the partition number with ``partition``; each partition then
    gets its own watermark. List the partitions in ``partitions`` if they are known up
    front, so that a partition that starts late still holds the watermark back.
    """

    def __init__(
        self,
        path: Union[str, "os.PathLike[str]"],
        *,
        time: str = "ts",
        partition: Optional[str] = None,
        partitions: Sequence[int] = (),
    ) -> None:
        self.path = os.fspath(path)
        self.time = time
        self.partition = partition
        self.partitions = sorted(set(partitions))

    def __iter__(self) -> Iterator[Record]:
        with open(self.path, encoding="utf-8") as lines:
            for number, line in enumerate(lines, start=1):
                if not line.strip():
                    continue
                yield self._parse(line, number)

    def _parse(self, line: str, number: int) -> Record:
        where = f"{self.path}:{number}"
        try:
            value = json.loads(line)
        except ValueError as exc:
            raise SourceError(f"{where}: invalid JSON: {exc}") from None
        if not isinstance(value, dict):
            raise SourceError(f"{where}: expected a JSON object")
        if self.time not in value:
            raise SourceError(f"{where}: missing time field {self.time!r}")
        raw = value[self.time]
        if isinstance(raw, (bool, float)) or not isinstance(raw, (int, str)):
            raise SourceError(f"{where}: {self.time!r} is not a timestamp: {raw!r}")
        try:
            timestamp = coerce_timestamp(raw)
        except (TypeError, ValueError):
            raise SourceError(
                f"{where}: {self.time!r} is not a timestamp: {raw!r}"
            ) from None
        partition = 0
        if self.partition is not None:
            partition = value.get(self.partition)
            if isinstance(partition, bool) or not isinstance(partition, int):
                raise SourceError(
                    f"{where}: partition field {self.partition!r} must hold an int,"
                    f" got {partition!r}"
                )
        return Record(value, timestamp, partition=partition, offset=number)
