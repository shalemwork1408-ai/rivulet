"""The unit of data that flows through a pipeline."""

from dataclasses import dataclass, replace
from typing import Any


@dataclass(frozen=True)
class Record:
    """A value with an event timestamp.

    ``timestamp`` is event time in epoch milliseconds. ``key`` is set by
    ``Pipeline.key_by``. ``partition`` and ``offset`` say where the record came from;
    sources fill them in, and they are what checkpoints remember.
    """

    value: Any
    timestamp: int
    key: Any = None
    partition: int = 0
    offset: int = -1

    def __post_init__(self) -> None:
        if isinstance(self.timestamp, bool) or not isinstance(self.timestamp, int):
            raise TypeError(f"timestamp must be an int, got {self.timestamp!r}")

    def with_value(self, value: Any) -> "Record":
        return replace(self, value=value)

    def with_key(self, key: Any) -> "Record":
        return replace(self, key=key)
