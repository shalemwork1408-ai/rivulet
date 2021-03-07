"""Writing results out."""

import json
from typing import IO, Any, Iterable

from .records import Record
from .windowing import WindowResult


def to_json(item: Any) -> str:
    """One line of JSON for a ``WindowResult``, a ``Record`` or a plain value."""
    if isinstance(item, WindowResult):
        data = item.to_dict()
    elif isinstance(item, Record):
        data = {
            "ts": item.timestamp,
            "key": item.key,
            "partition": item.partition,
            "offset": item.offset,
            "value": item.value,
        }
    else:
        data = item
    return json.dumps(data, default=_fallback)


def _fallback(obj: Any) -> Any:
    if isinstance(obj, (set, frozenset)):
        return sorted(obj, key=repr)
    if isinstance(obj, tuple):
        return list(obj)
    raise TypeError(f"{type(obj).__name__} is not JSON serializable")


def write_jsonl(items: Iterable[Any], out: IO[str]) -> int:
    """Write one JSON object per line; returns how many were written."""
    count = 0
    for item in items:
        out.write(to_json(item))
        out.write("\n")
        count += 1
    return count
