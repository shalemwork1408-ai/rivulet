"""Durations and timestamps.

Event time in rivulet is always an ``int``: milliseconds since the Unix epoch, UTC.
Durations are ``int`` milliseconds too, or strings such as ``"250ms"``, ``"5s"`` and
``"1h30m"``.
"""

import re
from datetime import datetime, timedelta, timezone
from typing import Any, Union

from .errors import ConfigError

MIN_TIMESTAMP = -(2 ** 63)
MAX_TIMESTAMP = 2 ** 63 - 1

Duration = Union[int, str]

_UNITS = (
    ("w", 7 * 24 * 3_600_000),
    ("d", 24 * 3_600_000),
    ("h", 3_600_000),
    ("m", 60_000),
    ("s", 1_000),
    ("ms", 1),
)
_FACTOR = dict(_UNITS)
_PART = re.compile(r"(\d+)(ms|s|m|h|d|w)")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def parse_duration(value: Duration) -> int:
    """Return a duration in milliseconds.

    >>> parse_duration("1h30m")
    5400000
    >>> parse_duration(250)
    250
    """
    if isinstance(value, bool):
        raise ConfigError(f"not a duration: {value!r}")
    if isinstance(value, int):
        if value < 0:
            raise ConfigError(f"duration must not be negative: {value}")
        return value
    if not isinstance(value, str):
        raise ConfigError(f"not a duration: {value!r}")
    text = value.strip().lower()
    if not text:
        raise ConfigError("empty duration")
    if text.isdigit():
        return int(text)
    total = 0
    pos = 0
    seen = set()
    for match in _PART.finditer(text):
        if match.start() != pos:
            break
        unit = match.group(2)
        if unit in seen:
            raise ConfigError(f"unit {unit!r} repeated in duration {value!r}")
        seen.add(unit)
        total += int(match.group(1)) * _FACTOR[unit]
        pos = match.end()
    if pos != len(text):
        raise ConfigError(f"not a duration: {value!r}")
    return total


def format_duration(millis: int) -> str:
    """The shortest string that parses back to ``millis``.

    >>> format_duration(5400000)
    '1h30m'
    """
    if millis < 0:
        raise ValueError(f"duration must not be negative: {millis}")
    if millis == 0:
        return "0ms"
    parts = []
    rest = millis
    for unit, factor in _UNITS:
        count, rest = divmod(rest, factor)
        if count:
            parts.append(f"{count}{unit}")
    return "".join(parts)


def align(timestamp: int, step: int, offset: int = 0) -> int:
    """The start of the bucket that contains ``timestamp``, for buckets of length
    ``step`` that start at ``offset + k * step``.

    >>> align(125, 60)
    120
    >>> align(130, 60, offset=5)
    125
    """
    return timestamp - timestamp % step + offset


def to_millis(value: Union[int, datetime]) -> int:
    """Convert an ``int`` or a timezone-aware ``datetime`` to epoch milliseconds."""
    if isinstance(value, bool):
        raise TypeError(f"not a timestamp: {value!r}")
    if isinstance(value, int):
        return value
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"timestamp needs a UTC offset: {value.isoformat()}")
        delta = value - _EPOCH
        return (delta.days * 86_400 + delta.seconds) * 1000 + delta.microseconds // 1000
    raise TypeError(f"not a timestamp: {value!r}")


def parse_timestamp(text: str) -> int:
    """Parse epoch milliseconds (``"1581499800000"``) or ISO-8601 with a UTC offset
    (``"2020-02-12T09:30:00Z"``, ``"2020-02-12T03:30:00-06:00"``)."""
    stripped = text.strip()
    if stripped.lstrip("-").isdigit():
        return int(stripped)
    if stripped.endswith(("Z", "z")):
        stripped = stripped[:-1] + "+00:00"
    try:
        moment = datetime.fromisoformat(stripped)
    except ValueError:
        raise ValueError(f"not a timestamp: {text!r}") from None
    return to_millis(moment)


def coerce_timestamp(value: Any) -> int:
    """Epoch milliseconds from an ``int``, an aware ``datetime`` or an ISO-8601 string.

    Raises ``TypeError`` or ``ValueError`` for anything else.
    """
    if isinstance(value, str):
        return parse_timestamp(value)
    return to_millis(value)


def format_timestamp(millis: int) -> str:
    """ISO-8601 in UTC with millisecond precision, e.g. ``2020-02-12T09:30:00.000Z``."""
    moment = _EPOCH + timedelta(milliseconds=millis)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"
