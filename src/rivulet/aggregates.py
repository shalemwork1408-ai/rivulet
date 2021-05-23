"""Aggregates: what a window computes over the records in it.

An aggregate never holds state itself. It creates an accumulator, folds values into it,
merges two accumulators, and turns an accumulator into a result. Keeping the state
outside the aggregate is what lets windows merge and checkpoints save it.

``add`` and ``merge`` may modify their first argument and return it, so callers must
always use the returned accumulator and never reuse the ones they passed in.
"""

from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from .errors import ConfigError, FieldError
from .keys import key_order

Field = Union[None, str, Callable[[Any], Any]]


def _getter(field: Field) -> Callable[[Any], Any]:
    if field is None:
        return lambda value: value
    if callable(field):
        return field
    if isinstance(field, str):

        def get(value: Any) -> Any:
            try:
                if isinstance(value, dict):
                    return value[field]
                return getattr(value, field)
            except (KeyError, AttributeError):
                shown = repr(value)
                if len(shown) > 80:
                    shown = shown[:77] + "..."
                raise FieldError(f"no field {field!r} in {shown}") from None

        return get
    raise TypeError(f"field must be None, a str or a callable, got {field!r}")


class Aggregate:
    """Base class. Subclasses implement the four methods below."""

    name = "aggregate"

    def __init__(self, field: Field = None) -> None:
        self.field = field
        self._get = _getter(field)

    def create(self) -> Any:
        raise NotImplementedError

    def add(self, acc: Any, value: Any) -> Any:
        raise NotImplementedError

    def merge(self, left: Any, right: Any) -> Any:
        raise NotImplementedError

    def result(self, acc: Any) -> Any:
        return acc

    def to_state(self, acc: Any) -> Any:
        """The accumulator as plain JSON data (for checkpoints)."""
        return acc

    def from_state(self, state: Any) -> Any:
        """Rebuild an accumulator from ``to_state`` output."""
        return state

    @property
    def label(self) -> str:
        """A column name for the result, such as ``count`` or ``sum_amount``."""
        if isinstance(self.field, str):
            return f"{self.name}_{self.field}"
        return self.name

    def __repr__(self) -> str:
        field = "" if self.field is None else repr(self.field)
        return f"{type(self).__name__}({field})"


class Count(Aggregate):
    """The number of records, or with a field, of records where it is not ``None``."""

    name = "count"

    def create(self) -> int:
        return 0

    def add(self, acc: int, value: Any) -> int:
        if self.field is not None and self._get(value) is None:
            return acc
        return acc + 1

    def merge(self, left: int, right: int) -> int:
        return left + right


class Sum(Aggregate):
    """The sum of a numeric field. ``None`` values are skipped."""

    name = "sum"

    def create(self) -> Any:
        return 0

    def add(self, acc: Any, value: Any) -> Any:
        number = self._get(value)
        if number is None:
            return acc
        return acc + number

    def merge(self, left: Any, right: Any) -> Any:
        return left + right


class _Extreme(Aggregate):
    def _pick(self, left: Any, right: Any) -> Any:
        raise NotImplementedError

    def create(self) -> Optional[Any]:
        return None

    def add(self, acc: Optional[Any], value: Any) -> Optional[Any]:
        return self.merge(acc, self._get(value))

    def merge(self, left: Optional[Any], right: Optional[Any]) -> Optional[Any]:
        if left is None:
            return right
        if right is None:
            return left
        return self._pick(left, right)


class Min(_Extreme):
    """The smallest value of a field, or ``None`` for no values."""

    name = "min"

    def _pick(self, left: Any, right: Any) -> Any:
        return right if right < left else left


class Max(_Extreme):
    """The largest value of a field, or ``None`` for no values."""

    name = "max"

    def _pick(self, left: Any, right: Any) -> Any:
        return right if right > left else left


class Mean(Aggregate):
    """The arithmetic mean of a field, or ``None`` for no values."""

    name = "mean"

    def create(self) -> Any:
        return (0, 0)

    def add(self, acc: Any, value: Any) -> Any:
        number = self._get(value)
        if number is None:
            return acc
        total, count = acc
        return (total + number, count + 1)

    def merge(self, left: Any, right: Any) -> Any:
        return (left[0] + right[0], left[1] + right[1])

    def result(self, acc: Any) -> Optional[float]:
        total, count = acc
        if count == 0:
            return None
        return total / count

    def to_state(self, acc: Any) -> Any:
        return list(acc)

    def from_state(self, state: Any) -> Any:
        return tuple(state)


class CountDistinct(Aggregate):
    """The number of distinct values of a field. Values must be hashable."""

    name = "distinct"

    def create(self) -> Any:
        return set()

    def add(self, acc: Any, value: Any) -> Any:
        item = self._get(value)
        if item is not None:
            acc.add(item)
        return acc

    def merge(self, left: Any, right: Any) -> Any:
        left |= right
        return left

    def result(self, acc: Any) -> int:
        return len(acc)

    def to_state(self, acc: Any) -> Any:
        return sorted(acc, key=key_order)

    def from_state(self, state: Any) -> Any:
        return set(state)


class TopK(Aggregate):
    """The ``k`` most frequent values of a field, most frequent first, as
    ``(value, count)`` pairs. Values must be hashable."""

    name = "topk"

    def __init__(self, k: int, field: Field = None) -> None:
        if isinstance(k, bool) or not isinstance(k, int) or k < 1:
            raise ConfigError(f"k must be a positive int, got {k!r}")
        super().__init__(field)
        self.k = k

    @property
    def label(self) -> str:
        if isinstance(self.field, str):
            return f"top{self.k}_{self.field}"
        return f"top{self.k}"

    def create(self) -> Dict[Any, int]:
        return {}

    def add(self, acc: Dict[Any, int], value: Any) -> Dict[Any, int]:
        item = self._get(value)
        if item is not None:
            acc[item] = acc.get(item, 0) + 1
        return acc

    def merge(self, left: Dict[Any, int], right: Dict[Any, int]) -> Dict[Any, int]:
        for item, count in right.items():
            left[item] = left.get(item, 0) + count
        return left

    def result(self, acc: Dict[Any, int]) -> List[Tuple[Any, int]]:
        ranked = sorted(acc.items(), key=lambda pair: -pair[1])
        return ranked[: self.k]

    def to_state(self, acc: Dict[Any, int]) -> Any:
        return dict(acc)

    def from_state(self, state: Any) -> Dict[Any, int]:
        return dict(state)

    def __repr__(self) -> str:
        field = "" if self.field is None else f", {self.field!r}"
        return f"TopK({self.k}{field})"


class Multi(Aggregate):
    """Several aggregates over the same records. The result is a dict by name.

    >>> Multi({"clicks": Count(), "spend": Sum("amount")})
    """

    name = "multi"

    def __init__(self, parts: Dict[str, Aggregate]) -> None:
        if not parts:
            raise ConfigError("Multi needs at least one aggregate")
        super().__init__(None)
        self.parts = dict(parts)

    def create(self) -> List[Any]:
        return [part.create() for part in self.parts.values()]

    def add(self, acc: List[Any], value: Any) -> List[Any]:
        return [part.add(a, value) for part, a in zip(self.parts.values(), acc)]

    def merge(self, left: List[Any], right: List[Any]) -> List[Any]:
        parts = self.parts.values()
        return [part.merge(a, b) for part, a, b in zip(parts, left, right)]

    def result(self, acc: List[Any]) -> Dict[str, Any]:
        items = zip(self.parts.items(), acc)
        return {name: part.result(a) for (name, part), a in items}

    def to_state(self, acc: List[Any]) -> Any:
        return [part.to_state(a) for part, a in zip(self.parts.values(), acc)]

    def from_state(self, state: Any) -> List[Any]:
        return [part.from_state(s) for part, s in zip(self.parts.values(), state)]

    def __repr__(self) -> str:
        return f"Multi({self.parts!r})"


_BY_NAME = {
    "count": Count,
    "sum": Sum,
    "min": Min,
    "max": Max,
    "mean": Mean,
    "distinct": CountDistinct,
    "topk": TopK,
}


def parse_aggregate(spec: str) -> Aggregate:
    """Build an aggregate from a spec such as ``count`` or ``sum:amount``."""
    name, _, field = spec.partition(":")
    name = name.strip().lower()
    if name not in _BY_NAME:
        known = ", ".join(sorted(_BY_NAME))
        raise ConfigError(f"unknown aggregate {name!r} (known: {known})")
    if name == "count":
        return Count(field or None)
    if name == "topk":
        k, _, field = field.partition(":")
        if not k.isdigit() or not field:
            raise ConfigError(
                f"topk needs a size and a field, e.g. topk:3:page: {spec!r}"
            )
        return TopK(int(k), field)
    if not field:
        raise ConfigError(f"{name} needs a field, e.g. {name}:amount")
    return _BY_NAME[name](field)
