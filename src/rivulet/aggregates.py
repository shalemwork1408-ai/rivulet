"""Aggregates: what a window computes over the records in it.

An aggregate never holds state itself. It creates an accumulator, folds values into it,
merges two accumulators, and turns an accumulator into a result. Keeping the state
outside the aggregate is what lets windows merge and checkpoints save it.
"""

from typing import Any, Callable, Optional, Union

Field = Union[None, str, Callable[[Any], Any]]


def _getter(field: Field) -> Callable[[Any], Any]:
    if field is None:
        return lambda value: value
    if callable(field):
        return field
    if isinstance(field, str):

        def get(value: Any) -> Any:
            if isinstance(value, dict):
                return value[field]
            return getattr(value, field)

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

    def __repr__(self) -> str:
        field = "" if self.field is None else repr(self.field)
        return f"{type(self).__name__}({field})"


class Count(Aggregate):
    """The number of records."""

    name = "count"

    def create(self) -> int:
        return 0

    def add(self, acc: int, value: Any) -> int:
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


class CountDistinct(Aggregate):
    """The number of distinct values of a field. Values must be hashable."""

    name = "distinct"

    def create(self) -> Any:
        return frozenset()

    def add(self, acc: Any, value: Any) -> Any:
        item = self._get(value)
        if item is None or item in acc:
            return acc
        return acc | {item}

    def merge(self, left: Any, right: Any) -> Any:
        return left | right

    def result(self, acc: Any) -> int:
        return len(acc)
