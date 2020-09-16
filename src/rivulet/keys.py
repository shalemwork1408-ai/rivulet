"""Ordering record keys deterministically."""

from typing import Any, Tuple

from .errors import CheckpointError

_SCALARS = (str, int, float, bool, type(None))


def key_order(key: Any) -> Tuple[Any, ...]:
    """A sort key that orders any mix of record keys the same way on every run.

    ``None`` first, then booleans, numbers, strings and tuples (element by element);
    anything else sorts last, by type name and ``repr``.
    """
    if key is None:
        return (0,)
    if isinstance(key, bool):
        return (1, int(key))
    if isinstance(key, (int, float)):
        return (2, key)
    if isinstance(key, str):
        return (3, key)
    if isinstance(key, tuple):
        return (4, tuple(key_order(item) for item in key))
    return (5, type(key).__name__, repr(key))


def check_json_key(key: Any, what: str = "key") -> Any:
    """Return ``key`` if it survives a JSON round trip unchanged, else raise.

    Checkpoints are JSON, so only scalar keys and ids (str, int, float, bool, None)
    can be saved. A tuple would come back as a list.
    """
    if not isinstance(key, _SCALARS):
        raise CheckpointError(
            f"cannot checkpoint {what} {key!r}: only str, int, float, bool and None"
            " can be saved"
        )
    return key
