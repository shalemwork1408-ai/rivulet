"""Checkpoint files: a runner snapshot saved as JSON."""

import json
import os
from typing import Any, Dict, Union

from .errors import CheckpointError

PathLike = Union[str, "os.PathLike[str]"]


def save_checkpoint(snapshot: Dict[str, Any], path: PathLike) -> None:
    """Write ``snapshot`` to ``path`` atomically: readers see the old file or the new
    one, never half of one."""
    path = os.fspath(path)
    tmp = f"{path}.tmp"
    try:
        text = json.dumps(snapshot, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise CheckpointError(f"snapshot is not JSON: {exc}") from None
    with open(tmp, "w", encoding="utf-8") as out:
        out.write(text)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, path)


def load_checkpoint(path: PathLike) -> Dict[str, Any]:
    """Read a checkpoint written by ``save_checkpoint``."""
    path = os.fspath(path)
    try:
        with open(path, encoding="utf-8") as inp:
            snapshot = json.load(inp)
    except OSError as exc:
        raise CheckpointError(f"cannot read checkpoint {path}: {exc}") from None
    except ValueError as exc:
        raise CheckpointError(f"checkpoint {path} is not valid JSON: {exc}") from None
    if not isinstance(snapshot, dict) or "format" not in snapshot:
        raise CheckpointError(f"{path} is not a rivulet checkpoint")
    return snapshot
