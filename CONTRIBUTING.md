# Contributing

## Setup

```sh
python -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt -e .
```

## Before you push

```sh
black src tests examples
isort src tests examples
flake8 src tests examples
pytest
python examples/clickstream.py
```

CI runs the same checks on Python 3.8 and 3.9.

## Ground rules

- [docs/semantics.md](docs/semantics.md) is the contract. A change in behavior changes that
  page in the same commit, with a test that pins the new behavior.
- Output order is part of the contract. Never iterate a `set` or rely on hash order on a
  path that produces results.
- Anything that holds state between records must survive a checkpoint: add it to
  `snapshot()` / `restore()` and test that a run split at every position gives the same
  output as one that is not split.
- Event time is `int` milliseconds everywhere inside the library
  ([ADR-0001](docs/decisions/0001-integer-milliseconds.md)).

## Releasing

1. Move the changes into a new section of `CHANGELOG.md`.
2. Bump `__version__` in `src/rivulet/__init__.py`.
3. Commit as "Release X.Y.Z" and tag `vX.Y.Z`.
