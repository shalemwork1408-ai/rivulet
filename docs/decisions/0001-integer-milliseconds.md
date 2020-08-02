# ADR-0001: Event time is integer milliseconds

Status: accepted (2020-08)

## Context

Timestamps reach us as epoch seconds (float), epoch milliseconds, ISO-8601 strings with and
without offsets, and `datetime` objects with and without a `tzinfo`. Window boundaries are
computed with `%` and compared with `<=`. Floats make both of those approximate:
`0.1 + 0.2 != 0.3`, and a record at `59.999999999` can land on either side of a boundary
depending on how it was produced.

## Decision

Inside rivulet, event time is a Python `int`: milliseconds since the Unix epoch, UTC. A
`Record` refuses anything else. Durations are `int` milliseconds too.

Conversion happens at the edges, once: sources and the CLI parse ISO-8601 and timezone-aware
`datetime`s with `to_millis` / `parse_timestamp`. A naive `datetime` is an error, never a
guess.

## Consequences

- Window arithmetic is exact, and the same input gives the same windows on every machine.
- Sub-millisecond precision is lost. Nothing we have needs it.
- Python ints don't overflow, so `MIN_TIMESTAMP` and `MAX_TIMESTAMP` are sentinels we chose
  (the signed 64-bit range), not hardware limits.
