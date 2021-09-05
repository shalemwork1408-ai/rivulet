# Changelog

## 0.5.0 (2021-09-05)

- `rivulet inspect FILE` summarizes a checkpoint.
- CLI: `--late-output FILE` writes late records as JSON Lines.
- `Count(field)` counts the records where the field is not `None`; `count:FIELD` on the
  command line.
- `Pipeline` has a readable `repr`.
- The package ships a `py.typed` marker.
- README: how it works, and known limitations.

## 0.4.0 (2021-04-04)

- `JsonLinesSource(partition=..., partitions=...)` and `--partition` / `--partitions`: one
  watermark per upstream partition.
- Sources accept ISO-8601 timestamps (`"2021-02-07T10:00:00Z"`) and aware `datetime`s.
- `FieldError` names the missing field instead of a bare `KeyError`.
- `WindowResult.to_dict()` and `rivulet.sinks.write_jsonl`.
- `RunResult.stats`: records in and out, results and late records.
- Windows fire and expire from timer heaps instead of a scan of all state: large numbers of
  open windows no longer slow every watermark step down.
- `CountDistinct` and `TopK` update their accumulators in place.
- Documented the order of results and the window definitions in
  [docs/semantics.md](docs/semantics.md).

## 0.3.0 (2020-11-08)

- Checkpoints. `Pipeline.start(source)` returns a `Runner` that can run a few records at a
  time, take a `snapshot()` between runs, and be resumed with `Pipeline.resume(source,
  snapshot)`. `save_checkpoint` / `load_checkpoint` store snapshots as JSON files.
  See [ADR-0003](docs/decisions/0003-checkpoints.md).
- Aggregates gained `to_state` / `from_state`.
- CLI: `--checkpoint FILE`, `--checkpoint-every N` and `--limit N`.
- Tested on Python 3.9.

## 0.2.0 (2020-08-23)

- `rivulet` command: `aggregate` a JSON Lines file, and `windows` to see which windows a
  timestamp falls in.
- `TopK` and `Multi` aggregates; `--agg` can be repeated.
- Window offsets: `Tumbling("1d", offset="5h")`, `tumbling:1d+5h` on the command line.
- `Pipeline.flat_map` and `Pipeline.deduplicate(by, within=...)`.
- Idle partitions stop holding the watermark back (`idle_timeout`).
- Every source record moves the watermark, including records a `filter` drops. Before, a
  filtered-out record did not count, so windows could fire later than documented.

## 0.1.0 (2020-05-30)

First release.

- Tumbling, sliding and session windows over integer event time.
- Count, Sum, Min, Max, Mean and CountDistinct aggregates.
- Bounded out-of-orderness watermarks, tracked per partition.
- Allowed lateness: late records re-emit their window; expired ones go to a side output.
- Deterministic emission order.
- In-memory and JSON Lines sources.
