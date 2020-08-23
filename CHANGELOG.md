# Changelog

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
