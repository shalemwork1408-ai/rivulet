# ADR-0003: Checkpoints are source positions plus operator state, as JSON

Status: accepted (2020-10)

## Context

A long job over a large file has to survive a restart without recounting the first half or
losing the second. Two broad options:

1. Write the output transactionally and replay the input until we reach the last committed
   result. Needs a sink that can be queried and deduplicated.
2. Snapshot the state of the job between two records, together with how far into the
   source it had read, and resume from there.

Rivulet runs in one process and processes one record at a time, so there is always a clean
point between two records where nothing is in flight. Option 2 is cheap here.

## Decision

`Runner.snapshot()` returns plain JSON data:

| Field | What |
|---|---|
| `format` | `1`. Bumped on any incompatible change. |
| `pipeline` | `Pipeline.describe()`. Resume refuses a checkpoint from a different pipeline. |
| `position` | Source records consumed. The resumed runner reads from there. |
| `finished` | Whether the end of input was reached and flushed. |
| `watermarks` | The tracker: current watermark and the largest timestamp per partition. |
| `window` | Every open window slot: key, bounds, accumulator (`Aggregate.to_state`), firings. |
| `dedupe` | The kept timestamps of every `deduplicate` step. |

`save_checkpoint` writes it with write-to-temp-and-rename, so a crash mid-write leaves the
previous checkpoint intact.

**The contract:** for any split point, the output of a run that stops, checkpoints, and is
resumed from that checkpoint (through a file or not) is exactly the output of a run that
never stopped: the same results, in the same order, with the same `kind` and `firing`, and
the same late records.

## Consequences

- A checkpoint is only as good as `to_state`/`from_state`: every aggregate must survive a
  JSON round trip.
- Keys and dedupe ids must be JSON scalars. Tuples come back as lists, so they are refused
  when the snapshot is taken rather than failing on resume.
- Idleness is processing-time state and is not saved: after a resume every partition starts
  out active.
- Resuming re-reads the source from the beginning and skips `position` records. Fine for
  files; a seekable source can override `Source.read(start)`.
