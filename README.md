# rivulet

Event-time stream processing for Python: windows, watermarks and late data.

Rivulet groups a stream of timestamped records into windows and aggregates each window
once event time has moved past it. Records may arrive out of order; a watermark tracks how
far event time has really progressed, and records that arrive too late are kept apart
instead of being silently miscounted.

It is a library, not a cluster. Everything runs in one process, deterministically: the same
input always gives the same output in the same order.

```python
from rivulet import Count, ListSource, Pipeline, Tumbling

clicks = ListSource.from_values(
    [
        {"ts": 1_000, "user": "ana"},
        {"ts": 62_000, "user": "ana"},
        {"ts": 30_000, "user": "bo"},
    ],
    timestamp="ts",
)

pipeline = (
    Pipeline(max_delay="45s")
    .key_by("user")
    .window(Tumbling("1m"), allowed_lateness="5m")
    .aggregate(Count())
)

for result in pipeline.run(clicks).results:
    print(result.key, result.window, result.value)
```

See [docs/semantics.md](docs/semantics.md) for exactly when windows fire and what counts as
late.

## What's in the box

| | |
|---|---|
| Windows | `Tumbling(size, offset=0)`, `Sliding(size, slide, offset=0)`, `Session(gap)` |
| Aggregates | `Count`, `Sum`, `Min`, `Max`, `Mean`, `CountDistinct`, `TopK`, `Multi` |
| Steps | `map`, `filter`, `flat_map`, `key_by`, `deduplicate` |
| Time | `max_delay` (out-of-orderness), `allowed_lateness`, per-partition watermarks, `idle_timeout` |
| Sources | `ListSource`, `JsonLinesSource` |

## Checkpoints

A run can stop and pick up where it left off:

```python
runner = pipeline.start(source)
first = runner.run(100_000)            # the first 100k records
save_checkpoint(runner.snapshot(), "job.ckpt.json")

# later, maybe in another process
runner = pipeline.resume(source, load_checkpoint("job.ckpt.json"))
rest = runner.run()
```

`first.results + rest.results` is exactly what one uninterrupted run would have produced.

## Command line

```sh
# clicks per user per minute, tolerating 10 s of disorder
rivulet aggregate clicks.jsonl --key user --window tumbling:1m --delay 10s

# several aggregates per window
rivulet aggregate orders.jsonl --window session:30m --key customer \
    --agg count --agg sum:amount --agg topk:3:sku

# resumable: saves progress every 10k records, picks up from job.ckpt.json if present
rivulet aggregate big.jsonl --window tumbling:1h --checkpoint job.ckpt.json

# which windows does a timestamp fall in?
rivulet windows sliding:1h/15m 2020-08-23T10:40:00Z
```

Output is one JSON object per window. Late records that were dropped are counted on stderr.

## How it works

```
source --> steps (map, filter, flat_map, key_by, deduplicate) --> window operator --> results
  |                                                                    ^       \--> late records
  \--> watermark tracker (per partition, minimum) ---------------------/
```

1. A **source** yields records in order. Each has an event timestamp and a partition.
2. The **steps** transform values and pick a key.
3. The **watermark tracker** turns the timestamps it has seen into a watermark: the
   promise that nothing at or before it is still to come.
4. The **window operator** folds each record into its windows' accumulators. When the
   watermark passes a window it emits the result; records that arrive after that update the
   window until `allowed_lateness` runs out, and are reported as late after that.

Everything is single-threaded and deterministic. The [semantics](docs/semantics.md) page is
the precise version; the [decision records](docs/decisions) say why it works this way.

## Known limitations

- One process, one thread. Rivulet is for jobs that fit on one machine.
- No retractions. When a late record changes a window that was already emitted, the new
  result comes out as another row with a higher `firing`, and the consumer has to keep the
  last one per window. When a late record extends or bridges sessions, the earlier, smaller
  sessions are not withdrawn.
- No joins: a pipeline reads one source.
- Resuming from a checkpoint re-reads the source from the beginning to skip the records
  already processed.
- Keys and deduplication ids must be JSON scalars (str, int, float, bool, None) to be
  checkpointed.
- Idleness is measured in processing time and is not saved in checkpoints.

## Development

```sh
python -m venv .venv
.venv/bin/pip install -r requirements-dev.txt -e .
.venv/bin/pytest
```
