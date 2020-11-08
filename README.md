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

## Development

```sh
python -m venv .venv
.venv/bin/pip install -r requirements-dev.txt -e .
.venv/bin/pytest
```
