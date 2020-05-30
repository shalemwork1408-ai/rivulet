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

## Development

```sh
python -m venv .venv
.venv/bin/pip install -r requirements-dev.txt -e .
.venv/bin/pytest
```
