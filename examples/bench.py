"""Rough throughput numbers for the window operator.

    python examples/bench.py [RECORDS]

Generates a synthetic click stream (1000 users, up to 2 s of disorder) and runs it
through tumbling, sliding and session windows.
"""

import random
import sys
import time

from rivulet import Count, Pipeline, Record, Session, Sliding, Tumbling


def clicks(n, seed=7):
    rng = random.Random(seed)
    records = []
    for i in range(n):
        ts = i * 10 + rng.randint(-2000, 0)
        records.append(Record({"user": rng.randrange(1000)}, ts))
    return records


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
    records = clicks(n)
    for name, assigner in [
        ("tumbling 1m", Tumbling("1m")),
        ("sliding 5m/1m", Sliding("5m", "1m")),
        ("session 30s", Session("30s")),
    ]:
        pipeline = (
            Pipeline(max_delay="2s")
            .key_by("user")
            .window(assigner, allowed_lateness="10s")
            .aggregate(Count())
        )
        started = time.perf_counter()
        out = pipeline.run(records)
        elapsed = time.perf_counter() - started
        print(
            f"{name:<14} {n / elapsed:>10,.0f} records/s"
            f"  {len(out.results):>8,} results  {len(out.late):>6,} late"
        )


if __name__ == "__main__":
    main()
