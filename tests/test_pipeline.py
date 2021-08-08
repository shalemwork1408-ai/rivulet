import pytest

from rivulet.aggregates import Count, Sum
from rivulet.pipeline import Pipeline
from rivulet.records import Record
from rivulet.sources import ListSource
from rivulet.windowing import WindowResult
from rivulet.windows import Tumbling, Window


def clicks(*rows):
    return [Record({"user": user, "n": n}, ts) for ts, user, n in rows]


def test_map_filter_without_a_window_returns_records():
    out = (
        Pipeline()
        .map(lambda v: v["n"])
        .filter(lambda n: n > 1)
        .run(clicks((1, "a", 1), (2, "a", 2), (3, "b", 3)))
    )
    assert [(r.value, r.timestamp) for r in out.results] == [(2, 2), (3, 3)]


def test_count_per_user_per_window():
    pipeline = Pipeline().key_by("user").window(Tumbling(10)).aggregate(Count())
    out = pipeline.run(clicks((1, "a", 1), (4, "b", 1), (8, "a", 1), (12, "a", 1)))
    assert out.results == [
        WindowResult("a", Window(0, 10), 2),
        WindowResult("b", Window(0, 10), 1),
        WindowResult("a", Window(10, 20), 1),
    ]


def test_max_delay_admits_out_of_order_records():
    rows = clicks((10, "a", 1), (5, "a", 1), (11, "a", 1))
    strict = Pipeline().window(Tumbling(10)).aggregate(Count())
    relaxed = Pipeline(max_delay=10).window(Tumbling(10)).aggregate(Count())
    assert [r.value for r in strict.run(rows).results] == [2]
    assert [r.value for r in relaxed.run(rows).results] == [1, 2]


def test_pipelines_are_immutable():
    base = Pipeline().key_by("user")
    one = base.window(Tumbling(10)).aggregate(Count())
    two = base.window(Tumbling(10)).aggregate(Sum("n"))
    rows = clicks((1, "a", 5))
    assert one.run(rows).results[0].value == 1
    assert two.run(rows).results[0].value == 5


def test_steps_after_the_aggregate_are_refused():
    pipeline = Pipeline().window(Tumbling(10)).aggregate(Count())
    with pytest.raises(ValueError):
        pipeline.map(str)


def test_aggregate_needs_a_window():
    with pytest.raises(ValueError):
        Pipeline().aggregate(Count())


def test_run_accepts_a_source():
    source = ListSource.from_values(
        [{"ts": 1, "n": 2}, {"ts": 3, "n": 5}, {"ts": 15, "n": 1}], timestamp="ts"
    )
    out = Pipeline().window(Tumbling(10)).aggregate(Sum("n")).run(source)
    assert [r.value for r in out.results] == [7, 1]


def test_late_records_come_out_on_the_side():
    rows = clicks((1, "a", 1), (12, "a", 1), (3, "a", 1), (25, "a", 1), (14, "a", 1))
    pipeline = Pipeline().window(Tumbling(10), allowed_lateness=5).aggregate(Count())
    out = pipeline.run(rows)
    assert [(r.window.start, r.value, r.kind) for r in out.results] == [
        (0, 1, "on_time"),
        (0, 2, "late"),
        (10, 1, "on_time"),
        (20, 1, "on_time"),
    ]
    assert [r.timestamp for r in out.late] == [14]


def test_the_watermark_waits_for_every_partition():
    rows = [
        Record("x", 1, partition=0),
        Record("x", 25, partition=0),
        Record("x", 5, partition=1),
        Record("x", 30, partition=1),
    ]
    out = Pipeline().window(Tumbling(10)).aggregate(Count()).run(rows)
    assert [(r.window.start, r.value) for r in out.results] == [
        (0, 2),
        (20, 1),
        (30, 1),
    ]
    assert out.late == []


def test_flat_map_can_emit_none_one_or_many():
    rows = [Record("a b", 1), Record("", 2), Record("c", 3)]
    out = Pipeline().flat_map(str.split).run(rows)
    assert [(r.value, r.timestamp, r.offset) for r in out.results] == [
        ("a", 1, 0),
        ("b", 1, 0),
        ("c", 3, 2),
    ]


def test_words_per_window():
    rows = [Record("to be or", 1), Record("not to be", 4), Record("be", 12)]
    pipeline = (
        Pipeline()
        .flat_map(str.split)
        .key_by(lambda word: word)
        .window(Tumbling(10))
        .aggregate(Count())
    )
    out = pipeline.run(rows)
    assert [(r.key, r.value) for r in out.results if r.window.start == 0] == [
        ("be", 2),
        ("not", 1),
        ("or", 1),
        ("to", 2),
    ]


def test_filtered_records_still_move_the_watermark():
    rows = clicks((1, "a", 1), (25, "b", 1), (12, "a", 1))
    pipeline = (
        Pipeline()
        .filter(lambda v: v["user"] == "a")
        .window(Tumbling(10))
        .aggregate(Count())
    )
    out = pipeline.run(rows)
    assert [r.value for r in out.results] == [1]
    assert [r.timestamp for r in out.late] == [12]


def test_repr():
    pipeline = Pipeline(max_delay="5s").filter(bool).window(Tumbling("1m"))
    assert (
        repr(pipeline)
        == "<Pipeline delay=5s | filter | window=Tumbling('1m'),lateness=0>"
    )
