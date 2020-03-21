import pytest

from rivulet.aggregates import Count, Sum
from rivulet.pipeline import Pipeline
from rivulet.records import Record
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
    assert [(r.value, r.timestamp) for r in out] == [(2, 2), (3, 3)]


def test_count_per_user_per_window():
    pipeline = Pipeline().key_by("user").window(Tumbling(10)).aggregate(Count())
    out = pipeline.run(clicks((1, "a", 1), (4, "b", 1), (8, "a", 1), (12, "a", 1)))
    assert out == [
        WindowResult("a", Window(0, 10), 2),
        WindowResult("b", Window(0, 10), 1),
        WindowResult("a", Window(10, 20), 1),
    ]


def test_max_delay_admits_out_of_order_records():
    rows = clicks((10, "a", 1), (5, "a", 1), (11, "a", 1))
    strict = Pipeline().window(Tumbling(10)).aggregate(Count())
    relaxed = Pipeline(max_delay=10).window(Tumbling(10)).aggregate(Count())
    assert [r.value for r in strict.run(rows)] == [2]
    assert [r.value for r in relaxed.run(rows)] == [1, 2]


def test_pipelines_are_immutable():
    base = Pipeline().key_by("user")
    one = base.window(Tumbling(10)).aggregate(Count())
    two = base.window(Tumbling(10)).aggregate(Sum("n"))
    rows = clicks((1, "a", 5))
    assert one.run(rows)[0].value == 1
    assert two.run(rows)[0].value == 5


def test_steps_after_the_aggregate_are_refused():
    pipeline = Pipeline().window(Tumbling(10)).aggregate(Count())
    with pytest.raises(ValueError):
        pipeline.map(str)


def test_aggregate_needs_a_window():
    with pytest.raises(ValueError):
        Pipeline().aggregate(Count())
