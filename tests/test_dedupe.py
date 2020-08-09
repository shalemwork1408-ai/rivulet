import pytest

from rivulet.aggregates import Count
from rivulet.dedupe import Deduplicator
from rivulet.pipeline import Pipeline
from rivulet.records import Record
from rivulet.windows import Tumbling


def rec(ident, ts):
    return Record({"id": ident}, ts)


def test_keeps_the_first_and_drops_copies():
    dedupe = Deduplicator("id", within=100)
    assert dedupe.keep(rec("a", 10))
    assert not dedupe.keep(rec("a", 10))
    assert not dedupe.keep(rec("a", 109))
    assert dedupe.keep(rec("b", 10))


def test_copies_further_apart_than_within_are_kept():
    dedupe = Deduplicator("id", within=100)
    assert dedupe.keep(rec("a", 1000))
    assert dedupe.keep(rec("a", 1100))
    assert dedupe.keep(rec("a", 900))
    assert not dedupe.keep(rec("a", 950))
    assert dedupe.size == 3


def test_an_earlier_copy_is_a_duplicate_too():
    dedupe = Deduplicator(lambda v: v["id"], within="1s")
    assert dedupe.keep(rec("a", 5000))
    assert not dedupe.keep(rec("a", 4001))
    assert dedupe.keep(rec("a", 4000))


def test_pipeline_deduplicates_before_counting():
    rows = [rec("a", 1), rec("b", 2), rec("a", 3), rec("a", 15)]
    pipeline = (
        Pipeline().deduplicate("id", within=10).window(Tumbling(10)).aggregate(Count())
    )
    assert [r.value for r in pipeline.run(rows).results] == [2, 1]


def test_each_run_starts_with_empty_state():
    pipeline = Pipeline().deduplicate("id", within=10)
    rows = [rec("a", 1)]
    assert len(pipeline.run(rows).results) == 1
    assert len(pipeline.run(rows).results) == 1


def test_by_must_be_usable():
    with pytest.raises(TypeError):
        Pipeline().deduplicate(3, within=10)
