import json

import pytest

from rivulet.aggregates import Count, Sum
from rivulet.errors import CheckpointError
from rivulet.pipeline import Pipeline
from rivulet.records import Record
from rivulet.windows import Session, Tumbling


def rows():
    data = [(1, "a"), (4, "b"), (12, "a"), (9, "b"), (15, "b"), (27, "a"), (22, "a")]
    data += [(31, "b"), (44, "a"), (40, "a"), (58, "b")]
    return [Record({"user": u, "n": i}, ts) for i, (ts, u) in enumerate(data)]


PIPELINE = Pipeline(max_delay=5).key_by("user").window(Tumbling(10)).aggregate(Sum("n"))


@pytest.mark.parametrize("split", range(len(rows()) + 1))
def test_resume_continues_where_the_snapshot_was_taken(split):
    whole = PIPELINE.run(rows())
    first = PIPELINE.start(rows())
    before = first.run(split)
    snapshot = first.snapshot()
    after = PIPELINE.resume(rows(), snapshot).run()
    assert before.results + after.results == whole.results
    assert before.late + after.late == whole.late


def test_sessions_resume_too():
    pipeline = Pipeline().key_by("user").window(Session(10)).aggregate(Count())
    whole = pipeline.run(rows())
    runner = pipeline.start(rows())
    before = runner.run(5)
    after = pipeline.resume(rows(), runner.snapshot()).run()
    assert before.results + after.results == whole.results


def test_snapshots_are_json():
    runner = PIPELINE.start(rows())
    runner.run(6)
    snapshot = runner.snapshot()
    assert json.loads(json.dumps(snapshot))["position"] == 6
    assert snapshot["format"] == 1


def test_dedupe_state_is_saved():
    pipeline = Pipeline().deduplicate("user", within=100).window(Tumbling(10))
    pipeline = pipeline.aggregate(Count())
    whole = pipeline.run(rows())
    runner = pipeline.start(rows())
    before = runner.run(3)
    after = pipeline.resume(rows(), runner.snapshot()).run()
    assert before.results + after.results == whole.results
    assert sum(r.value for r in whole.results) == 2


def test_a_different_pipeline_is_refused():
    runner = PIPELINE.start(rows())
    runner.run(3)
    other = (
        Pipeline(max_delay=5).key_by("user").window(Tumbling(20)).aggregate(Sum("n"))
    )
    with pytest.raises(CheckpointError, match="different pipeline"):
        other.resume(rows(), runner.snapshot())


def test_an_unknown_format_is_refused():
    snapshot = PIPELINE.start(rows()).snapshot()
    snapshot["format"] = 99
    with pytest.raises(CheckpointError, match="format"):
        PIPELINE.resume(rows(), snapshot)


def test_restore_after_running_is_refused():
    runner = PIPELINE.start(rows())
    snapshot = runner.snapshot()
    runner.run(1)
    with pytest.raises(CheckpointError):
        runner.restore(snapshot)


def test_tuple_keys_cannot_be_checkpointed():
    pipeline = Pipeline().key_by(lambda v: (v["user"], 1)).window(Tumbling(10))
    runner = pipeline.aggregate(Count()).start(rows())
    runner.run(2)
    with pytest.raises(CheckpointError, match="cannot checkpoint key"):
        runner.snapshot()


def test_describe():
    assert PIPELINE.describe() == (
        "delay=5 | key_by | window=Tumbling('10ms'),lateness=0 | aggregate=Sum('n')"
    )
