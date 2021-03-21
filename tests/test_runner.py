from rivulet.aggregates import Count
from rivulet.pipeline import Pipeline
from rivulet.records import Record
from rivulet.sources import ListSource
from rivulet.windows import Tumbling


def records(*timestamps):
    return [Record("x", ts) for ts in timestamps]


PIPELINE = Pipeline().window(Tumbling(10), allowed_lateness=5).aggregate(Count())
ROWS = records(1, 3, 12, 8, 25, 4, 31)


def test_run_in_steps_matches_a_single_run():
    whole = PIPELINE.run(ROWS)
    runner = PIPELINE.start(ROWS)
    pieces = [runner.run(2), runner.run(1), runner.run(3), runner.run()]
    assert [r for p in pieces for r in p.results] == whole.results
    assert [r for p in pieces for r in p.late] == whole.late
    assert runner.finished


def test_position_counts_source_records():
    runner = PIPELINE.start(ROWS)
    runner.run(3)
    assert runner.position == 3
    assert not runner.finished
    runner.run()
    assert runner.position == len(ROWS)


def test_watermark_is_exposed():
    runner = PIPELINE.start(ROWS)
    runner.run(3)
    assert runner.watermark == 11


def test_a_finished_runner_emits_nothing_more():
    runner = PIPELINE.start(ROWS)
    runner.run()
    assert runner.run().results == []


def test_the_end_of_input_flushes_only_once_reached():
    runner = PIPELINE.start(ROWS)
    out = runner.run(len(ROWS))
    assert not runner.finished
    flushed = runner.run(1)
    assert runner.finished
    assert [r.window.start for r in flushed.results] == [30]
    assert [r.window.start for r in out.results][-1] == 20


def test_source_read_from_an_offset():
    source = ListSource(records(5, 6, 7))
    assert [r.timestamp for r in source.read(1)] == [6, 7]


def test_stats():
    pipeline = (
        Pipeline()
        .filter(lambda v: v != "skip")
        .window(Tumbling(10), allowed_lateness=5)
        .aggregate(Count())
    )
    rows = records(1, 3, 12, 8, 25, 4, 31) + [Record("skip", 40)]
    out = pipeline.run(rows)
    assert out.stats.records_in == 8
    assert out.stats.records_out == 7
    assert out.stats.results == len(out.results)
    assert out.stats.late == 1


def test_stats_add_up_across_runs():
    runner = PIPELINE.start(ROWS)
    total = runner.run(4)
    total.extend(runner.run())
    assert total.stats.records_in == len(ROWS)
    assert total.stats.results == len(PIPELINE.run(ROWS).results)
