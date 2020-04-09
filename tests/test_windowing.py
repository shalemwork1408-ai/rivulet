from rivulet.aggregates import Count, Sum
from rivulet.records import Record
from rivulet.windowing import LateRecord, WindowOperator, WindowResult
from rivulet.windows import Sliding, Tumbling, Window


def rec(ts, value=1, key="k"):
    return Record(value, ts, key=key)


def test_window_fires_when_the_watermark_reaches_its_last_timestamp():
    op = WindowOperator(Tumbling(10), Count())
    op.process(rec(1))
    op.process(rec(5))
    assert op.advance(8) == []
    assert op.advance(9) == [WindowResult("k", Window(0, 10), 2)]
    assert op.open_windows == 0


def test_keys_have_separate_windows():
    op = WindowOperator(Tumbling(10), Sum())
    op.process(rec(1, 5, key="a"))
    op.process(rec(2, 7, key="b"))
    op.process(rec(3, 1, key="a"))
    results = op.advance(100)
    assert sorted(results, key=lambda r: r.key) == [
        WindowResult("a", Window(0, 10), 6),
        WindowResult("b", Window(0, 10), 7),
    ]


def test_records_behind_the_watermark_are_late():
    op = WindowOperator(Tumbling(10), Count())
    op.advance(9)
    assert op.process(rec(3)) == [LateRecord(rec(3), 9)]
    op.process(rec(12))
    assert op.flush() == [WindowResult("k", Window(10, 20), 1)]


def test_sliding_windows_each_get_the_record():
    op = WindowOperator(Sliding(10, 5), Count())
    op.process(rec(7))
    assert op.flush() == [
        WindowResult("k", Window(0, 10), 1),
        WindowResult("k", Window(5, 15), 1),
    ]


def test_watermark_never_moves_back():
    op = WindowOperator(Tumbling(10), Count())
    op.advance(50)
    assert op.advance(20) == []
    assert op.watermark == 50


def test_allowed_lateness_re_emits_the_window():
    op = WindowOperator(Tumbling(10), Count(), allowed_lateness=5)
    op.process(rec(1))
    assert op.advance(9) == [WindowResult("k", Window(0, 10), 1, "on_time", 0)]
    assert op.process(rec(2)) == [WindowResult("k", Window(0, 10), 2, "late", 1)]
    assert op.process(rec(3)) == [WindowResult("k", Window(0, 10), 3, "late", 2)]
    assert op.open_windows == 1


def test_window_expires_after_the_lateness():
    op = WindowOperator(Tumbling(10), Count(), allowed_lateness=5)
    op.process(rec(1))
    op.advance(13)
    assert op.open_windows == 1
    op.advance(14)
    assert op.open_windows == 0
    assert op.process(rec(2)) == [LateRecord(rec(2), 14)]


def test_a_late_record_can_open_a_window_that_never_fired():
    op = WindowOperator(Tumbling(10), Count(), allowed_lateness=5)
    op.advance(11)
    assert op.process(rec(4)) == [WindowResult("k", Window(0, 10), 1, "late", 0)]
    assert op.advance(20) == []


def test_records_in_no_window_are_not_late():
    op = WindowOperator(Sliding(1, 5), Count())
    op.advance(100)
    assert op.process(rec(203)) == []
