from rivulet.aggregates import Count, Sum
from rivulet.records import Record
from rivulet.windowing import WindowOperator, WindowResult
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


def test_records_behind_the_watermark_are_dropped():
    op = WindowOperator(Tumbling(10), Count())
    op.advance(9)
    op.process(rec(3))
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
