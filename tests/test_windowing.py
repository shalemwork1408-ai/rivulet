import time

from rivulet.aggregates import Count, Sum
from rivulet.keys import key_order
from rivulet.records import Record
from rivulet.windowing import LateRecord, WindowOperator, WindowResult
from rivulet.windows import Session, Sliding, Tumbling, Window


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
    assert op.advance(100) == [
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


def test_sessions_merge_records_closer_than_the_gap():
    op = WindowOperator(Session(10), Count())
    for ts in (0, 4, 13, 30):
        op.process(rec(ts))
    assert op.flush() == [
        WindowResult("k", Window(0, 23), 3),
        WindowResult("k", Window(30, 40), 1),
    ]


def test_records_exactly_a_gap_apart_are_separate_sessions():
    op = WindowOperator(Session(10), Count())
    op.process(rec(0))
    op.process(rec(10))
    assert [r.window for r in op.flush()] == [Window(0, 10), Window(10, 20)]


def test_a_record_can_bridge_two_sessions():
    op = WindowOperator(Session(10), Sum())
    op.process(rec(0, 1))
    op.process(rec(15, 2))
    op.process(rec(8, 4))
    assert op.open_windows == 1
    assert op.flush() == [WindowResult("k", Window(0, 25), 7)]


def test_sessions_are_per_key():
    op = WindowOperator(Session(10), Count())
    op.process(rec(0, key="a"))
    op.process(rec(5, key="b"))
    assert op.open_windows == 2


def test_late_record_extends_a_fired_session():
    op = WindowOperator(Session(10), Count(), allowed_lateness=100)
    op.process(rec(0))
    assert op.advance(9) == [WindowResult("k", Window(0, 10), 1, "on_time", 0)]
    assert op.process(rec(5)) == []
    assert op.advance(14) == [WindowResult("k", Window(0, 15), 2, "on_time", 1)]


def test_late_record_bridging_two_fired_sessions_is_emitted_at_once():
    op = WindowOperator(Session(10), Count(), allowed_lateness=100)
    op.process(rec(0))
    op.process(rec(12))
    op.advance(30)
    assert op.process(rec(9)) == [WindowResult("k", Window(0, 22), 3, "late", 1)]


def test_fired_windows_come_out_by_end_then_start_then_key():
    op = WindowOperator(Sliding(20, 10), Count())
    op.process(rec(25, key="b"))
    op.process(rec(3, key="z"))
    op.process(rec(15, key=2))
    op.process(rec(15, key="a"))
    fired = [(r.window.start, r.window.end, r.key) for r in op.flush()]
    assert fired == [
        (-10, 10, "z"),
        (0, 20, 2),
        (0, 20, "a"),
        (0, 20, "z"),
        (10, 30, 2),
        (10, 30, "a"),
        (10, 30, "b"),
        (20, 40, "b"),
    ]


def test_key_order_is_total_over_mixed_keys():
    keys = ["b", None, (1, "x"), 2.5, True, "a", (1, None), 1, frozenset([1])]
    assert sorted(keys, key=key_order) == [
        None,
        True,
        1,
        2.5,
        "a",
        "b",
        (1, None),
        (1, "x"),
        frozenset([1]),
    ]


def test_many_open_windows_stay_fast():
    # 97 keys x 10 overlapping windows each, with lateness: thousands of open slots.
    # Scanning every slot on every watermark step would take minutes.
    op = WindowOperator(Sliding(1000, 100), Count(), allowed_lateness=500)
    expected = set()
    fired = []
    started = time.perf_counter()
    for ts in range(0, 100_000, 10):
        record = rec(ts, key=ts % 97)
        expected.update((record.key, w) for w in op.assigner.assign(ts))
        op.process(record)
        fired.extend(op.advance(ts - 1))
    fired.extend(op.flush())
    assert time.perf_counter() - started < 20
    assert sorted((r.key, r.window) for r in fired) == sorted(expected)
