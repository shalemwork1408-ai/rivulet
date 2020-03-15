from rivulet.timeutil import MIN_TIMESTAMP
from rivulet.watermarks import WatermarkTracker


def test_starts_at_the_minimum():
    tracker = WatermarkTracker()
    assert tracker.current == MIN_TIMESTAMP
    assert tracker.advance() is None


def test_watermark_trails_the_largest_timestamp():
    tracker = WatermarkTracker("5s")
    tracker.observe(10_000)
    assert tracker.advance() == 4_999
    assert tracker.current == 4_999


def test_out_of_order_records_do_not_move_it_back():
    tracker = WatermarkTracker(0)
    tracker.observe(100)
    tracker.advance()
    tracker.observe(50)
    assert tracker.advance() is None
    assert tracker.current == 99


def test_advance_reports_only_changes():
    tracker = WatermarkTracker(0)
    tracker.observe(100)
    assert tracker.advance() == 99
    assert tracker.advance() is None
    tracker.observe(100)
    assert tracker.advance() is None
    tracker.observe(101)
    assert tracker.advance() == 100
