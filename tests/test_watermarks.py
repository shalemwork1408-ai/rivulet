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


def test_slowest_partition_holds_the_watermark():
    tracker = WatermarkTracker(0)
    tracker.observe(100, partition=0)
    tracker.observe(40, partition=1)
    assert tracker.advance() == 39
    tracker.observe(200, partition=0)
    assert tracker.advance() is None
    tracker.observe(150, partition=1)
    assert tracker.advance() == 149


def test_declared_partitions_count_before_their_first_record():
    tracker = WatermarkTracker(0, partitions=[0, 1])
    tracker.observe(100, partition=0)
    assert tracker.advance() is None
    assert tracker.partition_watermark(1) == MIN_TIMESTAMP
    tracker.observe(10, partition=1)
    assert tracker.advance() == 9


def test_a_new_partition_cannot_pull_the_watermark_back():
    tracker = WatermarkTracker(0)
    tracker.observe(100, partition=0)
    tracker.advance()
    tracker.observe(5, partition=7)
    assert tracker.advance() is None
    assert tracker.current == 99
