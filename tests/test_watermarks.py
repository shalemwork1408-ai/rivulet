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


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def test_idle_partitions_stop_holding_the_watermark():
    clock = FakeClock()
    tracker = WatermarkTracker(0, partitions=[0, 1], idle_timeout="10s", clock=clock)
    tracker.observe(100, partition=0)
    assert tracker.advance() is None
    clock.now = 9.999
    tracker.observe(200, partition=0)
    assert tracker.advance() is None
    clock.now = 10.0
    assert tracker.is_idle(1)
    assert tracker.advance() == 199


def test_an_idle_partition_rejoins_with_its_next_record():
    clock = FakeClock()
    tracker = WatermarkTracker(0, partitions=[0, 1], idle_timeout="1s", clock=clock)
    clock.now = 5
    tracker.observe(100, partition=0)
    assert tracker.advance() == 99
    tracker.observe(50, partition=1)
    assert not tracker.is_idle(1)
    tracker.observe(300, partition=0)
    assert tracker.advance() is None
    tracker.observe(150, partition=1)
    assert tracker.advance() == 149


def test_all_idle_means_no_progress():
    clock = FakeClock()
    tracker = WatermarkTracker(0, idle_timeout="1s", clock=clock)
    tracker.observe(100)
    clock.now = 60
    assert tracker.advance() is None
    assert tracker.current == MIN_TIMESTAMP


def test_without_a_timeout_nothing_is_idle():
    clock = FakeClock()
    tracker = WatermarkTracker(0, partitions=[0], clock=clock)
    clock.now = 10 ** 6
    assert not tracker.is_idle(0)
