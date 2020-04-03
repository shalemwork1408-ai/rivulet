import pytest

from rivulet.errors import ConfigError
from rivulet.windows import Sliding, Tumbling, Window

MIN = 60_000


def test_window_is_half_open():
    window = Window(0, 10)
    assert window.contains(0)
    assert window.contains(9)
    assert not window.contains(10)
    assert window.max_timestamp == 9


def test_empty_windows_are_rejected():
    with pytest.raises(ValueError):
        Window(5, 5)


def test_windows_order_by_start_then_end():
    assert sorted([Window(5, 9), Window(0, 10), Window(0, 5)]) == [
        Window(0, 5),
        Window(0, 10),
        Window(5, 9),
    ]


def test_window_str():
    assert (
        str(Window(0, 1000)) == "[1970-01-01T00:00:00.000Z, 1970-01-01T00:00:01.000Z)"
    )


@pytest.mark.parametrize(
    "ts, start", [(0, 0), (1, 0), (MIN - 1, 0), (MIN, MIN), (5 * MIN + 7, 5 * MIN)]
)
def test_tumbling(ts, start):
    assert Tumbling("1m").assign(ts) == [Window(start, start + MIN)]


def test_tumbling_before_the_epoch():
    assert Tumbling("1m").assign(-1) == [Window(-MIN, 0)]


@pytest.mark.parametrize("size", [0, "0s", -5])
def test_tumbling_size_must_be_positive(size):
    with pytest.raises(ConfigError):
        Tumbling(size)


def test_repr():
    assert repr(Tumbling(90_000)) == "Tumbling('1m30s')"


def test_sliding_returns_every_window_in_start_order():
    assert Sliding("10m", "5m").assign(7 * MIN) == [
        Window(0, 10 * MIN),
        Window(5 * MIN, 15 * MIN),
    ]


def test_sliding_on_a_boundary():
    assert Sliding("10m", "5m").assign(10 * MIN) == [
        Window(5 * MIN, 15 * MIN),
        Window(10 * MIN, 20 * MIN),
    ]


def test_sliding_with_uneven_slide():
    windows = Sliding("10m", "3m").assign(10 * MIN)
    assert windows == [
        Window(3 * MIN, 13 * MIN),
        Window(6 * MIN, 16 * MIN),
        Window(9 * MIN, 19 * MIN),
    ]


def test_sliding_with_gaps_between_windows():
    sliding = Sliding("1m", "5m")
    assert sliding.assign(30_000) == [Window(0, MIN)]
    assert sliding.assign(2 * MIN) == []


def test_sliding_validates():
    with pytest.raises(ConfigError):
        Sliding("10m", 0)
    with pytest.raises(ConfigError):
        Sliding(0, "1m")
    assert repr(Sliding("10m", "1m")) == "Sliding('10m', '1m')"
