from datetime import datetime, timedelta, timezone

import pytest

from rivulet.errors import ConfigError
from rivulet.timeutil import (
    format_duration,
    format_timestamp,
    parse_duration,
    parse_timestamp,
    to_millis,
)


@pytest.mark.parametrize(
    "text, expected",
    [
        ("250ms", 250),
        ("5s", 5_000),
        ("1m", 60_000),
        ("2h", 7_200_000),
        ("1d", 86_400_000),
        ("1w", 604_800_000),
        ("1h30m", 5_400_000),
        ("1m30s250ms", 90_250),
        (" 10S ", 10_000),
        ("1500", 1_500),
        ("0s", 0),
    ],
)
def test_parse_duration(text, expected):
    assert parse_duration(text) == expected


def test_ints_are_milliseconds():
    assert parse_duration(42) == 42


@pytest.mark.parametrize(
    "bad", ["", "5x", "m5", "1h1h", "-5s", "1.5s", "5 s", True, 1.5, None, -1]
)
def test_parse_duration_rejects(bad):
    with pytest.raises(ConfigError):
        parse_duration(bad)


@pytest.mark.parametrize("millis", [0, 1, 999, 1000, 61_001, 5_400_000, 694_861_001])
def test_format_duration_round_trips(millis):
    assert parse_duration(format_duration(millis)) == millis


def test_format_duration_prefers_large_units():
    assert format_duration(5_400_000) == "1h30m"
    assert format_duration(86_400_000 * 8) == "1w1d"


def test_to_millis():
    moment = datetime(2020, 2, 12, 9, 30, tzinfo=timezone.utc)
    assert to_millis(moment) == 1_581_499_800_000
    shifted = moment.astimezone(timezone(timedelta(hours=-6)))
    assert to_millis(shifted) == 1_581_499_800_000
    assert to_millis(5) == 5


def test_to_millis_keeps_milliseconds_before_the_epoch():
    moment = datetime(1969, 12, 31, 23, 59, 59, 999_000, tzinfo=timezone.utc)
    assert to_millis(moment) == -1


def test_to_millis_rejects_naive_datetimes():
    with pytest.raises(ValueError):
        to_millis(datetime(2020, 2, 12))
    with pytest.raises(TypeError):
        to_millis(True)


def test_format_timestamp():
    assert format_timestamp(1_581_499_800_123) == "2020-02-12T09:30:00.123Z"
    assert format_timestamp(-1) == "1969-12-31T23:59:59.999Z"


@pytest.mark.parametrize(
    "text, expected",
    [
        ("1581499800000", 1_581_499_800_000),
        ("-5", -5),
        ("2020-02-12T09:30:00Z", 1_581_499_800_000),
        ("2020-02-12T09:30:00.250+00:00", 1_581_499_800_250),
        ("2020-02-12T03:30:00-06:00", 1_581_499_800_000),
    ],
)
def test_parse_timestamp(text, expected):
    assert parse_timestamp(text) == expected


@pytest.mark.parametrize("text", ["2020-02-12T09:30:00", "yesterday", ""])
def test_parse_timestamp_rejects(text):
    with pytest.raises(ValueError):
        parse_timestamp(text)
