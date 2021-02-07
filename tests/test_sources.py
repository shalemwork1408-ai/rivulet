import pytest

from rivulet.errors import SourceError
from rivulet.records import Record
from rivulet.sources import JsonLinesSource, ListSource


def test_list_source_numbers_offsets():
    source = ListSource([Record("a", 5), Record("b", 6, offset=40)])
    assert [(r.value, r.offset) for r in source] == [("a", 0), ("b", 40)]
    assert len(source) == 2
    assert source.partitions == [0]


def test_list_source_lists_its_partitions():
    source = ListSource([Record("a", 5, partition=3), Record("b", 6, partition=1)])
    assert source.partitions == [1, 3]


def test_list_source_can_be_read_twice():
    source = ListSource([Record("a", 5)])
    assert list(source) == list(source)


def test_from_values_reads_the_timestamp_field():
    source = ListSource.from_values([{"t": 9, "x": 1}], timestamp="t")
    (record,) = source
    assert record.timestamp == 9
    assert record.value == {"t": 9, "x": 1}


def write(tmp_path, text):
    path = tmp_path / "events.jsonl"
    path.write_text(text, encoding="utf-8")
    return path


def test_json_lines(tmp_path):
    path = write(tmp_path, '{"ts": 5, "user": "a"}\n\n{"ts": 3, "user": "b"}\n')
    records = list(JsonLinesSource(path))
    assert [(r.timestamp, r.value["user"], r.offset) for r in records] == [
        (5, "a", 1),
        (3, "b", 3),
    ]


def test_json_lines_custom_time_field(tmp_path):
    path = write(tmp_path, '{"at": 42}\n')
    assert [r.timestamp for r in JsonLinesSource(path, time="at")] == [42]


@pytest.mark.parametrize(
    "line, message",
    [
        ("{nope", "invalid JSON"),
        ("[1, 2]", "expected a JSON object"),
        ('{"x": 1}', "missing time field"),
        ('{"ts": "soon"}', "not a timestamp"),
        ('{"ts": 1.5}', "not a timestamp"),
        ('{"ts": "2021-02-07T10:00:00"}', "not a timestamp"),
    ],
)
def test_json_lines_errors_name_the_line(tmp_path, line, message):
    path = write(tmp_path, '{"ts": 1}\n' + line + "\n")
    with pytest.raises(SourceError, match=r"events.jsonl:2: .*" + message):
        list(JsonLinesSource(path))


def test_json_lines_partitions(tmp_path):
    path = write(
        tmp_path, '{"ts": 5, "p": 1}' + chr(10) + '{"ts": 3, "p": 0}' + chr(10)
    )
    source = JsonLinesSource(path, partition="p", partitions=[1, 0, 2])
    assert [(r.timestamp, r.partition) for r in source] == [(5, 1), (3, 0)]
    assert source.partitions == [0, 1, 2]
    assert JsonLinesSource(path).partitions == []


@pytest.mark.parametrize("bad", ['"1"', "true", "null", "1.0"])
def test_json_lines_partition_must_be_an_int(tmp_path, bad):
    path = write(tmp_path, '{"ts": 5, "p": ' + bad + "}" + chr(10))
    with pytest.raises(SourceError, match="must hold an int"):
        list(JsonLinesSource(path, partition="p"))


def test_json_lines_iso_timestamps(tmp_path):
    lines = [
        '{"ts": "2021-02-07T10:00:00Z"}',
        '{"ts": "2021-02-07T04:00:00.500-06:00"}',
    ]
    path = write(tmp_path, chr(10).join(lines) + chr(10))
    assert [r.timestamp for r in JsonLinesSource(path)] == [
        1_612_692_000_000,
        1_612_692_000_500,
    ]


def test_from_values_accepts_iso_and_datetimes():
    from datetime import datetime, timezone

    moment = datetime(2021, 2, 7, 10, tzinfo=timezone.utc)
    source = ListSource.from_values(
        [{"t": "2021-02-07T10:00:00Z"}, {"t": moment}, {"t": 5}], timestamp="t"
    )
    assert [r.timestamp for r in source] == [1_612_692_000_000, 1_612_692_000_000, 5]
