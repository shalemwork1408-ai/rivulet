import io
import json

import pytest

from rivulet.records import Record
from rivulet.sinks import to_json, write_jsonl
from rivulet.windowing import WindowResult
from rivulet.windows import Window


def test_window_result_to_dict():
    result = WindowResult("ana", Window(0, 60_000), 3, "late", 2)
    assert result.to_dict() == {
        "key": "ana",
        "start": "1970-01-01T00:00:00.000Z",
        "end": "1970-01-01T00:01:00.000Z",
        "kind": "late",
        "firing": 2,
        "value": 3,
    }


def test_records_and_plain_values():
    record = Record({"a": 1}, 5, key="k", partition=2, offset=9)
    assert json.loads(to_json(record)) == {
        "ts": 5,
        "key": "k",
        "partition": 2,
        "offset": 9,
        "value": {"a": 1},
    }
    assert to_json({"x": (1, 2)}) == '{"x": [1, 2]}'


def test_sets_are_written_sorted():
    assert to_json({"s": {"b", "a"}}) == '{"s": ["a", "b"]}'


def test_unknown_objects_are_refused():
    with pytest.raises(TypeError):
        to_json({"x": object()})


def test_write_jsonl():
    out = io.StringIO()
    n = write_jsonl([WindowResult(None, Window(0, 1), 1), {"y": 2}], out)
    assert n == 2
    assert [
        json.loads(line)["value" if i == 0 else "y"]
        for i, line in enumerate(out.getvalue().splitlines())
    ] == [1, 2]
