import io
import json

import pytest

from rivulet.cli import main


@pytest.fixture
def events(tmp_path):
    rows = [
        {"ts": 1_000, "user": "ana", "amount": 5},
        {"ts": 20_000, "user": "bo", "amount": 7},
        {"ts": 61_000, "user": "ana", "amount": 1},
        {"ts": 30_000, "user": "ana", "amount": 2},
        {"ts": 125_000, "user": "bo", "amount": 4},
    ]
    path = tmp_path / "events.jsonl"
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    return str(path)


def run(argv):
    out = io.StringIO()
    code = main(argv, out)
    return code, [json.loads(line) for line in out.getvalue().splitlines()]


def test_count_per_key(events):
    code, rows = run(["aggregate", events, "--key", "user", "--window", "tumbling:1m"])
    assert code == 0
    assert rows[0] == {
        "key": "ana",
        "start": "1970-01-01T00:00:00.000Z",
        "end": "1970-01-01T00:01:00.000Z",
        "kind": "on_time",
        "firing": 0,
        "count": 1,
    }
    assert [(r["key"], r["count"]) for r in rows] == [
        ("ana", 1),
        ("bo", 1),
        ("ana", 1),
        ("bo", 1),
    ]


def test_sum_with_delay(events):
    argv = ["aggregate", events, "--window", "tumbling:1m", "--agg", "sum:amount"]
    code, rows = run(argv + ["--delay", "40s"])
    assert code == 0
    assert [r["sum_amount"] for r in rows] == [14, 1, 4]


def test_several_aggregates(events):
    argv = ["aggregate", events, "--window", "session:1h", "--key", "user"]
    code, rows = run(
        argv + ["--agg", "count", "--agg", "max:amount", "--agg", "topk:1:user"]
    )
    assert code == 0
    assert [(r["key"], r["count"], r["max_amount"], r["top1_user"]) for r in rows] == [
        ("ana", 3, 5, [["ana", 3]]),
        ("bo", 2, 7, [["bo", 2]]),
    ]


def test_the_same_aggregate_twice_is_refused(events):
    code, _ = run(
        [
            "aggregate",
            events,
            "--window",
            "tumbling:1m",
            "--agg",
            "count",
            "--agg",
            "count",
        ]
    )
    assert code == 2


def test_late_records_are_reported(events, capsys):
    code, rows = run(["aggregate", events, "--window", "tumbling:1m"])
    assert code == 0
    assert "1 late record(s) dropped" in capsys.readouterr().err


def test_lateness_turns_drops_into_updates(events):
    argv = ["aggregate", events, "--window", "tumbling:1m", "--lateness", "1m"]
    code, rows = run(argv)
    assert [(r["start"][14:19], r["kind"], r["count"]) for r in rows] == [
        ("00:00", "on_time", 2),
        ("00:00", "late", 3),
        ("01:00", "on_time", 1),
        ("02:00", "on_time", 1),
    ]


@pytest.mark.parametrize(
    "extra",
    [["--window", "weekly:1d"], ["--window", "tumbling:1m", "--agg", "median:x"]],
)
def test_bad_options_exit_2(events, extra, capsys):
    code, _ = run(["aggregate", events] + extra)
    assert code == 2
    assert capsys.readouterr().err.startswith("rivulet: ")


def test_unreadable_input_exits_1(tmp_path, capsys):
    path = tmp_path / "bad.jsonl"
    path.write_text("not json\n", encoding="utf-8")
    code, _ = run(["aggregate", str(path), "--window", "tumbling:1m"])
    assert code == 1
    code, _ = run(["aggregate", str(tmp_path / "missing"), "--window", "tumbling:1m"])
    assert code == 1


def run_text(argv):
    out = io.StringIO()
    code = main(argv, out)
    return code, out.getvalue().splitlines()


def test_windows_command():
    code, lines = run_text(["windows", "sliding:1h/30m", "2020-07-26T10:40:00Z", "0"])
    assert code == 0
    assert lines == [
        "2020-07-26T10:40:00.000Z  [2020-07-26T10:00:00.000Z, 2020-07-26T11:00:00.000Z)"
        " [2020-07-26T10:30:00.000Z, 2020-07-26T11:30:00.000Z)",
        "1970-01-01T00:00:00.000Z  [1969-12-31T23:30:00.000Z, 1970-01-01T00:30:00.000Z)"
        " [1970-01-01T00:00:00.000Z, 1970-01-01T01:00:00.000Z)",
    ]


def test_windows_command_with_an_offset():
    code, lines = run_text(["windows", "tumbling:1d+5h", "2020-07-26T09:00:00-05:00"])
    assert lines == [
        "2020-07-26T14:00:00.000Z  [2020-07-26T05:00:00.000Z, 2020-07-27T05:00:00.000Z)"
    ]


def test_windows_command_shows_gaps():
    code, lines = run_text(["windows", "sliding:1m/1h", "1970-01-01T00:30:00Z"])
    assert lines == ["1970-01-01T00:30:00.000Z  (no window)"]


def test_windows_command_rejects_bad_timestamps(capsys):
    code, _ = run_text(["windows", "tumbling:1m", "noon"])
    assert code == 2
    assert "not a timestamp" in capsys.readouterr().err


def test_limit_and_checkpoint_resume(events, tmp_path, capsys):
    ckpt = str(tmp_path / "agg.ckpt.json")
    argv = ["aggregate", events, "--key", "user", "--window", "tumbling:1m"]
    _, whole = run(argv)
    code, first = run(argv + ["--checkpoint", ckpt, "--limit", "3"])
    assert code == 0
    assert "stopped after record 3" in capsys.readouterr().err
    code, second = run(argv + ["--checkpoint", ckpt])
    assert code == 0
    assert first + second == whole
    code, third = run(argv + ["--checkpoint", ckpt])
    assert third == []


def test_checkpoint_every(events, tmp_path):
    ckpt = str(tmp_path / "agg.ckpt.json")
    argv = ["aggregate", events, "--window", "tumbling:1m", "--checkpoint", ckpt]
    code, rows = run(argv + ["--checkpoint-every", "2"])
    assert code == 0
    assert json.loads((tmp_path / "agg.ckpt.json").read_text())["finished"]
    code, _ = run(argv + ["--checkpoint-every", "0"])
    assert code == 2


def test_a_checkpoint_from_another_pipeline_exits_1(events, tmp_path, capsys):
    ckpt = str(tmp_path / "agg.ckpt.json")
    run(["aggregate", events, "--window", "tumbling:1m", "--checkpoint", ckpt])
    code, _ = run(
        ["aggregate", events, "--window", "tumbling:2m", "--checkpoint", ckpt]
    )
    assert code == 1
    assert "different pipeline" in capsys.readouterr().err


def test_a_missing_key_field_exits_1(events, capsys):
    code, _ = run(["aggregate", events, "--key", "country", "--window", "tumbling:1m"])
    assert code == 1
    assert "no field 'country'" in capsys.readouterr().err


def test_partitions_hold_the_watermark(tmp_path):
    rows = [
        {"ts": 1_000, "p": 0},
        {"ts": 70_000, "p": 0},
        {"ts": 2_000, "p": 1},
        {"ts": 80_000, "p": 1},
    ]
    path = tmp_path / "p.jsonl"
    path.write_text("".join(json.dumps(r) + chr(10) for r in rows), encoding="utf-8")
    argv = ["aggregate", str(path), "--window", "tumbling:1m"]
    _, merged = run(argv)
    assert [r["count"] for r in merged] == [1, 2]
    _, split = run(argv + ["--partition", "p", "--partitions", "2"])
    assert [r["count"] for r in split] == [2, 2]


def test_partitions_needs_partition(events):
    code, _ = run(["aggregate", events, "--window", "tumbling:1m", "--partitions", "2"])
    assert code == 2


def test_inspect(events, tmp_path):
    ckpt = str(tmp_path / "agg.ckpt.json")
    argv = ["aggregate", events, "--key", "user", "--window", "tumbling:1m"]
    run(argv + ["--checkpoint", ckpt, "--limit", "3"])
    code, lines = run_text(["inspect", ckpt])
    assert code == 0
    assert lines == [
        "format     1",
        "pipeline   delay=0 | key_by | window=Tumbling('1m'),lateness=0"
        " | aggregate=Multi({'count': Count()})",
        "position   3 records",
        "finished   no",
        "watermark  1970-01-01T00:01:00.999Z",
        "latest     0: 1970-01-01T00:01:01.000Z",
        "windows    1 open, 1 keys",
        "dedupe     0 ids kept",
    ]


def test_inspect_a_missing_file_exits_1(tmp_path, capsys):
    code, _ = run_text(["inspect", str(tmp_path / "nope.json")])
    assert code == 1


def test_late_output(events, tmp_path, capsys):
    late = tmp_path / "late.jsonl"
    argv = ["aggregate", events, "--window", "tumbling:1m", "--late-output", str(late)]
    code, _ = run(argv)
    assert code == 0
    rows = [json.loads(line) for line in late.read_text().splitlines()]
    assert [(r["ts"], r["value"]["user"], r["offset"]) for r in rows] == [
        (30_000, "ana", 4)
    ]
    assert "late record" not in capsys.readouterr().err


def test_late_output_appends_when_resuming(events, tmp_path):
    late = tmp_path / "late.jsonl"
    ckpt = str(tmp_path / "c.json")
    argv = ["aggregate", events, "--window", "tumbling:1m", "--late-output", str(late)]
    argv += ["--checkpoint", ckpt]
    run(argv + ["--limit", "4"])
    run(argv)
    assert len(late.read_text().splitlines()) == 1
