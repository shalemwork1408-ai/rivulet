"""Command line interface.

    rivulet aggregate events.jsonl --key user --window tumbling:1m --agg count
    rivulet windows tumbling:1d+5h 2020-07-26T03:00:00Z
    rivulet inspect job.ckpt.json

Results are written to stdout as JSON Lines. Exit status: 0 on success, 1 when the
input can't be read, 2 for a usage error.
"""

import argparse
import json
import os
import sys
from contextlib import ExitStack
from typing import List, Optional, TextIO

from .aggregates import Multi, parse_aggregate
from .checkpoint import load_checkpoint, save_checkpoint
from .errors import CheckpointError, ConfigError, FieldError, SourceError
from .pipeline import Pipeline
from .sinks import write_jsonl
from .sources import JsonLinesSource
from .timeutil import MAX_TIMESTAMP, MIN_TIMESTAMP, format_timestamp, parse_timestamp
from .windowing import WindowResult
from .windows import parse_window


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rivulet", description="Event-time windowed aggregation."
    )
    commands = parser.add_subparsers(dest="command", metavar="COMMAND")
    commands.required = True

    agg = commands.add_parser("aggregate", help="aggregate a JSON Lines file")
    agg.add_argument("file", help="input, one JSON object per line")
    agg.add_argument("--time", default="ts", help="timestamp field (default: ts)")
    agg.add_argument("--key", help="field to key by (default: no key)")
    agg.add_argument(
        "--partition",
        metavar="FIELD",
        help="int field naming the upstream partition; each gets its own watermark",
    )
    agg.add_argument(
        "--partitions",
        type=int,
        metavar="N",
        help="number of partitions (0..N-1) to wait for from the start",
    )
    agg.add_argument("--window", required=True, help="e.g. tumbling:1m, session:30m")
    agg.add_argument(
        "--agg",
        action="append",
        help="count, sum:F, min:F, max:F, mean:F, distinct:F or topk:K:F; repeatable"
        " (default: count)",
    )
    agg.add_argument("--delay", default="0", help="max out-of-orderness (e.g. 5s)")
    agg.add_argument("--lateness", default="0", help="allowed lateness (e.g. 1m)")
    agg.add_argument(
        "--checkpoint",
        metavar="FILE",
        help="resume from FILE if it exists, and keep saving progress to it",
    )
    agg.add_argument(
        "--checkpoint-every",
        type=int,
        default=10_000,
        metavar="N",
        help="records between checkpoints (default: 10000)",
    )
    agg.add_argument(
        "--limit",
        type=int,
        metavar="N",
        help="stop after N input records (with --checkpoint, run again to continue)",
    )
    agg.add_argument(
        "--late-output",
        metavar="FILE",
        help="write late records to FILE as JSON Lines instead of just counting them",
    )

    win = commands.add_parser("windows", help="show the windows a timestamp falls in")
    win.add_argument("window", help="window spec, e.g. sliding:1h/15m")
    win.add_argument(
        "timestamps", nargs="+", help="epoch milliseconds or ISO-8601 with an offset"
    )

    ins = commands.add_parser("inspect", help="summarize a checkpoint file")
    ins.add_argument("checkpoint", help="file written by --checkpoint")
    return parser


def _row(result: WindowResult) -> dict:
    row = result.to_dict()
    row.update(row.pop("value"))
    return row


def _multi(specs: List[str]) -> Multi:
    parts = {}
    for spec in specs:
        aggregate = parse_aggregate(spec)
        if aggregate.label in parts:
            raise ConfigError(f"aggregate {aggregate.label!r} given twice")
        parts[aggregate.label] = aggregate
    return Multi(parts)


def _aggregate(args: argparse.Namespace, out: TextIO) -> int:
    aggregate = _multi(args.agg or ["count"])
    pipeline = Pipeline(max_delay=args.delay)
    if args.key:
        pipeline = pipeline.key_by(args.key)
    pipeline = pipeline.window(
        parse_window(args.window), allowed_lateness=args.lateness
    ).aggregate(aggregate)
    if args.partitions is not None and not args.partition:
        raise ConfigError("--partitions needs --partition")
    source = JsonLinesSource(
        args.file,
        time=args.time,
        partition=args.partition,
        partitions=range(args.partitions or 0),
    )
    resuming = bool(args.checkpoint) and os.path.exists(args.checkpoint)
    if resuming:
        runner = pipeline.resume(source, load_checkpoint(args.checkpoint))
    else:
        runner = pipeline.start(source)
    every = args.checkpoint_every if args.checkpoint else None
    if every is not None and every < 1:
        raise ConfigError("--checkpoint-every must be at least 1")
    remaining = args.limit
    late = 0
    with ExitStack() as stack:
        late_out = None
        if args.late_output:
            mode = "a" if resuming else "w"
            late_out = stack.enter_context(
                open(args.late_output, mode, encoding="utf-8")
            )
        while not runner.finished and (remaining is None or remaining > 0):
            step = every
            if remaining is not None:
                step = remaining if step is None else min(step, remaining)
                remaining -= step
            chunk = runner.run(step)
            for result in chunk.results:
                out.write(json.dumps(_row(result)) + "\n")
            out.flush()
            late += len(chunk.late)
            if late_out is not None:
                write_jsonl(chunk.late, late_out)
                late_out.flush()
            if args.checkpoint:
                save_checkpoint(runner.snapshot(), args.checkpoint)
    if late and late_out is None:
        print(f"rivulet: {late} late record(s) dropped", file=sys.stderr)
    if not runner.finished:
        print(f"rivulet: stopped after record {runner.position}", file=sys.stderr)
    return 0


def _when(timestamp: int) -> str:
    if timestamp <= MIN_TIMESTAMP:
        return "-"
    if timestamp >= MAX_TIMESTAMP:
        return "end of input"
    return format_timestamp(timestamp)


def _inspect(args: argparse.Namespace, out: TextIO) -> int:
    snap = load_checkpoint(args.checkpoint)
    marks = snap.get("watermarks", {})
    window = snap.get("window") or {"windows": []}
    keys = {entry[0] for entry in window["windows"]}
    partitions = ", ".join(
        f"{p}: {'-' if ts is None else format_timestamp(ts)}"
        for p, ts in sorted(marks.get("max_timestamp", {}).items())
    )
    kept = sum(len(ts) for stage in snap.get("dedupe", []) for _, ts in stage)
    lines = [
        ("format", snap.get("format")),
        ("pipeline", snap.get("pipeline")),
        ("position", f"{snap.get('position')} records"),
        ("finished", "yes" if snap.get("finished") else "no"),
        ("watermark", _when(marks.get("current", MIN_TIMESTAMP))),
        ("latest", partitions or "-"),
        ("windows", f"{len(window['windows'])} open, {len(keys)} keys"),
        ("dedupe", f"{kept} ids kept"),
    ]
    for name, value in lines:
        out.write(f"{name:<10} {value}\n")
    return 0


def _windows(args: argparse.Namespace, out: TextIO) -> int:
    assigner = parse_window(args.window)
    for text in args.timestamps:
        try:
            timestamp = parse_timestamp(text)
        except ValueError as exc:
            raise ConfigError(str(exc)) from None
        windows = assigner.assign(timestamp)
        shown = " ".join(str(window) for window in windows) or "(no window)"
        out.write(f"{format_timestamp(timestamp)}  {shown}\n")
    return 0


def main(argv: Optional[List[str]] = None, out: Optional[TextIO] = None) -> int:
    args = _parser().parse_args(argv)
    out = out or sys.stdout
    command = {"aggregate": _aggregate, "windows": _windows, "inspect": _inspect}[
        args.command
    ]
    try:
        return command(args, out)
    except ConfigError as exc:
        print(f"rivulet: {exc}", file=sys.stderr)
        return 2
    except (SourceError, FieldError, CheckpointError, OSError) as exc:
        print(f"rivulet: {exc}", file=sys.stderr)
        return 1
