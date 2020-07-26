"""Command line interface.

    rivulet aggregate events.jsonl --key user --window tumbling:1m --agg count
    rivulet windows tumbling:1d+5h 2020-07-26T03:00:00Z

Results are written to stdout as JSON Lines. Exit status: 0 on success, 1 when the
input can't be read, 2 for a usage error.
"""

import argparse
import json
import sys
from typing import List, Optional, TextIO

from .aggregates import Multi, parse_aggregate
from .errors import ConfigError, SourceError
from .pipeline import Pipeline
from .sources import JsonLinesSource
from .timeutil import format_timestamp, parse_timestamp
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
    agg.add_argument("--window", required=True, help="e.g. tumbling:1m, session:30m")
    agg.add_argument(
        "--agg",
        action="append",
        help="count, sum:F, min:F, max:F, mean:F, distinct:F or topk:K:F; repeatable"
        " (default: count)",
    )
    agg.add_argument("--delay", default="0", help="max out-of-orderness (e.g. 5s)")
    agg.add_argument("--lateness", default="0", help="allowed lateness (e.g. 1m)")

    win = commands.add_parser("windows", help="show the windows a timestamp falls in")
    win.add_argument("window", help="window spec, e.g. sliding:1h/15m")
    win.add_argument(
        "timestamps", nargs="+", help="epoch milliseconds or ISO-8601 with an offset"
    )
    return parser


def _row(result: WindowResult) -> dict:
    row = {
        "key": result.key,
        "start": format_timestamp(result.window.start),
        "end": format_timestamp(result.window.end),
        "kind": result.kind,
        "firing": result.firing,
    }
    row.update(result.value)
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
    run = pipeline.run(JsonLinesSource(args.file, time=args.time))
    for result in run.results:
        out.write(json.dumps(_row(result)) + "\n")
    if run.late:
        print(f"rivulet: {len(run.late)} late record(s) dropped", file=sys.stderr)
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
    command = {"aggregate": _aggregate, "windows": _windows}[args.command]
    try:
        return command(args, out)
    except ConfigError as exc:
        print(f"rivulet: {exc}", file=sys.stderr)
        return 2
    except (SourceError, OSError) as exc:
        print(f"rivulet: {exc}", file=sys.stderr)
        return 1
