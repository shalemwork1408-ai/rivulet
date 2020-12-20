"""Sessionize a click stream: one result per user visit.

    python examples/clickstream.py

A visit ends after 5 minutes without a click. Clicks may arrive up to 30 seconds out of
order.
"""

from pathlib import Path

from rivulet import (
    Count,
    CountDistinct,
    JsonLinesSource,
    Multi,
    Pipeline,
    Session,
    TopK,
)
from rivulet.timeutil import format_duration

HERE = Path(__file__).parent

pipeline = (
    Pipeline(max_delay="30s")
    .key_by("user")
    .window(Session("5m"))
    .aggregate(
        Multi(
            {
                "clicks": Count(),
                "pages": CountDistinct("page"),
                "top": TopK(1, "page"),
            }
        )
    )
)


def main():
    out = pipeline.run(JsonLinesSource(HERE / "clickstream.jsonl"))
    for visit in out.results:
        length = format_duration(visit.window.end - visit.window.start)
        ((top_page, _),) = visit.value["top"]
        print(
            f"{visit.key:<5} {str(visit.window)[1:25]}  {length:>9}"
            f"  {visit.value['clicks']:>2} clicks  {visit.value['pages']} pages"
            f"  most: {top_page}"
        )
    print(f"{len(out.late)} late clicks")


if __name__ == "__main__":
    main()
