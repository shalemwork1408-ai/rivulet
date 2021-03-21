"""Running a pipeline over a source, a step at a time."""

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional

from .errors import CheckpointError
from .records import Record
from .sources import Source
from .watermarks import WatermarkTracker
from .windowing import LateRecord, WindowOperator

if TYPE_CHECKING:  # pragma: no cover
    from .pipeline import Pipeline


CHECKPOINT_FORMAT = 1


@dataclass
class RunStats:
    """Counters for one call to ``Runner.run``.

    ``records_in`` counts source records read, ``records_out`` the records that came
    out of the steps (after ``filter``, ``flat_map`` and ``deduplicate``).
    """

    records_in: int = 0
    records_out: int = 0
    results: int = 0
    late: int = 0

    def add(self, other: "RunStats") -> None:
        self.records_in += other.records_in
        self.records_out += other.records_out
        self.results += other.results
        self.late += other.late


@dataclass
class RunResult:
    """What a run emitted, in emission order."""

    results: List[Any] = field(default_factory=list)
    late: List[Record] = field(default_factory=list)
    stats: RunStats = field(default_factory=RunStats)

    def extend(self, other: "RunResult") -> None:
        self.results.extend(other.results)
        self.late.extend(other.late)
        self.stats.add(other.stats)


class Runner:
    """Executes a pipeline over a source.

    ``run(limit)`` processes up to ``limit`` more source records and returns what
    they caused to be emitted; ``run()`` goes to the end of the source. When the
    source is exhausted the watermark jumps to the end of time and every remaining
    window fires. ``position`` is the number of source records consumed so far.
    """

    def __init__(self, pipeline: "Pipeline", source: Source) -> None:
        self.pipeline = pipeline
        self.source = source
        self.position = 0
        self.finished = False
        self._stages = pipeline._stages()
        self._operator: Optional[WindowOperator] = None
        if pipeline._assigner is not None and pipeline._aggregate is not None:
            self._operator = WindowOperator(
                pipeline._assigner, pipeline._aggregate, pipeline._lateness
            )
        self._tracker = WatermarkTracker(
            pipeline.max_delay,
            partitions=source.partitions,
            idle_timeout=pipeline.idle_timeout,
            clock=pipeline.clock,
        )
        self._records: Optional[Iterator[Record]] = None

    def snapshot(self) -> Dict[str, Any]:
        """Everything needed to resume this run later, as plain JSON data.

        Take it between calls to ``run``. Resuming from it with the same pipeline and
        source continues exactly where this runner stands.
        """
        return {
            "format": CHECKPOINT_FORMAT,
            "pipeline": self.pipeline.describe(),
            "position": self.position,
            "finished": self.finished,
            "watermarks": self._tracker.snapshot(),
            "window": None if self._operator is None else self._operator.snapshot(),
            "dedupe": [
                stage.snapshot() for kind, stage in self._stages if kind == "dedupe"
            ],
        }

    def restore(self, snapshot: Dict[str, Any]) -> None:
        """Load a ``snapshot()``. Only valid before the first ``run``."""
        if self._records is not None:
            raise CheckpointError("restore() must come before the first run()")
        if snapshot.get("format") != CHECKPOINT_FORMAT:
            raise CheckpointError(
                f"unsupported checkpoint format {snapshot.get('format')!r}"
            )
        if snapshot["pipeline"] != self.pipeline.describe():
            raise CheckpointError(
                "checkpoint was taken by a different pipeline:"
                f" {snapshot['pipeline']!r} != {self.pipeline.describe()!r}"
            )
        self.position = snapshot["position"]
        self.finished = snapshot["finished"]
        self._tracker.restore(snapshot["watermarks"])
        if self._operator is not None:
            self._operator.restore(snapshot["window"])
        dedupes = [stage for kind, stage in self._stages if kind == "dedupe"]
        for stage, state in zip(dedupes, snapshot["dedupe"]):
            stage.restore(state)

    @property
    def watermark(self) -> int:
        return self._tracker.current

    def run(self, limit: Optional[int] = None) -> RunResult:
        out = RunResult()
        if self.finished:
            return out
        if self._records is None:
            self._records = self.source.read(self.position)
        done = 0
        while limit is None or done < limit:
            record = next(self._records, None)
            if record is None:
                self._finish(out)
                break
            self._step(record, out)
            self.position += 1
            done += 1
        out.stats.records_in = done
        out.stats.results = len(out.results)
        out.stats.late = len(out.late)
        return out

    def _step(self, record: Record, out: RunResult) -> None:
        for transformed in self.pipeline._transform(self._stages, record):
            out.stats.records_out += 1
            if self._operator is None:
                out.results.append(transformed)
            else:
                self._collect(self._operator.process(transformed), out)
        # Every source record moves event time, even one the steps filtered out.
        self._tracker.observe(record.timestamp, record.partition)
        watermark = self._tracker.advance()
        if watermark is not None:
            for kind, stage in self._stages:
                if kind == "dedupe":
                    stage.advance(watermark)
            if self._operator is not None:
                self._collect(self._operator.advance(watermark), out)

    def _finish(self, out: RunResult) -> None:
        if self._operator is not None:
            self._collect(self._operator.flush(), out)
        self.finished = True

    @staticmethod
    def _collect(outputs: List[Any], out: RunResult) -> None:
        for output in outputs:
            if isinstance(output, LateRecord):
                out.late.append(output.record)
            else:
                out.results.append(output)
