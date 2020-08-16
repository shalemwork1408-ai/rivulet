"""Pipelines: a chain of record transformations that ends in a windowed aggregate."""

from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, List, Optional, Tuple, Union

from .aggregates import Aggregate, Field, _getter
from .dedupe import Deduplicator
from .records import Record
from .sources import ListSource, Source
from .timeutil import Duration
from .watermarks import Clock, WatermarkTracker
from .windowing import LateRecord, WindowOperator
from .windows import WindowAssigner

Step = Tuple[str, Any]


@dataclass
class RunResult:
    """What a run emitted, in emission order."""

    results: List[Any] = field(default_factory=list)
    late: List[Record] = field(default_factory=list)


class Pipeline:
    """An immutable description of a streaming job.

    >>> pipeline = (
    ...     Pipeline(max_delay="5s")
    ...     .filter(lambda v: v["type"] == "click")
    ...     .key_by("user")
    ...     .window(Tumbling("1m"))
    ...     .aggregate(Count())
    ... )

    Every method returns a new pipeline, so a partial pipeline can be reused.
    """

    def __init__(
        self,
        *,
        max_delay: Duration = 0,
        idle_timeout: Optional[Duration] = None,
        clock: Optional[Clock] = None,
    ) -> None:
        self.max_delay = max_delay
        self.idle_timeout = idle_timeout
        self.clock = clock
        self._steps: Tuple[Step, ...] = ()
        self._assigner: Optional[WindowAssigner] = None
        self._lateness: Duration = 0
        self._aggregate: Optional[Aggregate] = None

    def _copy(self) -> "Pipeline":
        clone = Pipeline.__new__(Pipeline)
        clone.__dict__.update(self.__dict__)
        return clone

    def _then(self, kind: str, fn: Any) -> "Pipeline":
        if self._aggregate is not None:
            raise ValueError("the pipeline already ends in an aggregate")
        clone = self._copy()
        clone._steps = self._steps + ((kind, fn),)
        return clone

    def map(self, fn: Callable[[Any], Any]) -> "Pipeline":
        """Replace each value with ``fn(value)``."""
        return self._then("map", fn)

    def filter(self, predicate: Callable[[Any], bool]) -> "Pipeline":
        """Keep only values for which ``predicate(value)`` is true."""
        return self._then("filter", predicate)

    def flat_map(self, fn: Callable[[Any], Iterable[Any]]) -> "Pipeline":
        """Replace each value with every value of ``fn(value)``: none, one or many.
        The new records keep the timestamp, key and origin of the old one."""
        return self._then("flat_map", fn)

    def key_by(self, field: Field) -> "Pipeline":
        """Key each record by a field of its value (a name or a callable)."""
        return self._then("key_by", _getter(field))

    def deduplicate(self, by: Field, *, within: Duration) -> "Pipeline":
        """Drop records whose id (a field or callable) was already seen on a record
        less than ``within`` away in event time."""
        _getter(by)
        return self._then("dedupe", (by, within))

    def window(
        self, assigner: WindowAssigner, *, allowed_lateness: Duration = 0
    ) -> "Pipeline":
        """Group records into windows. Windows keep accepting records for
        ``allowed_lateness`` after the watermark passes them."""
        clone = self._copy()
        clone._assigner = assigner
        clone._lateness = allowed_lateness
        return clone

    def aggregate(self, aggregate: Aggregate) -> "Pipeline":
        if self._assigner is None:
            raise ValueError("call window() before aggregate()")
        clone = self._copy()
        clone._aggregate = aggregate
        return clone

    def _stages(self) -> List[Step]:
        """The steps with fresh state for one run."""
        stages: List[Step] = []
        for kind, arg in self._steps:
            if kind == "dedupe":
                stages.append((kind, Deduplicator(*arg)))
            else:
                stages.append((kind, arg))
        return stages

    @staticmethod
    def _transform(stages: List[Step], record: Record) -> List[Record]:
        records = [record]
        for kind, fn in stages:
            if kind == "map":
                records = [r.with_value(fn(r.value)) for r in records]
            elif kind == "filter":
                records = [r for r in records if fn(r.value)]
            elif kind == "flat_map":
                records = [r.with_value(v) for r in records for v in fn(r.value)]
            elif kind == "key_by":
                records = [r.with_key(fn(r.value)) for r in records]
            elif kind == "dedupe":
                records = [r for r in records if fn.keep(r)]
        return records

    def run(self, source: Union[Source, Iterable[Record]]) -> RunResult:
        """Run the pipeline over a source and return everything it emits."""
        if not isinstance(source, Source):
            source = ListSource(source)
        if self._assigner is None or self._aggregate is None:
            stages = self._stages()
            return RunResult(
                [r for rec in source for r in self._transform(stages, rec)]
            )
        operator = WindowOperator(self._assigner, self._aggregate, self._lateness)
        tracker = WatermarkTracker(
            self.max_delay,
            partitions=source.partitions,
            idle_timeout=self.idle_timeout,
            clock=self.clock,
        )
        stages = self._stages()
        result = RunResult()

        def collect(outputs: List[Any]) -> None:
            for output in outputs:
                if isinstance(output, LateRecord):
                    result.late.append(output.record)
                else:
                    result.results.append(output)

        for record in source:
            for transformed in self._transform(stages, record):
                collect(operator.process(transformed))
            # Every source record moves event time, even one the steps filtered out.
            tracker.observe(record.timestamp, record.partition)
            watermark = tracker.advance()
            if watermark is not None:
                for kind, stage in stages:
                    if kind == "dedupe":
                        stage.advance(watermark)
                collect(operator.advance(watermark))
        collect(operator.flush())
        return result
