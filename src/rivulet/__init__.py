"""Event-time stream processing: windows, watermarks and late data."""

from .aggregates import (
    Aggregate,
    Count,
    CountDistinct,
    Max,
    Mean,
    Min,
    Multi,
    Sum,
    TopK,
)
from .errors import ConfigError, RivuletError, SourceError
from .pipeline import Pipeline, RunResult
from .records import Record
from .sources import JsonLinesSource, ListSource, Source
from .watermarks import WatermarkTracker
from .windowing import LateRecord, WindowOperator, WindowResult
from .windows import Session, Sliding, Tumbling, Window, WindowAssigner

__version__ = "0.2.0"

__all__ = [
    "Aggregate",
    "ConfigError",
    "Count",
    "CountDistinct",
    "JsonLinesSource",
    "LateRecord",
    "ListSource",
    "Max",
    "Mean",
    "Min",
    "Multi",
    "Pipeline",
    "Record",
    "RivuletError",
    "RunResult",
    "Session",
    "Sliding",
    "Source",
    "SourceError",
    "Sum",
    "TopK",
    "Tumbling",
    "WatermarkTracker",
    "Window",
    "WindowAssigner",
    "WindowOperator",
    "WindowResult",
]
