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
from .checkpoint import load_checkpoint, save_checkpoint
from .errors import CheckpointError, ConfigError, FieldError, RivuletError, SourceError
from .pipeline import Pipeline
from .records import Record
from .runner import Runner, RunResult, RunStats
from .sources import JsonLinesSource, ListSource, Source
from .watermarks import WatermarkTracker
from .windowing import LateRecord, WindowOperator, WindowResult
from .windows import Session, Sliding, Tumbling, Window, WindowAssigner

__version__ = "0.4.0"

__all__ = [
    "Aggregate",
    "CheckpointError",
    "ConfigError",
    "Count",
    "CountDistinct",
    "FieldError",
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
    "Runner",
    "RunStats",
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
    "load_checkpoint",
    "save_checkpoint",
]
