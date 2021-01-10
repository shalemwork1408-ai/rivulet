"""Exceptions raised by rivulet."""


class RivuletError(Exception):
    """Base class for every error rivulet raises on purpose."""


class ConfigError(RivuletError, ValueError):
    """A pipeline, window or aggregate was configured with an invalid value."""


class FieldError(RivuletError):
    """A record value does not have a field the pipeline asked for."""


class SourceError(RivuletError):
    """A source could not read its input."""


class CheckpointError(RivuletError):
    """A checkpoint could not be taken, read or applied."""
