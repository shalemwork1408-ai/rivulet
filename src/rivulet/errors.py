"""Exceptions raised by rivulet."""


class RivuletError(Exception):
    """Base class for every error rivulet raises on purpose."""


class ConfigError(RivuletError, ValueError):
    """A pipeline, window or aggregate was configured with an invalid value."""


class SourceError(RivuletError):
    """A source could not read its input."""
