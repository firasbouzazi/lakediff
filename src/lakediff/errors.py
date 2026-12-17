"""Exceptions. Anything derived from LakediffError maps to CLI exit code 2."""


class LakediffError(Exception):
    """Base class for errors that prevent a diff from completing."""


class ConfigError(LakediffError):
    """Invalid configuration, check file or table reference."""


class SourceError(LakediffError):
    """A table could not be opened or read."""
