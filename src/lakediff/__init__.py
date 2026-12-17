"""lakediff: diff two lakehouse tables without moving the data."""

from lakediff.compare import diff, diff_check
from lakediff.errors import ConfigError, LakediffError, SourceError
from lakediff.normalize import Rules
from lakediff.report import DiffResult

__version__ = "0.1.0.dev0"

__all__ = [
    "ConfigError",
    "DiffResult",
    "LakediffError",
    "Rules",
    "SourceError",
    "__version__",
    "diff",
    "diff_check",
]
