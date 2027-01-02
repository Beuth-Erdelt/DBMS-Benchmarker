"""
Exceptions of the package. The library raises them, the commands turn them into a message and an exit code
(scripts/errors.py).
"""


class BenchmarkerError(Exception):
    """Base class of the exceptions of DBMS-Benchmarker."""


class ConfigurationError(BenchmarkerError):
    """Settings are missing or contradict each other."""


class ConfigFileNotFoundError(ConfigurationError, FileNotFoundError):
    """A config file (queries.config, connections.config) does not exist."""


class ResultFormatError(BenchmarkerError):
    """A file of a result folder has a format this version cannot read, usually that of a newer version."""


class NoFreeSubfolderError(BenchmarkerError):
    """All subfolders up to the maximum number (-ms) are taken. For a surplus client this is no failure."""
