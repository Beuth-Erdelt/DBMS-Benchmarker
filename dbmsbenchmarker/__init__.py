"""
The dbmsbenchmarker module
"""
# layout is part of the dashboard and needs the extra "dashboard"; it is imported there
__all__ = ["benchmarker","reporter","tools","parameter","inspector","monitor","evaluator",
           "Inspector","Experiment","Benchmarker","OutputOptions"]
from .__version__ import __version__  # noqa: F401


def __getattr__(name):
    """Loads the public classes at their first use: the build reads the version without having pandas installed."""
    if name in ('Inspector', 'Experiment'):
        from . import experiment
        return getattr(experiment, name)
    if name == 'Benchmarker':
        from . import running
        return running.Benchmarker
    if name == 'OutputOptions':
        from . import benchmarker
        return benchmarker.OutputOptions
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
