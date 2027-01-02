"""
The dbmsbenchmarker module
"""
# layout is part of the dashboard and needs the extra "dashboard"; it is imported there
__all__ = ["benchmarker","reporter","tools","parameter","inspector","monitor","evaluator",
           "Inspector","Experiment","Benchmarker","OutputOptions",
           "parse_config","config_to_text","read_metrics","write_metrics","read_result_sets"]
from .__version__ import __version__  # noqa: F401

#: public name to the module that has it
_PUBLIC = {
    'Inspector': 'experiment', 'Experiment': 'experiment', 'Benchmarker': 'running', 'OutputOptions': 'benchmarker',
    'parse_config': 'tools', 'config_to_text': 'tools', 'read_metrics': 'monitor', 'write_metrics': 'monitor',
    'read_result_sets': 'resultsets',
}


def __getattr__(name):
    """Loads the public names at their first use: the build reads the version without having pandas installed."""
    if name in _PUBLIC:
        from importlib import import_module
        return getattr(import_module(f'.{_PUBLIC[name]}', __name__), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
