"""
The command line options are part of the interface: Bexhoma and users call them.

The command ``dbmsbenchmarker`` builds its parser with create_parser(); its subcommands are
compared with ``tests/snapshots/command_options.json``.

Each former command (the scripts in the repository root and the commands the package
installs, until 1.0) is started with ``parse_args()`` replaced, so its parser is captured before
anything runs. Its options (flags, destination, default, choices, action, help) are
compared with ``tests/snapshots/cli_options.json``. A root script and the command the
package installs for it have the same options.

A deliberate change, e.g. a new option, updates the snapshot; review its diff:

    DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_cli_options

Run from the repository root: python -m unittest tests.test_cli_options
"""
import argparse
import contextlib
import importlib
import io
import json
import logging
import os
import runpy
import sys
import unittest
from unittest import mock

from dbmsbenchmarker.scripts import command

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAPSHOT = os.path.join(REPO, 'tests', 'snapshots', 'cli_options.json')
SNAPSHOT_COMMAND = os.path.join(REPO, 'tests', 'snapshots', 'command_options.json')
UPDATE = os.environ.get('DBMSBENCHMARKER_UPDATE_SNAPSHOTS') == '1'

#: command name: (root script, module and function of the command the package installs,
#: or of the package function the root script calls)
COMMANDS = {
    'benchmark.py': ('benchmark.py', 'dbmsbenchmarker.scripts.cli', 'run_benchmarker'),
    'dbmsdashboard': ('dashboard.py', 'dbmsbenchmarker.scripts.dashboardcli', 'startup'),
    'dbmsinspect': ('inspect.resultsets.py', 'dbmsbenchmarker.scripts.inspect', 'result'),
    # Bexhoma runs these in its dashboard pod
    'metrics.py': ('metrics.py', 'dbmsbenchmarker.scripts.monitoring', 'fetch'),
    'metrics.evaluation.py': ('metrics.evaluation.py', 'dbmsbenchmarker.scripts.monitoring', 'combine'),
    'merge.py': ('merge.py', 'dbmsbenchmarker.scripts.merge', 'merge'),
    'evaluate.py': ('evaluate.py', 'dbmsbenchmarker.scripts.evaluate', 'evaluate'),
}


class _Captured(Exception):
    """Raised instead of parsing, carries the parser."""

    def __init__(self, parser):
        super().__init__()
        self.parser = parser


def _capture(start):
    """The first parser that start() parses with, without running anything else."""
    def parse_args(parser, *args, **kwargs):
        raise _Captured(parser)
    root_handlers = list(logging.getLogger().handlers)
    try:
        with mock.patch.object(argparse.ArgumentParser, 'parse_args', parse_args), \
                contextlib.redirect_stdout(io.StringIO()):
            start()
    except _Captured as captured:
        return captured.parser
    finally:
        # the commands configure logging before they parse
        logging.getLogger().handlers[:] = root_handlers
    raise AssertionError('no parser was used')


def _options(parser):
    """The options of a parser as JSON data."""
    options = []
    for action in parser._actions:
        options.append({
            'flags': list(action.option_strings),
            'dest': action.dest,
            'action': type(action).__name__,
            'default': repr(action.default),
            'choices': None if action.choices is None else [repr(c) for c in action.choices],
            'nargs': action.nargs,
            'help': action.help,
        })
    return {'description': parser.description, 'options': options}


def subcommands(parser, prefix=''):
    """
    The subcommands that do something.

    :param parser: Parser of a command
    :param prefix: Name of the command
    :return: Dict, name such as ``metrics fetch`` to parser
    """
    found = {}
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, subparser in action.choices.items():
                full_name = f'{prefix} {name}'.strip()
                found.update(subcommands(subparser, full_name) or {full_name: subparser})
    return found


def root_script(script):
    """Starts a script of the repository root as ``python <script>`` does."""
    def start():
        with mock.patch.object(sys, 'argv', [script]):
            runpy.run_path(os.path.join(REPO, script), run_name='__main__')
    return start


def installed_command(module, function):
    def start():
        with mock.patch.object(sys, 'argv', [module]):
            getattr(importlib.import_module(module), function)()
    return start


class CliOptionsTest(unittest.TestCase):

    maxDiff = None

    @classmethod
    def setUpClass(cls):
        cls.observed = {name: _options(_capture(root_script(script)))
                        for name, (script, _, _) in COMMANDS.items()}
        if UPDATE:
            with open(SNAPSHOT, 'w', encoding='utf-8', newline='\n') as file:
                json.dump(cls.observed, file, indent=1, sort_keys=True)
                file.write('\n')
        with open(SNAPSHOT, encoding='utf-8') as file:
            cls.expected = json.load(file)

    def test_root_scripts(self):
        for name in COMMANDS:
            with self.subTest(command=name):
                self.assertEqual(self.observed[name], self.expected[name])

    def test_subcommands(self):
        observed = {name: _options(parser) for name, parser in subcommands(command.create_parser()).items()}
        if UPDATE:
            with open(SNAPSHOT_COMMAND, 'w', encoding='utf-8', newline='\n') as file:
                json.dump(observed, file, indent=1, sort_keys=True)
                file.write('\n')
        with open(SNAPSHOT_COMMAND, encoding='utf-8') as file:
            expected = json.load(file)
        self.assertEqual(sorted(observed), sorted(expected))
        for name, parser_options in expected.items():
            with self.subTest(command=name):
                self.assertEqual(observed[name], parser_options)

    def test_installed_commands_equal_root_scripts(self):
        for name, (_, module, function) in COMMANDS.items():
            with self.subTest(command=name):
                self.assertEqual(_options(_capture(installed_command(module, function))), self.expected[name])

    def test_options_bexhoma_passes(self):
        """The flags of Bexhoma's benchmarker.sh and of its dashboard pod (read -e yes -scm -r)."""
        flags = {flag for option in self.expected['benchmark.py']['options'] for flag in option['flags']}
        for flag in ['-b', '-w', '-f', '-r', '-cs', '-sf', '-ms', '-c', '-ca', '-cf', '-rcp', '-d', '-vq',
                     '-vr', '-vp', '-vs', '-sid', '-ssh', '-ve', '-se', '-fixdb', '-fixs', '-e', '-scm']:
            self.assertIn(flag, flags)
        self.assertIn('-r', {f for o in self.expected['dbmsdashboard']['options'] for f in o['flags']})


if __name__ == '__main__':
    unittest.main()
