"""
The command dbmsbenchmarker (issue #385), without running benchmarks: common options have the same meaning in all
subcommands, options are passed on, and wrong ones end the command with a message before anything is created.
Benchmarks are run in test_command_sqlite.

Run from the repository root: python -m unittest tests.test_command
"""
import argparse
import contextlib
import io
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import unittest
import zipfile
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_cli_options import COMMANDS, _capture, root_script, subcommands
from test_pipeline_sqlite import CODE, METRIC, PODS
from test_result_validations import ZIP
from test_run_cli import options

from dbmsbenchmarker import Inspector, __version__, benchmarker
from dbmsbenchmarker.exceptions import NoFreeSubfolderError
from dbmsbenchmarker.scripts import command, monitoring

#: short option to long option, in all subcommands that have them
COMMON = {'-r': '--result-folder', '-e': '--experiment', '-c': '--connection', '-q': '--query', '-n': '--run',
          '-d': '--debug'}


class CommonOptionsTest(unittest.TestCase):

    def flags(self):
        for name, parser in subcommands(command.create_parser()).items():
            for action in parser._actions:
                yield name, action.option_strings

    def test_same_meaning_everywhere(self):
        for name, flags in self.flags():
            for short, long in COMMON.items():
                with self.subTest(command=name, option=long):
                    self.assertEqual(short in flags, long in flags)

    def test_short_options(self):
        """One letter, and the same long option everywhere."""
        meaning = dict(COMMON)
        for name, flags in self.flags():
            short = [flag for flag in flags if not flag.startswith('--')]
            long = [flag for flag in flags if flag.startswith('--')]
            with self.subTest(command=name, flags=flags):
                self.assertEqual(len(long), 1)
                self.assertRegex(long[0], r'^--[a-z]+(-[a-z]+)*$')
                for flag in short:
                    self.assertEqual(len(flag), 2)
                    self.assertEqual(meaning.setdefault(flag, long[0]), long[0])

    def test_every_subcommand_has_folder_and_debug(self):
        for name, parser in subcommands(command.create_parser()).items():
            with self.subTest(command=name):
                self.assertLessEqual({'-r', '-d'}, set(parser._option_string_actions))


class DocsTest(unittest.TestCase):

    def page(self, name):
        with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'docs', name),
                  encoding='utf-8') as file:
            return file.read()

    def test_every_option_is_described(self):
        sections = dict(section.split('\n', 1) for section in self.page('Commands.md').split('\n## ')[1:])
        for name, parser in subcommands(command.create_parser()).items():
            described = [set(re.findall(r'`(--?[a-z-]+)', row.split(' | ')[0]))
                         for row in sections[name].splitlines() if row.startswith('| `-')]
            with self.subTest(command=name):
                self.assertEqual(described, [set(action.option_strings) for action in parser._actions
                                             if action.dest != 'help'])

    def test_every_former_option_is_named(self):
        text = self.page('Migration.md')
        of_benchmark, of_others = text.split('### Options of benchmark.py')[1].split('### Options of the Other Commands')
        former = {name: _capture(root_script(script)) for name, (script, _, _) in COMMANDS.items()}
        new = {flag for parser in subcommands(command.create_parser()).values() for flag in parser._option_string_actions}
        for name, parser in former.items():
            section = of_benchmark if name == 'benchmark.py' else of_others
            for action in parser._actions:
                # a changed or removed option is in the tables
                if action.option_strings and (name == 'benchmark.py' or not set(action.option_strings) <= new) \
                        and action.dest != 'help':
                    with self.subTest(command=name, option=action.option_strings):
                        self.assertIn(', '.join(f'`{flag}`' for flag in action.option_strings), section)
        for row in of_benchmark.splitlines():
            if row.startswith('| `-'):
                for flag in re.findall(r'`(-[a-z-]+)`', row.split(' | ')[1]):
                    self.assertIn(flag, new)


class CommandCase(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-command-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.results = self.folder + '/results'
        self.config = self.folder + '/config'
        os.makedirs(self.results)
        os.makedirs(self.config)
        self.write(self.config + '/connections.config', json.dumps([{'name': 'A'}, {'name': 'B'}]))
        self.write(self.config + '/queries.config', json.dumps({'name': 'w', 'queries': []}))

    def write(self, filename, text=''):
        with open(filename, 'w') as file:
            file.write(text)

    def experiment(self, code, *files):
        os.makedirs(f'{self.results}/{code}')
        for name in files:
            self.write(f'{self.results}/{code}/{name}', '{}')

    def command(self, *argv):
        """Exit code (None at the end of the command), stdout and stderr."""
        out, err = io.StringIO(), io.StringIO()
        code = None
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), mock.patch.object(logging, 'basicConfig'):
            try:
                command.main([*argv, '-r', self.results] if '-r' not in argv and argv else argv)
            except SystemExit as stopped:
                code = stopped.code
        return code, out.getvalue(), err.getvalue()

    def options_of(self, *argv):
        """The options run_cli() gets."""
        with mock.patch.object(benchmarker, 'run_cli') as run_cli:
            code, _, err = self.command(*argv)
        self.assertIsNone(code, err)
        return run_cli.call_args.args[0]

    def assert_error(self, message, *argv):
        """The command ends with a message and has changed nothing."""
        before = sorted(os.listdir(self.results))
        with mock.patch.object(benchmarker, 'run_cli') as run_cli:
            code, _, err = self.command(*argv)
        run_cli.assert_not_called()
        self.assertTrue(code == 2 or str(code).startswith('Error: '), code)
        self.assertIn(message, err if code == 2 else code)
        self.assertEqual(sorted(os.listdir(self.results)), before)


class RunTest(CommandCase):

    def test_new_experiment(self):
        passed = self.options_of('run', '-f', self.config)
        code, = os.listdir(self.results)
        self.assertTrue(code.isdigit())
        self.assertEqual(sorted(os.listdir(f'{self.results}/{code}')), ['connections.config', 'queries.config'])
        self.assertEqual((passed['mode'], passed['result_folder'], passed['generate_evaluation']),
                         ('run', f'{self.results}/{code}', 'no'))

    def test_every_option_of_the_engine_is_passed(self):
        passed = self.options_of('run', '-f', self.config)
        self.assertLessEqual(set(options()), set(passed))

    def test_new_experiment_with_code_and_own_config_files(self):
        os.rename(self.config + '/connections.config', self.config + '/mine.config')
        self.options_of('run', '-f', self.config, '-e', '123', '--connection-file', 'mine.config')
        self.assertEqual(os.listdir(self.results), ['123'])
        with open(self.results + '/123/connections.config') as file:
            self.assertIn('"A"', file.read())

    def test_two_experiments_in_a_second(self):
        with mock.patch.object(command.time, 'time', return_value=1000.0):
            self.options_of('run', '-f', self.config)
            self.options_of('run', '-f', self.config)
        self.assertEqual(sorted(os.listdir(self.results)), ['1000', '1001'])

    def test_existing_experiment(self):
        self.experiment('5', 'protocol.json')
        passed = self.options_of('run', '-e', '5', '-p', '2', '--num-runs', '3', '--evaluation', 'yes', '--stream-shuffle')
        self.assertEqual((passed['mode'], passed['result_folder'], passed['config_folder']),
                         ('run', self.results + '/5', None))
        self.assertEqual((passed['numProcesses'], passed['num_run'], passed['generate_evaluation']), (2, 3, 'yes'))
        self.assertGreater(int(passed['stream_shuffle']), 0)
        self.assertEqual(self.options_of('run', '-e', '5', '--resume')['mode'], 'continue')

    def test_no_free_subfolder(self):
        self.experiment('5')
        argv = ['run', '-e', '5', '--copy-subfolder', '--subfolder', 'A', '-c', 'A']
        with mock.patch.object(benchmarker, 'run_cli', side_effect=NoFreeSubfolderError('nothing to do')):
            self.assertEqual(self.command(*argv)[:2], (None, 'nothing to do\n'))
            self.assertEqual(self.command(*argv, '--verbose-none')[:2], (None, ''))

    def test_errors(self):
        self.experiment('5')
        new = ['run', '-f', self.config]
        for message, argv in [
            ('no experiment', ['run', '-e', '7', '--resume']),
            ('Hint: add -e', ['run', '--resume']),
            ('no results to resume', ['run', '-e', '5', '--resume']),
            ('--recreate-parameters', ['run', '-e', '5', '--resume', '--recreate-parameters']),
            ('no experiment', ['run', '-e', '7', '--copy-subfolder']),
            ('exists already', [*new, '-e', '5', '--parallel-processes', '-p', '2']),
            ('Hint: add -p', [*new, '--parallel-processes']),
            ('--evaluation sets the evaluation', [*new, '-e', 'yes']),
            ('no experiment', [*new, '-e', '../7']),
            ('no experiment', [*new, '-e', '../results']),
            ('--store-data', [*new, '--store-data', 'csv', '--discard-data']),
            ('Config file not found', ['run', '-f', self.folder]),
            ('unknown option -cs', [*new, '-cs']),
            ('unknown option -dd', [*new, '-dd']),
            ('invalid', ['continue', '-e', '5']),
            ('unrecognized', [*new, '--numProcesses', '2']),
            # no abbreviations
            ('unrecognized', [*new, '--num-proc', '2']),
            ('not a number from 1', [*new, '-q', '0']),
            ('required', []),
        ]:
            with self.subTest(argv=argv):
                self.assert_error(message, *argv)

    def test_result_folder_is_an_experiment(self):
        self.experiment('5', 'connections.config')
        self.experiment('old', 'protocol.json')
        for code in ['5', 'old']:
            for argv in [['run', '-f', self.config], ['read'], ['merge'], ['inspect', 'errors'], ['dashboard']]:
                with self.subTest(code=code, argv=argv):
                    self.assert_error(f'-e {code}', *argv, '-r', f'{self.results}/{code}/')
        self.assert_error('does not exist', 'read', '-r', self.folder + '/none')

    def test_working_directory_with_config_files(self):
        """A folder with config files is no experiment."""
        passed = self.options_of('run', '-f', self.config, '-r', self.config)
        self.assertRegex(passed['result_folder'], self.config + r'/\d+$')


class SelectionTest(unittest.TestCase):

    def test_parameters_are_recreated_if_asked_for(self):
        for recreate in [False, True]:
            with self.subTest(recreate=recreate):
                experiments = mock.Mock(code='1', continuing=True)
                with contextlib.redirect_stdout(io.StringIO()):
                    benchmarker.run_mode(experiments, benchmarker.SimpleNamespace(
                        mode='run', stream_id=None, connection=None, recreate_parameters=recreate))
                experiments.check_selection.assert_called_once_with()
                self.assertTrue(experiments.keep_parameters)
                self.assertEqual(experiments.forget_parameters.called, recreate)
                self.assertEqual(experiments.continueBenchmarks.called, not recreate)


class OtherCommandsTest(CommandCase):
    """The recorded result folder of test_result_validations."""

    def setUp(self):
        super().setUp()
        with zipfile.ZipFile(ZIP) as file:
            file.extractall(self.results)
        self.experiment('3')
        self.experiment('20')

    def prepared(self):
        for argv in [['metrics', 'combine', '--component-type', 'stream'], ['merge'], ['read', '--skip-component-metrics']]:
            code, out, err = self.command(*argv, '-e', CODE)
            self.assertIsNone(code, f'{argv}: {code} {err}')
        return out

    def test_chain(self):
        self.assertGreater(len(self.prepared()), 100)
        folder = f'{self.results}/{CODE}'
        self.assertTrue(os.path.isfile(f'{folder}/query_stream_metric_{METRIC}.csv'))
        self.assertEqual(list(Inspector(self.results).load(CODE).connections), PODS)
        # the latest experiment is the default
        code, out, _ = self.command('inspect', 'result-sets')
        self.assertIsNone(code)
        for pod in PODS:
            self.assertIn(pod, out)
        for argv, number in [(['-q', '1'], 1), (['-c', PODS[0]], 3)]:
            out = self.command('inspect', 'result-sets', *argv)[1]
            self.assertEqual(out.count('==='), 2*number)
        self.assertNotIn(PODS[1], self.command('inspect', 'result-sets', '-c', PODS[0])[1])
        self.assertIn('Storage', self.command('inspect', 'result-sets', '--full')[1])
        for kind in ['errors', 'warnings']:
            self.assertIsNone(self.command('inspect', kind, '-c', PODS[0], '-q', '1')[0])
        # queries and runs are counted from 1
        experiment = Inspector(self.results).load(CODE)
        for run in [1, 2]:
            self.assertEqual(self.command('inspect', 'query', '-q', '3', '-c', PODS[0], '-n', str(run))[1].strip(),
                             experiment.query_text(3, PODS[0], run))
        for message, argv in [
            ('Unknown query 9', ['inspect', 'errors', '-q', '9']),
            ('Unknown connection X', ['inspect', 'result-sets', '-c', 'X']),
            ('Unknown connection X', ['inspect', 'result-sets', '--compare-with', 'X']),
            ('same connection', ['inspect', 'result-sets', '-c', PODS[0], '--compare-with', PODS[0]]),
            ('--full', ['inspect', 'result-sets', '--full', '--compare-with', PODS[0]]),
            ('-q/--query', ['inspect', 'query']),
        ]:
            with self.subTest(argv=argv):
                self.assert_error(message, *argv)

    def test_evaluation_of_read(self):
        self.prepared()
        filename = f'{self.results}/{CODE}/evaluation.json'
        os.remove(filename)
        self.assertIsNone(self.command('read', '--evaluation', 'no')[0])
        self.assertFalse(os.path.exists(filename))
        self.assertIsNone(self.command('read', '--evaluation', 'basic')[0])
        self.assertTrue(os.path.exists(filename))

    def test_errors(self):
        filename = f'{self.results}/{CODE}/protocol.json'
        if os.path.isfile(filename):
            os.remove(filename)
        self.assert_error('no protocol.json', 'read', '-e', CODE)
        self.assert_error('no connections.config', 'read', '-e', '3')
        self.assert_error('no subfolders', 'merge', '-e', '3')
        for code in os.listdir(self.results):
            shutil.rmtree(f'{self.results}/{code}')
        self.assert_error('no experiment in', 'read')

    def test_merge_with_problems(self):
        with mock.patch.object(benchmarker.tools, 'merge_partial_results', return_value=['a']) as merge:
            self.assertIn('1 problem', self.command('merge')[0])
        merge.assert_called_once_with(self.results + '/', CODE)

    def test_metrics_fetch(self):
        phase = ['--time-start', '10', '--time-end', '20', '--component-type', 'stream']
        with mock.patch.object(monitoring.monitor.metrics, 'fetchMetric') as fetch, \
                mock.patch.object(monitoring, 'metric_jobs', return_value=[{'query': 'stream'}]) as jobs:
            code, _, err = self.command('metrics', 'fetch', *phase, '-c', 'A', '--container', 'sensor')
        self.assertIsNone(code, err)
        self.assertEqual(jobs.call_args.args[1:],
                         ('A', 'stream', '', '', 'sensor', 10, 20, f'{self.results}/{CODE}/'))
        fetch.assert_called_once_with(query='stream')
        self.assert_error('--time-start', 'metrics', 'fetch')

    def test_dashboard(self):
        from dbmsbenchmarker.scripts import dashboardcli
        with mock.patch.object(dashboardcli, 'read_result_folder') as read, \
                mock.patch.object(dashboardcli.app, 'run') as run:
            self.assertIsNone(self.command('dashboard', '--anonymize')[0])
            read.assert_called_once_with(self.results, True)
            self.assertEqual(run.call_args.kwargs['host'], '127.0.0.1')
            self.assert_error('--debug', 'dashboard', '--host', '0.0.0.0', '-d')


class MainTest(unittest.TestCase):

    def test_version(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as stopped:
            command.main(['--version'])
        self.assertEqual(stopped.exception.code, 0)
        self.assertEqual(out.getvalue().strip(), f'dbmsbenchmarker {__version__}')

    def test_log_level(self):
        for argv, level in [(['run'], logging.INFO), (['run', '--verbose-none'], logging.ERROR),
                            (['read', '-d'], logging.DEBUG), (['merge'], logging.WARNING),
                            (['merge', '-d'], logging.DEBUG)]:
            with self.subTest(argv=argv), mock.patch.object(logging, 'basicConfig') as config, \
                    mock.patch.object(command, argv[0]) as function:
                command.main(argv)
                config.assert_called_once_with(level=level)
                self.assertIsInstance(function.call_args.args[0], argparse.Namespace)


if __name__ == '__main__':
    unittest.main()
