"""
The library raises exceptions instead of ending the process, and the commands turn them into a message without a
traceback and an exit code (issue #382).

Run from the repository root: python -m unittest tests.test_exceptions
"""
import contextlib
import io
import logging
import os
import pickle
import re
import shutil
import tempfile
import unittest
from unittest import mock

from dbmsbenchmarker import benchmarker, exceptions
from dbmsbenchmarker.scripts import cli, evaluate, inspect, monitoring

PACKAGE = os.path.dirname(benchmarker.__file__)
CODE = '12345'


class FolderTestCase(unittest.TestCase):

    def setUp(self):
        self.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-exceptions-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.base)
        self.folder = self.base + '/results/' + CODE
        self.config = self.base + '/config'
        for folder in [self.folder, self.config]:
            os.makedirs(folder)
            self.write(folder + '/connections.config', '[{"name": "A", "active": true, "version": "", "info": ""}]')
            self.write(folder + '/queries.config', '{"name": "w", "queries": []}')

    def write(self, filename, text):
        with open(filename, 'w') as file:
            file.write(text)


class LibraryTest(FolderTestCase):

    def experiment(self):
        return benchmarker.benchmarker(result_path=self.base + '/results', code=1)

    def test_missing_config_files(self):
        for method, missing in [('getConnectionsFromFile', 'Connection'), ('getQueriesFromFile', 'Query')]:
            for filename in ['missing.config', None]:
                with self.subTest(method=method, filename=filename), \
                        self.assertRaisesRegex(exceptions.ConfigFileNotFoundError, f'{missing} file not found'):
                    getattr(self.experiment(), method)(filename)
        # callers may also catch the built-in exception
        self.assertTrue(issubclass(exceptions.ConfigFileNotFoundError, FileNotFoundError))

    def test_missing_connection_file_uses_that_of_the_result_folder(self):
        experiment = benchmarker.benchmarker(result_path=self.folder)
        experiment.getConnectionsFromFile('missing.config')
        self.assertEqual(list(experiment.dbms), ['A'])

    def test_exceptions_reach_the_parent_process(self):
        """Processes of -pp pass them on with the message."""
        for name in ['ConfigurationError', 'ConfigFileNotFoundError', 'NoFreeSubfolderError']:
            error = pickle.loads(pickle.dumps(getattr(exceptions, name)('message')))
            self.assertEqual((type(error).__name__, str(error)), (name, 'message'))

    def test_library_does_not_end_the_process(self):
        for name in os.listdir(PACKAGE):
            if name.endswith('.py'):
                with open(os.path.join(PACKAGE, name), encoding='utf-8') as file:
                    self.assertIsNone(re.search(r'(?<![.\w])(sys\.)?exit\(|raise SystemExit', file.read()), name)


class CommandTest(FolderTestCase):

    def call(self, function, *args):
        """Exit code, stdout and stderr of a command. An exit with a text prints it to stderr and gives 1."""
        out, err = io.StringIO(), io.StringIO()
        code = 0
        with mock.patch('sys.argv', ['command', *args]), mock.patch.object(logging, 'basicConfig'), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                function()
            except SystemExit as stopped:
                code = stopped.code
                if isinstance(code, str):
                    err.write(code)
                    code = 1
        return code, out.getvalue(), err.getvalue()

    def assert_error(self, message, function, *args):
        code, _, err = self.call(function, *args)
        self.assertEqual(code, 1)
        self.assertRegex(err, f'^Error: .*{message}')

    def test_contradicting_options(self):
        run = ['run', '-f', self.config, '-r', self.folder]
        for message, args in {
            '--discard-data': [*run, '-dd', '-sd', 'csv'],
            'add --subfolder': [*run, '-cs', '-c', 'A'],
            'add -c': [*run, '-cs', '-sf', 'A'],
            'existing result folder': ['run', '-f', self.config, '-cs', '-sf', 'A', '-c', 'A'],
            '--max-subfolders allows 1': [*run, '-pp', '-p', '2', '-ms', '1'],
        }.items():
            with self.subTest(args=args):
                before = sorted(os.listdir(self.base))
                self.assert_error(message, cli.run_benchmarker, *args)
                self.assertEqual(sorted(os.listdir(self.base)), before)

    def test_missing_config_files(self):
        for name in ['queries.config', 'connections.config']:
            config = f'{self.base}/without-{name}'
            shutil.copytree(self.config, config)
            os.remove(f'{config}/{name}')
            os.makedirs(f'{self.base}/existing-{name}')
            for result_folder in [f'{self.base}/existing-{name}', f'{self.base}/new-{name}']:
                with self.subTest(name=name, result_folder=result_folder):
                    self.assert_error('file not found', cli.run_benchmarker, 'run', '-f', config, '-r', result_folder)

    def test_no_free_subfolder(self):
        """A surplus client ends without a failure and says why."""
        os.makedirs(self.folder + '/A-1')
        args = ['run', '-r', self.folder, '-cs', '-sf', 'A', '-c', 'A', '-ms', '1']
        with mock.patch.object(benchmarker.time, 'sleep'):
            code, out, err = self.call(cli.run_benchmarker, *args)
            self.assertEqual((code, err), (0, ''))
            self.assertIn('No free subfolder A-<number>', out)
            self.assertEqual(self.call(cli.run_benchmarker, *args, '-vn'), (0, '', ''))

    def test_unexpected_exceptions_keep_their_traceback(self):
        with mock.patch.object(benchmarker, 'run_cli', side_effect=FileNotFoundError('unexpected')), \
                self.assertRaisesRegex(FileNotFoundError, 'unexpected'):
            self.call(cli.run_benchmarker, 'run')

    def test_other_commands(self):
        results = self.base + '/results'
        self.assert_error('No experiment to inspect', inspect.result, '-r', results, '-c', 'missing')
        self.assert_error('No experiment to inspect', evaluate.evaluate, '-r', results, '-e', 'missing', 'errors')
        os.remove(self.folder + '/connections.config')
        self.assert_error('file not found', monitoring.fetch, '-r', results, '-e', CODE, '-f', self.base,
                          '-ts', '0', '-te', '1')


if __name__ == '__main__':
    unittest.main()
