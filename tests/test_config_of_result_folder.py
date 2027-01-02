"""
run and continue use the config files of an existing result folder, not those of the working directory, unless -f or
-cf names others (issue #391). The benchmarks are not run; what they would use and the stored config files are checked.

Run from the repository root: python -m unittest tests.test_config_of_result_folder
"""
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_run_cli import options

from dbmsbenchmarker import benchmarker

LOGGER = 'dbmsbenchmarker.benchmarker'


def connection(name, url=None, **kwargs):
    return {'name': name, 'active': True, 'version': '', 'info': '',
            'JDBC': {'url': url or f'jdbc:{name}', 'auth': ['user', 'secret'], 'jar': 'driver.jar'}, **kwargs}


def write_config(folder, name, connections):
    os.makedirs(folder, exist_ok=True)
    with open(folder + '/connections.config', 'w') as file:
        json.dump(connections, file)
    with open(folder + '/queries.config', 'w') as file:
        json.dump({'name': name, 'queries': [{'title': name, 'query': 'SELECT 1', 'numRun': 1}]}, file)


class ConfigOfResultFolderTest(unittest.TestCase):

    def setUp(self):
        self.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-config-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        self.results = self.base + '/results'
        self.folder = self.results + '/12345'
        self.working = self.base + '/working'
        self.config = self.base + '/config'
        write_config(self.folder, 'stored', [connection('Stored')])
        write_config(self.working, 'working', [connection('Working')])
        write_config(self.config, 'given', [connection('Given')])
        self.write_protocol()
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.working)

    def write_protocol(self):
        with open(self.folder + '/protocol.json', 'w') as file:
            json.dump({'query': {}, 'connection': {}, 'total': {}, 'ordering': {}}, file)

    def call(self, **kwargs):
        """The benchmarker after run_cli(), without running the benchmarks."""
        kwargs = {'result_folder': self.folder, **kwargs}
        with mock.patch.object(benchmarker, 'run_mode'), contextlib.redirect_stdout(io.StringIO()):
            return benchmarker.run_cli(options(**kwargs))

    def stored_connections(self, folder=None):
        with open((folder or self.folder) + '/connections.config') as file:
            return [c['name'] for c in json.load(file)]

    def assert_uses(self, experiment, connections, queries):
        self.assertEqual(sorted(experiment.dbms), connections)
        self.assertEqual(experiment.queryconfig['name'], queries)
        self.assertEqual(sorted(self.stored_connections(experiment.path)), connections)

    def test_own_config_files(self):
        for mode in ['run', 'continue']:
            with self.subTest(mode=mode), self.assertNoLogs(LOGGER, 'WARNING'):
                self.assert_uses(self.call(mode=mode), ['Stored'], 'stored')

    def test_result_folder_without_results(self):
        """Config files without a protocol, as prepared for a first run."""
        os.remove(self.folder + '/protocol.json')
        self.assert_uses(self.call(), ['Stored'], 'stored')

    def test_given_config_folder(self):
        for mode in ['run', 'continue']:
            with self.subTest(mode=mode):
                write_config(self.folder, 'stored', [connection('Stored')])
                with self.assertLogs(LOGGER, 'WARNING') as logs:
                    experiment = self.call(mode=mode, config_folder=self.config)
                # the results belong to the stored queries
                self.assert_uses(experiment, ['Given'], 'stored')
                self.assertEqual(len(logs.output), 1)
                self.assertIn('Stored', logs.output[0])

    def test_given_connection_file(self):
        os.rename(self.working + '/connections.config', self.working + '/other.config')
        for mode in ['run', 'continue']:
            with self.subTest(mode=mode):
                write_config(self.folder, 'stored', [connection('Stored')])
                with self.assertLogs(LOGGER, 'WARNING'):
                    experiment = self.call(mode=mode, connection_file='other.config')
                self.assert_uses(experiment, ['Working'], 'stored')

    def test_working_directory_by_name(self):
        with self.assertLogs(LOGGER, 'WARNING'):
            self.assert_uses(self.call(config_folder='.'), ['Working'], 'stored')

    def test_warning_for_another_url_without_the_url(self):
        write_config(self.config, 'given', [connection('Stored', url='jdbc:other?password=secret')])
        with self.assertLogs(LOGGER, 'WARNING') as logs:
            self.call(config_folder=self.config)
        self.assertIn('Stored', logs.output[0])
        self.assertNotIn('secret', logs.output[0])

    def test_no_warning_if_the_connections_are_kept(self):
        """A run adds information to the stored connections, and more connections may be added to an experiment."""
        write_config(self.folder, 'stored', [connection('Stored', product='DBMS', driverversion='1')])
        write_config(self.config, 'given', [connection('Stored'), connection('New')])
        with self.assertNoLogs(LOGGER, 'WARNING'):
            experiment = self.call(mode='continue', config_folder=self.config)
        self.assert_uses(experiment, ['New', 'Stored'], 'stored')

    def test_new_subfolder(self):
        """A client in a new subfolder uses the config files of the result folder."""
        os.remove(self.folder + '/protocol.json')
        experiment = self.call(connection='Stored', copy_subfolder=True, subfolder='pod')
        self.assertTrue(experiment.path.endswith('/12345/pod-1'))
        self.assert_uses(experiment, ['Stored-1'], 'stored')
        self.assertEqual(self.stored_connections(), ['Stored'])

    def test_new_subfolder_with_a_given_config_folder(self):
        """As Bexhoma calls it."""
        os.remove(self.folder + '/protocol.json')
        with self.assertNoLogs(LOGGER, 'WARNING'):
            experiment = self.call(connection='Given', copy_subfolder=True, subfolder='pod', config_folder=self.config)
        self.assert_uses(experiment, ['Given-1'], 'given')
        self.assertEqual(self.stored_connections(), ['Stored'])

    def test_existing_subfolder(self):
        write_config(self.folder + '/pod', 'pod', [connection('Pod')])
        os.remove(self.folder + '/protocol.json')
        self.assert_uses(self.call(subfolder='pod'), ['Pod'], 'pod')

    def test_new_result_folder_uses_the_working_directory(self):
        experiment = self.call(result_folder=self.results)
        self.assertNotEqual(experiment.path, self.folder)
        self.assert_uses(experiment, ['Working'], 'working')

    def test_read_never_uses_the_working_directory(self):
        with self.assertRaises(FileNotFoundError):
            self.call(mode='read', result_folder=self.results)


if __name__ == '__main__':
    unittest.main()
