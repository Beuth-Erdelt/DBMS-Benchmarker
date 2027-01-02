"""
Reading an experiment leaves its result folder as it is (issue #389): the inspector, the dashboard, the mode read and
fetching metrics. Only an evaluation that is asked for is written.

The recorded result folder is used with its config files as JSON and, as in folders of earlier versions, as Python
literals.

Run from the repository root: python -m unittest tests.test_reading_does_not_write
"""
import contextlib
import io
import os
import shutil
import stat
import sys
import tempfile
import unittest
import zipfile
from pprint import pformat
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import CONNECTIONS
from test_pipeline_sqlite import CODE, METRIC, PODS
from test_result_validations import ZIP, differences, observe, without_volatile
from test_run_cli import options

from dbmsbenchmarker import benchmarker, inspector, tools
from dbmsbenchmarker.scripts import monitoring

CONFIG_FILES = ['queries.config', 'connections.config']
FORMATS = ['json', 'literal']


def files_of(folder):
    """Dict, relative path of each file to its content and time of change; a directory to None."""
    found = {}
    for root, directories, files in os.walk(folder):
        for name in directories:
            found[os.path.relpath(os.path.join(root, name), folder)] = None
        for name in files:
            path = os.path.join(root, name)
            with open(path, 'rb') as file:
                found[os.path.relpath(path, folder)] = (file.read(), os.stat(path).st_mtime_ns)
    return found


def changed(before, after):
    """Sorted names of the files that were added, removed or written."""
    return sorted(name for name in before.keys() | after.keys()
                  if name not in before or name not in after or before[name] != after[name])


def read(filename):
    with open(filename) as file:
        return file.read()


def write(filename, text):
    with open(filename, 'w') as file:
        file.write(text)


class ReadingTestCase(unittest.TestCase):

    def setUp(self):
        self.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-reading-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        self.results = self.base + '/results'
        self.folder = self.results + '/' + CODE
        # the working directory of the test; a config file in it must not get into the experiment
        self.working = self.base + '/working'
        os.makedirs(self.working)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.working)
        write(self.working + '/connections.config', '[{"name": "Other", "active": true, "version": "", "info": ""}]')
        write(self.working + '/queries.config', '{"name": "Other", "queries": []}')
        with zipfile.ZipFile(ZIP) as archive:
            archive.extractall(self.results)
        with self.quiet():
            self.assertEqual(tools.merge_partial_results(self.results + '/', CODE, quiet=True), [])
        connections = tools.parse_config(read(self.folder + '/connections.config'))
        for connection in connections:
            connection['monitoring']['prometheus_url'] = 'http://example.test/'
        write(self.folder + '/connections.config', tools.config_to_text(connections))
        # metrics per connection, not joined yet
        for i, (name, pod) in enumerate(zip(CONNECTIONS, PODS)):
            # those of the loading phase have the original name of the connection
            for part, connection in [('1', pod), ('loading', name)]:
                write(f'{self.folder}/query_{part}_metric_{METRIC}_{connection}.csv', f'{connection}\n{i + 1}.5\n2.5\n')

    def use_format(self, config_format):
        for name in CONFIG_FILES:
            config = tools.parse_config(read(f'{self.folder}/{name}'))
            write(f'{self.folder}/{name}', pformat(config) if config_format == 'literal' else tools.config_to_text(config))

    @contextlib.contextmanager
    def quiet(self):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            yield

    def evaluate(self):
        """Evaluates the experiment and stores the evaluation."""
        evaluate = inspector.inspector(self.results)
        with self.quiet():
            evaluate.load_experiment(CODE, load=False, store=True)
        return evaluate

    def assert_writes(self, expected, function, *args, **kwargs):
        before = files_of(self.results)
        with self.quiet():
            result = function(*args, **kwargs)
        self.assertEqual(changed(before, files_of(self.results)),
                         sorted(os.path.join(CODE, name) for name in expected))
        return result


class InspectorTest(ReadingTestCase):

    def test_nothing_is_written(self):
        self.evaluate()
        evaluate = inspector.inspector(self.results)
        for config_format in FORMATS:
            self.use_format(config_format)
            for name, function in {
                'preview': evaluate.get_experiments_preview,
                'load': lambda: evaluate.load_experiment(CODE),
                'compute': lambda: evaluate.load_experiment(CODE, load=False),
                'anonymized': lambda: evaluate.load_experiment(CODE, anonymize=True),
                'results': lambda: observe(evaluate),
                'benchmarker': lambda: benchmarker.inspector(self.results, CODE),
            }.items():
                with self.subTest(config_format=config_format, call=name):
                    self.assert_writes([], function)

    def test_compute_without_stored_evaluation(self):
        evaluate = inspector.inspector(self.results)
        self.assert_writes([], evaluate.load_experiment, CODE, load=False)
        self.assertEqual(evaluate.e.evaluation['general']['files'], [])
        self.assertEqual(evaluate.get_hardware_metrics(1, METRIC).values.tolist(),
                         [[i + 1.5, 2.5] for i in range(len(PODS))])

    def test_evaluation_in_memory_is_the_stored_one(self):
        in_memory = inspector.inspector(self.results)
        with self.quiet():
            in_memory.load_experiment(CODE, load=False)
        stored = self.evaluate()
        self.assertEqual(stored.e.evaluation['general'].pop('files'),
                         ['evaluation_times.parquet', 'evaluation_hardware.parquet'])
        in_memory.e.evaluation['general'].pop('files')
        self.assertEqual(differences(without_volatile(stored.e.evaluation), without_volatile(in_memory.e.evaluation)), [])
        self.assertEqual(differences(observe(stored), observe(in_memory)), [])

    def test_store(self):
        evaluate = inspector.inspector(self.results)
        self.assert_writes(['evaluation.json', 'evaluation_times.parquet', 'evaluation_hardware.parquet',
                            f'query_1_metric_{METRIC}.csv', f'query_loading_metric_{METRIC}.csv'],
                           evaluate.load_experiment, CODE, load=False, store=True)

    def test_connections_are_those_of_the_experiment(self):
        # not those of the working directory
        self.evaluate()
        evaluate = inspector.inspector(self.results)
        evaluate.load_experiment(CODE)
        self.assertEqual(evaluate.get_experiment_list_connections(), PODS)

    def test_folder_without_config_files(self):
        for name in CONFIG_FILES:
            with self.subTest(missing=name):
                text = read(f'{self.folder}/{name}')
                os.remove(f'{self.folder}/{name}')
                before = files_of(self.results)
                with self.assertRaises(SystemExit) as raised, self.assertLogs('dbmsbenchmarker', 'ERROR') as logs:
                    inspector.inspector(self.results).load_experiment(CODE)
                self.assertEqual(raised.exception.code, 1)
                self.assertIn(name, logs.output[0])
                self.assertEqual(changed(before, files_of(self.results)), [])
                write(f'{self.folder}/{name}', text)

    def test_folder_without_write_permission(self):
        self.evaluate()
        paths = [os.path.join(root, name) for root, _, files in os.walk(self.folder) for name in files]
        # Windows ignores the permission of a directory, Linux that of a file to be replaced
        for path in [*paths, self.folder]:
            mode = os.stat(path).st_mode
            self.addCleanup(os.chmod, path, mode)
            os.chmod(path, mode & ~(stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH))
        evaluate = inspector.inspector(self.results)
        for load in [True, False]:
            with self.subTest(load=load):
                self.assert_writes([], evaluate.load_experiment, CODE, load=load)
                self.assertEqual(evaluate.get_experiment_list_connections(), PODS)


class DashboardTest(ReadingTestCase):

    def test_nothing_is_written(self):
        from dbmsbenchmarker.scripts import dashboardcli
        self.evaluate()
        for config_format in FORMATS:
            self.use_format(config_format)
            with self.subTest(config_format=config_format), \
                    mock.patch.object(dashboardcli, 'evaluate', None, create=True), \
                    mock.patch.object(dashboardcli, 'preview', None, create=True):
                dashboardcli.loaded_experiments.clear()
                self.assert_writes([], dashboardcli.read_result_folder, self.results)
                evaluate = self.assert_writes([], dashboardcli.load_experiment, CODE)
                self.assertEqual(evaluate.get_experiment_list_connections(), PODS)
                dashboardcli.loaded_experiments.clear()


class CommandTest(ReadingTestCase):

    def read(self, **kwargs):
        return benchmarker.run_cli(options(mode='read', result_folder=self.folder, batch=True, **kwargs))

    def test_read(self):
        for config_format in FORMATS:
            self.use_format(config_format)
            with self.subTest(config_format=config_format):
                experiment = self.assert_writes([], self.read, num_run='3', workload_name='other')
                self.assertEqual(sorted(experiment.dbms), PODS)
                # the settings hold for this call
                self.assertEqual(experiment.queryconfig['name'], 'other')

    def test_read_with_evaluation(self):
        for mode in ['yes', 'basic']:
            with self.subTest(mode=mode):
                before = files_of(self.folder)
                with self.quiet():
                    self.read(generate_evaluation=mode)
                written = changed(before, files_of(self.folder))
                self.assertIn('evaluation.json', written)
                self.assertEqual([name for name in written if name in [*CONFIG_FILES, 'protocol.json']], [])

    def test_read_with_another_connection_file(self):
        config = tools.parse_config(read(self.folder + '/connections.config'))
        config[0]['info'] = 'changed'
        write(self.working + '/other.config', tools.config_to_text(config))
        experiment = self.assert_writes([], self.read, connection_file='other.config')
        self.assertEqual(experiment.dbms[config[0]['name']].connectiondata['info'], 'changed')

    def test_fetch_metrics_keeps_the_config_files(self):
        config = tools.parse_config(read(self.folder + '/connections.config'))
        write(self.folder + '/one.config', tools.config_to_text(config[:1]))
        with mock.patch.object(monitoring.monitor.metrics, 'getMetrics', return_value=[(0, 1.0), (1, 2.0)]):
            self.assert_writes([f'query_stream_metric_{METRIC}_{config[0]["name"]}.csv'], monitoring.fetch,
                               ['-r', self.results, '-e', CODE, '-f', self.folder, '-cf', 'one.config', '-ct', 'stream',
                                '-ts', '0', '-te', '1'])


if __name__ == '__main__':
    unittest.main()
