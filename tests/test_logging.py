"""
Output of the library goes to logging, not to stdout (issue #290, part 2):

- every library module logs to ``logging.getLogger(__name__)``, i.e. below ``dbmsbenchmarker``, so
  configuring that one logger reaches all of them
- the library never configures logging (no basicConfig, no handlers of multiprocessing); the entry
  points do, and worker processes take the level of their parent
- reading, merging and evaluating a result folder writes nothing to stdout

Run from the repository root: python -m unittest discover tests
"""
import ast
import contextlib
import io
import logging
import os
import shutil
import tempfile
import unittest
import zipfile
from types import SimpleNamespace
from unittest import mock

import pandas as pd

from dbmsbenchmarker import benchmarker, evaluator, inspector, monitor, reporter, tools

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKAGE = os.path.join(REPO, 'dbmsbenchmarker')
ZIP = os.path.join(REPO, 'tests', 'validations', 'sqlite_pipeline.zip')
CODE = '1700000000'
LIBRARY = ['benchmarker', 'evaluator', 'inspector', 'monitor', 'parameter', 'reporter', 'tools']


# A worker process has no entry point of its own: its initializer takes the logging configuration of the parent.
WORKER_LOGGING = {'worker_logging_level', 'init_worker_logging'}


def calls(tree, attribute):
    """Calls of <something>.<attribute>(...) in a syntax tree, outside the logging setup of worker processes."""
    exempt = {id(n) for f in ast.walk(tree) if isinstance(f, ast.FunctionDef) and f.name in WORKER_LOGGING
              for n in ast.walk(f)}
    return [n for n in ast.walk(tree) if id(n) not in exempt
            and isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == attribute]


class LibraryModulesTest(unittest.TestCase):

    def trees(self):
        for name in LIBRARY:
            with open(os.path.join(PACKAGE, name + '.py'), encoding='utf-8') as f:
                yield name, ast.parse(f.read())

    def test_loggers_are_named_after_the_module(self):
        for name, tree in self.trees():
            with self.subTest(module=name):
                for call in calls(tree, 'getLogger'):
                    self.assertEqual(ast.unparse(call.args[0]) if call.args else '', '__name__')
                logger = getattr(__import__('dbmsbenchmarker.' + name, fromlist=['logger']), 'logger')
                self.assertEqual(logger.name, 'dbmsbenchmarker.' + name)

    def test_no_logging_configuration_and_no_root_logger(self):
        for name, tree in self.trees():
            with self.subTest(module=name):
                self.assertEqual(calls(tree, 'basicConfig'), [])
                self.assertEqual(calls(tree, 'log_to_stderr'), [])
                root_calls = [ast.unparse(c) for level in ('debug', 'info', 'warning', 'error', 'exception', 'critical')
                              for c in calls(tree, level)
                              if isinstance(c.func.value, ast.Name) and c.func.value.id == 'logging']
                self.assertEqual(root_calls, [])

    def test_no_global_statements(self):
        for name, tree in self.trees():
            with self.subTest(module=name):
                self.assertEqual([n.lineno for n in ast.walk(tree) if isinstance(n, ast.Global)], [])


class CommandLineLevelTest(unittest.TestCase):

    def test_levels(self):
        self.assertEqual(benchmarker.logging_level_of_command_line(SimpleNamespace(debug=True, verbose_none=True)),
                         logging.DEBUG)
        self.assertEqual(benchmarker.logging_level_of_command_line(SimpleNamespace(debug=False, verbose_none=True)),
                         logging.ERROR)
        self.assertEqual(benchmarker.logging_level_of_command_line(SimpleNamespace(debug=False, verbose_none=False)),
                         logging.INFO)
        self.assertEqual(benchmarker.logging_level_of_command_line(SimpleNamespace()), logging.INFO)


class WorkerLoggingTest(unittest.TestCase):

    def setUp(self):
        root = logging.getLogger()
        self.addCleanup(setattr, root, 'handlers', root.handlers[:])
        self.addCleanup(root.setLevel, root.level)

    def test_level_of_a_configured_parent(self):
        root = logging.getLogger()
        root.handlers = [logging.NullHandler()]
        root.setLevel(logging.WARNING)
        self.assertEqual(benchmarker.worker_logging_level(), logging.WARNING)

    def test_unconfigured_parent_gives_none(self):
        logging.getLogger().handlers = []
        self.assertIsNone(benchmarker.worker_logging_level())

    def test_spawned_worker_is_configured(self):
        root = logging.getLogger()
        root.handlers = []
        with mock.patch.object(logging, 'basicConfig') as basic:
            benchmarker.init_worker_logging(logging.INFO)
        basic.assert_called_once_with(level=logging.INFO)

    def test_forked_or_unconfigured_worker_is_left_alone(self):
        root = logging.getLogger()
        with mock.patch.object(logging, 'basicConfig') as basic:
            root.handlers = [logging.NullHandler()]
            benchmarker.init_worker_logging(logging.INFO)
            root.handlers = []
            benchmarker.init_worker_logging(None)
        basic.assert_not_called()


class MessagesTest(unittest.TestCase):
    """Messages that were printed are logged to dbmsbenchmarker.<module>, nothing reaches stdout."""

    def assert_logged(self, name, function, *expected):
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout), self.assertLogs(name, level='DEBUG') as logs:
            result = function()
        self.assertEqual(stdout.getvalue(), '')
        messages = [r.getMessage() for r in logs.records]
        for text in expected:
            self.assertTrue(any(text in m for m in messages), (text, messages))
        return result

    def test_statistics_of_runs(self):
        holder = SimpleNamespace(output=benchmarker.OutputOptions(statistics=True))
        runs = [SimpleNamespace(durationConnect=c, durationExecute=2.0, durationTransfer=1.0, error='', data=[],
                                columnnames=[], size=10, explain='') for c in (1.0, 3.0)]
        result = self.assert_logged('dbmsbenchmarker.benchmarker', lambda: benchmarker.benchmarker.flattenResult(holder, runs),
                                    'Connect:', 'Num: 2', 'Min: 1.0', 'Max: 3.0', 'Avg: 2.0', 'Size:')
        self.assertEqual(result[0], [1.0, 3.0])

    def test_connect_dbms(self):
        connection = mock.Mock(connectiondata={'name': 'A'})
        holder = SimpleNamespace(dbms={'A': connection})
        self.assert_logged('dbmsbenchmarker.benchmarker', lambda: benchmarker.benchmarker.connectDBMS(holder, 'A'),
                           'Connecting to A', 'Connected to A')
        connection.connect.assert_called_once()

    def test_global_connections_of_the_loops(self):
        for method in [benchmarker.benchmarker.runBenchmarksQuery, benchmarker.benchmarker.runBenchmarksConnection]:
            with self.subTest(method=method.__name__):
                holder = SimpleNamespace(output=benchmarker.OutputOptions(), queries=[{}], queryconfig={},
                                         stream_shuffle=None, stream_id=None, overwrite=False, fixedQuery=None,
                                         fixedConnection=None, connectionmanagement={'singleConnection': True},
                                         dbms={'A': SimpleNamespace(connectiondata={'name': 'A'})}, activeConnections=[],
                                         bBatch=True, reporter=[], reporterStore=mock.Mock(), store_ordering=mock.Mock(),
                                         runBenchmark=mock.Mock(return_value=False), generateReportsAll=mock.Mock())
                with mock.patch.object(tools, 'dbms') as dbms:
                    self.assert_logged('dbmsbenchmarker.benchmarker', lambda: method(holder),
                                       'More active connections from 0 to 1 for A', 'Establish global connection #0')
                dbms.return_value.connect.assert_called_once()

    def test_alias_of_anonymous_connections(self):
        data = {'name': 'pg-1', 'docker': 'pg', 'docker_alias': 'DBMS X', 'alias': 'DBMS X', 'JDBC': {'jar': []}}
        with mock.patch.object(tools.dbms, 'jars', []), mock.patch.object(tools.dbms, 'anonymizer', {}),                 mock.patch.object(tools.dbms, 'deanonymizer', {}):
            connection = self.assert_logged('dbmsbenchmarker.tools', lambda: tools.dbms(data, anonymous=True),
                                            'Alias for pg-1 is DBMS X-1')
        self.assertEqual(connection.name, 'DBMS X-1')

    def test_driver_without_product_and_version(self):
        data = {'name': 'A', 'JDBC': {'driver': 'org.example.Driver', 'url': 'jdbc:example', 'auth': ['', ''],
                                      'jar': 'example.jar'}}
        connection = mock.MagicMock()
        connection.jconn.getMetaData.side_effect = RuntimeError('not implemented')
        with mock.patch.object(tools.dbms, 'jars', []),                 mock.patch.object(tools.jaydebeapi, 'connect', return_value=connection):
            self.assert_logged('dbmsbenchmarker.tools', lambda: tools.dbms(data).connect(),
                               'Product and version not implemented in JDBC driver example.jar')

    def test_timer_without_values(self):
        timer = tools.timer('execution')
        timer.stats = [{}]
        df = self.assert_logged('dbmsbenchmarker.tools', lambda: timer.statsToDataFrame(1), 'no values')
        self.assertTrue(df.empty)

    def test_report_without_data(self):
        holder = mock.Mock()
        holder.timerExecution.checkForSuccessfulBenchmarks.return_value = False
        self.assert_logged('dbmsbenchmarker.reporter', lambda: reporter.reporter(holder).generate(1, []),
                           'Generate report', 'Missing data')

    def test_query_without_hardware_metrics(self):
        with mock.patch.object(evaluator.evaluator, 'evaluation', {'query': {'1': {}}}):
            df = self.assert_logged('dbmsbenchmarker.evaluator', lambda: evaluator.dfMonitoringQ(1, 'total_cpu_util'),
                                    'No hardware metrics for query 1')
        self.assertTrue(df.empty)

    def test_unknown_type_of_measures(self):
        result = self.assert_logged('dbmsbenchmarker.inspector',
                                    lambda: inspector.inspector.get_measures_and_statistics(None, 1, type='unknown'),
                                    'Unknown type')
        self.assertEqual(result, (None, None))

    def test_fetch_metrics_per_query(self):
        protocol = {'query': {'1': {'starts': {'A': '2026-11-30 10:00:00.000000'},
                                    'ends': {'A': '2026-11-30 10:00:10.000000'}}}}
        holder = SimpleNamespace(benchmarker=SimpleNamespace(protocol=protocol, dbms={'A': SimpleNamespace(connectiondata={})},
                                                             path='.'),
                                 fetchMetric=mock.Mock(return_value=pd.DataFrame()))
        with mock.patch.object(monitor.metrics, 'metrics', {'total_cpu_util': {}}):
            self.assert_logged('dbmsbenchmarker.monitor', lambda: monitor.metrics.fetchMetricPerQuery(holder, 1),
                               'Metric total_cpu_util', 'Start=')
        self.assertEqual(holder.fetchMetric.call_args.args[:3], (1, 'total_cpu_util', 'A'))

    def test_workflow_of_bexhoma(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        with open(os.path.join(folder, 'experiments.config'), 'w') as f:
            f.write('[]')
        self.assert_logged('dbmsbenchmarker.tools', lambda: tools.dataframehelper.getWorkflow(SimpleNamespace(path=folder)),
                           'config found')


class NothingOnStdoutTest(unittest.TestCase):
    """Merging, reading and evaluating a result folder: messages are logged, stdout stays empty."""

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        with zipfile.ZipFile(ZIP) as z:
            z.extractall(self.folder)

    def test_merge_read_and_evaluate(self):
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout), self.assertLogs('dbmsbenchmarker', level='INFO') as logs:
            problems = tools.merge_partial_results(self.folder + '/', CODE)
            evaluate = inspector.inspector(self.folder)
            evaluate.load_experiment(CODE, load=False)
            benchmarker.inspector(self.folder, CODE)
        self.assertEqual(problems, [])
        self.assertEqual(stdout.getvalue(), '')
        names = {r.name for r in logs.records}
        self.assertIn('dbmsbenchmarker.tools', names)
        self.assertIn('dbmsbenchmarker.benchmarker', names)
        self.assertTrue(any(r.getMessage() == 'Merge protocols' for r in logs.records))

    def test_quiet_merge_logs_nothing(self):
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout), self.assertNoLogs('dbmsbenchmarker', level='INFO'):
            tools.merge_partial_results(self.folder + '/', CODE, quiet=True)
        self.assertEqual(stdout.getvalue(), '')


if __name__ == '__main__':
    unittest.main()
