"""
Paths of benchmarker.runBenchmark() and singleRun() that the end-to-end benchmark of test_benchmark_sqlite does not
reach (issue #302): a single global connection, result sets that differ between runs and between connections, a
failing query, inactive queries and connections, a time limit, a query without connection timer, a rerun of one
query at one connection, and a client in a subfolder.

The benchmarker runs in this process, so the paths are measured; with singleConnection the queries run in this
process too, without it in spawned processes. Two connections read two SQLite databases that differ in one customer.

Needs a Java runtime and the SQLite JDBC driver, as test_benchmark_sqlite.
Run from the repository root: python -m unittest tests.test_run_benchmark_sqlite
"""
import contextlib
import io
import json
import multiprocessing
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
from pprint import pformat
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import create_database, find_jar, find_java  # noqa: E402

from dbmsbenchmarker import benchmarker, tools  # noqa: E402

TIMER = {'connection': {'active': True}, 'datatransfer': {'active': True, 'sorted': True, 'compare': 'result',
                                                           'store': 'parquet', 'precision': 0}}
QUERIES = [
    {'title': 'Count customers', 'query': 'SELECT COUNT(*) AS c FROM customer', 'numRun': 3, 'timer': TIMER},
    {'title': 'Random number', 'query': 'SELECT ABS(RANDOM()) AS r', 'numRun': 3, 'timer': TIMER},
    {'title': 'Missing table', 'query': 'SELECT * FROM missing_table', 'numRun': 2, 'timer': TIMER},
    {'title': 'Inactive', 'query': 'SELECT 1', 'numRun': 2, 'active': False, 'timer': TIMER},
    {'title': 'Time limited', 'query': 'SELECT COUNT(*) AS c FROM orders', 'numRun': 4, 'maxTime': 1,
     'delay': 0.6, 'timer': TIMER},
    {'title': 'Without connection timer', 'query': 'SELECT COUNT(*) AS c FROM orders', 'numRun': 2,
     'timer': {'connection': {'active': False}, 'datatransfer': TIMER['datatransfer']}},
]
CONNECTIONS = ['SQLite-A', 'SQLite-B', 'SQLite-off']


def write_config(folder, databases, jar, single_connection):
    os.makedirs(folder)
    connections = [{'name': name, 'active': name != 'SQLite-off',
                    'JDBC': {'driver': 'org.sqlite.JDBC', 'url': 'jdbc:sqlite:' + databases[name], 'auth': ['', ''],
                             'jar': [jar.replace('\\', '/')]}} for name in CONNECTIONS]
    with open(os.path.join(folder, 'connections.config'), 'w') as file:
        file.write(pformat(connections))
    workload = {'name': 'runBenchmark paths', 'queries': QUERIES,
                'connectionmanagement': {'timeout': 60, 'numProcesses': 1, 'runsPerConnection': 0,
                                         'singleConnection': single_connection}}
    with open(os.path.join(folder, 'queries.config'), 'w') as file:
        file.write(json.dumps(workload))


def run(result_folder, config_folder=None, **kwargs):
    """A benchmarker that runs the workload, quietly; the protocol of the run."""
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        experiment = benchmarker.benchmarker(result_path=result_folder, batch=True,
                                             output=benchmarker.OutputOptions(process=True, statistics=True), **kwargs)
        experiment.getConfig(config_folder)
        if experiment.continuing:
            experiment.continueBenchmarks(overwrite=True)
        else:
            experiment.runBenchmarks()
    return experiment


class RunBenchmarkTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        jar = find_jar()
        if jar is None or not find_java():
            message = 'needs a Java runtime and the SQLite JDBC driver in tests/jars/ or DBMSBENCHMARKER_SQLITE_JAR'
            if os.environ.get('CI'):
                raise RuntimeError(message)
            raise unittest.SkipTest(message)
        cls.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-runbenchmark-').replace('\\', '/')
        databases = {name: f'{cls.folder}/{name}.db' for name in CONNECTIONS}
        for database in databases.values():
            create_database(database)
        with sqlite3.connect(databases['SQLite-B']) as connection:
            connection.execute("INSERT INTO customer VALUES (999, 'BUILDING')")
        cls.results = cls.folder + '/results'
        os.makedirs(cls.results)
        write_config(cls.folder + '/single', databases, jar, True)
        write_config(cls.folder + '/pool', databases, jar, False)
        cls.single = run(cls.results, cls.folder + '/single', code=1700000001)
        cls.first_durations = {c: dict(d['durations']) for c, d in [('1', cls.single.protocol['query']['1'])]}
        # rerun of Q1 at SQLite-A in the same result folder; the other benchmarks are kept or not wanted
        cls.rerun = run(cls.single.path, fixedQuery=1, fixedConnection='SQLite-A')
        # -dd, although the query file asks for comparing and storing result sets
        template = benchmarker.query_template_from_args(SimpleNamespace(num_run=0, store_data=None, discard_data=True))
        cls.discarded = run(cls.results, cls.folder + '/single', code=1700000003, query_template=template)
        # spawned: this process runs a JVM now, a fork of it can hang (#315)
        with mock.patch.object(benchmarker.mp, 'Pool', multiprocessing.get_context('spawn').Pool):
            cls.pool = run(cls.results, cls.folder + '/pool', code=1700000002, subfolder='client-1')

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.folder, ignore_errors=True)

    def query(self, experiment, numQuery):
        return experiment.protocol['query'][str(numQuery)]

    def test_results_differ_between_connections(self):
        for experiment in [self.single, self.pool]:
            warnings = self.query(experiment, 1)['warnings']
            self.assertEqual(warnings['SQLite-A'], '')
            self.assertEqual(warnings['SQLite-B'], 'NumRun 1: Received differing result set')
            errors = self.query(experiment, 1)['errors']
            self.assertEqual((errors['SQLite-A'], errors['SQLite-B']), ('', ''))

    def test_results_differ_between_runs(self):
        warnings = self.query(self.single, 2)['warnings']
        self.assertRegex(warnings['SQLite-A'], r'^NumRun \d: Received inconsistent result set$')
        # the second connection is then also compared with the stored result set of the first
        self.assertEqual(warnings['SQLite-B'], 'NumRun 1: Received differing result set')
        # kept for comparison only where they differ
        self.assertTrue(self.query(self.single, 2)['resultSets']['SQLite-A'])
        self.assertEqual(self.query(self.single, 1)['resultSets']['SQLite-A'], [])

    def test_failing_query(self):
        for experiment in [self.single, self.pool]:
            errors = self.query(experiment, 3)['errors']
            for connection in ['SQLite-A', 'SQLite-B']:
                self.assertIn('missing_table', errors[connection])
        self.assertFalse(self.single.timerExecution.checkForSuccessfulBenchmarks(3, 'SQLite-A'))

    def test_inactive_query_and_connection(self):
        self.assertEqual(self.query(self.single, 4)['durations'], {'SQLite-A': 0.0, 'SQLite-B': 0.0, 'SQLite-off': 0.0})
        self.assertFalse(self.single.timerExecution.checkForSuccessfulBenchmarks(4, 'SQLite-A'))
        # the inactive connection gets empty entries in the protocol, no benchmarks
        for numQuery in range(1, len(QUERIES) + 1):
            self.assertEqual(self.query(self.single, numQuery)['durations']['SQLite-off'], 0.0)
            self.assertFalse(self.single.timerExecution.checkForSuccessfulBenchmarks(numQuery, 'SQLite-off'))

    def test_time_limit_skips_the_following_runs(self):
        protocol = self.query(self.single, 5)
        self.assertEqual(protocol['errors']['SQLite-A'], '', 'the statistics (-vs) of the runs filled in failed')
        times = self.single.timerExecution.times[4]['SQLite-A']
        self.assertEqual(len(times), 4, times)
        self.assertGreater(times[0], 0, times)
        # the runs that were not sent are missing
        self.assertEqual(times[1:], [None, None, None])
        self.assertEqual(protocol['maxTime']['SQLite-A'],
                         {'maxTime': 1.0, 'stopped': [], 'skipped': [2, 3, 4], 'error': ''})
        # they are not compared with the finished run
        self.assertEqual(protocol['warnings']['SQLite-A'], '')
        # a query without the limit has no entry
        self.assertNotIn('maxTime', self.query(self.single, 1))

    def test_without_connection_timer(self):
        for experiment in [self.single, self.pool]:
            self.assertEqual(self.query(experiment, 6)['errors']['SQLite-A'], '')
            self.assertTrue(experiment.timerExecution.checkForSuccessfulBenchmarks(6, 'SQLite-A'))

    def test_global_connection_skips_the_connection_timer(self):
        self.assertEqual(self.single.timerConnect.times[0], {})
        self.assertEqual(sorted(self.pool.timerConnect.times[0]), ['SQLite-A', 'SQLite-B'])

    def test_rerun_of_one_benchmark(self):
        durations = self.query(self.rerun, 1)['durations']
        self.assertNotEqual(durations['SQLite-A'], self.first_durations['1']['SQLite-A'])
        self.assertEqual(durations['SQLite-B'], self.first_durations['1']['SQLite-B'])
        self.assertEqual(self.query(self.rerun, 1)['warnings']['SQLite-B'], 'NumRun 1: Received differing result set')
        # the failed query is not rerun
        self.assertFalse(self.rerun.timerExecution.checkForSuccessfulBenchmarks(3, 'SQLite-A'))

    def test_client_in_subfolder_stores_complete_result_sets(self):
        self.assertTrue(self.pool.path.endswith('/1700000002/client-1'))
        stored = [f for f in os.listdir(self.pool.path) if '_resultset_complete_' in f]
        self.assertIn('query_1_resultset_complete_SQLite-A.parquet', stored)

    def test_summary_of_the_evaluation(self):
        experiment = benchmarker.benchmarker(result_path=self.single.path, batch=True,
                                             output=benchmarker.OutputOptions(none=True))
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(io.StringIO()):
            experiment.getConfig()
            experiment.readBenchmarks()
            benchmarker.run_evaluation(experiment, show_query_statistics=True, skip_component_metrics=True)
        summary = printed.getvalue()
        self.assertIn('Limited to: [\'SQLite-A\', \'SQLite-B\']', summary)
        self.assertIn('### Errors (failed queries): 2\n', summary)
        self.assertRegex(summary, r'Missing table +True +True')
        self.assertIn('### Warnings (result mismatch): 3\n', summary)
        self.assertRegex(summary, r'Count customers +False +True')
        self.assertIn('### Queries per Hour (only successful) [QpH] - Sum per DBMS', summary)
        self.assertIn('### Queries per Hour (only successful) [QpH] - (max end - min start)', summary)
        self.assertIn('Q1: Count customers\n', summary)
        self.assertTrue(summary.rstrip().endswith('Experiment 1700000001 has been finished'))

    def test_summary_without_a_successful_query(self):
        with tempfile.TemporaryDirectory() as results:
            folder = shutil.copytree(self.single.path, results + '/1700000001').replace('\\', '/')
            with open(folder + '/queries.config') as file:
                workload = tools.parse_config(file.read())
            for number, query in enumerate(workload['queries'], start=1):
                query['active'] = number == 3
            with open(folder + '/queries.config', 'w') as file:
                file.write(tools.config_to_text(workload))
            experiment = benchmarker.benchmarker(result_path=folder, batch=True, output=benchmarker.OutputOptions(none=True))
            printed = io.StringIO()
            with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(io.StringIO()):
                experiment.getConfig()
                experiment.readBenchmarks()
                benchmarker.run_evaluation(experiment, show_query_statistics=True, skip_component_metrics=True)
        summary = printed.getvalue()
        self.assertNotIn('Limited to', summary)
        self.assertIn('Number of successful queries: 0\n', summary)
        self.assertRegex(summary, r'Missing table +True +True')
        self.assertTrue(summary.rstrip().endswith('Experiment 1700000001 has been finished'))

    def test_discard_data(self):
        protocol = self.query(self.discarded, 1)
        self.assertEqual((protocol['errors']['SQLite-A'], protocol['warnings']['SQLite-B']), ('', ''))
        self.assertEqual(protocol['sizes']['SQLite-A'], 0)
        self.assertTrue(self.discarded.timerExecution.checkForSuccessfulBenchmarks(1, 'SQLite-A'))
        self.assertEqual([t for t in self.discarded.timerTransfer.times[0].get('SQLite-A', []) if t], [])
        self.assertEqual([f for f in os.listdir(self.discarded.path) if '_resultset_' in f], [])

    def test_clients_of_the_connection_file(self):
        """Throughput and queries per hour use the clients that send queries (#365)."""
        for single_connection, clients in [(True, 1), (False, 4)]:
            with self.subTest(single_connection=single_connection):
                experiment = benchmarker.benchmarker(result_path=self.single.path, batch=True,
                                                     output=benchmarker.OutputOptions(none=True))
                printed = io.StringIO()
                with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(io.StringIO()):
                    experiment.getConfig()
                    experiment.readBenchmarks()
                    for dbms in experiment.dbms.values():
                        dbms.connectiondata['connectionmanagement'] = {'numProcesses': 4, 'singleConnection': single_connection}
                    benchmarker.run_evaluation(experiment, skip_component_metrics=True)
                self.assertIn(f'Number of max. parallel clients per stream: {clients}\n', printed.getvalue())
                self.assertIn(f'[QpH] - {clients}*', printed.getvalue())
                with open(self.single.path + '/evaluation.json') as file:
                    metrics = json.load(file)['query']['1']['dbms']['SQLite-A']['metrics']
                self.assertAlmostEqual(metrics['throughput_run_mean_ps'] * metrics['latency_run_mean_ms'] / 1000, clients)

    def test_sizes_and_storage(self):
        for experiment in [self.single, self.pool]:
            protocol = self.query(experiment, 1)
            self.assertGreater(protocol['sizes']['SQLite-A'], 0)
            self.assertEqual(len(protocol['dataStorage']), 1)


if __name__ == '__main__':
    unittest.main()
