"""
Limits of a query (issue #115): timeout per run and maxTime for all runs together. maxTime is reached between runs,
during a run or not at all; what is recorded, compared and merged then; a killed process of the pool.

The end-to-end part needs a Java runtime and the SQLite JDBC driver, as test_benchmark_sqlite. This driver does not stop
a statement at its limit, so it also shows that a late statement counts as timed out.
Run from the repository root: python -m unittest tests.test_max_time
"""
import contextlib
import io
import json
import logging
import multiprocessing
import os
import shutil
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import create_database, find_jar, find_java  # noqa: E402
from test_single_run import FakeConnection, query_config, run  # noqa: E402

from dbmsbenchmarker import benchmarker, resultsets, tools  # noqa: E402


def states(results):
    """Per run: finished, stopped, skipped or error."""
    return ['skipped' if r.skipped else 'stopped' if r.stopped else 'error' if r.error else 'finished' for r in results]


class SingleRunLimitTest(unittest.TestCase):
    """singleRun() at a fake connection and a fake clock that starts at 0."""

    def limited_run(self, seconds, sql='SELECT 1', runs=4, config=None, connection=None, **limits):
        connection = connection or FakeConnection(seconds=seconds)
        config = query_config(sql, numRun=runs, **(config or {}))
        results, output, _, _ = run(config, connection, numRuns=range(runs), active=True, **limits)
        return results, connection, output

    def test_not_reached(self):
        results, connection, _ = self.limited_run([1, 1, 1, 1], timeout=5, deadline=100)
        self.assertEqual(states(results), ['finished'] * 4)
        self.assertEqual(connection.timeouts, [5, 5, 5, 5])

    def test_reached_between_runs_of_one_batch(self):
        results, connection, _ = self.limited_run([4, 7], timeout=8, deadline=10.9)
        # the second run has 6.9 s left, rounded up to 7
        self.assertEqual(connection.timeouts, [8, 7])
        self.assertEqual(states(results), ['finished', 'stopped', 'skipped', 'skipped'])
        self.assertEqual(results[0].data, [['1', 'a'], ['2', 'b']])
        self.assertEqual((results[2].durationExecute, results[2].durationConnect, results[2].data), (None, None, []))

    def test_error_of_the_dbms_during_a_run(self):
        results, connection, _ = self.limited_run([10], sql='SELECT fail', runs=2, deadline=10)
        self.assertEqual(connection.timeouts, [10])
        self.assertEqual(states(results), ['stopped', 'skipped'])
        self.assertIn('statement failed', results[0].error)

    def test_other_error_is_not_stopped(self):
        results, _, _ = self.limited_run([1, 1], sql='SELECT fail', runs=2, deadline=10)
        self.assertEqual(states(results), ['error', 'error'])

    def test_broken_connection_is_an_error(self):
        results, _, _ = self.limited_run([], sql='SELECT fail', runs=1, deadline=10,
                                         connection=FakeConnection(alive=False, seconds=[10]))
        self.assertEqual(states(results), ['error'])

    def test_timeout_of_a_run_does_not_skip_the_others(self):
        results, connection, _ = self.limited_run([6, 1], runs=2, timeout=5, deadline=100)
        self.assertEqual(states(results), ['error', 'finished'])
        # no error from the DBMS, but too late
        self.assertIn('more than its limit of 5 s', results[0].error)
        self.assertEqual(results[0].data, [])

    def test_without_limits(self):
        results, connection, _ = self.limited_run([1000, 1000], runs=2)
        self.assertEqual(states(results), ['finished', 'finished'])
        self.assertEqual(connection.timeouts, [0, 0])

    def test_reached_before_the_start(self):
        connection = FakeConnection()
        results, output, dbms, _ = run(query_config(), connection, deadline=0)
        self.assertEqual(states(results), ['skipped', 'skipped'])
        # not even a connection is opened
        dbms.assert_not_called()

    def test_no_delay_beyond_the_limit(self):
        results, _, dbms, sleep = run(query_config(delay=20), FakeConnection(), active=True, deadline=10)
        self.assertEqual(states(results), ['skipped', 'skipped'])
        sleep.assert_not_called()

    def test_list_of_queries(self):
        # the limit holds for each statement, the rest of maxTime gets smaller
        results, connection, _ = self.limited_run([3, 3], sql=['SELECT 1', 'SELECT 2'], runs=1, timeout=5, deadline=7)
        self.assertEqual(states(results), ['finished'])
        self.assertEqual(connection.timeouts, [5, 4])
        # nothing is left for the second statement: it is not sent
        results, connection, _ = self.limited_run([6.9999], sql=['SELECT 1', 'SELECT 2'], runs=1, deadline=7)
        self.assertEqual((states(results), connection.executed), (['stopped'], ['SELECT 1']))

    def test_limit_of_explain(self):
        for limits, config, expected in [({'timeout': 5}, {}, 5), ({}, {'maxTime': 9}, 9), ({}, {}, 0)]:
            with self.subTest(limits=limits, config=config):
                connection = FakeConnection()
                run(query_config(**config), connection, numRuns=(0,), explain='EXPLAIN {query}',
                    output=benchmarker.OutputOptions(process=True, store_explain=True), **limits)
                self.assertEqual(connection.timeouts[-1], expected)


class QueryLimitTest(unittest.TestCase):

    def test_zero_and_none_are_no_limit(self):
        for value in [0, None]:
            self.assertIsNone(tools.query({'query': 'SELECT 1', 'maxTime': value}).maxTime)
        self.assertEqual(tools.query({'query': 'SELECT 1', 'maxTime': 1.5}).maxTime, 1.5)


def finished_run(milliseconds):
    result = benchmarker.singleRunOutput()
    result.durationExecute, result.durationTransfer = milliseconds, 1.0
    return result


def stopped_run():
    result = benchmarker.singleRunOutput()
    result.stopped, result.error, result.durationExecute, result.durationTransfer = True, 'canceled', 0, 0
    return result


class RecordMaxTimeTest(unittest.TestCase):

    def record(self, lists, **config):
        protocol = {}
        query = tools.query({'query': 'SELECT 1', 'numRun': len(lists), 'maxTime': 10, **config})
        holder = SimpleNamespace(logger=logging.getLogger('test'))
        benchmarker.benchmarker.recordMaxTime(holder, protocol, 'A', query, lists)
        return protocol, [r.durationExecute for r in lists], [r.error for r in lists]

    def test_nothing_missing(self):
        self.assertEqual(self.record([finished_run(5), finished_run(6)]), ({}, [5, 6], ['', '']))

    def test_finished_runs_are_kept(self):
        protocol, times, errors = self.record([finished_run(5), stopped_run(), benchmarker.skipped_run()])
        self.assertEqual(protocol['maxTime'],
                         {'A': {'maxTime': 10.0, 'stopped': [2], 'skipped': [3], 'error': 'canceled'}})
        self.assertEqual((times, errors), ([5, None, None], ['', '', '']))
        self.assertEqual(tools.timer.getStats(times)[:2], [1, 5])

    def test_no_finished_run_is_an_error(self):
        _, times, errors = self.record([stopped_run(), benchmarker.skipped_run()])
        self.assertEqual(times, [0, 0])
        self.assertEqual(errors[0], 'maxTime of 10 s reached before a measured run finished (canceled)')

    def test_only_warmup_finished_is_an_error(self):
        _, times, errors = self.record([finished_run(5), benchmarker.skipped_run()], numWarmup=1)
        self.assertEqual(times, [0, 0])
        self.assertEqual(errors[1], 'maxTime of 10 s reached before a measured run finished')


class CompareTest(unittest.TestCase):
    """Result sets of runs that are missing because of maxTime are not compared."""

    def compare(self, protocol, connection, data, parametrized):
        protocol['errors'][connection] = protocol['warnings'][connection] = ''
        holder = SimpleNamespace(logger=logging.getLogger('test'), output=benchmarker.OutputOptions())
        return benchmarker.benchmarker.compareResultSets(holder, protocol, connection, data, parametrized)

    def protocol(self, **skipped):
        return {'errors': {}, 'warnings': {}, 'dataStorage': [],
                'maxTime': {c: {'stopped': [], 'skipped': runs} for c, runs in skipped.items()}}

    def test_same_query_in_each_run(self):
        protocol = self.protocol(A=[1, 3])
        self.assertEqual(self.compare(protocol, 'A', [[], [['x']], []], False), (False, [[['x']]]))
        self.compare(protocol, 'B', [[['x']]] * 3, False)
        self.assertEqual(protocol['warnings'], {'A': '', 'B': ''})
        self.compare(protocol, 'C', [[['y']]] * 3, False)
        self.assertIn('differing', protocol['warnings']['C'])

    def test_parametrized_query(self):
        protocol = self.protocol(A=[2], C=[1])
        self.compare(protocol, 'A', [[['x']], []], True)
        # B has the result that A is missing, C is compared with it
        self.compare(protocol, 'B', [[['x']], [['y']]], True)
        self.assertEqual(protocol['dataStorage'], [[['x']], [['y']]])
        self.compare(protocol, 'C', [[], [['y']]], True)
        self.assertEqual(protocol['warnings'], {'A': '', 'B': '', 'C': ''})
        self.compare(protocol, 'D', [[['x']], [['z']]], True)
        self.assertEqual(protocol['warnings']['D'], 'NumRun 2: Received differing result set')

    def test_merge(self):
        with tempfile.TemporaryDirectory() as folder:
            for connection, data in [('A', [[['n'], ['1']], []]), ('B', [[['n'], ['1']], [['n'], ['2']]])]:
                os.makedirs(f'{folder}/{connection}')
                resultsets.write_result_sets(
                    data, f'{folder}/{connection}/query_1_resultset_complete_{connection}.parquet')
            query = {'warnings': {}, 'resultSets': {}, 'dataStorage': [], 'errors': {}, **self.protocol(A=[2])}
            query['resultSets'] = {}
            problems = []
            tools.compare_result_sets_of_query(folder, ['A', 'B'], '1', query, problems)
        self.assertEqual((problems, query['warnings']), ([], {'A': '', 'B': ''}))


class WaitForResultsTest(unittest.TestCase):

    def pending(self, *results, ready=False):
        return mock.Mock(get=mock.Mock(side_effect=results), ready=mock.Mock(return_value=ready))

    def test_waits_as_long_as_the_processes_run(self):
        pending = self.pending(multiprocessing.TimeoutError(), multiprocessing.TimeoutError(), 'result')
        workers = [SimpleNamespace(exitcode=None), SimpleNamespace(exitcode=0)]
        self.assertEqual(benchmarker.wait_for_results(pending, workers), 'result')

    def test_killed_process(self):
        with self.assertRaisesRegex(RuntimeError, 'exit code -9'):
            benchmarker.wait_for_results(self.pending(multiprocessing.TimeoutError()), [SimpleNamespace(exitcode=-9)])


SLOW = ('WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 30000000) '
        'SELECT COUNT(*) AS c FROM n')
COUNT = 'SELECT COUNT(*) AS c FROM customer'
STORED = {'datatransfer': {'active': True, 'sorted': True, 'compare': 'result', 'store': 'parquet', 'precision': 0}}


class SQLiteTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        jar = find_jar()
        if jar is None or not find_java():
            message = 'needs a Java runtime and the SQLite JDBC driver in tests/jars/ or DBMSBENCHMARKER_SQLITE_JAR'
            if os.environ.get('CI'):
                raise RuntimeError(message)
            raise unittest.SkipTest(message)
        cls.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-maxtime-').replace('\\', '/')
        cls.jar = jar.replace('\\', '/')
        create_database(cls.folder + '/shop.db')
        os.makedirs(cls.folder + '/results')

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.folder, ignore_errors=True)

    def benchmark(self, code, queries, **connectionmanagement):
        config = f'{self.folder}/config-{code}'
        os.makedirs(config)
        with open(config + '/connections.config', 'w') as file:
            json.dump([{'name': 'SQLite', 'active': True, 'JDBC': {
                'driver': 'org.sqlite.JDBC', 'url': f'jdbc:sqlite:{self.folder}/shop.db', 'auth': ['', ''],
                'jar': [self.jar]}}], file)
        with open(config + '/queries.config', 'w') as file:
            json.dump({'name': 'limits', 'queries': [{'timer': STORED, **query} for query in queries],
                       'connectionmanagement': connectionmanagement}, file)
        # spawned: a fork of a process that runs a JVM can hang (#315)
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()), \
                mock.patch.object(benchmarker.mp, 'Pool', multiprocessing.get_context('spawn').Pool):
            experiment = benchmarker.benchmarker(result_path=self.folder + '/results', code=code, batch=True,
                                                 output=benchmarker.OutputOptions(none=True))
            experiment.getConfig(config)
            experiment.runBenchmarks()
        with open(f'{self.folder}/results/{code}/protocol.json') as file:
            return experiment, json.load(file)['query']

    def test_stopped_and_reset_for_the_next_query(self):
        experiment, protocol = self.benchmark(1700000021, [
            {'title': 'Slow', 'query': SLOW, 'numRun': 3, 'maxTime': 1},
            {'title': 'Slow without a limit', 'query': SLOW, 'numRun': 1}], singleConnection=True)
        limited = protocol['1']
        self.assertEqual((limited['maxTime']['SQLite']['stopped'], limited['maxTime']['SQLite']['skipped']),
                         ([1], [2, 3]))
        self.assertIn('maxTime of 1 s reached', limited['errors']['SQLite'])
        self.assertFalse(experiment.timerExecution.checkForSuccessfulBenchmarks(1, 'SQLite'))
        self.assertEqual(protocol['2']['errors']['SQLite'], '')
        self.assertGreater(experiment.timerExecution.times[1]['SQLite'][0], 1000)

    def test_processes_keep_the_finished_runs(self):
        # the time for starting the JVM counts, too
        experiment, protocol = self.benchmark(1700000022, [
            {'title': 'Count', 'query': COUNT, 'numRun': 3, 'maxTime': 11, 'delay': 6}],
            singleConnection=False, numProcesses=1, runsPerConnection=0)
        self.assertEqual(protocol['1']['errors']['SQLite'], '')
        self.assertEqual(protocol['1']['maxTime']['SQLite']['skipped'], [2, 3])
        times = experiment.timerExecution.times[0]['SQLite']
        self.assertGreater(times[0], 0)
        self.assertEqual(times[1:], [None, None])

    def test_timeout_is_per_run_with_processes(self):
        # both runs together take longer than the timeout
        experiment, protocol = self.benchmark(1700000023, [
            {'title': 'Count', 'query': COUNT, 'numRun': 2, 'delay': 2}],
            singleConnection=False, numProcesses=1, runsPerConnection=0, timeout=3)
        self.assertEqual(protocol['1']['errors']['SQLite'], '')
        self.assertTrue(all(time > 0 for time in experiment.timerExecution.times[0]['SQLite']))


if __name__ == '__main__':
    unittest.main()
