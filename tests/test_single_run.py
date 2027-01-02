"""
benchmarker.singleRun() with a fake connection (issue #302): connecting with a delay, a global connection, delays
of runs, queries given as a list, column names from the metadata or the cursor, the result table of -vr, result sets
that are not stored, errors and timeouts, and EXPLAIN (printed with -ve, stored with -se, after a timeout, failing).

Run from the repository root: python -m unittest tests.test_single_run
"""
import contextlib
import io
import unittest
from unittest import mock

from dbmsbenchmarker import benchmarker

STORED = {'active': True, 'sorted': True, 'compare': 'result', 'store': 'parquet', 'precision': 0}


class FakeResultSet:

    def getMetaData(self):
        return self

    def getColumnCount(self):
        return 2

    def getColumnLabel(self, i):
        return ['id', 'value'][i - 1]


class FakeJavaValue:
    """A value as JDBC drivers return some types: a Java object with getValue()."""

    def __init__(self, text, fails=False):
        self.text, self.fails = text, fails

    def getValue(self):
        if self.fails:
            raise RuntimeError('no value')
        return self.text

    def toString(self):
        return 'toString:' + self.text


class FakeConnection:
    """A connection of tools.dbms; fails on statements that contain 'fail'. Statements take the seconds given."""

    def __init__(self, metadata=True, slow_fail=False, alive=True, seconds=()):
        self.executed = []
        self.timeouts = []
        self.seconds = list(seconds)
        self.metadata = metadata
        self.slow_fail = slow_fail
        self.alive = alive
        self.cursor = None
        self.disconnected = False

    def connect(self):
        pass

    def isAlive(self):
        return self.alive

    def openCursor(self):
        self.cursor = mock.Mock(description=[('id',), ('value',)])
        if self.metadata:
            self.cursor._rs = FakeResultSet()
        else:
            self.cursor._rs = None

    def closeCursor(self):
        pass

    def executeQuery(self, sql, timeout=0):
        self.executed.append(sql)
        self.timeouts.append(timeout)
        if self.seconds:
            self.clock.offset += self.seconds.pop(0)
        if 'fail' in sql and not sql.startswith('EXPLAIN'):
            if self.slow_fail:
                # the statement ran into the timeout
                self.clock.offset += 10.0
            raise RuntimeError('statement failed')

    def fetchResult(self):
        if self.executed[-1].startswith('EXPLAIN'):
            if 'explainfail' in self.executed[-1]:
                raise RuntimeError('no plan')
            return [['SCAN', FakeJavaValue('{"plan": 1}'), FakeJavaValue('x', fails=True)]]
        return [[1, ' a '], [2, 'b']]

    def disconnect(self):
        self.disconnected = True


class Clock:
    """default_timer that advances by 1 ms per call, plus an offset a test can add."""

    def __init__(self):
        self.now = 0.0
        self.offset = 0.0

    def __call__(self):
        self.now += 0.001
        return self.now + self.offset


def run(query, connection, numRuns=(0, 1), active=False, explain=None, output=None, **limits):
    """singleRun() of a query config at a fake connection; its results and output."""
    connectiondata = {'name': 'C', 'JDBC': {}}
    if explain is not None:
        connectiondata['JDBC']['explain'] = explain
    inputConfig = [benchmarker.singleRunInput(i, query['query'], query) for i in range(max(numRuns) + 1)]
    clock = Clock()
    connection.clock = clock
    printed = io.StringIO()
    with mock.patch.object(benchmarker, 'default_timer', clock), \
            mock.patch.object(benchmarker.tools, 'dbms', return_value=connection) as dbms, \
            mock.patch.object(benchmarker.time, 'sleep') as sleep, \
            contextlib.redirect_stdout(printed):
        results = benchmarker.singleRun(connectiondata, inputConfig, list(numRuns), 'C', 1, None,
                                        [connection] if active else None,
                                        output or benchmarker.OutputOptions(process=True), **limits)
    return results, printed.getvalue(), dbms, sleep


def query_config(sql='SELECT 1', **kwargs):
    config = {'query': sql, 'numRun': 2, 'timer': {'connection': {'active': True}, 'datatransfer': STORED}}
    config.update(kwargs)
    return config


class SingleRunTest(unittest.TestCase):

    def test_connect_and_transfer(self):
        connection = FakeConnection()
        results, output, dbms, _ = run(query_config(), connection, output=benchmarker.OutputOptions())
        dbms.assert_called_once()
        self.assertTrue(connection.disconnected)
        self.assertEqual(len(results), 2)
        first, second = results
        self.assertGreater(first.durationConnect, 0)
        self.assertEqual(second.durationConnect, 0.0)
        self.assertGreater(first.durationExecute, 0)
        self.assertGreater(first.durationTransfer, 0)
        self.assertEqual(first.data, [['1', 'a'], ['2', 'b']])
        self.assertEqual(first.columnnames, [['ID', 'VALUE']])
        self.assertGreater(first.size, 0)
        self.assertEqual((first.error, first.explain), ('', ''))
        self.assertIn('numRun 1/2: connection [ms]:', output)
        self.assertIn('numRun 2: transfer [ms]:', output)

    def test_global_connection_is_not_closed(self):
        connection = FakeConnection()
        results, output, dbms, _ = run(query_config(), connection, active=True)
        dbms.assert_not_called()
        self.assertFalse(connection.disconnected)
        self.assertEqual(results[0].durationConnect, 0.0)
        self.assertIn('Found active connection #0', output)
        self.assertNotIn('connection [ms]', output)

    def test_delays(self):
        config = query_config(delay=2)
        config['timer']['connection']['delay'] = 3
        _, output, _, sleep = run(config, FakeConnection())
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [3.0, 2.0, 2.0])
        self.assertIn('Delay Connection by 3.0 seconds', output)
        self.assertIn('numRun 1: Delay Run by 2.0 seconds', output)

    def test_connection_timer_not_active(self):
        config = query_config()
        config['timer']['connection']['active'] = False
        results, _, _, _ = run(config, FakeConnection())
        self.assertEqual(results[0].durationConnect, 0.0)

    def test_list_of_queries_and_verbose_output(self):
        connection = FakeConnection()
        results, output, _, _ = run(query_config(['CREATE VIEW v', 'SELECT * FROM v']), connection,
                                    output=benchmarker.OutputOptions(process=True, queries=True, results=True))
        self.assertEqual(connection.executed[:2], ['CREATE VIEW v', 'SELECT * FROM v'])
        self.assertIn('numRun 1: CREATE VIEW v\nnumRun 1: SELECT * FROM v\n', output)
        self.assertIn('numRun 1: Result set:\nID\tVALUE\n1 \ta    \n2 \tb    \n', output)
        self.assertEqual(results[0].data, [['1', 'a'], ['2', 'b']])

    def test_column_names_from_the_cursor(self):
        results, _, _, _ = run(query_config(), FakeConnection(metadata=False))
        self.assertEqual(results[0].columnnames, [['ID', 'VALUE']])

    def test_result_sets_not_stored(self):
        config = query_config()
        config['timer']['datatransfer'] = {'active': True}
        results, output, _, _ = run(config, FakeConnection())
        self.assertEqual((results[0].data, results[0].columnnames), ([], []))
        self.assertGreater(results[0].size, 0)
        self.assertIn('numRun 1: Forget result set', output)

    def test_without_data_transfer(self):
        config = query_config()
        config['timer']['datatransfer'] = {'active': False}
        results, output, _, _ = run(config, FakeConnection())
        self.assertEqual((results[0].data, results[0].durationTransfer, results[0].size), ([], 0, 0))
        self.assertNotIn('transfer [ms]', output)

    def test_quiet(self):
        _, output, _, _ = run(query_config(), FakeConnection(), output=benchmarker.OutputOptions(none=True))
        self.assertEqual(output, '')

    def test_error(self):
        results, output, _, _ = run(query_config('SELECT fail'), FakeConnection(), explain='EXPLAIN {query}',
                                    output=benchmarker.OutputOptions(process=True, store_explain=True))
        first = results[0]
        self.assertEqual(first.error, 'numRun 1: : statement failed')
        self.assertEqual((first.durationConnect, first.durationExecute, first.durationTransfer), (0, 0, 0))
        self.assertEqual((first.data, first.columnnames, first.size), ([], [], 0))
        # no EXPLAIN after an error that is not a timeout
        self.assertEqual(first.explain, '')
        self.assertIn('numRun 1: Caught an error: statement failed', output)
        # the connection is intact: the benchmarker does not wait for the DBMS (#315)
        self.assertFalse(first.connectionBroken)

    def test_error_with_a_broken_connection(self):
        results, _, _, _ = run(query_config('SELECT fail'), FakeConnection(alive=False))
        self.assertEqual([result.connectionBroken for result in results], [True, True])
        # a successful run does not check its connection
        results, _, _, _ = run(query_config(), FakeConnection(alive=False))
        self.assertEqual([result.connectionBroken for result in results], [False, False])


class ExplainTest(unittest.TestCase):

    def test_stored_for_the_first_run_only(self):
        connection = FakeConnection()
        results, output, _, _ = run(query_config(), connection, explain='EXPLAIN {query}',
                                    output=benchmarker.OutputOptions(process=True, store_explain=True))
        self.assertEqual(results[0].explain, 'EXPLAIN: EXPLAIN SELECT 1\nSCAN | {"plan": 1} | toString:x\n')
        self.assertEqual(results[1].explain, '')
        self.assertEqual(connection.executed.count('EXPLAIN SELECT 1'), 1)
        self.assertNotIn('EXPLAIN', output)

    def test_printed_for_every_run(self):
        connection = FakeConnection()
        results, output, _, _ = run(query_config(), connection, explain=['EXPLAIN {query}'],
                                    output=benchmarker.OutputOptions(process=True, explain=True))
        self.assertEqual(connection.executed.count('EXPLAIN SELECT 1'), 2)
        self.assertIn('numRun 2: EXPLAIN: EXPLAIN SELECT 1\nnumRun 2: EXPLAIN result: SCAN | {"plan": 1} | toString:x\n',
                      output)
        self.assertEqual(results[0].explain, '')

    def test_failing_explain(self):
        results, output, _, _ = run(query_config(), FakeConnection(), explain='EXPLAIN explainfail {query}',
                                    output=benchmarker.OutputOptions(process=True, explain=True, store_explain=True))
        self.assertEqual(results[0].explain, 'EXPLAIN failed: no plan\n')
        self.assertIn('numRun 1: EXPLAIN failed: no plan', output)
        self.assertEqual(results[0].error, '')

    def test_after_a_timeout(self):
        connection = FakeConnection(slow_fail=True)
        results, _, _, _ = run(query_config(['SELECT fail', 'SELECT 2']), connection, numRuns=(0,),
                               explain='EXPLAIN {query}', timeout=5,
                               output=benchmarker.OutputOptions(process=True, store_explain=True))
        self.assertEqual(results[0].error, 'numRun 1: : statement failed')
        self.assertTrue(results[0].explain.startswith('(EXPLAIN captured after a query timeout)\n'))
        # every part of a list of queries is explained
        self.assertIn('EXPLAIN: EXPLAIN SELECT fail\n', results[0].explain)
        self.assertIn('EXPLAIN: EXPLAIN SELECT 2\n', results[0].explain)

    def test_without_templates(self):
        results, _, _, _ = run(query_config(), FakeConnection(),
                               output=benchmarker.OutputOptions(process=True, store_explain=True))
        self.assertEqual(results[0].explain, '')


if __name__ == '__main__':
    unittest.main()
