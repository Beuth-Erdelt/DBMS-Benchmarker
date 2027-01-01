"""
Reconnect after a broken connection (issue #311): a query fails because the connection broke (e.g. the DBMS was
OOMKilled and restarted); before the next query the benchmarker connects again and waits for the DBMS, records the
reconnect in the protocol, and the following queries are measured again.

The unit tests use fake connections and a fake clock. The SQLite test breaks a real JDBC connection in the middle of
a stream; it needs a Java runtime and the SQLite JDBC driver, as test_benchmark_sqlite.

Run from the repository root: python -m unittest tests.test_reconnect
"""
import contextlib
import io
import json
import multiprocessing
import os
import shutil
import sys
import tempfile
import unittest
from pprint import pformat
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import create_database, find_jar, find_java  # noqa: E402

from dbmsbenchmarker import benchmarker, tools  # noqa: E402


class Clock:
    """A clock that only moves when sleep() is called."""

    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def fake_dbms(fail_connects):
    """A tools.dbms whose first fail_connects connects fail, as while a DBMS restarts."""
    connection = tools.dbms({'name': 'A'}, quiet=True)
    connection.attempts = 0

    def connect():
        connection.attempts += 1
        if connection.attempts <= fail_connects:
            raise RuntimeError('Connection refused')
        connection.connection = SimpleNamespace(jconn=None, close=lambda: None)

    connection.connect = connect
    return connection


class IsAliveTest(unittest.TestCase):

    def connection(self, jconn):
        connection = tools.dbms({'name': 'A'}, quiet=True)
        connection.connection = SimpleNamespace(jconn=jconn)
        return connection

    def test_is_valid(self):
        self.assertTrue(self.connection(SimpleNamespace(isValid=lambda t: True)).isAlive())
        self.assertFalse(self.connection(SimpleNamespace(isValid=lambda t: False)).isAlive())

    def test_driver_without_is_valid(self):
        def missing(t):
            raise RuntimeError('java.sql.SQLFeatureNotSupportedException')
        self.assertFalse(self.connection(SimpleNamespace(isValid=missing, isClosed=lambda: True)).isAlive())
        self.assertTrue(self.connection(SimpleNamespace(isValid=missing, isClosed=lambda: False)).isAlive())
        # neither: counts as alive, so nothing changes compared to before
        self.assertTrue(self.connection(SimpleNamespace(isValid=missing)).isAlive())

    def test_no_connection(self):
        self.assertFalse(tools.dbms({'name': 'A'}, quiet=True).isAlive())


class ReconnectTest(unittest.TestCase):

    def test_waits_until_the_dbms_is_back(self):
        clock = Clock()
        connection = fake_dbms(fail_connects=4)
        waited = connection.reconnect(300, sleep=clock.sleep, clock=clock)
        self.assertEqual(clock.sleeps, [1.0, 2.0, 4.0, 8.0])
        self.assertEqual(waited, 15.0)
        self.assertEqual(connection.attempts, 5)

    def test_pauses_up_to_30_seconds(self):
        clock = Clock()
        fake_dbms(fail_connects=8).reconnect(300, sleep=clock.sleep, clock=clock)
        self.assertEqual(clock.sleeps, [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0])

    def test_dbms_that_does_not_come_back(self):
        clock = Clock()
        connection = fake_dbms(fail_connects=1000)
        with self.assertRaisesRegex(tools.DBMSNotReachable, 'no connection after 91 s: Connection refused'):
            connection.reconnect(100, sleep=clock.sleep, clock=clock)
        self.assertLessEqual(clock.now, 100)

    def test_one_attempt_without_wait(self):
        clock = Clock()
        connection = fake_dbms(fail_connects=1)
        with self.assertRaises(tools.DBMSNotReachable):
            connection.reconnect(0, sleep=clock.sleep, clock=clock)
        self.assertEqual((connection.attempts, clock.sleeps), (1, []))

    def test_closing_the_broken_connection_may_fail(self):
        connection = fake_dbms(fail_connects=0)

        def broken():
            raise RuntimeError('Connection is closed')
        connection.connection = SimpleNamespace(close=broken)
        self.assertEqual(connection.reconnect(10, clock=lambda: 0.0), 0.0)
        self.assertEqual(connection.attempts, 1)


class FakeGlobalConnection:
    """A global connection of singleConnection that is broken or not."""

    def __init__(self, alive, waited=12.5, error=None):
        self.alive = alive
        self.waited = waited
        self.error = error
        self.max_waits = []

    def isAlive(self):
        return self.alive

    def reconnect(self, max_wait):
        self.max_waits.append(max_wait)
        if self.error:
            raise tools.DBMSNotReachable(self.error)
        self.alive = True
        return self.waited


def make_benchmarker(reconnect_wait=300):
    b = object.__new__(benchmarker.benchmarker)
    b.reconnect_wait = reconnect_wait
    b.connection_suspect = set()
    b.connection_given_up = set()
    b.protocol = {'total': {'A': {'time_start': 1}}}
    b.activeConnections = []
    b.dbms = {'A': SimpleNamespace(connectiondata={'name': 'A'})}
    b.logger = benchmarker.logger
    return b


SINGLE = SimpleNamespace(singleConnection=True)


class WaitForDBMSTest(unittest.TestCase):

    def test_only_after_an_error(self):
        b = make_benchmarker()
        b.activeConnections = [FakeGlobalConnection(alive=False)]
        b.waitForDBMS(3, 'A', SINGLE)
        self.assertEqual(b.activeConnections[0].max_waits, [])
        self.assertNotIn('reconnects', b.protocol['total']['A'])

    def test_connection_still_alive(self):
        b = make_benchmarker()
        b.connection_suspect.add('A')
        b.activeConnections = [FakeGlobalConnection(alive=True)]
        b.waitForDBMS(3, 'A', SINGLE)
        self.assertEqual(b.activeConnections[0].max_waits, [])
        self.assertNotIn('reconnects', b.protocol['total']['A'])
        self.assertEqual(b.connection_suspect, set())

    def test_broken_connection_is_reconnected_and_recorded(self):
        b = make_benchmarker()
        b.connection_suspect.add('A')
        b.activeConnections = [FakeGlobalConnection(alive=False)]
        b.waitForDBMS(3, 'A', SINGLE)
        self.assertEqual(b.activeConnections[0].max_waits, [300])
        [record] = b.protocol['total']['A']['reconnects']
        self.assertEqual((record['query'], record['waited_s'], record['error']), (3, 12.5, ''))

    def test_switched_off(self):
        b = make_benchmarker(reconnect_wait=0)
        b.connection_suspect.add('A')
        b.activeConnections = [FakeGlobalConnection(alive=False)]
        b.waitForDBMS(3, 'A', SINGLE)
        self.assertEqual(b.activeConnections[0].max_waits, [])

    def test_dbms_does_not_come_back(self):
        b = make_benchmarker()
        b.connection_suspect.add('A')
        b.activeConnections = [FakeGlobalConnection(alive=False, error='A: no connection after 290 s')]
        with self.assertRaises(tools.DBMSNotReachable):
            b.waitForDBMS(3, 'A', SINGLE)
        [record] = b.protocol['total']['A']['reconnects']
        self.assertEqual((record['query'], record['error']), (3, 'A: no connection after 290 s'))
        # runBenchmark() marks it as given up: the next query tries once
        b.connection_given_up.add('A')
        b.connection_suspect.add('A')
        with self.assertRaises(tools.DBMSNotReachable):
            b.waitForDBMS(4, 'A', SINGLE)
        self.assertEqual(b.activeConnections[0].max_waits, [300, 0])

    def test_without_single_connection_a_probe_waits(self):
        b = make_benchmarker()
        b.connection_suspect.add('A')
        calls = []

        contexts = []

        class Pool:
            def __init__(self, processes, initializer=None, initargs=()):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def apply(self, function, args):
                calls.append((function, args))
                return 42.0

            def close(self):
                calls.append('close')

            def join(self):
                calls.append('join')
        def get_context(method):
            contexts.append(method)
            return SimpleNamespace(Pool=Pool)
        with mock.patch.object(benchmarker.mp, 'get_context', get_context):
            b.waitForDBMS(5, 'A', SimpleNamespace(singleConnection=False))
        # spawned: a fork of a process with a JVM can hang (#315)
        self.assertEqual(contexts, ['spawn'])
        # the process must end by itself: a JVM ignores terminate()
        self.assertEqual(calls, [(benchmarker.wait_for_dbms, ({'name': 'A'}, 300)), 'close', 'join'])
        self.assertEqual(b.protocol['total']['A']['reconnects'][0]['waited_s'], 42.0)


class WaitForDBMSProbeTest(unittest.TestCase):

    def test_dbms_answers(self):
        with mock.patch.object(tools.dbms, 'connect', lambda self: setattr(self, 'connection', None)):
            self.assertIsNone(benchmarker.wait_for_dbms({'name': 'A'}, 300))

    def test_dbms_answers_later(self):
        attempts = []

        def connect(self):
            attempts.append(1)
            if len(attempts) < 3:
                raise RuntimeError('Connection refused')
            self.connection = None
        with mock.patch.object(tools.dbms, 'connect', connect), mock.patch.object(tools.time, 'sleep'):
            self.assertIsNotNone(benchmarker.wait_for_dbms({'name': 'A'}, 300))
        self.assertEqual(len(attempts), 3)


class PrintReconnectsTest(unittest.TestCase):

    def printed(self, protocol, dbms_filter):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            benchmarker.print_reconnects(protocol, dbms_filter)
        return out.getvalue()

    def test_table(self):
        protocol = {'total': {'B': {'reconnects': [{'query': 4, 'waited_s': 1.5, 'error': 'B: no connection'}]},
                              'A': {'reconnects': [{'query': 19, 'waited_s': 182.0, 'error': ''}]},
                              'C': {'time_start': 1}}}
        lines = self.printed(protocol, []).splitlines()
        self.assertEqual(lines[1], '### Reconnects (broken connections): 2')
        self.assertRegex(lines[3], r'^\s*A\s+Q19\s+182.0\s*$')
        self.assertRegex(lines[4], r'^\s*B\s+Q4\s+1.5\s+B: no connection$')
        self.assertNotIn(' B ', self.printed(protocol, ['A']))

    def test_nothing_without_reconnects(self):
        self.assertEqual(self.printed({'total': {'A': {'time_start': 1}}}, []), '')
        self.assertEqual(self.printed({}, []), '')


QUERIES = [
    {'title': 'Count customers', 'query': 'SELECT COUNT(*) AS c FROM customer', 'numRun': 2},
    {'title': 'Breaks the connection', 'query': 'SELECT 1 AS broken', 'numRun': 2},
    {'title': 'Count orders', 'query': 'SELECT COUNT(*) AS c FROM orders', 'numRun': 2},
]
# without singleConnection, each query runs in a process of a pool
QUERIES_POOL = [QUERIES[0], {'title': 'Missing table', 'query': 'SELECT * FROM missing_table', 'numRun': 2},
                QUERIES[2], QUERIES[1], QUERIES[2]]


SPAWN = multiprocessing.get_context('spawn')


def execute_and_break(original):
    """tools.dbms.executeQuery that closes the JDBC connection first for the query that breaks it."""
    def executeQuery(self, queryString, timeout=0):
        if 'broken' in queryString:
            self.connection.jconn.close()
        return original(self, queryString, timeout)
    return executeQuery


def init_breaking_worker(initializer, initargs):
    """Starts a process of breaking_pool()."""
    initializer(*initargs)
    tools.dbms.executeQuery = execute_and_break(tools.dbms.executeQuery)


def breaking_pool(processes, initializer, initargs):
    """mp.Pool whose processes break the connection, too. Spawned: a fork of a process with a JVM can hang (#315)."""
    return SPAWN.Pool(processes, init_breaking_worker, (initializer, initargs))


class BrokenConnectionSQLiteTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        jar = find_jar()
        if jar is None or not find_java():
            message = 'needs a Java runtime and the SQLite JDBC driver in tests/jars/ or DBMSBENCHMARKER_SQLITE_JAR'
            if os.environ.get('CI'):
                raise RuntimeError(message)
            raise unittest.SkipTest(message)
        cls.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-reconnect-').replace('\\', '/')
        database = cls.folder + '/shop.db'
        create_database(database)
        cls.config = cls.folder + '/config'
        os.makedirs(cls.config)
        connections = [{'name': 'SQLite', 'active': True,
                        'JDBC': {'driver': 'org.sqlite.JDBC', 'url': 'jdbc:sqlite:' + database, 'auth': ['', ''],
                                 'jar': [jar.replace('\\', '/')]}}]
        with open(cls.config + '/connections.config', 'w') as file:
            file.write(pformat(connections))
        with open(cls.config + '/queries.config', 'w') as file:
            file.write(json.dumps({'name': 'reconnect', 'queries': QUERIES}))
        cls.config_pool = cls.folder + '/config-pool'
        shutil.copytree(cls.config, cls.config_pool)
        with open(cls.config_pool + '/queries.config', 'w') as file:
            file.write(json.dumps({'name': 'reconnect', 'queries': QUERIES_POOL, 'connectionmanagement': {
                'timeout': 60, 'numProcesses': 1, 'runsPerConnection': 0, 'singleConnection': False}}))
        cls.results = cls.folder + '/results'
        os.makedirs(cls.results)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.folder, ignore_errors=True)

    def run_stream(self, code, config=None, **kwargs):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()), \
                mock.patch.object(tools.dbms, 'executeQuery', execute_and_break(tools.dbms.executeQuery)), \
                mock.patch.object(benchmarker.mp, 'Pool', breaking_pool):
            experiment = benchmarker.benchmarker(result_path=self.results, code=code, batch=True,
                                                 output=benchmarker.OutputOptions(none=True), **kwargs)
            experiment.getConfig(config or self.config)
            experiment.runBenchmarks()
        return experiment

    def errors(self, experiment):
        return [bool(query['errors']['SQLite']) for _, query in sorted(experiment.protocol['query'].items(),
                                                                       key=lambda item: int(item[0]))]

    def test_reconnects_before_the_next_query(self):
        for code, working in [(1700000011, 'query'), (1700000012, 'connection')]:
            with self.subTest(working=working):
                experiment = self.run_stream(code, working=working)
                self.assertEqual(self.errors(experiment), [False, True, False])
                [record] = experiment.protocol['total']['SQLite']['reconnects']
                self.assertEqual((record['query'], record['error']), (3, ''))
                self.assertTrue(experiment.timerExecution.checkForSuccessfulBenchmarks(3, 'SQLite'))
                # it is stored for the evaluation
                with open(f'{self.results}/{code}/protocol.json') as file:
                    self.assertEqual(json.load(file)['total']['SQLite']['reconnects'], [record])

    def test_without_single_connection_a_spawned_probe_waits(self):
        # this process runs a JVM (the other tests of this class): a forked probe could hang in it (#315)
        self.run_stream(1700000014, working='connection')
        with mock.patch.object(benchmarker.mp, 'get_context', wraps=benchmarker.mp.get_context) as get_context:
            experiment = self.run_stream(1700000015, config=self.config_pool, working='connection')
        self.assertEqual(self.errors(experiment), [False, True, False, True, False])
        # only the broken connection starts a probe, not the missing table
        self.assertEqual(get_context.call_args_list, [mock.call('spawn')])
        self.assertTrue(experiment.timerExecution.checkForSuccessfulBenchmarks(5, 'SQLite'))
        # the DBMS answered the probe at once: nothing to record
        self.assertNotIn('reconnects', experiment.protocol['total']['SQLite'])

    def test_without_reconnect_the_later_queries_fail(self):
        experiment = self.run_stream(1700000013, working='connection', reconnect_wait=0)
        self.assertEqual(self.errors(experiment), [False, True, True])
        self.assertNotIn('reconnects', experiment.protocol['total']['SQLite'])


if __name__ == '__main__':
    unittest.main()
