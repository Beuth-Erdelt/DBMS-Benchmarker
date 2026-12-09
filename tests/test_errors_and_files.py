"""
Errors that were swallowed or only printed, and files opened without a context
manager (issue #289):

- an invalid --start-time stops the run instead of starting at once, and a start time
  more than a day ahead is waited for completely
- a failing init_SQL fails the connection
- merging a result folder reports the subfolders and result sets it cannot merge,
  and merge.py exits non-zero
- getters of result sets return None with a logged warning
- a broken protocol.json is warned about, a missing one is not

Run from the repository root: python -m unittest discover tests
"""
import datetime
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile
from types import SimpleNamespace
from unittest import mock

import pandas as pd

from dbmsbenchmarker import benchmarker, inspector, monitor, reporter, resultsets, tools

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ZIP = os.path.join(REPO, 'tests', 'validations', 'sqlite_pipeline.zip')
CODE = '1700000000'


class StartTimeTest(unittest.TestCase):

    def test_seconds_until_includes_days(self):
        now = datetime.datetime(2026, 1, 1, 12, 0, 0)
        self.assertEqual(benchmarker.seconds_until('2026-01-03 12:00:10', now), 2*86400 + 10)

    def test_seconds_until_past_is_zero(self):
        now = datetime.datetime(2026, 1, 1, 12, 0, 0)
        self.assertEqual(benchmarker.seconds_until('2026-01-01 11:00:00', now), 0)

    def test_invalid_start_time_raises(self):
        with self.assertRaisesRegex(ValueError, '--start-time'):
            benchmarker.seconds_until('tomorrow', benchmarker.utc_now())

    def test_utc_now_has_no_time_zone(self):
        self.assertIsNone(benchmarker.utc_now().tzinfo)

    def test_wait_until_sleeps_the_whole_time(self):
        now = datetime.datetime(2026, 1, 1, 12, 0, 0)
        with mock.patch.object(benchmarker, 'utc_now', return_value=now), \
                mock.patch.object(benchmarker.time, 'sleep') as sleep, \
                mock.patch('builtins.print'):
            self.assertEqual(benchmarker.wait_until('2026-01-02 12:00:00'), 86400)
        sleep.assert_called_once_with(86400)

    def test_wait_until_past_does_not_sleep(self):
        with mock.patch.object(benchmarker.time, 'sleep') as sleep:
            self.assertEqual(benchmarker.wait_until('2000-01-01 00:00:00'), 0)
        sleep.assert_not_called()


class InitSqlTest(unittest.TestCase):

    def test_failing_init_sql_fails_the_connection(self):
        connection = mock.MagicMock()
        connection.cursor.return_value.execute.side_effect = Exception('syntax error')
        connectiondata = {'name': 'A', 'init_SQL': 'SET nothing = 1',
                          'JDBC': {'driver': 'org.example.Driver', 'url': 'jdbc:example', 'auth': ['', ''], 'jar': 'example.jar'}}
        with mock.patch.object(tools.dbms, 'jars', []), \
                mock.patch.object(tools.jaydebeapi, 'connect', return_value=connection), \
                mock.patch('builtins.print'):
            dbms = tools.dbms(connectiondata)
            with self.assertRaisesRegex(RuntimeError, 'init_SQL failed: SET nothing = 1: syntax error'):
                dbms.connect()


class MergeTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        with zipfile.ZipFile(ZIP) as z:
            z.extractall(self.folder)
        self.result = os.path.join(self.folder, CODE)

    def tearDown(self):
        shutil.rmtree(self.folder, ignore_errors=True)

    def test_complete_folder_has_no_problems(self):
        with mock.patch('builtins.print'):
            self.assertEqual(tools.merge_partial_results(self.folder+'/', CODE), [])

    def test_broken_connection_config_is_reported(self):
        with open(os.path.join(self.result, 'SQLite-B-1', 'connections.config'), 'w') as f:
            f.write('[{broken')
        with mock.patch('builtins.print'), self.assertLogs('dbmsbenchmarker', level='ERROR'):
            problems = tools.merge_partial_results(self.folder+'/', CODE)
        self.assertEqual(len(problems), 1)
        self.assertIn('SQLite-B-1', problems[0])

    def test_broken_result_set_is_reported(self):
        with open(os.path.join(self.result, 'SQLite-B-1', 'query_1_resultset_complete_SQLite-B-1.parquet'), 'wb') as f:
            f.write(b'not a parquet file')
        with mock.patch('builtins.print'), self.assertLogs('dbmsbenchmarker', level='ERROR'):
            problems = tools.merge_partial_results(self.folder+'/', CODE)
        self.assertEqual(len(problems), 1)
        self.assertIn('query 1', problems[0])
        with open(os.path.join(self.result, 'protocol.json')) as f:
            self.assertEqual(json.load(f)['query']['1']['warnings']['SQLite-B-1'], 'Missing')

    def test_first_run_result_sets_are_compared(self):
        # without the complete result sets, the result sets of the first run are compared
        for connection in ['SQLite-A-1', 'SQLite-B-1']:
            folder = os.path.join(self.result, connection)
            for f in os.listdir(folder):
                if '_resultset_complete_' in f:
                    os.remove(os.path.join(folder, f))
        with mock.patch('builtins.print'):
            self.assertEqual(tools.merge_partial_results(self.folder+'/', CODE), [])
        with open(os.path.join(self.result, 'protocol.json')) as f:
            protocol = json.load(f)
        self.assertEqual(protocol['query']['1']['warnings']['SQLite-A-1'], '')
        self.assertIn(protocol['query']['1']['warnings']['SQLite-B-1'], ['', 'Different'])

    def test_merge_script_exits_non_zero(self):
        with open(os.path.join(self.result, 'SQLite-B-1', 'connections.config'), 'w') as f:
            f.write('[{broken')
        result = subprocess.run([sys.executable, 'merge.py', '-r', self.folder+'/', '-c', CODE],
                                cwd=REPO, capture_output=True, text=True, timeout=300)
        self.assertEqual(result.returncode, 1, result.stderr[-2000:])
        self.assertIn('problem(s) when merging', result.stderr)


class GettersTest(unittest.TestCase):

    def test_missing_result_sets_return_none(self):
        holder = SimpleNamespace(path=tempfile.gettempdir())
        for getter in [benchmarker.benchmarker.getResultSetCSV, benchmarker.benchmarker.getResultSetDF]:
            with self.subTest(getter=getter.__name__), \
                    self.assertLogs('dbmsbenchmarker.benchmarker', level='WARNING'):
                self.assertIsNone(getter(holder, 99, 'no-such-connection'))

    def test_stored_result_sets_are_read(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        df = pd.DataFrame({'A': [1, 2]})
        df.to_csv(os.path.join(folder, 'query_1_resultset_X.csv'), index=False)
        resultsets.write_result_sets([[['A'], [1], [2]]], os.path.join(folder, 'query_1_resultset_X.parquet'))
        holder = SimpleNamespace(path=folder)
        self.assertEqual(list(benchmarker.benchmarker.getResultSetCSV(holder, 1, 'X')['A']), [1, 2])
        self.assertEqual(list(benchmarker.benchmarker.getResultSetDF(holder, 1, 'X')['A']), [1, 2])

    def test_isolated_result_set_round_trip(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        holder = SimpleNamespace(path=folder,
                                 runIsolatedQuery=lambda connection, query: SimpleNamespace(data=[['A'], [1], [2]]))
        with mock.patch('builtins.print'):
            stored = benchmarker.benchmarker.runAndStoreIsolatedQuery(holder, 'X', 'SELECT 1', 'q')
        read = benchmarker.benchmarker.getIsolatedResultset(holder, 'X', 'q')
        pd.testing.assert_frame_equal(read, stored)

    def test_parqueter_saves(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        filename = os.path.join(folder, 'report.parquet')
        reporter.parqueter.save(None, pd.DataFrame({'A': [1]}), filename)
        self.assertEqual(list(pd.read_parquet(filename)['A']), [1])

    def test_init_scripts_are_read(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        for i, text in enumerate(['CREATE TABLE t;\n', 'INSERT INTO t;\n']):
            with open(os.path.join(folder, f'X_init_{i}.log'), 'w') as f:
                f.write(text)
        holder = SimpleNamespace(benchmarks=SimpleNamespace(path=folder))
        self.assertEqual(inspector.inspector.get_experiment_initscript(holder, 'X'), 'CREATE TABLE t;\nINSERT INTO t;\n')

    def test_anonymize_dbms_returns_dataframe(self):
        df = pd.DataFrame({'x': [1]}, index=['A'])
        with mock.patch.object(tools.dbms, 'anonymizer', {'A': 'DBMS 1'}):
            result = tools.anonymize_dbms(df)
        self.assertIs(result, df)
        self.assertEqual(list(df.index), ['DBMS 1'])
        self.assertEqual(tools.anonymize_dbms(3), 3)

    def test_is_float(self):
        self.assertTrue(tools.is_float(1.5))
        self.assertTrue(tools.is_float('1.5'))
        self.assertFalse(tools.is_float('1'))
        self.assertFalse(tools.is_float('text'))


class ProtocolTest(unittest.TestCase):

    def read(self, content):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        if content is not None:
            with open(os.path.join(folder, 'protocol.json'), 'w') as f:
                f.write(content)
        holder = SimpleNamespace(path=folder, protocol={'kept': True})
        reporter.storer.readProtocol(SimpleNamespace(benchmarker=holder))
        return holder.protocol

    def test_missing_protocol_is_not_warned(self):
        with self.assertNoLogs(level=logging.WARNING):
            self.assertEqual(self.read(None), {'kept': True})

    def test_broken_protocol_is_warned(self):
        with self.assertLogs(level=logging.WARNING) as logs:
            self.assertEqual(self.read('{broken'), {'kept': True})
        self.assertIn('Protocol cannot be read', logs.output[0])

    def test_protocol_is_read(self):
        self.assertEqual(self.read('{"query": {}}'), {'query': {}})


class MetricsFileTest(unittest.TestCase):

    def test_metrics_dataframe_written(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        filename = os.path.join(folder, 'query_1_metric_cpu.csv')
        monitor.metrics.saveMetricsDataframe(filename, pd.DataFrame({'A': [1.0, 2.0]}))
        self.assertEqual(os.listdir(folder), ['query_1_metric_cpu.csv'])
        self.assertEqual(list(pd.read_csv(filename)['A']), [1.0, 2.0])


if __name__ == '__main__':
    unittest.main()
