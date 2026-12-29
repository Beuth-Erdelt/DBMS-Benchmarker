"""
The root scripts metrics.py, metrics.evaluation.py, merge.py and evaluate.py call functions of
dbmsbenchmarker.scripts (issue #301). Their end-to-end runs are in test_result_validations and
test_pipeline_sqlite; these tests cover the parts the recorded result folder does not reach:
fetching metrics (needs Prometheus) and comparing result sets of connections with warnings.

Run from the repository root: python -m unittest tests.test_scripts
"""
import contextlib
import io
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import pandas as pd

from dbmsbenchmarker.scripts import evaluate, monitoring


def connection(name, **monitoring_section):
    section = {'prometheus_url': f'http://{name}/api/v1/', 'metrics': {'cpu': {}, 'memory': {}}}
    section.update(monitoring_section)
    return SimpleNamespace(connectiondata={'name': name, 'monitoring': section})


def quietly(function, *args, **kwargs):
    """The result of a function and what it prints."""
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        result = function(*args, **kwargs)
    return result, output.getvalue()


class MetricJobsTest(unittest.TestCase):

    def jobs(self, dbms, connection=None, metrics_type=''):
        with mock.patch.object(monitoring.monitor.metrics, 'limit_url') as limit:
            jobs, printed = quietly(monitoring.metric_jobs, dbms, connection, 'stream', metrics_type, 'comp', None,
                                    100, 160, '/results/1/')
        return jobs, printed, limit

    def test_default_metrics_of_all_connections(self):
        jobs, printed, limit = self.jobs({'A': connection('A'), 'B': connection('B')})
        self.assertEqual([(j['connection'], j['metric_code'], j['metrics_query_path']) for j in jobs],
                         [('A', 'cpu', 'metrics'), ('A', 'memory', 'metrics'),
                          ('B', 'cpu', 'metrics'), ('B', 'memory', 'metrics')])
        self.assertEqual(jobs[0]['query'], 'stream')
        self.assertEqual((jobs[0]['time_start'], jobs[0]['time_end'], jobs[0]['path']), (100, 160, '/results/1/'))
        self.assertIn('Use default metrics for components managed by bexhoma: component type = stream', printed)
        self.assertEqual(limit.call_count, 2)

    def test_one_connection(self):
        jobs, printed, _ = self.jobs({'A': connection('A'), 'B': connection('B')}, connection='B')
        self.assertEqual({j['connection'] for j in jobs}, {'B'})
        self.assertIn('Found A, but we only query for B', printed)

    def test_metrics_type(self):
        dbms = {'A': connection('A', metrics_custom={'m1': {}}), 'B': connection('B')}
        jobs, printed, _ = self.jobs(dbms, metrics_type='metrics_custom')
        self.assertEqual([(j['connection'], j['metric_code'], j['metrics_query_path']) for j in jobs],
                         [('A', 'm1', 'metrics_custom'), ('B', 'cpu', 'metrics'), ('B', 'memory', 'metrics')])
        self.assertIn('Use custom metrics: metrics type = metrics_custom', printed)


class FetchTest(unittest.TestCase):

    def test_fetches_each_job(self):
        experiment = mock.Mock(dbms={'A': connection('A')})
        with mock.patch.object(monitoring.benchmarker, 'benchmarker', return_value=experiment) as created, \
                mock.patch.object(monitoring.monitor.metrics, 'fetchMetric') as fetched, \
                mock.patch.object(monitoring.monitor.metrics, 'limit_url'), \
                mock.patch.object(monitoring.logging, 'basicConfig'):
            _, printed = quietly(monitoring.fetch, ['-r', '/results', '-e', '1', '-f', '/results/1',
                                                    '-ts', '100', '-te', '160', '-mw', '1'])
        created.assert_called_once_with(result_path='/results/1/')
        experiment.getConfig.assert_called_once_with('/results/1', connectionfile='connections.config')
        self.assertEqual(sorted(call.kwargs['metric_code'] for call in fetched.call_args_list), ['cpu', 'memory'])
        self.assertIn('Interval length 60s', printed)
        self.assertRegex(printed, r'Fetched 2 metrics in \d+\.\ds \(1 at once\)')


def args(**kwargs):
    values = dict(query=None, num_run=None, diff=True, remove_titles=False)
    values.update(kwargs)
    return SimpleNamespace(**values)


QUERY = SimpleNamespace(restrict_precision=2, title='Q')
STORED = [['id', 'value'], ['1', '1.001'], ['2', '2.0']]


class CompareRunTest(unittest.TestCase):

    def test_same(self):
        received = [['id', 'value'], ['1', '1.0'], ['2', '2.0']]
        (df, df2), printed = quietly(evaluate._compare_run, args(), QUERY, STORED, received, 'A', None)
        self.assertEqual(df2, {})
        self.assertEqual(printed.strip(), 'same')
        self.assertEqual(list(df.columns), ['id', 'value'])

    def test_other_order_is_the_same(self):
        received = [['id', 'value'], ['2', '2.0'], ['1', '1.0']]
        (_, df2), printed = quietly(evaluate._compare_run, args(), QUERY, STORED, received, 'A', None)
        self.assertEqual(list(df2), ['A'])
        self.assertEqual(printed.strip(), 'same')

    def test_without_precision_nothing_is_rounded(self):
        query = SimpleNamespace(restrict_precision=None, title='Q')
        received = [['id', 'value'], ['1', '1.0'], ['2', '2.0']]
        (_, df2), printed = quietly(evaluate._compare_run, args(), query, STORED, received, 'A', None)
        self.assertEqual(list(df2), ['A'])
        self.assertIn('A has more than storage', printed)

    def test_difference(self):
        received = [['id', 'value'], ['1', '1.0'], ['3', '3.0']]
        (_, df2), printed = quietly(evaluate._compare_run, args(), QUERY, STORED, received, 'A', None)
        self.assertEqual(list(df2), ['A'])
        self.assertIn('Storage has more than A:', printed)
        self.assertIn('A has more than storage', printed)
        self.assertNotIn('same', printed)

    def test_remove_titles_keeps_the_protocol(self):
        stored = [list(row) for row in STORED]
        received = [['x', 'y'], ['1', '1.0'], ['2', '2.0']]
        (df, df2), printed = quietly(evaluate._compare_run, args(remove_titles=True), QUERY, stored, received, 'A', None)
        self.assertEqual(df2, {})
        self.assertEqual(list(df.columns), [0, 1])
        # the next connection compares with the same stored result set
        self.assertEqual(stored, STORED)
        self.assertEqual(received[0], ['x', 'y'])


class FakeInspector:
    """The parts of an inspector the modes of evaluate.py use: query 1, connections A (warning) and B."""

    def __init__(self, received_a):
        self.benchmarks = SimpleNamespace(
            queries=[{'title': 'Q1', 'query': 'SELECT 1'}],
            protocol={'query': {'1': {'dataStorage': [STORED, STORED],
                                      'resultSets': {'A': [received_a, received_a], 'B': [STORED, STORED]}}}})

    def get_warning(self, numQuery):
        return {'A': 'Different', 'B': ''}

    def get_error(self, numQuery):
        return {'A': 'Error', 'B': ''}

    def get_total_errors(self):
        return 'total'

    def get_datastorage_df(self, numQuery, numRun):
        return pd.DataFrame(STORED[1:], columns=STORED[0])

    def get_resultset_df(self, numQuery, connection, numRun):
        return f'<result set {connection} run {numRun}>'


class ModesTest(unittest.TestCase):

    def test_resultsets_of_connections_with_warnings(self):
        _, printed = quietly(evaluate.show_resultsets, FakeInspector(STORED), args(diff=False), ['A', 'B'], [1])
        self.assertIn('===Q1: Q1===', printed)
        self.assertIn('Storage:', printed)
        self.assertIn('A <result set A run 0>', printed)
        self.assertIn('A <result set A run 1>', printed)
        self.assertNotIn('result set B', printed)

    def test_differences_stop_at_the_first_run_that_differs(self):
        received = [['id', 'value'], ['3', '3.0']]
        _, printed = quietly(evaluate.show_resultsets, FakeInspector(received), args(), ['A', 'B'], [1])
        self.assertEqual(printed.count('numRun:'), 1)
        self.assertIn('A has more than storage', printed)

    def test_run_and_query_filters(self):
        _, printed = quietly(evaluate.show_resultsets, FakeInspector(STORED), args(num_run='1'), ['A'], [1])
        self.assertIn('numRun: 2', printed)
        self.assertNotIn('numRun: 1', printed)
        _, printed = quietly(evaluate.show_resultsets, FakeInspector(STORED), args(query='2'), ['A'], [1])
        self.assertEqual(printed, '')

    def test_messages(self):
        for kind, index in [('errors', 'ERROR'), ('warnings', 'WARNINGS')]:
            with self.subTest(kind=kind):
                _, printed = quietly(evaluate.show_messages, FakeInspector(STORED), args(), [1], kind)
                self.assertIn(index, printed)
                self.assertIn('===Q1: Q1===', printed)

    def test_convert_to_int(self):
        self.assertEqual(evaluate.convertToInt('5'), 5)
        self.assertEqual(evaluate.convertToInt('x'), 'x')


class MetricFilesTest(unittest.TestCase):
    """metrics.evaluation.py combines the metrics of all connections, not only those of the first (#359)."""

    def combine(self, connections, files):
        """The combined files as {name: {column: values}} and what the script prints with -db."""
        with tempfile.TemporaryDirectory() as folder:
            os.mkdir(folder + '/1')
            with open(folder + '/1/connections.config', 'w') as file:
                file.write(repr(connections))
            for name, values in files.items():
                pd.DataFrame({'value': values}).to_csv(f'{folder}/1/query_worker_metric_{name}.csv', index=False)
            with mock.patch.object(monitoring.logging, 'basicConfig'):
                _, printed = quietly(monitoring.combine, ['-r', folder, '-e', '1', '-ct', 'worker', '-db'])
            combined = {}
            for name in ('cpu', 's3', 'unused'):
                path = f'{folder}/1/query_worker_metric_{name}.csv'
                if os.path.isfile(path):
                    combined[name] = pd.read_csv(path).to_dict('list')
        return combined, printed

    def test_metrics_of_all_connections(self):
        connections = [{'name': 'A', 'monitoring': {'metrics': {'cpu': {}}}},
                       {'name': 'B', 'monitoring': {'metrics': {'cpu': {}, 's3': {}, 'unused': {}}}}]
        combined, printed = self.combine(connections, {'cpu_A': [1, 2], 'cpu_B': [3, 4], 's3_B': [5, 6]})
        self.assertEqual(combined, {'cpu': {'A': [1, 2], 'B': [3, 4]}, 's3': {'B': [5, 6]}})
        self.assertIn('query_worker_metric_s3.csv', printed)

    def test_connection_without_monitoring(self):
        connections = [{'name': 'A'}, {'name': 'B', 'monitoring': {'metrics': {'s3': {}}}}]
        self.assertEqual(self.combine(connections, {'s3_B': [5]})[0], {'s3': {'B': [5]}})


if __name__ == '__main__':
    unittest.main()
