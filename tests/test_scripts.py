"""
The root scripts metrics.py, metrics.evaluation.py, merge.py and evaluate.py call functions of
dbmsbenchmarker.scripts (issue #301). Their end-to-end runs are in test_result_validations and
test_pipeline_sqlite; these tests cover the parts the recorded result folder does not reach:
fetching metrics (needs Prometheus) and showing result sets of connections with warnings. Their comparison is in
test_inspect.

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
    values = dict(query=None, connection=None, num_run=None, diff=True, remove_titles=False)
    values.update(kwargs)
    return SimpleNamespace(**values)


STORED = [['id', 'value'], ['1', '1.001'], ['2', '2.0']]


class FakeExperiment:
    """The parts of an experiment the modes of evaluate.py use: query 1, connections A (warning) and B."""
    queries = {1: {'title': 'Title', 'query': 'SELECT 1'}}
    connections = {'A': {}, 'B': {}}

    def __init__(self, received_a):
        self.protocol = {'query': {'1': {'dataStorage': [STORED, STORED], 'warnings': {'A': 'Different', 'B': ''},
                                         'errors': {}, 'parameter': [{'P': 1}, {'P': 2}],
                                         'resultSets': {'A': [received_a, received_a], 'B': [STORED, STORED]}}}}

    def warnings(self):
        return pd.DataFrame([[1, 'A', 'Different']], columns=['query', 'connection', 'message'])

    def errors(self):
        return pd.DataFrame([[1, 'B', 'Failed']], columns=['query', 'connection', 'message'])

    def reference_result_set(self, query, run=1):
        return pd.DataFrame(STORED[1:], columns=STORED[0])

    def result_set(self, query, connection, run=1):
        return f'<result set {connection} run {run}>'


class ModesTest(unittest.TestCase):

    def resultsets(self, experiment, **kwargs):
        return quietly(evaluate.show_resultsets, experiment, args(**kwargs))[1]

    def test_resultsets_of_connections_with_warnings(self):
        printed = self.resultsets(FakeExperiment(STORED), diff=False)
        self.assertIn('===Q1: Title===', printed)
        self.assertIn('Storage:', printed)
        self.assertIn('A <result set A run 1>', printed)
        self.assertIn('A <result set A run 2>', printed)
        self.assertNotIn('result set B', printed)

    def test_the_first_run_is_0(self):
        printed = self.resultsets(FakeExperiment(STORED), diff=False, num_run='0')
        self.assertIn('A <result set A run 1>', printed)
        self.assertNotIn('run 2', printed)

    def test_result_set_that_is_not_kept(self):
        experiment = FakeExperiment(STORED)
        experiment.protocol['query']['1']['resultSets'] = {}
        self.assertIn('A no result set of run 1 is kept', self.resultsets(experiment, diff=False))

    def test_query_without_stored_result_set(self):
        experiment = FakeExperiment(STORED)
        with mock.patch.object(experiment, 'reference_result_set', return_value=pd.DataFrame(), create=True):
            self.assertEqual(self.resultsets(experiment, diff=False), 'no data\n')

    def test_differences(self):
        printed = self.resultsets(FakeExperiment([['id', 'value'], ['3', '3.0']]))
        self.assertIn('A: different at runs 1, 2; run 1: 2 rows only in the reference, 1 row only in A', printed)
        self.assertIn('B: same (no warning)', printed)

    def test_filters(self):
        printed = self.resultsets(FakeExperiment([['id', 'value']]), num_run='1', connection='A')
        self.assertIn('A: different at run 2;', printed)
        self.assertEqual(self.resultsets(FakeExperiment(STORED), query='2'), '')
        for diff in [True, False]:
            printed = self.resultsets(FakeExperiment(STORED), connection='B', diff=diff)
            self.assertNotIn('A: ', printed)
            self.assertNotIn('result set A', printed)

    def test_messages(self):
        """Each mode shows its own messages: which connection has one, and the texts."""
        for kind, flags, text in [('errors', r'A +False\nB +True', r'ERROR\nB +Failed'),
                                  ('warnings', r'A +True\nB +False', r'WARNINGS\nA +Different')]:
            with self.subTest(kind=kind):
                _, printed = quietly(evaluate.show_messages, FakeExperiment(STORED), args(), kind)
                self.assertRegex(printed, flags)
                self.assertRegex(printed, text)
                self.assertIn('===Q1: Title===', printed)
                _, printed = quietly(evaluate.show_messages, FakeExperiment(STORED), args(query='2'), kind)
                self.assertNotIn('===', printed)

    def test_query_needs_a_number(self):
        with self.assertRaisesRegex(SystemExit, 'add -q'):
            evaluate.evaluate(['query'])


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
