"""
Averages of monitoring metrics belong to the experiment they were computed for.

metrics.computeAverages() keeps its result for the next call. A second experiment evaluated in
the same process (e.g. a notebook calling load_experiment(code, load=False) twice) must get its own
averages, not those of the first.

Run from the repository root: python -m unittest tests.test_monitor_averages
"""
import shutil
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

from dbmsbenchmarker import monitor


def fake_experiment(folder, cpu_values):
    """A benchmarker of one query and connection A, with total_cpu_util as recorded by fetchMetric()."""
    with open(f'{folder}/query_1_metric_total_cpu_util_A.csv', 'w') as file:
        file.write('A\n' + ''.join(f'{v}\n' for v in cpu_values))
    connection = SimpleNamespace(connectiondata={'active': True, 'monitoring': {'prometheus_url': 'http://prometheus/'}})
    return SimpleNamespace(timers=[SimpleNamespace(name='execution')], path=folder, dbms={'A': connection},
                           protocol={'query': {'1': {'starts': {'A': '2026-01-01 00:00:00.000000'}}}})


class AveragesTest(unittest.TestCase):

    def setUp(self):
        monitor.metrics.m_avg = None
        monitor.metrics.m_avg_of = None
        self.folders = [tempfile.mkdtemp(prefix='dbmsbenchmarker-monitor-') for _ in range(2)]

    def tearDown(self):
        monitor.metrics.m_avg = None
        monitor.metrics.m_avg_of = None
        for folder in self.folders:
            shutil.rmtree(folder, ignore_errors=True)

    def average(self, benchmarker):
        # query 1 (index 0) ran successfully for the execution timer
        with mock.patch.object(monitor.tools, 'findSuccessfulQueriesAllDBMS', return_value=[[0]]):
            return monitor.metrics(benchmarker).computeAverages()['A']['total_cpu_util']

    def test_each_experiment_gets_its_own_averages(self):
        first = fake_experiment(self.folders[0], [10, 10, 10])
        second = fake_experiment(self.folders[1], [30, 30, 30])
        self.assertEqual(self.average(first), 10.0)
        self.assertEqual(self.average(second), 30.0)

    def test_averages_are_kept_for_the_same_experiment(self):
        first = fake_experiment(self.folders[0], [10, 10, 10])
        self.assertEqual(self.average(first), 10.0)
        # the evaluator asks once per connection; the files are read only once
        with mock.patch.object(monitor.metrics, 'loadMetricsDataframe') as load:
            self.assertEqual(self.average(first), 10.0)
        load.assert_not_called()


def fake_experiment_queries(folder, cpu_values_per_query, extend=None):
    """A benchmarker of several queries and connection A; total_cpu_util per query as fetchMetric() writes it."""
    starts = {}
    for query, values in enumerate(cpu_values_per_query, start=1):
        with open(f'{folder}/query_{query}_metric_total_cpu_util_A.csv', 'w') as file:
            # a second without a value is an empty field, quoted as pandas writes it in a file of one column
            file.write('A\n' + ''.join(('""' if v is None else f'{v}') + '\n' for v in values))
        starts[str(query)] = {'starts': {'A': '2026-01-01 00:00:00.000000'}}
    monitoring = {'prometheus_url': 'http://prometheus/'}
    if extend is not None:
        monitoring['extend'] = extend
    connection = SimpleNamespace(connectiondata={'active': True, 'monitoring': monitoring})
    return SimpleNamespace(timers=[SimpleNamespace(name='execution')], path=folder, dbms={'A': connection},
                           protocol={'query': starts})


class AveragesOfValuesTest(unittest.TestCase):
    """The mean is taken over the values; gaps do not count, the extension interval is left out at both ends."""

    def setUp(self):
        monitor.metrics.m_avg = None
        monitor.metrics.m_avg_of = None
        self.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-monitor-')

    def tearDown(self):
        monitor.metrics.m_avg = None
        monitor.metrics.m_avg_of = None
        shutil.rmtree(self.folder, ignore_errors=True)

    def average(self, benchmarker, queries):
        with mock.patch.object(monitor.tools, 'findSuccessfulQueriesAllDBMS', return_value=[list(range(queries))]):
            return monitor.metrics(benchmarker).computeAverages()['A']['total_cpu_util']

    def test_gap_does_not_count(self):
        benchmarker = fake_experiment_queries(self.folder, [[10, None, None, 20]])
        self.assertEqual(self.average(benchmarker, 1), 15.0)

    def test_measured_zero_counts(self):
        benchmarker = fake_experiment_queries(self.folder, [[0, 0, 30]])
        self.assertEqual(self.average(benchmarker, 1), 10.0)

    def test_second_query(self):
        # the mean of all 7 values of both queries
        benchmarker = fake_experiment_queries(self.folder, [[10, 10, 10, 10, 10], [40, 40]])
        self.assertAlmostEqual(self.average(benchmarker, 2), 130 / 7)

    def test_extension_at_both_ends(self):
        benchmarker = fake_experiment_queries(self.folder, [[99, 10, 20, 99], [99, 30, 99]], extend=1)
        self.assertEqual(self.average(benchmarker, 2), 20.0)

    def test_without_values(self):
        benchmarker = fake_experiment_queries(self.folder, [[None, None]])
        self.assertEqual(self.average(benchmarker, 1), 0)


if __name__ == '__main__':
    unittest.main()
