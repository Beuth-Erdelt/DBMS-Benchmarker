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


if __name__ == '__main__':
    unittest.main()
