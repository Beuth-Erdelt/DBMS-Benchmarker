"""
The parts of evaluator.generate() (issue #302): connection management, times, prices and hardware metrics of a
connection, metrics over queries, and the check for values json cannot write. The whole evaluation of a recorded
result folder is compared with a snapshot in test_result_validations; these tests cover the branches it does not
reach (optional connection data, prices, hardware metrics).

Run from the repository root: python -m unittest tests.test_evaluator_sections
"""
import unittest
from types import SimpleNamespace
from unittest import mock

import pandas as pd

from dbmsbenchmarker import evaluator


class ConnectionManagementTest(unittest.TestCase):

    def test_unlimited(self):
        self.assertEqual(evaluator.connection_management_of({'numProcesses': 2, 'runsPerConnection': 0, 'timeout': None}),
                         {'numProcesses': 2, 'runsPerConnection': 'Unlimited', 'timeout': 'Unlimited'})
        self.assertEqual(evaluator.connection_management_of({'runsPerConnection': 5, 'timeout': 30}),
                         {'runsPerConnection': 5, 'timeout': 30})
        self.assertEqual(evaluator.connection_management_of({}), {})


class TimesOfConnectionTest(unittest.TestCase):

    def test_known_and_unknown_times(self):
        total = {'A': {'time_start': 1}, 'B': {'time_start': 2}}
        times = evaluator.times_of_connection('A', {'timeLoad': 2.5, 'timeIndex': 0.5, 'script_times': [1]}, total)
        # only its own start and end (issue #355)
        self.assertEqual(times, {'total': {'A': {'time_start': 1}}, 'load_ms': 2500.0, 'ingest_ms': 0, 'generate_ms': 0,
                                 'schema_ms': 0, 'index_ms': 500.0, 'script_times': [1]})
        times = evaluator.times_of_connection('C', {}, total)
        self.assertEqual((times['total'], times['script_times']), ({}, []))


class MetricsOverQueriesTest(unittest.TestCase):

    def test_geometric_means(self):
        # issue #307: the log sums started at 1.0, and throughputs per second and per hour were mixed up
        queries = {1: {'dbms': {'A': {'metrics': {'latency_run_mean_ms': 1000.0, 'throughput_run_total_ps': 2.0,
                                                  'throughput_run_total_ph': 7200.0, 'queuesize_run': 2.0}},
                                'B': {}}},
                   2: {'dbms': {'A': {'metrics': {'latency_run_mean_ms': 4000.0, 'throughput_run_total_ps': 8.0,
                                                  'throughput_run_total_ph': 28800.0, 'queuesize_run': 8.0}}}},
                   3: {'dbms': {'A': {'metrics': {'latency_run_mean_ms': 1e9}}}}}
        result = evaluator.metrics_over_queries(queries, [0, 1])
        self.assertEqual(result['B'], {})
        self.assertEqual(sorted(result['A']), ['latency_run_mean_ms', 'latency_run_mean_s', 'queuesize_run',
                                               'throughput_run_total_ph', 'throughput_run_total_ps'])
        a = result['A']
        self.assertAlmostEqual(a['latency_run_mean_ms'], 2000.0)
        self.assertAlmostEqual(a['latency_run_mean_s'], 2.0)
        self.assertAlmostEqual(a['throughput_run_total_ps'], 4.0)
        self.assertAlmostEqual(a['throughput_run_total_ph'], 14400.0)
        self.assertAlmostEqual(a['queuesize_run'], 4.0)

    def test_only_one_unit_of_throughput(self):
        queries = {1: {'dbms': {'A': {'metrics': {'throughput_run_mean_ph': 3600.0}}}},
                   2: {'dbms': {'A': {'metrics': {'throughput_run_mean_ph': 14400.0}}}}}
        a = evaluator.metrics_over_queries(queries, [0, 1])['A']
        self.assertAlmostEqual(a['throughput_run_mean_ph'], 7200.0)
        self.assertAlmostEqual(a['throughput_run_mean_ps'], 2.0)

    def test_large_values_and_zero(self):
        # a product of the values would overflow
        self.assertAlmostEqual(evaluator.geometric_mean([1e200, 1e200, 1e200]) / 1e200, 1.0)
        self.assertEqual(evaluator.geometric_mean([5.0, 0.0]), 0.0)
        self.assertAlmostEqual(evaluator.geometric_mean([7.0]), 7.0)


class FindNonSerializableTest(unittest.TestCase):

    def test_paths(self):
        self.assertEqual(evaluator.find_non_serializable({'a': [1, {2}], 'b': {'c': object()}}),
                         [('a[1]', 'set'), ('b.c', 'object')])
        self.assertEqual(evaluator.find_non_serializable({'a': 1}), [])


class FakeMetrics:
    """monitor.metrics with two hardware metrics and a frame per component."""
    calls = []

    def __init__(self, benchmarker, store):
        pass

    def computeAverages(self):
        return {'A': {'total_cpu_util': 2.0, 'total_gpu_power': 3.6}}

    def frame(self, m):
        FakeMetrics.calls.append(m)
        return pd.DataFrame({'v': [1.0, 1.0]}, index=['x', 'x2'])

    dfHardwareMetricsLoading = dfHardwareMetricsBenchmarking = dfHardwareMetricsLoader = frame
    dfHardwareMetricsBenchmarker = dfHardwareMetricsDatagenerator = frame


def make_evaluator(connectiondata, hardware=False, skip=False):
    connection = SimpleNamespace(connectiondata=connectiondata, getName=lambda: 'DBMS-A',
                                 hasHardwareMetrics=lambda: hardware)
    benchmarker = SimpleNamespace(dbms={'A': connection}, protocol={'total': {}},
                                  connectionmanagement={'numProcesses': 1, 'runsPerConnection': None, 'timeout': None})
    e = object.__new__(evaluator.evaluator)
    e.benchmarker = benchmarker
    e.skip_component_metrics = skip
    e.store = True
    return e


class DbmsSectionTest(unittest.TestCase):

    def test_defaults(self):
        section = make_evaluator({'version': '1', 'info': 'i'}).dbms_section('A', {}, {})
        self.assertEqual((section['script'], section['docker'], section['docker_alias'], section['alias']),
                         ('', '', '', 'DBMS-A'))
        self.assertEqual(section['parameter'], {})
        self.assertEqual(section['connectionmanagement'],
                         {'numProcesses': 1, 'runsPerConnection': 'Unlimited', 'timeout': 'Unlimited'})
        self.assertEqual(section['prices'], {})
        self.assertNotIn('benchmark_ms', section['times'])
        self.assertNotIn('hardwaremetrics', section)

    def test_given_values_and_prices(self):
        data = {'version': '1', 'info': 'i', 'docker': 'img', 'alias': 'X', 'hostsystem': {'CPU': 'c'},
                'worker': [1], 'priceperhourdollar': 3.6, 'timeLoad': 1.0, 'parameter': {'client': 2}}
        section = make_evaluator(data).dbms_section('A', {'A': 9000.0}, {})
        self.assertEqual((section['docker_alias'], section['alias'], section['hostsystem'], section['worker']),
                         ('img', 'X', {'CPU': 'c'}, [1]))
        self.assertEqual(section['times']['benchmark_ms'], 9000.0)
        # price per hour times benchmark and loading time
        self.assertAlmostEqual(section['prices']['benchmark_usd'], 3.6 * 10000.0 / 3600000)
        data.pop('timeLoad')
        section = make_evaluator(data).dbms_section('A', {'A': 9000.0}, {})
        self.assertAlmostEqual(section['prices']['benchmark_usd'], 3.6 * 9000.0 / 3600000)

    def test_hardware_metrics(self):
        FakeMetrics.calls = []
        general = {}
        with mock.patch.object(evaluator.monitor, 'metrics', FakeMetrics):
            section = make_evaluator({'version': '1', 'info': 'i'}, hardware=True).dbms_section('A', {'A': 1000.0}, general)
        self.assertEqual(section['hardwaremetrics'], {'total_cpu_util': 2.0, 'total_gpu_power': 3.6,
                                                      'total_gpu_energy': 3.6 * 1000.0 / 3600000})
        self.assertEqual(sorted(general), sorted(evaluator.COMPONENT_METRICS))
        # duplicates are dropped
        self.assertEqual(general['loadingmetrics']['total_cpu_util'], {'x': {'v': 1.0}})
        self.assertEqual(len(FakeMetrics.calls), 2 * len(evaluator.COMPONENT_METRICS))

    def test_hardware_metrics_without_components(self):
        FakeMetrics.calls = []
        general = {}
        with mock.patch.object(evaluator.monitor, 'metrics', FakeMetrics):
            make_evaluator({'version': '1', 'info': 'i'}, hardware=True, skip=True).dbms_section('A', {'A': 1.0}, general)
        self.assertEqual(FakeMetrics.calls, [])
        self.assertEqual(general['loadingmetrics'], {})

    def test_connection_without_averages(self):
        FakeMetrics.calls = []
        e = make_evaluator({'version': '1', 'info': 'i'}, hardware=True)
        e.benchmarker.dbms['B'] = e.benchmarker.dbms.pop('A')
        with mock.patch.object(evaluator.monitor, 'metrics', FakeMetrics):
            self.assertEqual(e.dbms_section('B', {}, {})['hardwaremetrics'], {})


if __name__ == '__main__':
    unittest.main()
