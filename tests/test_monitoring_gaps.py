"""
Tests for monitoring data with gaps (issue #248).

Prometheus ``query_range`` returns a point only at the steps where a series exists,
e.g. not while a container restarts. The fetched values must keep their timestamps:
a step without a point is NaN at its own position, not a 0 at the end. A failed
request writes no file, so a later run fetches the metric again. evaluation.json
writes a missing value as null, and the readers of the evaluation read it as NaN.
A metric without any value and a failed request are recorded in monitoring_gaps.jsonl (issue #378).

``requests.get`` is replaced by a fake Prometheus; no network is needed.

Run from the repository root: python -m unittest discover tests
"""
import json
import math
import os
import shutil
import tempfile
import types
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import numpy as np
import pandas as pd

from dbmsbenchmarker import evaluator, formats, inspector, monitor

METRIC = {'query': 'sum(container_memory_working_set_bytes)', 'title': 'Memory [MiB]'}
URL = 'http://prometheus/api/v1/'


class FakePrometheus:
    """Answers query_range with the points of ``series`` (time -> value) inside the window, at start + k * step."""

    def __init__(self, series=None, fail=None, status_code=200, body=None):
        self.series = series or {}
        # windows (start) whose request raises
        self.fail = fail or set()
        self.status_code = status_code
        self.body = body
        self.requests = []

    def get(self, url, params):
        start, end, step = int(params['start']), int(params['end']), int(params['step'])
        self.requests.append((start, end, step))
        if start in self.fail:
            raise ConnectionError('Prometheus unreachable')
        if self.body is not None:
            body = self.body
        else:
            values = [[float(t), str(self.series[t])] for t in range(start, end + 1, step) if t in self.series]
            result = [{'metric': {}, 'values': values}] if values else []
            body = {'status': 'success', 'data': {'resultType': 'matrix', 'result': result}}
        return types.SimpleNamespace(status_code=self.status_code, json=lambda: body, text=json.dumps(body))


def fetch(prometheus, time_start, time_end, step=1):
    with mock.patch.object(monitor.requests, 'get', side_effect=prometheus.get), \
            mock.patch('builtins.print'), mock.patch.object(monitor.logger, 'error'), \
            mock.patch.object(monitor.logger, 'exception'):
        return monitor.metrics._getMetrics(URL, METRIC, time_start, time_end, step)


def values_of(result):
    """Values as floats, None for NaN, so that lists compare."""
    return [None if math.isnan(float(v)) else float(v) for t, v in result]


class GetMetricsTest(unittest.TestCase):
    """Each value is placed at its timestamp; missing steps are NaN."""

    def test_continuous_series(self):
        result = fetch(FakePrometheus({t: t - 1000 for t in range(1000, 1011)}), 1000, 1010)
        self.assertEqual([t for t, v in result], list(range(1000, 1011)))
        self.assertEqual(values_of(result), [float(i) for i in range(11)])

    def test_gap_in_the_middle(self):
        # the container restarts at 1004 and is scraped again at 1007
        series = {t: 1 for t in range(1000, 1004)} | {t: 2 for t in range(1007, 1011)}
        result = fetch(FakePrometheus(series), 1000, 1010)
        self.assertEqual(len(result), 11)
        self.assertEqual(values_of(result), [1., 1., 1., 1., None, None, None, 2., 2., 2., 2.])

    def test_gap_at_the_start(self):
        result = fetch(FakePrometheus({t: 5 for t in range(1003, 1011)}), 1000, 1010)
        self.assertEqual(values_of(result), [None] * 3 + [5.] * 8)

    def test_gap_at_the_end(self):
        result = fetch(FakePrometheus({t: 5 for t in range(1000, 1006)}), 1000, 1010)
        self.assertEqual(values_of(result), [5.] * 6 + [None] * 5)

    def test_step(self):
        series = {t: t for t in range(1000, 1031, 5) if t != 1015}
        result = fetch(FakePrometheus(series), 1000, 1030, step=5)
        self.assertEqual([t for t, v in result], list(range(1000, 1031, 5)))
        self.assertEqual(values_of(result), [1000., 1005., 1010., None, 1020., 1025., 1030.])

    def test_long_window_is_split(self):
        prometheus = FakePrometheus({t: 1 for t in range(0, 20000)})
        result = fetch(prometheus, 0, 19999)
        self.assertEqual(prometheus.requests, [(0, 8999, 1), (9000, 17999, 1), (18000, 19999, 1)])
        self.assertEqual(len(result), 20000)
        self.assertEqual([t for t, v in result], list(range(0, 20000)))

    def test_long_window_split_on_steps(self):
        prometheus = FakePrometheus({t: 1 for t in range(0, 20000)})
        result = fetch(prometheus, 0, 19999, step=7)
        self.assertEqual([t for t, v in result], list(range(0, 20000, 7)))
        self.assertTrue(all(start % 7 == 0 for start, end, step in prometheus.requests), prometheus.requests)

    def test_empty_result_is_nan(self):
        # no series in the window: no value, not a measured 0
        result = fetch(FakePrometheus({}), 1000, 1010)
        self.assertEqual(values_of(result), [None] * 11)

    def test_failed_piece_fails_the_window(self):
        result = fetch(FakePrometheus({t: 1 for t in range(0, 20000)}, fail={9000}), 0, 19999)
        self.assertIsNone(result)

    def test_exception(self):
        self.assertIsNone(fetch(FakePrometheus({1000: 1}, fail={1000}), 1000, 1010))

    def test_http_error(self):
        body = {'status': 'error', 'errorType': 'bad_data', 'error': 'parse error'}
        self.assertIsNone(fetch(FakePrometheus(status_code=400, body=body), 1000, 1010))

    def test_invalid_response(self):
        self.assertIsNone(fetch(FakePrometheus(body=['not', 'a', 'result']), 1000, 1010))

    def test_log_lines_are_kept(self):
        # Bexhoma (missing_metrics.py) reads these lines from the log; it searches the message, so the logger
        # name before it (dbmsbenchmarker.monitor, root before #290) does not matter
        with mock.patch.object(monitor.requests, 'get', side_effect=FakePrometheus({}).get), \
                mock.patch('builtins.print'), mock.patch.object(monitor.logger, 'error') as error:
            monitor.metrics._getMetrics(URL, METRIC, 1000, 1010, 1, 'PostgreSQL')
        self.assertTrue(error.call_args_list[0].args[0].startswith(
            'Metrics missing for Memory [MiB] (sum(container_memory_working_set_bytes)) for connection PostgreSQL: '))
        with mock.patch.object(monitor.requests, 'get', side_effect=FakePrometheus(fail={1000}).get), \
                mock.patch('builtins.print'), mock.patch.object(monitor.logger, 'exception') as exception:
            monitor.metrics._getMetrics(URL, METRIC, 1000, 1010, 1, 'PostgreSQL')
        self.assertTrue(exception.call_args.args[0].startswith(
            'Caught an error fetching Memory [MiB] (sum(container_memory_working_set_bytes)) for connection PostgreSQL: '))


class FetchMetricCase(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-test-')
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.connectiondata = {'active': True, 'monitoring': {'prometheus_url': URL, 'metrics': {'memory': METRIC}}}
        self.csvfile = os.path.join(self.folder, 'query_1_metric_memory_PostgreSQL.csv')

    def fetch_metric(self, prometheus, query=1, time_start=1000, time_end=1010, container=None):
        with mock.patch.object(monitor.requests, 'get', side_effect=prometheus.get), \
                mock.patch('builtins.print'), mock.patch.object(monitor.logger, 'error'), \
                mock.patch.object(monitor.logger, 'exception'):
            return monitor.metrics.fetchMetric(query, 'memory', 'PostgreSQL', self.connectiondata, time_start, time_end,
                                               self.folder, container)


class FetchMetricTest(FetchMetricCase):
    """fetchMetric() writes a file with NaN at the gaps, and no file if the request failed."""

    def test_gap_is_empty_in_the_file(self):
        series = {t: 1 for t in range(1000, 1004)} | {t: 2 for t in range(1007, 1011)}
        df = self.fetch_metric(FakePrometheus(series))
        self.assertEqual(df.index.tolist(), list(range(11)))
        # one row per second of the window, the gap empty at its own place
        stored = pd.read_csv(self.csvfile)
        self.assertEqual(list(stored.columns), ['PostgreSQL'])
        self.assertEqual([None if math.isnan(v) else v for v in stored['PostgreSQL']],
                         [1., 1., 1., 1., None, None, None, 2., 2., 2., 2.])
        # read again from the file
        df = self.fetch_metric(FakePrometheus(fail={1000}))
        self.assertEqual(df['PostgreSQL'].isna().tolist(), [False] * 4 + [True] * 3 + [False] * 4)

    def test_failed_request_writes_no_file(self):
        df = self.fetch_metric(FakePrometheus(fail={1000}))
        self.assertTrue(df.empty)
        self.assertFalse(os.path.isfile(self.csvfile))
        # a later run fetches the metric again
        prometheus = FakePrometheus({t: 3 for t in range(1000, 1011)})
        df = self.fetch_metric(prometheus)
        self.assertEqual(len(prometheus.requests), 1)
        self.assertEqual(df['PostgreSQL'].tolist(), [3.] * 11)
        self.assertTrue(os.path.isfile(self.csvfile))

    def test_empty_result_writes_nan(self):
        df = self.fetch_metric(FakePrometheus({}))
        self.assertEqual(len(df.index), 11)
        self.assertTrue(df['PostgreSQL'].isna().all())


class GapsFileTest(FetchMetricCase):
    """monitoring_gaps.jsonl holds what Bexhoma reads from the log: metrics without values and failed requests."""

    def lines(self, folder=None):
        filename = os.path.join(folder or self.folder, monitor.GAPS_FILE)
        if not os.path.isfile(filename):
            return []
        with open(filename, 'rb') as file:
            content = file.read()
        self.assertTrue(content.endswith(b'\n'))
        self.assertNotIn(b'\r', content)
        return [json.loads(line) for line in content.splitlines()]

    def test_complete_and_partly_missing(self):
        self.fetch_metric(FakePrometheus({t: 1 for t in range(1000, 1005)}))
        self.assertEqual(self.lines(), [])

    def test_missing(self):
        self.connectiondata['monitoring'].update(shift=5, extend=10)
        self.fetch_metric(FakePrometheus({}))
        # the window without shift and extension
        expected = {'query': '1', 'connection': 'PostgreSQL', 'metric': 'memory', 'title': METRIC['title'],
                    'status': 'missing', 'promql': METRIC['query'], 'time_start': 1000, 'time_end': 1010, 'error': ''}
        self.assertEqual(self.lines(), [expected])
        # read from the metric file: nothing new
        self.fetch_metric(FakePrometheus({}))
        self.assertEqual(self.lines(), [expected])

    def test_container_in_the_query(self):
        metric = {'query': 'sum(x{container="dbms"})', 'title': 'x'}
        self.connectiondata['monitoring']['metrics']['memory'] = metric
        self.fetch_metric(FakePrometheus({}), query='loading', container='sensor')
        self.assertEqual([(gap['query'], gap['promql']) for gap in self.lines()],
                         [('loading', 'sum(x{container="sensor"})')])

    def test_one_part_of_a_long_window(self):
        self.fetch_metric(FakePrometheus({t: 1 for t in range(0, 8000)}), time_start=0, time_end=17000)
        self.assertEqual([gap['status'] for gap in self.lines()], ['missing'])

    def test_failed_then_complete(self):
        for _ in range(2):
            self.fetch_metric(FakePrometheus(fail={1000}))
        gap, = self.lines()
        self.assertEqual(gap['status'], 'failed')
        self.assertIn('Error', gap['error'])
        self.fetch_metric(FakePrometheus({1000: 1}))
        self.assertEqual([gap['status'] for gap in self.lines()], ['failed', 'complete'])
        self.assertEqual([gap['status'] for gap in monitor.read_gaps(self.folder).values()], ['complete'])

    def test_answer_of_an_http_error(self):
        body = {'status': 'error', 'error': 'parse error' + 1000*'x'}
        self.fetch_metric(FakePrometheus(status_code=400, body=body))
        gap, = self.lines()
        self.assertEqual(gap['status'], 'failed')
        self.assertIn('parse error', gap['error'])
        self.assertEqual(len(gap['error']), monitor.MAX_ERROR_LENGTH)

    def test_threads(self):
        metrics = {f'm{i}': METRIC for i in range(40)}
        self.connectiondata['monitoring']['metrics'] = metrics
        prometheus = FakePrometheus({})
        with mock.patch.object(monitor.requests, 'get', side_effect=prometheus.get), \
                mock.patch.object(monitor.logger, 'error'), ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda m: monitor.metrics.fetchMetric('loading', m, 'PostgreSQL', self.connectiondata, 1000,
                                                                1010, self.folder), metrics))
        self.assertEqual({gap['metric'] for gap in self.lines()}, set(metrics))
        self.assertEqual(len(self.lines()), 40)

    def test_not_writable_or_not_valid(self):
        gap = {'query': '1', 'connection': 'A', 'metric': 'm', 'status': 'failed', 'error': ''}
        with self.assertLogs('dbmsbenchmarker.monitor', 'WARNING'):
            monitor.record_gap(os.path.join(self.folder, 'no folder'), gap)
        with open(os.path.join(self.folder, monitor.GAPS_FILE), 'w', encoding='utf-8', newline='\n') as file:
            file.write('{"query": "1", "conn\n[1]\n{}\n' + json.dumps(gap) + '\n')
        with self.assertLogs('dbmsbenchmarker.monitor', 'WARNING') as logs:
            self.assertEqual(list(monitor.read_gaps(self.folder).values()), [gap])
        self.assertEqual(len(logs.output), 3)

    def test_documented(self):
        self.fetch_metric(FakePrometheus({}))
        page = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'docs',
                            f'Format-Protocol-{formats.PROTOCOL_FORMAT}.md')
        with open(page, encoding='utf-8') as file:
            text = file.read()
        section = text.split(f'## {monitor.GAPS_FILE}')[1]
        for field in [*self.lines()[0], 'missing', 'failed', 'complete']:
            self.assertIn(f'`{field}`', section)


class EvaluationJsonTest(unittest.TestCase):
    """evaluation.json is valid JSON; null is read as NaN."""

    def tearDown(self):
        evaluator.evaluator.evaluation = {}

    def test_finite_or_none(self):
        evaluation = {'a': [1.0, float('nan'), (2.0, float('inf'))], 'b': {'c': -float('inf'), 'd': 'x', 'e': None, 'f': 3}}
        self.assertEqual(evaluator.finite_or_none(evaluation),
                         {'a': [1.0, None, [2.0, None]], 'b': {'c': None, 'd': 'x', 'e': None, 'f': 3}})

    def test_written_without_nan(self):
        df = pd.DataFrame([[1.0, np.nan, 3.0], [np.nan, np.nan, np.nan]], index=['A', 'B'])
        evaluation = {'query': {'1': {'hardwaremetrics': {'memory': df.T.to_dict()}}},
                      'general': {'loadingmetrics': {'memory': df.T.to_dict()}}}
        text = json.dumps(evaluator.finite_or_none(evaluation), allow_nan=False)

        def no_constant(name):
            raise ValueError(name)
        loaded = json.loads(text, parse_constant=no_constant)
        # the readers give the same dataframe as from the evaluation in memory
        evaluator.evaluator.evaluation = loaded
        from_file = evaluator.dfMonitoringQ(1, 'memory')
        evaluator.evaluator.evaluation = evaluation
        from_memory = evaluator.dfMonitoringQ(1, 'memory')
        pd.testing.assert_frame_equal(from_file, from_memory)
        self.assertEqual(from_file.dtypes.tolist(), [float] * 3)
        # JSON keys are strings, the seconds as well: compare the values
        np.testing.assert_array_equal(evaluator.dfLoadingMetric(loaded, 'memory').to_numpy(),
                                      evaluator.dfLoadingMetric(evaluation, 'memory').to_numpy())
        self.assertEqual(evaluator.dfLoadingMetric(loaded, 'memory').dtypes.tolist(), [float] * 3)


def make_inspector(extend):
    """An inspector without a result folder; ``extend`` maps connection to its monitoring extension (None: not set)."""
    evaluate = inspector.inspector.__new__(inspector.inspector)
    evaluate.benchmarks = types.SimpleNamespace(dbms={
        c: types.SimpleNamespace(connectiondata={'monitoring': {'extend': e}} if e is not None else {})
        for c, e in extend.items()})
    return evaluate


class CleanMonitoringGapsTest(unittest.TestCase):
    """dfCleanMonitoring() with rows without values, gaps and an extension per connection."""

    def test_row_without_values(self):
        df = pd.DataFrame([[float(i) for i in range(8)], [np.nan] * 8], index=['A', 'B'])
        result = make_inspector({'A': 2, 'B': 2}).dfCleanMonitoring(df)
        self.assertEqual(list(result.columns), list(range(2, 6)))
        self.assertEqual(result.loc['A'].tolist(), [2., 3., 4., 5.])
        self.assertTrue(result.loc['B'].isna().all())

    def test_extension_per_connection(self):
        df = pd.DataFrame([[float(i) for i in range(8)], [10. + i for i in range(8)]], index=['A', 'B'])
        result = make_inspector({'A': 1, 'B': 2}).dfCleanMonitoring(df)
        self.assertEqual(list(result.columns), list(range(1, 7)))
        self.assertEqual(result.loc['A'].tolist(), [1., 2., 3., 4., 5., 6.])
        self.assertEqual(result.loc['B'].tolist()[1:5], [12., 13., 14., 15.])
        self.assertTrue(np.isnan(result.loc['B', 1]) and np.isnan(result.loc['B', 6]))

    def test_gap_in_the_middle_stays(self):
        values = [1., 2., np.nan, np.nan, 5., 6., 7., 8.]
        df = pd.DataFrame([values], index=['A'])
        result = make_inspector({'A': 1}).dfCleanMonitoring(df)
        self.assertEqual(list(result.columns), list(range(1, 7)))
        self.assertEqual(result.loc['A'].isna().tolist(), [False, True, True, False, False, False])

    def test_warmup_columns_do_not_start_at_0(self):
        # get_hardware_metrics() with warmup: the columns are labelled from the first run kept
        df = pd.DataFrame([[float(i) for i in range(8)]], index=['A'], columns=range(3, 11))
        result = make_inspector({'A': 2}).dfCleanMonitoring(df)
        self.assertEqual(list(result.columns), list(range(5, 9)))
        self.assertEqual(result.loc['A'].tolist(), [2., 3., 4., 5.])


if __name__ == '__main__':
    unittest.main()
