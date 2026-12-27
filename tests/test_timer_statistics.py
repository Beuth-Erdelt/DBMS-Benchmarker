"""
evaluator.TimerStatistics computes the statistics of all queries together (issue #353). The inspector must return
the same as with one call of evaluator.addStatistics() per query and timer, also with failed queries, missing runs
and different numbers of runs.

Run from the repository root: python -m unittest tests.test_timer_statistics
"""
import unittest
from types import SimpleNamespace
from unittest import mock

import numpy as np
import pandas as pd

from dbmsbenchmarker import evaluator, inspector

# per query and connection the times of the runs; 0 is a failed run, None a run without a time
TIMES = {
    1: {'A': [30.0, 10.0, 20.0], 'B': [5.0, 7.0, 6.0], 'C': [8.0, 8.0, 8.0]},
    2: {'A': [1.5, 0.0, 2.5], 'B': [4.0, 5.0, 6.0], 'C': [9.0, None, 7.0]},
    3: {'A': [3.0], 'C': [2.0]},
    4: {'A': [2.0, 4.0, 8.0], 'B': [1.0, 1.0, 1.0], 'C': [0.3, 0.1, 0.2]},
    # every run misses at one of the connections
    5: {'A': [0.0, 2.0], 'B': [3.0, 0.0], 'C': [4.0, 5.0]},
}
FAILED_QUERY = 6
FILTERS = [[], ['A', 'B'], ['C'], ['unknown']]


def evaluation_of(times):
    """An evaluation with two timers, and a query without measures and one whose table is empty."""
    queries = {}
    for query, connections in times.items():
        queries[str(query)] = {'benchmarks': {
            timer: {'benchmarks': {name: {str(i + 1): value if value is None else value * factor
                                          for i, value in enumerate(runs)}
                                   for name, runs in connections.items()}}
            for timer, factor in [('run', 1.0), ('execution', 0.7)]}}
    queries[str(FAILED_QUERY)] = {'config': {}}
    queries['7'] = {'benchmarks': {'run': {'benchmarks': {}}, 'execution': {'benchmarks': {}}}}
    return {'query': queries}


def statistics_per_query(evaluation, query, timer, connections):
    """The statistics by one call of addStatistics(), as the inspector computed them before."""
    df = evaluator.dfSubRows(evaluator.dfMeasuresQ(query, timer, evaluation=evaluation), connections)
    return evaluator.addStatistics(df, drop_nan=False, drop_measures=True)


def inspector_of(evaluation, successful):
    """An inspector of the evaluation without a result folder."""
    evaluate = inspector.inspector.__new__(inspector.inspector)
    evaluate.e = SimpleNamespace(evaluation=evaluation)
    evaluate.benchmarks = SimpleNamespace(timers=[SimpleNamespace(name='run')])
    evaluate.get_experiment_queries_successful = lambda dbms_filter=(): [[query - 1 for query in successful]]
    return evaluate


class TimerStatisticsTest(unittest.TestCase):

    def test_same_as_one_call_per_query(self):
        evaluation = evaluation_of(TIMES)
        statistics = evaluator.TimerStatistics(evaluation)
        for query in TIMES:
            for timer in ('run', 'execution'):
                for connections in FILTERS:
                    with self.subTest(query=query, timer=timer, connections=connections):
                        expected = statistics_per_query(evaluation, query, timer, connections)
                        found = statistics.of_query(query, timer, connections)
                        self.assertEqual(found.empty, expected.empty)
                        if not expected.empty:
                            pd.testing.assert_frame_equal(found, expected, rtol=1e-12, atol=0)

    def test_queries_without_measures(self):
        statistics = evaluator.TimerStatistics(evaluation_of(TIMES))
        self.assertTrue(statistics.of_query(FAILED_QUERY, 'run').empty)
        self.assertTrue(statistics.of_query(7, 'run').empty)
        self.assertTrue(evaluator.TimerStatistics({'query': {}}).of_query(1, 'run').empty)

    def test_geo_uses_the_values_of_each_connection(self):
        # run 2 misses at A only, B keeps it (issue #354)
        statistics = evaluator.TimerStatistics(evaluation_of({2: {'A': [1.0, 0.0, 4.0], 'B': [2.0, 9.0, 8.0]}}))
        self.assertAlmostEqual(statistics.of_query(2, 'run').loc['A', 'Geo'], 2.0)
        self.assertAlmostEqual(statistics.of_query(2, 'run').loc['B', 'Geo'], 144 ** (1 / 3))
        # the same without A
        self.assertAlmostEqual(statistics.of_query(2, 'run', ['B']).loc['B', 'Geo'], 144 ** (1 / 3))

    def test_result_can_be_changed(self):
        statistics = evaluator.TimerStatistics(evaluation_of(TIMES))
        statistics.of_query(1, 'run').loc['A', 'Mean'] = np.nan
        self.assertEqual(statistics.of_query(1, 'run').loc['A', 'Mean'], 20.0)


class InspectorStatisticsTest(unittest.TestCase):

    def setUp(self):
        self.evaluation = evaluation_of(TIMES)
        self.evaluate = inspector_of(self.evaluation, successful=[1, 2, 4])

    def test_measures_and_statistics(self):
        for kind in ('timer', 'latency'):
            for base in ('Mean', 'Median', ''):
                with self.subTest(kind=kind, base=base):
                    measures, found = self.evaluate.get_measures_and_statistics(2, type=kind, factor_base=base)
                    expected = statistics_per_query(self.evaluation, 2, 'run', [])
                    if base:
                        expected = evaluator.addFactor(expected, base)
                    pd.testing.assert_frame_equal(found, expected, rtol=1e-12, atol=0)
                    self.assertEqual(measures.shape, (3, 3))

    def test_aggregated_query_statistics(self):
        df = self.evaluate.get_aggregated_query_statistics(name='run', query_aggregate='Median')
        # in the order of the factor at the first query
        self.assertEqual(list(df.index), ['B', 'C', 'A'])
        self.assertEqual(df.index.name, 'DBMS')
        self.assertEqual(list(df.columns), ['Q1', 'Q2', 'Q4'])
        self.assertEqual(df.loc['A'].tolist(), [20.0, 2.0, 4.0])
        df = self.evaluate.get_aggregated_query_statistics(name='run', query_aggregate='factor')
        self.assertEqual(df['Q1'].tolist(), [1.0, 1.3333, 3.3333])
        self.assertEqual(df['Q4'].tolist(), [5.0, 1.0, 23.3333])

    def test_total_geo_uses_the_values_of_each_connection(self):
        # B has no time at query 2, A keeps its time (issue #354)
        evaluate = inspector_of(evaluation_of({1: {'A': [2.0], 'B': [3.0]}, 2: {'A': [8.0], 'B': [0.0]}}), [1, 2])
        for base in ('Mean', 'Median'):
            df = evaluate.get_aggregated_experiment_statistics(query_aggregate=base, total_aggregate='Geo')
            self.assertAlmostEqual(df.loc['A', 'total_timer_run'], 4.0)
            self.assertAlmostEqual(df.loc['B', 'total_timer_run'], 3.0)

    def test_only_connections_present_at_every_query(self):
        evaluate = inspector_of(self.evaluation, successful=[1, 3])
        self.assertEqual(list(evaluate.get_aggregated_query_statistics(query_aggregate='Mean').index), ['C', 'A'])

    def test_no_or_failed_query(self):
        self.assertIsNone(inspector_of(self.evaluation, []).get_aggregated_query_statistics())
        self.assertTrue(inspector_of(self.evaluation, [1, FAILED_QUERY]).get_aggregated_query_statistics().empty)

    def test_warmup_is_left_out(self):
        _, df = self.evaluate.get_measures_and_statistics(1, warmup=1)
        self.assertEqual(df.loc['A', 'Mean'], 15.0)
        df = self.evaluate.get_aggregated_query_statistics(warmup=1, query_aggregate='Mean')
        self.assertEqual(df.loc['A', 'Q1'], 15.0)

    def test_computed_once_per_experiment(self):
        with mock.patch.object(evaluator, 'TimerStatistics', wraps=evaluator.TimerStatistics) as computed:
            self.evaluate.get_aggregated_query_statistics(query_aggregate='Mean')
            self.evaluate.get_measures_and_statistics(1)
            self.assertEqual(computed.call_count, 1)
            # another experiment is loaded
            self.evaluate.e = SimpleNamespace(evaluation=evaluation_of({1: {'A': [7.0]}}))
            self.assertEqual(self.evaluate.get_measures_and_statistics(1)[1].loc['A', 'Mean'], 7.0)
            self.assertEqual(computed.call_count, 2)


if __name__ == '__main__':
    unittest.main()
