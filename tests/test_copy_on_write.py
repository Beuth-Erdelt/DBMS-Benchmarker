"""
Tests that the dataframe code gives the same results with pandas 2 and pandas 3.

pandas 3 uses copy-on-write: a row or column taken out of a dataframe, or its transpose,
is a copy, and assigning into it no longer changes the dataframe. pandas 2 behaves the
same with ``pd.options.mode.copy_on_write = "warn"``, except that it warns. These tests run
the code that the evaluation of the recorded result folder does not reach, mainly the
monitoring, and fail on such a warning (pandas 2) or ChainedAssignmentError (pandas 3).

Run from the repository root: python -m unittest discover tests
"""
import types
import unittest
import warnings

import numpy as np
import pandas as pd

from dbmsbenchmarker import inspector, monitor

PANDAS_2 = pd.__version__.startswith('2.')


class CopyOnWriteTest(unittest.TestCase):
    """Copy-on-write warnings are errors; pandas 2 runs in warn mode."""

    def setUp(self):
        if PANDAS_2:
            self.mode = pd.options.mode.copy_on_write
            pd.options.mode.copy_on_write = 'warn'
        catcher = warnings.catch_warnings()
        catcher.__enter__()
        self.addCleanup(catcher.__exit__, None, None, None)
        # pandas 2: "Setting a value on a view", "ChainedAssignmentError" as FutureWarning
        warnings.filterwarnings('error', message='.*(view|[Cc]hained).*', category=FutureWarning)
        warnings.filterwarnings('error', category=getattr(pd.errors, 'ChainedAssignmentError', Warning))

    def tearDown(self):
        if PANDAS_2:
            pd.options.mode.copy_on_write = self.mode


def make_inspector(extend):
    """An inspector without a result folder; its connections A and B have the monitoring extension ``extend``."""
    evaluate = inspector.inspector.__new__(inspector.inspector)
    connectiondata = {'monitoring': {'extend': extend}} if extend is not None else {}
    connection = types.SimpleNamespace(connectiondata=connectiondata)
    evaluate.benchmarks = types.SimpleNamespace(dbms={'A': connection, 'B': connection})
    return evaluate


class CleanMonitoringTest(CopyOnWriteTest):
    """dfCleanMonitoring() leaves out the extension interval of the monitoring."""

    def measures(self):
        # B has no monitoring in the last two seconds
        return pd.DataFrame([[float(i) for i in range(10)],
                             [10. + i for i in range(8)] + [np.nan, np.nan]], index=['A', 'B'])

    def test_extension_interval_is_left_out(self):
        result = make_inspector(2).dfCleanMonitoring(self.measures())
        self.assertEqual(list(result.columns), list(range(2, 8)))
        self.assertEqual(result.loc['A'].tolist(), [2., 3., 4., 5., 6., 7.])
        # the last two seconds of B's own monitoring are left out as well
        self.assertEqual(result.loc['B'].tolist()[:4], [12., 13., 14., 15.])
        self.assertTrue(result.loc['B'].iloc[4:].isna().all(), msg=f'\n{result}')

    def test_without_extension_nothing_is_left_out(self):
        for extend in [0, None]:
            with self.subTest(extend=extend):
                measures = self.measures()
                result = make_inspector(extend).dfCleanMonitoring(measures)
                pd.testing.assert_frame_equal(result, measures)

    def test_input_is_not_changed(self):
        measures = self.measures()
        make_inspector(2).dfCleanMonitoring(measures)
        pd.testing.assert_frame_equal(measures, self.measures())

    def test_statistics_without_extension_interval(self):
        result = make_inspector(2).dfCleanMonitoring(self.measures())
        # mean of 12..15, not of 12..17
        self.assertEqual(result.loc['B'].mean(), 13.5)


class RollingDifferenceTest(CopyOnWriteTest):
    """measures_rolling_difference() turns counters into rates."""

    def test_difference_per_column(self):
        measures = pd.DataFrame([[1., 3., 6., 10.], [2., 2., 4., 8.]], index=['A', 'B'])
        result = make_inspector(None).measures_rolling_difference(measures)
        self.assertEqual(result.values.tolist(), [[0., 2., 3., 4.], [0., 0., 2., 4.]])

    def test_difference_over_periods(self):
        measures = pd.DataFrame([[1., 3., 6., 10.], [2., 2., 4., 8.]], index=['A', 'B'])
        result = make_inspector(None).measures_rolling_difference(measures, periods=2)
        self.assertEqual(result.values.tolist(), [[0., 0., 2.5, 3.5], [0., 0., 1., 3.]])


class AggregatedByConnectionTest(CopyOnWriteTest):
    """get_aggregated_by_connection() aggregates rows, for all connections or per group."""

    def test_all_connections_and_groups(self):
        df = pd.DataFrame({'x': [1., 2., 3.], 'y': [4., 5., 6.]}, index=['A', 'B', 'C'])
        evaluate = make_inspector(None)
        result = evaluate.get_aggregated_by_connection(df)
        self.assertEqual(result.loc['Mean'].tolist(), [2., 5.])
        result = evaluate.get_aggregated_by_connection(df, {'g': ['A', 'B']})
        self.assertEqual(result.loc['g'].tolist(), [1.5, 4.5])

    def test_no_values(self):
        # 0 counts as missing, e.g. the loading time of an experiment without loading
        df = pd.DataFrame({'load_ms': [0., 0.]}, index=['A', 'B'])
        evaluate = make_inspector(None)
        result = evaluate.get_aggregated_by_connection(df)
        self.assertEqual(list(result.index), ['Mean'])
        self.assertTrue(np.isnan(result.loc['Mean', 'load_ms']))
        result = evaluate.get_aggregated_by_connection(df, {'g': ['A', 'B']}, connection_aggregate='Max')
        self.assertTrue(np.isnan(result.loc['g', 'load_ms']))


class MetricsToDataframeTest(CopyOnWriteTest):
    """metricsToDataframe() converts the values Prometheus returns: seconds from 0, floats."""

    def test_conversion(self):
        df = monitor.metrics.metricsToDataframe({'title': 'CPU'}, [[1700000010, '1.5'], [1700000015, '2.5'],
                                                                   [1700000020, 'NaN']])
        self.assertEqual(df.index.tolist(), [0, 5, 10])
        self.assertEqual(df['CPU'].tolist()[:2], [1.5, 2.5])
        self.assertTrue(np.isnan(df['CPU'].iloc[2]))
        self.assertEqual(df['CPU'].dtype, float)


if __name__ == '__main__':
    unittest.main()
