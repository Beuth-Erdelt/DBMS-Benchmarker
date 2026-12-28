"""
Statistics and factors of measures, as the docstrings of evaluator.addStatistics(),
evaluator.geometric_means_of_columns() and evaluator.addFactor() describe them.

Run from the repository root: python -m unittest tests.test_evaluator_statistics
"""
import math
import unittest

import numpy as np
import pandas as pd

from dbmsbenchmarker import evaluator


class AddStatisticsTest(unittest.TestCase):

    def test_statistics_per_connection(self):
        measures = pd.DataFrame([[1.0, 2.0, 3.0], [2.0, 4.0, 6.0]], index=['A', 'B'])
        df = evaluator.addStatistics(measures, drop_measures=True)
        self.assertEqual(list(df.index), ['A', 'B'])
        self.assertEqual(list(df.columns), ['n', 'Mean', 'Std Dev', 'cv [%]', 'Median', 'iqr', 'qcod [%]', 'Min', 'Max',
                                            'Range', 'Geo', '1st', 'Last', 'Sum', 'P25', 'P75', 'P90', 'P95'])
        self.assertEqual(df.loc['A', 'n'], 3)
        self.assertEqual(df.loc['B', 'Mean'], 4.0)
        # population standard deviation
        self.assertAlmostEqual(df.loc['A', 'Std Dev'], math.sqrt(2 / 3))
        self.assertAlmostEqual(df.loc['A', 'Geo'], 6 ** (1 / 3))
        self.assertEqual(df.loc['B', 'Range'], 4.0)

    def test_measures_are_kept_unless_dropped(self):
        measures = pd.DataFrame([[1.0, 2.0]], index=['A'])
        self.assertEqual(list(evaluator.addStatistics(measures).columns[:2]), [0, 1])

    def test_a_missing_value_drops_the_run_for_all_connections(self):
        # 0 counts as missing: run 1 of B has no value, so run 1 is left out for A as well
        measures = pd.DataFrame([[1.0, 100.0, 3.0], [2.0, 0.0, 6.0]], index=['A', 'B'])
        df = evaluator.addStatistics(measures, drop_measures=True)
        self.assertEqual(df.loc['A', 'n'], 2)
        self.assertEqual(df.loc['A', 'Max'], 3.0)
        # without drop_nan the run stays, the 0 is not counted
        df = evaluator.addStatistics(measures, drop_nan=False, drop_measures=True)
        self.assertEqual((df.loc['A', 'n'], df.loc['B', 'n']), (3, 2))

    def test_geo_uses_the_values_of_each_connection(self):
        # B misses run 1, C all runs (issue #354)
        measures = pd.DataFrame([[1.0, 9.0, 3.0], [2.0, 0.0, 8.0], [0.0, np.nan, 0.0]], index=['A', 'B', 'C'])
        df = evaluator.addStatistics(measures, drop_nan=False, drop_measures=True)
        self.assertAlmostEqual(df.loc['A', 'Geo'], 3.0)
        self.assertAlmostEqual(df.loc['B', 'Geo'], 4.0)
        self.assertTrue(np.isnan(df.loc['C', 'Geo']))
        # with drop_nan the run stays left out for all connections
        df = evaluator.addStatistics(measures.loc[['A', 'B']], drop_measures=True)
        self.assertAlmostEqual(df.loc['A', 'Geo'], 3 ** 0.5)

    def test_nothing_left(self):
        self.assertTrue(evaluator.addStatistics(pd.DataFrame([[0.0]], index=['A'])).empty)


class FirstLastTest(unittest.TestCase):
    """1st and Last are the first and last value of each connection, also with missing values (drop_nan=False)."""

    def statistics(self, rows):
        df = pd.DataFrame(rows, index=['A', 'B'])
        return evaluator.addStatistics(df, drop_nan=False, drop_measures=True)

    def test_without_missing_values(self):
        df = self.statistics([[1.0, 2.0, 3.0, 4.0], [5.0, 6.0, 7.0, 8.0]])
        self.assertEqual(df['1st'].tolist(), [1.0, 5.0])
        self.assertEqual(df['Last'].tolist(), [4.0, 8.0])

    def test_missing_value_in_the_middle(self):
        # 0 is a missing value; B misses a run in the middle
        df = self.statistics([[1.0, 2.0, 3.0, 4.0], [5.0, 0.0, 7.0, 8.0]])
        self.assertEqual(df['Last'].tolist(), [4.0, 8.0])

    def test_missing_value_at_the_start(self):
        df = self.statistics([[1.0, 2.0, 3.0, 4.0], [0.0, 6.0, 7.0, 8.0]])
        self.assertEqual(df['1st'].tolist(), [1.0, 6.0])

    def test_missing_value_at_the_end(self):
        df = self.statistics([[1.0, 2.0, 3.0, 4.0], [5.0, 6.0, 7.0, 0.0]])
        self.assertEqual(df['Last'].tolist(), [4.0, 7.0])


class AddFactorTest(unittest.TestCase):

    def test_factor_relative_to_the_smallest_and_sorted(self):
        df = pd.DataFrame({'Mean': [30.0, 10.0, 20.0]}, index=['A', 'B', 'C'])
        df = evaluator.addFactor(df, 'Mean')
        self.assertEqual(list(df.columns), ['factor', 'Mean'])
        self.assertEqual(list(df.index), ['B', 'C', 'A'])
        self.assertEqual(df['factor'].tolist(), [1.0, 2.0, 3.0])

    def test_factor_is_rounded(self):
        df = evaluator.addFactor(pd.DataFrame({'Mean': [3.0, 10.0]}, index=['A', 'B']), 'Mean')
        self.assertEqual(df.loc['B', 'factor'], 3.3333)

    def test_only_zeros(self):
        df = evaluator.addFactor(pd.DataFrame({'Mean': [0.0, 0.0]}, index=['A', 'B']), 'Mean')
        self.assertEqual(df['factor'].tolist(), [1, 1])



class GeometricMeansOfColumnsTest(unittest.TestCase):

    def test_one_value_per_column(self):
        result = evaluator.geometric_means_of_columns(pd.DataFrame({'A': [1.0, 4.0], 'B': [2.0, 8.0]}))
        self.assertEqual(result.tolist(), [2.0, 4.0])

    def test_large_values_do_not_overflow(self):
        result = evaluator.geometric_means_of_columns(pd.DataFrame({'A': [1e200, 1e200, 1e200]}))
        self.assertAlmostEqual(result[0] / 1e200, 1.0)

    def test_nan_zero_or_negative(self):
        df = pd.DataFrame({'A': [5.0, np.nan], 'B': [1.0, 0.0], 'C': [1.0, -1.0], 'D': [3.0, 3.0],
                           'E': [np.nan, np.nan]})
        result = evaluator.geometric_means_of_columns(df)
        self.assertAlmostEqual(result[0], 5.0)
        self.assertEqual(result[1], 0.0)
        self.assertTrue(np.isnan(result[2]))
        self.assertAlmostEqual(result[3], 3.0)
        self.assertTrue(np.isnan(result[4]))

    def test_no_rows(self):
        result = evaluator.geometric_means_of_columns(pd.DataFrame({'A': [], 'B': []}, dtype=float))
        self.assertEqual(len(result), 2)
        self.assertTrue(np.isnan(result).all())


if __name__ == '__main__':
    unittest.main()
