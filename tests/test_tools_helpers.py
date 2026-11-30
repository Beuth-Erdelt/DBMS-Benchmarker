"""
Helpers of dbmsbenchmarker/tools.py, as their docstrings describe them.

Run from the repository root: python -m unittest tests.test_tools_helpers
"""
import math
import unittest

import pandas as pd

from dbmsbenchmarker import tools


class AnonymizeTest(unittest.TestCase):

    def setUp(self):
        self.anonymizer = tools.dbms.anonymizer
        tools.dbms.anonymizer = {'PostgreSQL': 'DBMS A', 'MySQL': 'DBMS B'}

    def tearDown(self):
        tools.dbms.anonymizer = self.anonymizer

    def test_list_keeps_unknown_names(self):
        self.assertEqual(tools.anonymize_dbms(['PostgreSQL', 'Other']), ['DBMS A', 'Other'])

    def test_dict_and_single_name(self):
        self.assertEqual(tools.anonymize_dbms({'MySQL': 1}), {'DBMS B': 1})
        self.assertEqual(tools.anonymize_dbms('PostgreSQL'), 'DBMS A')
        with self.assertRaises(KeyError):
            tools.anonymize_dict({'Other': 1})

    def test_dataframe_in_place(self):
        by_rows = pd.DataFrame({'x': [1, 2]}, index=['PostgreSQL', 'MySQL'])
        self.assertIs(tools.anonymize_dbms(by_rows), by_rows)
        self.assertEqual(list(by_rows.index), ['DBMS A', 'DBMS B'])
        by_columns = pd.DataFrame({'PostgreSQL': [1], 'MySQL': [2]})
        tools.anonymize_dataframe(by_columns)
        self.assertEqual(list(by_columns.columns), ['DBMS A', 'DBMS B'])


class HelpersTest(unittest.TestCase):

    def test_join_dicts_recursive_without_changing_d1(self):
        d1 = {'a': {'x': 1, 'y': 2}, 'b': 1}
        result = tools.joinDicts(d1, {'a': {'y': 3}, 'c': 4})
        self.assertEqual(result, {'a': {'x': 1, 'y': 3}, 'b': 1, 'c': 4})
        self.assertEqual(d1, {'a': {'x': 1, 'y': 2}, 'b': 1})

    def test_natural_sort(self):
        self.assertEqual(tools.natural_sort(['pod-10', 'pod-2', 'Pod-1']), ['Pod-1', 'pod-2', 'pod-10'])

    def test_sort_keys_numbers_before_texts(self):
        self.assertEqual(tools.convert_to_rounded_float('3.14159'), (0, 3.14))
        self.assertEqual(tools.convert_to_rounded_float('abc'), (1, 'abc'))
        rows = [['b', 2.0], [1.004, 'x'], ['a', 1]]
        self.assertEqual(sorted(rows, key=tools.sort_key_rounded), [[1.004, 'x'], ['a', 1], ['b', 2.0]])

    def test_merge_keeps_rows_present_in_all(self):
        df1 = pd.DataFrame({'x': [1, 2]}, index=['A', 'B'])
        df2 = pd.DataFrame({'y': [3]}, index=['B'])
        merged = tools.dataframehelper.merge(df1, df2)
        self.assertEqual(merged.values.tolist(), [[2, 3]])
        self.assertEqual(list(merged.index), ['B'])

    def test_collect(self):
        df = pd.DataFrame({'Mean': [1.0, 2.0], 'Max': [3.0, 4.0]}, index=['A', 'B'])
        collected = tools.dataframehelper.collect(df, 'Mean', 'Q1')
        collected = tools.dataframehelper.collect(df, 'Max', 'Q2', collected)
        self.assertEqual(list(collected.columns), ['Q1', 'Q2'])
        self.assertIs(tools.dataframehelper.collect(df, 'missing', 'Q3', collected), collected)
        self.assertTrue(tools.dataframehelper.collect(df, 'missing', 'Q3').empty)


class EvaluationTablesTest(unittest.TestCase):
    """Tables of an evaluation: one row per active query, one column per connection."""

    def setUp(self):
        self.anonymizer = tools.dbms.anonymizer
        tools.dbms.anonymizer = {'A': 'A', 'B': 'B'}
        self.evaluation = {'dbms': {'A': {}, 'B': {}}, 'query': {
            '1': {'active': True, 'config': {'active': True},
                  'dbms': {'A': {'received_size_byte': 100}, 'B': {'received_size_byte': 300, 'error': 'x'}}},
            '2': {'active': True, 'config': {'active': True},
                  'dbms': {'A': {'received_size_byte': 0}, 'B': {'received_size_byte': 50}}},
            '3': {'active': False, 'config': {'active': False}, 'dbms': {}},
        }}

    def tearDown(self):
        tools.dbms.anonymizer = self.anonymizer

    def test_resultsizes(self):
        df = tools.dataframehelper.evaluateResultsizeToDataFrame(self.evaluation)
        self.assertEqual((list(df.index), list(df.columns)), (['Q1', 'Q2'], ['A', 'B']))
        self.assertEqual(df.loc['Q1', 'B'], 300)
        normalized = tools.dataframehelper.evaluateNormalizedResultsizeToDataFrame(self.evaluation)
        self.assertEqual(normalized.loc['Q1', 'B'], 3.0)
        self.assertTrue(math.isnan(normalized.loc['Q2', 'A']))

    def test_errors(self):
        df = tools.dataframehelper.evaluateErrorsToDataFrame(self.evaluation)
        self.assertEqual(df.values.tolist(), [[False, True], [False, False]])


if __name__ == '__main__':
    unittest.main()
