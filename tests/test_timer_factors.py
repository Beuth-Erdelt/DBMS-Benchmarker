"""
Factors of a timer per query and connection, also when a query has no results.

Run from the repository root: python -m unittest tests.test_timer_factors
"""
import unittest
from types import SimpleNamespace

from dbmsbenchmarker import tools

STATISTICS = {'A': {'factor': 1.0}, 'B': {'factor': 2.0}}
WITH_RESULTS = {'config': {'active': True}, 'benchmarks': {'execution': {'statistics': STATISTICS}}}
# e.g. a query that failed on every connection
WITHOUT_RESULTS = {'config': {'active': True}}
TIMER = SimpleNamespace(name='execution')


class TimerFactorsTest(unittest.TestCase):

    def setUp(self):
        self.anonymizer = tools.dbms.anonymizer
        tools.dbms.anonymizer = {'A': 'A', 'B': 'B'}

    def tearDown(self):
        tools.dbms.anonymizer = self.anonymizer

    def factors(self, *queries):
        evaluation = {'dbms': {'A': {}, 'B': {}}, 'query': {str(i + 1): q for i, q in enumerate(queries)}}
        return tools.dataframehelper.evaluateTimerfactorsToDataFrame(evaluation, TIMER)

    def test_one_row_per_query(self):
        df = self.factors(WITH_RESULTS, WITHOUT_RESULTS, WITH_RESULTS)
        self.assertEqual(list(df.index), ['Q1', 'Q2', 'Q3'])
        self.assertEqual(df.loc['Q3'].tolist(), [1.0, 2.0])
        self.assertTrue(df.loc['Q2'].isna().all())

    def test_first_query_without_results(self):
        df = self.factors(WITHOUT_RESULTS, WITH_RESULTS)
        self.assertEqual(list(df.index), ['Q1', 'Q2'])
        self.assertTrue(df.loc['Q1'].isna().all())
        self.assertEqual(df.loc['Q2'].tolist(), [1.0, 2.0])


if __name__ == '__main__':
    unittest.main()
