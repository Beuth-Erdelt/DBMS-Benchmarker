"""
Factors of a timer per query and connection, also when a query has no results.

Run from the repository root: python -m unittest tests.test_timer_factors
"""
import unittest

from dbmsbenchmarker import tools

TIMES = {'A': [1.0, 3.0], 'B': [4.0, 4.0]}
WITH_RESULTS = {'config': {'active': True}, 'benchmarks': {'execution': {}}}
# e.g. a query that failed on every connection
WITHOUT_RESULTS = {'config': {'active': True}}


def timer_of(*times):
    """A timer with the times of the queries, one dict (connection to list of runs) per query."""
    timer = tools.timer('execution')
    timer.times = list(times)
    timer.stats = [{c: tools.timer.getStats(runs) for c, runs in query.items()} for query in times]
    return timer


class TimerFactorsTest(unittest.TestCase):

    def setUp(self):
        self.anonymizer = tools.dbms.anonymizer
        tools.dbms.anonymizer = {'A': 'A', 'B': 'B'}

    def tearDown(self):
        tools.dbms.anonymizer = self.anonymizer

    def factors(self, *queries):
        evaluation = {'dbms': {'A': {}, 'B': {}}, 'query': {str(i + 1): q for i, q in enumerate(queries)}}
        timer = timer_of(*[TIMES if q is WITH_RESULTS else {} for q in queries])
        return tools.dataframehelper.evaluateTimerfactorsToDataFrame(evaluation, timer)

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

    def test_same_as_the_table_of_statistics(self):
        """The factors the full evaluation stores, also with failed runs and connections without times."""
        connections = {'A': [1.0, 0.0, 5.0], 'B': [2.0, 2.5, 9.0], 'C': [0.0, 0.0, 0.0], 'D': [None, 7.0, 3.0]}
        timer = timer_of(connections, {'C': [0.0]}, {})
        for factor in ('mean', 'median'):
            with self.subTest(factor=factor):
                names = {c: c for c in connections}
                expected = tools.dataframehelper.addFactor(timer.statsToDataFrame(1), factor, names)['factor'].to_dict()
                self.assertEqual(timer.factors(1, factor), expected)
                self.assertNotIn('C', expected)
        self.assertEqual((timer.factors(2), timer.factors(3)), ({}, {}))


if __name__ == '__main__':
    unittest.main()
