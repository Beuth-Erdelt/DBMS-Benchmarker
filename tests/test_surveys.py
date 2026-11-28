"""
Surveys of monitoring and host data: one row per connection, one column per metric,
followed by statistics rows of each metric across the connections.

The inspector returns them with get_survey_monitoring() and get_survey_hostdata(),
computed by tools.dataframehelper from evaluation.json.

Run from the repository root: python -m unittest tests.test_surveys
"""
import unittest

from dbmsbenchmarker import tools

STATISTICS = ['n', 'Mean', 'Std Dev', 'cv [%]', 'Median', 'iqr', 'qcod [%]', 'Min', 'Max']


class SurveyTest(unittest.TestCase):

    def setUp(self):
        # load_experiment() fills the anonymizer with every connection
        self.anonymizer = tools.dbms.anonymizer
        tools.dbms.anonymizer = {'A': 'A', 'B': 'B'}

    def tearDown(self):
        tools.dbms.anonymizer = self.anonymizer

    def test_monitoring(self):
        evaluation = {'dbms': {
            'A': {'hardwaremetrics': {'total_cpu_util': 10.0, 'total_cpu_memory': 2.0}},
            'B': {'hardwaremetrics': {'total_cpu_util': 30.0, 'total_cpu_memory': 4.0}},
        }}
        df = tools.dataframehelper.evaluateMonitoringToDataFrame(evaluation)
        self.assertEqual(list(df.index), ['A', 'B'] + STATISTICS)
        self.assertEqual(list(df.columns), ['total_cpu_util', 'total_cpu_memory'])
        self.assertEqual(df.loc['A', 'total_cpu_util'], 10.0)
        self.assertEqual(df.loc['n', 'total_cpu_util'], 2)
        self.assertEqual(df.loc['Mean', 'total_cpu_util'], 20.0)
        self.assertEqual(df.loc['Mean', 'total_cpu_memory'], 3.0)
        self.assertAlmostEqual(df.loc['Std Dev', 'total_cpu_util'], 14.142135623730951)
        self.assertEqual(df.loc['Max', 'total_cpu_memory'], 4.0)

    def test_monitoring_without_metrics(self):
        df = tools.dataframehelper.evaluateMonitoringToDataFrame({'dbms': {'A': {}, 'B': {}}})
        self.assertTrue(df.empty)

    def test_hostdata(self):
        def connection(cores, ram):
            return {
                'hostsystem': {'host': 'h', 'CPU': 'c', 'GPU': '', 'Cores': cores, 'RAM': ram * 1024 * 1024},
                'prices': {'benchmark_usd': 0.5},
                'times': {'benchmark_ms': 2000.0, 'load_ms': 1000.0},
            }
        evaluation = {'dbms': {'A': connection(4, 16), 'B': connection(8, 32)}}
        df = tools.dataframehelper.evaluateHostToDataFrame(evaluation)
        self.assertEqual(list(df.index), ['A', 'B'] + STATISTICS)
        self.assertEqual(df.loc['B', 'RAM'], 32.0)
        self.assertEqual(df.loc['A', 'benchmark_time_s'], 2.0)
        self.assertEqual(df.loc['A', 'total_time_s'], 3.0)
        self.assertEqual(df.loc['Mean', 'Cores'], 6.0)

    def test_deprecated_name(self):
        self.assertIs(tools.dataframehelper.DEPRECATED_addStatistics, tools.dataframehelper.addStatistics)


if __name__ == '__main__':
    unittest.main()
