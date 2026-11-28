"""
evaluator.dfHardware(): hardware averages and host system per connection, with pandas 2 and 3.

Run from the repository root: python -m unittest tests.test_evaluator_hardware
"""
import unittest

from dbmsbenchmarker import evaluator, tools


class DfHardwareTest(unittest.TestCase):

    def setUp(self):
        self.evaluation = evaluator.evaluator.evaluation
        self.anonymizer = tools.dbms.anonymizer
        tools.dbms.anonymizer = {'A': 'A', 'B': 'B'}
        host = {'host': 'h', 'CPU': 'c', 'GPU': '', 'RAM': 1, 'Cores': 4, 'disk': 100}
        evaluator.evaluator.evaluation = {'dbms': {
            'A': {'hardwaremetrics': {'total_cpu_util': 10.0, 'total_gpu_util': float('nan')}, 'hostsystem': dict(host)},
            'B': {'hardwaremetrics': {'total_cpu_util': 30.0, 'total_gpu_util': 5.0}, 'hostsystem': dict(host, disk=200)},
        }}

    def tearDown(self):
        evaluator.evaluator.evaluation = self.evaluation
        tools.dbms.anonymizer = self.anonymizer

    def test_one_row_per_connection_missing_values_are_0(self):
        df = evaluator.dfHardware()
        self.assertEqual(list(df.index), ['A', 'B'])
        self.assertEqual(sorted(df.columns), ['disk', 'total_cpu_util', 'total_gpu_util'])
        self.assertEqual(df.loc['B', 'total_cpu_util'], 30.0)
        self.assertEqual(df.loc['A', 'total_gpu_util'], 0.0)
        self.assertEqual(df.loc['B', 'disk'], 200.0)


if __name__ == '__main__':
    unittest.main()
