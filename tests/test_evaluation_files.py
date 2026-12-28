"""
The Parquet files of an evaluation (issue #81) hold what the CSV files of the timers and hardware metrics hold, and are
read only if evaluation.json names them.

Run from the repository root: python -m unittest tests.test_evaluation_files
"""
import math
import os
import shutil
import tempfile
import unittest

import pyarrow.parquet as pq

from dbmsbenchmarker import evaluationfiles, tools

NAMED = {'general': {'files': [evaluationfiles.TIMES, evaluationfiles.HARDWARE]}}


def timer_of(name, times):
    timer = tools.timer(name)
    timer.times = times
    return timer


class EvaluationFilesTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-evaluationfiles-')
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

    def test_times(self):
        nan = math.nan
        execution = timer_of('execution', [{'B': [1.5, 0.1 + 0.2], 'A': [0.0, 3.0]}, {'A': [0, 0]}, {'A': [4], 'B': [5.0, 6.0]}, {}])
        connection = timer_of('connection', [{'B': [7.0, None], 'A': [nan, 8.0]}])
        self.assertTrue(evaluationfiles.write_times(self.folder, [execution, connection]))
        times = evaluationfiles.read_times(self.folder, NAMED)
        # query 2 has only failed runs, so it has no CSV file either
        self.assertEqual(list(times), [('execution', 1), ('execution', 3), ('connection', 1)])
        # the order of the connections and all digits stay
        self.assertEqual(list(times['execution', 1].items()), [('B', [1.5, 0.1 + 0.2]), ('A', [0.0, 3.0])])
        # a missing value is NaN as in the CSV files, also if only another connection has the run
        self.assertEqual(str(times['execution', 3]), "{'A': [4.0, nan], 'B': [5.0, 6.0]}")
        self.assertEqual(str(times['connection', 1]), "{'B': [7.0, nan], 'A': [nan, 8.0]}")

    def test_columns(self):
        evaluationfiles.write_times(self.folder, [timer_of('execution', [{'A': [2.0, None]}])])
        self.assertEqual(pq.read_table(f'{self.folder}/{evaluationfiles.TIMES}').to_pylist(), [
            {'timer': 'execution', 'query': 1, 'connection': 'A', 'run': 1, 'ms': 2.0},
            {'timer': 'execution', 'query': 1, 'connection': 'A', 'run': 2, 'ms': None}])
        evaluationfiles.write_hardware(self.folder, {1: {'hardwaremetrics': {'cpu': {'A': {5: 1.0}}}}})
        self.assertEqual(pq.read_table(f'{self.folder}/{evaluationfiles.HARDWARE}').to_pylist(), [
            {'query': 1, 'metric': 'cpu', 'connection': 'A', 'second': 5, 'value': 1.0}])

    def test_hardware(self):
        queries = {1: {'hardwaremetrics': {'cpu': {'B': {0: 1.0, 1: None}, 'A': {0: math.inf, 1: 2.0}}, 'ram': {'A': {0: 3.0}}}},
                   2: {'hardwaremetrics': {'cpu': {'A': {0: 4.0}}, 'ram': {}}}, 3: {}}
        self.assertTrue(evaluationfiles.write_hardware(self.folder, queries))

        def read(query, metric):
            found = evaluationfiles.read_hardware(self.folder, NAMED, query, metric)
            return str({c: values.tolist() for c, values in found.items()})
        # an infinite value is missing as in evaluation.json
        self.assertEqual(read(1, 'cpu'), "{'B': [1.0, nan], 'A': [nan, 2.0]}")
        self.assertEqual(read(1, 'ram'), "{'A': [3.0]}")
        self.assertEqual(read(2, 'cpu'), "{'A': [4.0]}")
        self.assertEqual([read(2, 'ram'), read(3, 'cpu'), read(1, 'unknown')], ['{}'] * 3)

    def test_nothing_to_write_removes_the_file_of_an_earlier_evaluation(self):
        self.assertTrue(evaluationfiles.write_times(self.folder, [timer_of('execution', [{'A': [1.0]}])]))
        self.assertTrue(evaluationfiles.write_hardware(self.folder, {1: {'hardwaremetrics': {'cpu': {'A': {0: 1.0}}}}}))
        self.assertFalse(evaluationfiles.write_times(self.folder, [timer_of('execution', [{'A': [0.0]}])]))
        self.assertFalse(evaluationfiles.write_hardware(self.folder, {1: {'hardwaremetrics': {'cpu': {}}}}))
        self.assertEqual(os.listdir(self.folder), [])

    def test_file_that_is_not_named_missing_or_broken(self):
        evaluationfiles.write_times(self.folder, [timer_of('execution', [{'A': [1.0]}])])
        # an evaluation by an earlier version does not know the file
        self.assertIsNone(evaluationfiles.read_times(self.folder, {'general': {}}))
        with open(f'{self.folder}/{evaluationfiles.TIMES}', 'w') as file:
            file.write('no Parquet')
        with self.assertLogs('dbmsbenchmarker.evaluationfiles', 'WARNING'):
            self.assertIsNone(evaluationfiles.read_times(self.folder, NAMED))
        with self.assertLogs('dbmsbenchmarker.evaluationfiles', 'WARNING'):
            self.assertEqual(evaluationfiles.read_hardware(self.folder, NAMED, 1, 'cpu'), {})


if __name__ == '__main__':
    unittest.main()
