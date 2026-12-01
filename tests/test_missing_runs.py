"""
Runs that are filled in when a query reaches its maxTime have no times: None in memory, NaN when read from the
CSV files of the result folder. The statistics leave them out (issue #302).

Run from the repository root: python -m unittest tests.test_missing_runs
"""
import math
import unittest
from types import SimpleNamespace

from dbmsbenchmarker import benchmarker, tools


class GetStatsTest(unittest.TestCase):

    def test_missing_values_are_left_out(self):
        self.assertEqual(tools.timer.getStats([2.0, None, float('nan'), 4.0]), tools.timer.getStats([2.0, 4.0]))

    def test_only_missing_values(self):
        self.assertEqual(tools.timer.getStats([None, float('nan')]), [0, 0, 0, 0, 0, 0, 0, 0, 0])


class FlattenResultTest(unittest.TestCase):

    def flatten(self, lists):
        holder = SimpleNamespace(output=benchmarker.OutputOptions(statistics=True))
        with self.assertLogs('dbmsbenchmarker.benchmarker', level='INFO') as logs:
            result = benchmarker.benchmarker.flattenResult(holder, lists)
        return result, logs.output

    def test_statistics_of_runs_with_missing_times(self):
        sent = benchmarker.singleRunOutput()
        sent.durationExecute, sent.durationTransfer = 3.0, 1.0
        (_, execute, _, _, _, _, _, _), logged = self.flatten([sent, benchmarker.singleRunOutput()])
        self.assertEqual(execute, [3.0, None])
        self.assertIn('INFO:dbmsbenchmarker.benchmarker:Avg: 3.0', logged)

    def test_statistics_without_times(self):
        _, logged = self.flatten([benchmarker.singleRunOutput()])
        self.assertIn('INFO:dbmsbenchmarker.benchmarker:Num: 0', logged)
        self.assertFalse(any('Avg' in line and math.isnan(float(line.rsplit(' ', 1)[1])) for line in logged))


if __name__ == '__main__':
    unittest.main()
