"""
benchmarker.getBenchmarks() and getStatistics() on the recorded result folder: the execution
times and their statistics, the same as the evaluation gives.

Uses the result folder of test_result_validations.py. Needs no Java.

Run from the repository root: python -m unittest tests.test_benchmarker_results
"""
import contextlib
import io
import os
import shutil
import sys
import tempfile
import unittest
import warnings
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import NUM_RUN
from test_pipeline_sqlite import CODE, PODS, evaluate_result_folder
from test_result_validations import ZIP


class BenchmarkerResultsTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-results-').replace('\\', '/')
        cls.results = cls.base + '/results'
        with zipfile.ZipFile(ZIP) as archive:
            archive.extractall(cls.results)
        cls.steps = evaluate_result_folder(cls.results)
        from dbmsbenchmarker import inspector
        cls.evaluate = inspector.inspector(cls.results)
        with contextlib.redirect_stdout(io.StringIO()), warnings.catch_warnings():
            warnings.simplefilter('ignore')
            cls.evaluate.load_experiment(CODE)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.base, ignore_errors=True)

    def setUp(self):
        for step, process in self.steps.items():
            self.assertEqual(process.returncode, 0, msg=f'{step}: {process.stderr[-2000:]}')

    def test_benchmarks_are_the_execution_times(self):
        for query, num_run in NUM_RUN.items():
            with self.subTest(query=query):
                df = self.evaluate.benchmarks.getBenchmarks(query)
                self.assertEqual(sorted(df.index), PODS)
                self.assertEqual(df.shape[1], num_run)
                expected = self.evaluate.get_timer(query, 'execution')
                for pod in PODS:
                    for measured, evaluated in zip(df.loc[pod].tolist(), expected.loc[pod].tolist()):
                        self.assertAlmostEqual(measured, evaluated, places=6)

    def test_statistics_of_the_execution_times(self):
        from dbmsbenchmarker import evaluator
        for query in NUM_RUN:
            with self.subTest(query=query):
                df = self.evaluate.benchmarks.getStatistics(query)
                expected = evaluator.dfStatisticsQ(query, 'execution')
                self.assertEqual(list(df.columns), list(expected.columns))
                for pod in PODS:
                    self.assertAlmostEqual(df.loc[pod, 'Mean'], expected.loc[pod, 'Mean'], places=6)
                    self.assertEqual(df.loc[pod, 'n'], expected.loc[pod, 'n'])


if __name__ == '__main__':
    unittest.main()
