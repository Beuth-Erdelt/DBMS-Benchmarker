"""
The benchmark time of a connection is the sum of its query durations, also when durations are equal.

Uses the recorded result folder of test_result_validations.py: after the evaluation, two queries of a
connection get the same duration in the merged protocol, and the evaluation is computed again
(``benchmark.py read -e yes``). Needs no Java.

Run from the repository root: python -m unittest tests.test_benchmark_time
"""
import json
import os
import shutil
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_pipeline_sqlite import CODE, PODS, evaluate_result_folder, run
from test_result_validations import ZIP


class BenchmarkTimeTest(unittest.TestCase):

    def setUp(self):
        self.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-benchmark-time-').replace('\\', '/')
        self.results = self.base + '/results'
        self.folder = self.results + '/' + CODE
        with zipfile.ZipFile(ZIP) as archive:
            archive.extractall(self.results)
        for step, process in evaluate_result_folder(self.results).items():
            self.assertEqual(process.returncode, 0, msg=f'{step}: {process.stderr[-2000:]}')

    def tearDown(self):
        shutil.rmtree(self.base, ignore_errors=True)

    def benchmark_ms(self, connection):
        with open(self.folder + '/evaluation.json') as file:
            return json.load(file)['dbms'][connection]['times']['benchmark_ms']

    def test_equal_durations_count_twice(self):
        connection = PODS[0]
        with open(self.folder + '/protocol.json') as file:
            protocol = json.load(file)
        for query in ['1', '2']:
            protocol['query'][query]['durations'][connection] = 1000.0
        with open(self.folder + '/protocol.json', 'w') as file:
            json.dump(protocol, file)
        process = run('benchmark.py', 'read', '-e', 'yes', '-scm', '-r', self.folder)
        self.assertEqual(process.returncode, 0, msg=process.stderr[-2000:])
        expected = sum(protocol['query'][q]['durations'][connection] for q in protocol['query'])
        self.assertAlmostEqual(self.benchmark_ms(connection), expected)


if __name__ == '__main__':
    unittest.main()
