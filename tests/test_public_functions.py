"""
The public functions of the package: reading and writing config, metrics and result set files (issue #378).

Run from the repository root: python -m unittest tests.test_public_functions
"""
import os
import subprocess
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

import dbmsbenchmarker
from dbmsbenchmarker import monitor, resultsets

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class PublicNamesTest(unittest.TestCase):

    def test_every_public_name_is_exported(self):
        self.assertLessEqual(set(dbmsbenchmarker._PUBLIC), set(dbmsbenchmarker.__all__))
        for name in dbmsbenchmarker._PUBLIC:
            with self.subTest(name=name):
                self.assertEqual(getattr(dbmsbenchmarker, name).__name__, name)

    def python(self, code):
        """Output of a new Python process."""
        return subprocess.run([sys.executable, '-c', code], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()

    def test_dashboard_packages_are_not_loaded(self):
        code = ('import sys, dbmsbenchmarker; names = [getattr(dbmsbenchmarker, n) for n in dbmsbenchmarker._PUBLIC]; '
                'print([m for m in ("dash", "plotly", "dbmsbenchmarker.layout") if m in sys.modules])')
        self.assertEqual(self.python(code), '[]')

    def test_import_of_the_package_loads_no_pandas(self):
        self.assertEqual(self.python('import sys, dbmsbenchmarker; print("pandas" in sys.modules)'), 'False')


class FilesTest(unittest.TestCase):

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name

    def test_config(self):
        config = {'name': 'Test', 'queries': [{'query': 'SELECT 1', 'numRun': 2}]}
        self.assertEqual(dbmsbenchmarker.parse_config(dbmsbenchmarker.config_to_text(config)), config)
        self.assertEqual(dbmsbenchmarker.parse_config(str(config)), config)

    def test_metrics(self):
        filename = os.path.join(self.folder, 'query_loading_metric_total_cpu_util.csv')
        # a single column: its missing value must not become a missing row
        for table in [pd.DataFrame({'A': [1.0, np.nan, 3.0], 'B': [2.0, 5.0, np.nan]}), pd.DataFrame({'A': [1.0, np.nan, 3.0]})]:
            with self.subTest(columns=list(table.columns)):
                dbmsbenchmarker.write_metrics(filename, table)
                pd.testing.assert_frame_equal(dbmsbenchmarker.read_metrics(filename), table)
                pd.testing.assert_frame_equal(monitor.metrics.loadMetricsDataframe(filename), table)
                with open(filename, 'rb') as file:
                    self.assertNotIn(b'\r', file.read())

    def test_empty_line_is_a_missing_value(self):
        filename = os.path.join(self.folder, 'metric.csv')
        with open(filename, 'w', newline='\n') as file:
            file.write('A\n1.0\n\n3.0\n')
        pd.testing.assert_frame_equal(dbmsbenchmarker.read_metrics(filename), pd.DataFrame({'A': [1.0, np.nan, 3.0]}))

    def test_missing_file(self):
        filename = os.path.join(self.folder, 'missing')
        with self.assertRaises(FileNotFoundError):
            dbmsbenchmarker.read_metrics(filename)
        with self.assertRaises(FileNotFoundError):
            dbmsbenchmarker.read_result_sets(filename)
        # the former functions
        self.assertIsNone(monitor.metrics.loadMetricsDataframe(filename))
        monitor.metrics.saveMetricsDataframe(filename, None)
        self.assertFalse(os.path.exists(filename))

    def test_result_sets(self):
        filename = os.path.join(self.folder, 'result.parquet')
        data = [[['a', 'b'], [1, 'x'], [2, 'y']], []]
        resultsets.write_result_sets(data, filename)
        self.assertEqual(dbmsbenchmarker.read_result_sets(filename), data)


if __name__ == '__main__':
    unittest.main()
