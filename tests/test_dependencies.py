"""
Rules of the dependency lists (issue #287):

- requirements.txt is installed with the package, requirements-dashboard.txt with the
  extra "dashboard"; both use lower bounds only, so the package installs next to
  packages that pin their own versions (e.g. Bexhoma).
- Packages that are part of the standard library, of Python 2, or of dash itself are
  not listed.
- The benchmarker, the inspector and the command line work without the dashboard
  extra: importing them does not import dash or plotly.
- They do not need matplotlib (extra "notebooks"), scipy or colour either.

Run from the repository root: python -m unittest discover tests
"""
import os
import re
import subprocess
import sys
import unittest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FILES = ['requirements.txt', 'requirements-dashboard.txt', 'requirements-notebooks.txt']
# stdlib or Python 2 backports, and packages that have been part of dash since 2.0
OBSOLETE = {'future', 'six', 'uuid', 'dash-core-components', 'dash-html-components',
            'dash-table', 'dash-renderer'}


def requirements(filename):
    """Requirement lines of a file, without comments and blank lines."""
    with open(os.path.join(REPO, filename), encoding='utf-8') as f:
        lines = [line.split('#', 1)[0].strip() for line in f]
    return [line for line in lines if line]


def name_of(requirement):
    """Normalised package name of a requirement line."""
    return re.split(r'[<>=!~\[; ]', requirement, maxsplit=1)[0].lower().replace('_', '-')


class DependencyListTest(unittest.TestCase):

    def test_lower_bounds_only(self):
        for filename in FILES:
            for requirement in requirements(filename):
                with self.subTest(file=filename, requirement=requirement):
                    self.assertNotRegex(requirement, r'==|<|~=', 'use a lower bound (>=), no exact or upper pin')

    def test_no_obsolete_packages(self):
        for filename in FILES:
            names = {name_of(r) for r in requirements(filename)}
            with self.subTest(file=filename):
                self.assertEqual(names & OBSOLETE, set())

    def test_no_duplicates(self):
        names = [name_of(r) for filename in FILES for r in requirements(filename)]
        self.assertEqual(sorted(n for n in set(names) if names.count(n) > 1), [])

    def test_dashboard_not_in_core(self):
        core = {name_of(r) for r in requirements('requirements.txt')}
        self.assertEqual(core & {'dash', 'dash-auth', 'dash-daq', 'plotly', 'flask'}, set())

    def test_extra_declared(self):
        with open(os.path.join(REPO, 'pyproject.toml'), encoding='utf-8') as f:
            pyproject = f.read()
        self.assertIn('optional-dependencies.dashboard = { file = ["requirements-dashboard.txt"] }', pyproject)
        self.assertIn('optional-dependencies.notebooks = { file = ["requirements-notebooks.txt"] }', pyproject)

    def test_plot_and_science_packages_not_in_core(self):
        core = {name_of(r) for r in requirements('requirements.txt')}
        self.assertEqual(core & {'matplotlib', 'scipy', 'colour', 'fonttools', 'pillow'}, set())


class CoreWithoutDashboardTest(unittest.TestCase):

    def test_core_imports_no_dashboard_packages(self):
        # a fresh interpreter, so that modules loaded by other tests do not count
        code = ('import sys\n'
                'from dbmsbenchmarker import *\n'
                'from dbmsbenchmarker.scripts import cli, command, inspect\n'
                'print(sorted(m for m in ("dash", "plotly", "dash_auth", "dash_daq", "flask") if m in sys.modules))\n')
        result = subprocess.run([sys.executable, '-c', code], cwd=REPO, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip().splitlines()[-1], '[]')

    def test_core_imports_no_plot_or_science_packages(self):
        # a fresh interpreter, so that modules loaded by other tests do not count
        code = ('import sys\n'
                'from dbmsbenchmarker import *\n'
                'from dbmsbenchmarker.scripts import cli, command, inspect\n'
                'print(sorted(m for m in ("matplotlib", "scipy", "colour") if m in sys.modules))\n')
        result = subprocess.run([sys.executable, '-c', code], cwd=REPO, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip().splitlines()[-1], '[]')

    def test_dashboard_without_extra_names_the_extra(self):
        # sys.modules[name] = None makes the import fail, as if dash were not installed
        code = ('import sys\n'
                'sys.modules["dash"] = None\n'
                'from dbmsbenchmarker.scripts import dashboardcli\n')
        result = subprocess.run([sys.executable, '-c', code], cwd=REPO, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 1)
        self.assertIn('pip install "dbmsbenchmarker[dashboard]"', result.stderr)

    def test_inspector_plot_without_extra_names_the_extra(self):
        import contextlib
        import io
        from unittest import mock

        import pandas as pd

        from dbmsbenchmarker import inspector
        dataframe = pd.DataFrame([[1.0, 2.0, 3.0]], index=['PostgreSQL'])
        with mock.patch.dict(sys.modules, {'plotly': None, 'plotly.graph_objects': None}), \
                contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaisesRegex(ImportError, r'dbmsbenchmarker\[dashboard\]'):
            inspector.inspector.plot_measures(None, dataframe, {'PostgreSQL': 'red'})


if __name__ == '__main__':
    unittest.main()
