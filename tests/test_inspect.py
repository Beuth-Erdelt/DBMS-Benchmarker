"""
dbmsinspect shows the differences between the result sets of an experiment (issue #178).

Run from the repository root: python -m unittest tests.test_inspect
"""
import contextlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
import zipfile
from importlib.util import find_spec
from types import SimpleNamespace
from unittest import mock

from dbmsbenchmarker import resultsets
from dbmsbenchmarker.scripts import inspect

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_pipeline_sqlite import CODE, PODS, REPO, evaluate_result_folder, run

TITLES = ['ID', 'VALUE']
ROW = ['1', '2.0']
ZIP = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'validations', 'sqlite_pipeline.zip')


def experiment(stored, received, warning='Different', precision=None, randomized=False, path=''):
    """The parts of an experiment show_differences() uses: query 1, connection A (the reference) and B."""
    transfer = {'active': True, 'compare': 'result', 'sorted': True}
    if precision is not None:
        transfer['precision'] = precision
    protocol = {'dataStorage': stored, 'resultSets': {'A': [], 'B': received}, 'warnings': {'A': '', 'B': warning},
                'errors': {'A': '', 'B': ''}, 'parameter': [{'P': i} for i in range(len(stored))] if randomized else []}
    return SimpleNamespace(queries={1: {'title': 'Title', 'query': 'q', 'timer': {'datatransfer': transfer}}},
                           protocol={'query': {'1': protocol}}, path=path)


def show(loaded, connections=('A', 'B'), **kwargs):
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        inspect.show_differences(loaded, 1, list(connections), **kwargs)
    return output.getvalue()


class RowsMissingTest(unittest.TestCase):

    def test_counts_rows(self):
        once, twice = [TITLES, ROW], [TITLES, ROW, ROW]
        self.assertEqual(resultsets.rows_missing(twice, once), [ROW])
        self.assertEqual(resultsets.rows_missing(once, twice), [])
        self.assertEqual(resultsets.rows_missing(twice, [TITLES]), [ROW, ROW])
        self.assertEqual(resultsets.rows_missing([], once), [])

    def test_precision(self):
        a, b = [TITLES, ['1', '2.001']], [TITLES, ROW]
        self.assertEqual(resultsets.rows_missing(a, b, 2), [])
        self.assertEqual(resultsets.rows_missing(a, b, 4), [['1', '2.001']])


class ShowDifferencesTest(unittest.TestCase):

    def line(self, rows, titles=TITLES, rows_stored=(ROW,), kwargs=None, **options):
        """The line of connection B, which received these rows."""
        printed = show(experiment([[TITLES, *rows_stored]], [[titles, *rows]], **options), **(kwargs or {}))
        return next(line for line in printed.splitlines() if line.startswith('B: ')), printed

    def test_value_differs(self):
        line, printed = self.line([['1', '3.0']])
        self.assertEqual(line, 'B: different at run 1; run 1: 1 row only in the reference, 1 row only in B '
                               '(warning: Different)')
        self.assertIn('===Q1: Title===', printed)
        self.assertIn('A: same (no warning)', printed)
        self.assertRegex(printed, r'Only in the reference:\n *ID +VALUE\n *1 +2\.0\n')
        self.assertRegex(printed, r'Only in B:\n *ID +VALUE\n *1 +3\.0\n')

    def test_repeated_rows(self):
        self.assertIn('0 rows only in the reference, 1 row only in B', self.line([ROW, ROW])[0])
        self.assertIn('0 rows only in the reference, 2 rows only in B', self.line([ROW, ['5', '5'], ['5', '5']])[0])

    def test_no_rows(self):
        self.assertIn('1 row only in the reference, 0 rows only in B', self.line([])[0])

    def test_precision_of_the_query(self):
        rows = [['1', '2.001']]
        self.assertIn('B: different', self.line(rows, precision=4)[0])
        self.assertIn('B: same', self.line(rows, precision=2)[0])
        self.assertIn('B: same', self.line(rows, precision=0)[0])

    def test_without_precision(self):
        self.assertIn('B: different', self.line([[1, 2.001]])[0])
        self.assertIn('B: same', self.line([[1, 2.0]])[0])

    def test_order_of_rows(self):
        self.assertIn('B: same', self.line([['5', 'x'], ROW], rows_stored=(ROW, ['5', 'x']))[0])

    def test_titles(self):
        line, printed = self.line([ROW], titles=['X', 'Y'])
        self.assertEqual(line, 'B: same rows, different titles at run 1 (warning: Different)')
        self.assertIn("Titles of B: ['X', 'Y']", printed)
        self.assertNotIn('Only in', printed)
        self.assertEqual(self.line([ROW], titles=['X', 'Y'], kwargs={'remove_titles': True})[0],
                         'B: same (warning: Different)')
        line, _ = self.line([['1', '3']], titles=['X', 'Y'])
        self.assertIn('1 row only in B, different titles', line)

    def test_repeated_titles_and_other_width(self):
        self.assertIn('B: different', self.line([['1', '2', '3']], titles=['X', 'X', 'X'])[0])

    def test_randomized_run_is_compared_with_the_same_run(self):
        stored = [[TITLES, ['1', '1']], [TITLES, ['2', '2']], [TITLES, ['3', '3']]]
        received = [stored[0], [TITLES, ['2', '9']], [TITLES, ['3', '9']]]
        printed = show(experiment(stored, received, randomized=True))
        self.assertIn('B: different at runs 2, 3; run 2: 1 row only in the reference, 1 row only in B', printed)
        self.assertRegex(printed, r'Only in the reference:\n.*\n *2 +2\n')
        self.assertIn('B: same', show(experiment(stored, received, randomized=True), num_run='0'))
        self.assertIn('B: different at run 3;', show(experiment(stored, received, randomized=True), num_run='2'))

    def test_runs_of_a_query_without_parameters_have_one_reference(self):
        run = [TITLES, ROW]
        printed = show(experiment([run], [run, [TITLES, ['1', '9']]], warning='inconsistent'))
        self.assertIn('B: different at run 2;', printed)

    def test_run_without_result(self):
        stored = [[TITLES, ['1', '1']], [], [TITLES, ['3', '3']]]
        received = [stored[0], stored[0], []]
        self.assertIn('B: same; not comparable: no result set of the reference at run 2; no result set of B at run 3',
                      show(experiment(stored, received, randomized=True)))
        self.assertIn('B: not comparable: no result set of B at run 3',
                      show(experiment(stored, received, randomized=True), num_run=2))

    def test_warning_without_result_set(self):
        self.assertIn('B: not comparable: no result set of B is kept (warning: Missing)',
                      show(experiment([[TITLES, ROW]], [], warning='Missing')))

    def test_without_warning(self):
        loaded = experiment([[]], [], warning='')
        self.assertIn('B: not comparable: no result sets are stored', show(loaded))
        loaded.protocol['query']['1']['errors']['B'] = 'failed'
        self.assertIn('B: not comparable: the query has an error', show(loaded))
        del loaded.protocol['query']['1']['warnings']['B']
        self.assertIn('B: not comparable: no result of this query', show(loaded))


class LoadExperimentTest(unittest.TestCase):

    def test_default_is_the_latest(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(inspect.Inspector, 'load') as load:
            with self.assertRaisesRegex(SystemExit, 'There is no experiment in'):
                inspect.load_experiment(folder, '')
            for code in ['1700000001', '1700000003', '1700000002', 'other']:
                os.mkdir(f'{folder}/{code}')
            inspect.load_experiment(folder, '')
            inspect.load_experiment(folder, '1700000001')
        self.assertEqual([call.args for call in load.call_args_list], [('1700000003',), ('1700000001',)])


class CompareWithTest(unittest.TestCase):
    """Two connections are compared from the stored files, whatever the warnings say."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name
        self.loaded = experiment([[TITLES, ROW]], [], warning='', path=self.folder)

    def write(self, name, data, connection=None):
        folder = self.folder if connection is None else os.path.join(self.folder, connection)
        os.makedirs(folder, exist_ok=True)
        resultsets.write_result_sets(data, os.path.join(folder, name + '.parquet'))

    def test_subfolders(self):
        self.write('query_1_resultset_complete_A', [[TITLES, ROW]], 'A')
        self.write('query_1_resultset_complete_B', [[TITLES, ROW, ROW]], 'B')
        printed = show(self.loaded, compare_with='A')
        self.assertIn('B: different at run 1; run 1: 0 rows only in A, 1 row only in B', printed)
        self.assertNotIn('A: ', printed)

    def test_first_run(self):
        self.write('query_1_resultset_A', [[TITLES, ROW]])
        self.write('query_1_resultset_B', [[TITLES, ROW]])
        self.assertIn('B: same\n', show(self.loaded, compare_with='A'))

    def test_missing_file(self):
        self.write('query_1_resultset_A', [[TITLES, ROW]])
        self.assertIn('B: not comparable: no file with the result set of B', show(self.loaded, compare_with='A'))
        self.assertIn('A: not comparable: no file with the result set of B', show(self.loaded, compare_with='B'))


class CommandTest(unittest.TestCase):
    """The commands with a recorded result folder; connection B gets other result sets before the merge."""

    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.results = folder.name.replace('\\', '/')
        with zipfile.ZipFile(ZIP) as archive:
            archive.extractall(cls.results)
        a, b = PODS
        filename = f'{cls.results}/{CODE}/{b}/query_%s_resultset_complete_{b}.parquet'
        # query 1: a row occurs twice
        data = resultsets.read_result_sets(filename % 1)
        data[0].append(data[0][-1])
        resultsets.write_result_sets(data, filename % 1)
        # query 2: cannot be read
        with open(filename % 2, 'wb') as file:
            file.write(b'broken')
        # query 3 is randomized: only the second run differs
        data = resultsets.read_result_sets(filename % 3)
        data[1].append(['planted'] * len(data[1][0]))
        resultsets.write_result_sets(data, filename % 3)
        cls.steps = evaluate_result_folder(cls.results)

    def command(self, *args):
        process = run(*args)
        self.assertEqual(process.returncode, 0, msg=process.stderr[-3000:])
        self.assertNotIn('Traceback', process.stderr)
        return process.stdout

    def check(self, printed):
        b = PODS[1]
        self.assertIn(f'{PODS[0]}: same (no warning)', printed)
        self.assertIn(f'{b}: different at run 1; run 1: 0 rows only in the reference, 1 row only in {b}', printed)
        self.assertIn(f'{b}: not comparable: no result set of {b} is kept (warning: Missing)', printed)
        self.assertIn(f'{b}: different at run 2; run 2: 0 rows only in the reference, 1 row only in {b}', printed)
        self.assertIn('planted', printed)

    def test_dbmsinspect(self):
        self.assertEqual(self.steps['read'].returncode, 0, msg=self.steps['read'].stderr[-3000:])
        self.check(self.command('inspect.resultsets.py', '-r', self.results, '-c', CODE))

    def test_evaluate(self):
        self.check(self.command('evaluate.py', '-r', self.results, '-e', CODE, '-d', 'resultsets'))

    def test_compare_with(self):
        a, b = PODS
        printed = self.command('inspect.resultsets.py', '-r', self.results, '-c', CODE, '-q', '3', '-cn', a, '-cw', b)
        self.assertIn(f'{a}: different at run 2; run 2: 1 row only in {b}, 0 rows only in {a}', printed)
        self.assertNotIn('===Q1', printed)

    def test_query_text(self):
        """Without a connection, the text that holds for all DBMS."""
        texts = [self.command('evaluate.py', '-r', self.results, '-e', CODE, '-q', '3', *more, 'query')
                 for more in [[], ['-n', '0'], ['-n', '0', '-c', PODS[0]], ['-n', '1']]]
        self.assertEqual(texts[1:3], [texts[0], texts[0]])
        self.assertNotEqual(texts[3], texts[0])
        self.assertIn('SELECT', texts[0].upper())

    @unittest.skipUnless(find_spec('plotly'), 'plotly is not installed')
    def test_demo(self):
        """demo-interactive-inspection.py runs through; it uses the latest experiment of the working directory."""
        # the figures are built, but not opened in a browser
        program = ('import runpy, sys; from plotly.graph_objects import Figure; '
                   'Figure.show = lambda self: self.to_json(); runpy.run_path(sys.argv[1])')
        process = subprocess.run([sys.executable, '-c', program, REPO + '/demo-interactive-inspection.py'],
                                 cwd=self.results, text=True, capture_output=True, timeout=600,
                                 env={**os.environ, 'PYTHONPATH': REPO})
        self.assertEqual(process.returncode, 0, msg=process.stderr[-3000:])
        self.assertIn('stream total_cpu_util CPU', process.stdout)

    def test_unknown_connection(self):
        process = run('inspect.resultsets.py', '-r', self.results, '-c', CODE, '-cn', 'X')
        self.assertEqual(process.returncode, 1)
        self.assertIn(f"Connection X not found, the experiment has: {', '.join(PODS)}", process.stderr)


if __name__ == '__main__':
    unittest.main()
