"""
tools.merge_partial_results() on synthetic subfolders (issue #302): the comparison of the result sets of the
connections (complete result sets of all runs, or the first run only), duplicate column names, empty runs, a
missing queries.config at top level, missing timer files and metric files. The merge of a real benchmark is tested
in test_pipeline_sqlite and test_result_validations.

Run from the repository root: python -m unittest tests.test_merge_partial_results
"""
import contextlib
import io
import json
import os
import shutil
import tempfile
import unittest

import pandas as pd

from dbmsbenchmarker import monitor, resultsets, tools

CODE = '1700000003'
CONNECTIONS = ['A', 'B', 'C', 'D', 'E']
TITLES = ['ID', 'VALUE']
ROWS = [['1', '1.004'], ['2', '2.0']]
#: complete result sets of query 1 per connection: two runs, titles first
COMPLETE = {
    'A': [[TITLES] + ROWS, [TITLES] + ROWS],
    'B': [[TITLES] + ROWS[::-1], []],                 # same rows in another order; second run empty
    'C': [[TITLES] + ROWS, [TITLES, ['1', '9.0']]],   # differs in the second run
    'D': [[['ID', 'ID']] + ROWS, [TITLES] + ROWS],    # duplicate column names
}


def write(path, text):
    with open(path, 'w') as file:
        file.write(text)


def query_protocol():
    return {'warnings': {}, 'resultSets': {}, 'dataStorage': [], 'errors': {}, 'durations': {}}


class MergePartialResultsTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-merge-').replace('\\', '/') + '/'
        cls.folder = cls.base + CODE
        for c in CONNECTIONS:
            sub = f'{cls.folder}/{c}'
            os.makedirs(sub)
            write(f'{sub}/connections.config', repr([{'name': c, 'active': True}]))
            write(f'{sub}/queries.config', repr({'name': 'synthetic', 'queries': [{'query': 'q1'}, {'query': 'q2'}]}))
            protocol = {'query': {'1': query_protocol(), '2': query_protocol()}, 'total': {c: {'time_start': 1}},
                        'ordering': [1, 2]}
            write(f'{sub}/protocol.json', json.dumps(protocol))
            if c in COMPLETE:
                resultsets.write_result_sets(COMPLETE[c], f'{sub}/query_1_resultset_complete_{c}.parquet')
            # first run only
            values = [[1, 2.0]] if c != 'C' else [[1, 3.0]]
            resultsets.write_result_sets([[['ID', 'VALUE']] + values], f'{sub}/query_2_resultset_{c}.parquet')
            if c != 'E':
                write(f'{sub}/query_1_execution.csv', f'{c}\n1.5\n2.5\n')
            write(f'{sub}/query_stream_metric_cpu_{c}.csv', f'{c}\n1\n')
        with contextlib.redirect_stdout(io.StringIO()):
            cls.problems = tools.merge_partial_results(cls.base, CODE)
        cls.protocol = resultsets.read_protocol(cls.folder)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.base, ignore_errors=True)

    def test_no_problems(self):
        self.assertEqual(self.problems, [])

    def test_queries_config_copied_once(self):
        with open(self.folder + '/queries.config') as file:
            self.assertIn('synthetic', file.read())

    def test_connections_merged(self):
        with open(self.folder + '/connections.config') as file:
            self.assertEqual([c['name'] for c in tools.parse_config(file.read())], CONNECTIONS)

    def test_complete_result_sets(self):
        query = self.protocol['query']['1']
        self.assertEqual(query['dataStorage'], COMPLETE['A'])
        self.assertEqual(query['warnings'], {'A': '', 'B': '', 'C': 'Different at run #2', 'D': 'Not sortable at run #1'})
        # the result sets are kept where they differ, with those of the first connection
        self.assertEqual(query['resultSets']['B'], [])
        self.assertEqual(query['resultSets']['C'], COMPLETE['C'])
        self.assertEqual(query['resultSets']['D'], COMPLETE['D'])
        self.assertEqual(query['resultSets']['A'], COMPLETE['A'])

    def test_first_runs_only(self):
        query = self.protocol['query']['2']
        self.assertEqual(query['dataStorage'], [[['ID', 'VALUE'], [1, 2.0]]])
        self.assertEqual(query['warnings'], {'A': '', 'B': '', 'C': 'Different', 'D': '', 'E': ''})
        self.assertEqual(query['resultSets']['C'], [[['ID', 'VALUE'], [1, 3.0]]])
        self.assertEqual(query['resultSets']['B'], [])

    def test_protocol_names_the_result_set_files(self):
        with open(self.folder + '/protocol.json') as file:
            query = json.load(file)['query']['1']
        self.assertEqual(query['dataStorage'], 'query_1_datastorage.parquet')
        self.assertEqual(query['resultSets'], {'A': 'query_1_resultsets_A.parquet', 'B': [],
                                               'C': 'query_1_resultsets_C.parquet', 'D': 'query_1_resultsets_D.parquet'})
        self.assertEqual(resultsets.read_result_sets(self.folder + '/query_1_resultsets_C.parquet'), COMPLETE['C'])

    def test_no_pickle_written(self):
        for root, _, files in os.walk(self.folder):
            self.assertEqual([f for f in files if f.endswith('.pickle')], [], root)

    def test_timers_of_the_connections_that_have_them(self):
        df = pd.read_csv(self.folder + '/query_1_execution.csv')
        self.assertEqual(list(df.columns), ['A', 'B', 'C', 'D'])

    def test_metrics_copied(self):
        for c in CONNECTIONS:
            self.assertTrue(os.path.isfile(f'{self.folder}/query_stream_metric_cpu_{c}.csv'))

    def test_ordering_of_runs_without_stream(self):
        self.assertEqual(self.protocol['ordering'], {c: [1, 2] for c in CONNECTIONS})


class RenamedConnectionsTest(unittest.TestCase):
    """Clients with a fixed connection A, renamed to A-1 and A-2, keep all connections in their config (issue #403)."""

    def merged(self, with_results):
        with tempfile.TemporaryDirectory() as base:
            base = base.replace('\\', '/') + '/'
            for name in with_results:
                sub = f'{base}{CODE}/{name}'
                os.makedirs(sub)
                connections = [{'name': name, 'orig_name': 'A'} if name != 'A' else {'name': 'A'}, {'name': 'B'}]
                write(f'{sub}/connections.config', json.dumps(connections))
                write(f'{sub}/queries.config', json.dumps({'queries': [{'query': 'q1'}]}))
                query = {**query_protocol(), 'errors': {name: ''}}
                write(f'{sub}/protocol.json', json.dumps({'query': {'1': query},
                                                                 'total': {c: {} for c in ('A', 'B', name)}}))
            tools.merge_partial_results(base, CODE, quiet=True)
            with open(f'{base}{CODE}/connections.config') as file:
                names = [c['name'] for c in tools.parse_config(file.read())]
            self.assertEqual(sorted(resultsets.read_protocol(base + CODE)['total']), sorted(names))
            return names

    def test_original_connection(self):
        # B was never run, as in an experiment that is limited to A
        self.assertEqual(self.merged(['A-1', 'A-2']), ['A-1', 'B', 'A-2'])

    def test_original_connection_with_results(self):
        self.assertEqual(self.merged(['A', 'A-1']), ['A', 'B', 'A-1'])


class MergeGapsTest(unittest.TestCase):
    """The gaps in the monitoring of the subfolders are recorded in the result folder."""

    def test_gaps(self):
        def gap(connection, status):
            return {'query': '1', 'connection': connection, 'metric': 'cpu', 'status': status, 'error': ''}

        def merged():
            self.assertEqual(tools.merge_partial_results(base, CODE, quiet=True), [])
            return {connection: line['status'] for (_, connection, _), line in monitor.read_gaps(folder).items()}

        with tempfile.TemporaryDirectory() as base:
            base = base.replace('\\', '/') + '/'
            folder = base + CODE
            for c in ['A', 'B', 'C']:
                sub = f'{folder}/{c}'
                os.makedirs(sub)
                write(f'{sub}/connections.config', repr([{'name': c, 'active': True}]))
                write(f'{sub}/queries.config', repr({'queries': []}))
                write(f'{sub}/protocol.json', json.dumps({'query': {}, 'total': {}}))
            self.assertEqual(merged(), {})
            self.assertFalse(os.path.exists(f'{folder}/{monitor.GAPS_FILE}'))
            monitor.record_gap(f'{folder}/A', gap('A', 'missing'))
            monitor.record_gap(f'{folder}/B', gap('B', 'failed'))
            self.assertEqual(merged(), {'A': 'missing', 'B': 'failed'})
            # a second merge adds nothing
            with open(f'{folder}/{monitor.GAPS_FILE}') as file:
                lines = file.readlines()
            self.assertEqual(merged(), {'A': 'missing', 'B': 'failed'})
            with open(f'{folder}/{monitor.GAPS_FILE}') as file:
                self.assertEqual(file.readlines(), lines)
            # fetched since, into the result folder (A) or into the subfolder (B)
            monitor.record_gap(folder, gap('A', 'complete'))
            monitor.record_gap(f'{folder}/B', gap('B', 'complete'))
            self.assertEqual(merged(), {'A': 'complete', 'B': 'complete'})


class CompareResultSetsTest(unittest.TestCase):
    """Which differences merge_partial_results() finds (issue #371), for both kinds of result set files."""

    ROW = [['1', '2.0']]

    def warning(self, rows, kind, precision=None, titles=TITLES, rows_first=ROW):
        """Warning of connection B with these rows, compared with connection A, after a merge."""
        with tempfile.TemporaryDirectory() as base:
            base = base.replace('\\', '/') + '/'
            transfer = {'active': True, 'compare': 'result', 'sorted': True}
            if precision is not None:
                transfer['precision'] = precision
            queries = {'queries': [{'query': 'q1', 'timer': {'datatransfer': transfer}}]}
            for c, run in [('A', [TITLES] + rows_first), ('B', [titles] + rows)]:
                sub = f'{base}{CODE}/{c}'
                os.makedirs(sub)
                write(f'{sub}/connections.config', repr([{'name': c, 'active': True}]))
                write(f'{sub}/queries.config', repr(queries))
                write(f'{sub}/protocol.json', json.dumps({'query': {'1': query_protocol()}, 'total': {}}))
                resultsets.write_result_sets([run], f'{sub}/query_1_{kind}_{c}.parquet')
            self.assertEqual(tools.merge_partial_results(base, CODE, quiet=True), [])
            return resultsets.read_protocol(base + CODE)['query']['1']['warnings']['B']

    def check(self, different, *args, **kwargs):
        for kind, expected in [('resultset_complete', 'Different at run #1'), ('resultset', 'Different')]:
            with self.subTest(kind=kind):
                self.assertEqual(self.warning(args[0], kind, **kwargs), expected if different else '')

    def test_same(self):
        self.check(False, self.ROW)
        self.check(False, [['5', 'x'], ['1', '2.0']], rows_first=[['1', '2.0'], ['5', 'x']])

    def test_other_value(self):
        self.check(True, [['1', '3.0']])

    def test_no_rows(self):
        self.check(True, [])

    def test_other_titles(self):
        self.check(True, self.ROW, titles=['ID', 'SUM'])

    def test_row_repeated(self):
        self.check(True, self.ROW * 2)

    def test_additional_row_repeated(self):
        self.check(True, self.ROW + [['5', '5.0']] * 2)

    def test_repeated_on_both_sides(self):
        self.check(False, self.ROW * 2, rows_first=self.ROW * 2)

    def test_precision_of_the_query(self):
        rows = [['1', '2.001']]
        self.check(True, rows, precision=4)
        self.check(False, rows, precision=2)
        self.check(False, rows, precision=0)
        # without precision: as in a run
        self.check(True, rows)


if __name__ == '__main__':
    unittest.main()
