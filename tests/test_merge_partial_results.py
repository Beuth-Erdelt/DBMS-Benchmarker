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

from dbmsbenchmarker import resultsets, tools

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


if __name__ == '__main__':
    unittest.main()
