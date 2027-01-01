"""
Result sets in Parquet files and protocol.json naming them (issue #330):

- result sets round-trip to the same lists: several runs, repeated titles, None, Decimal, dates, empty runs,
  hashes; a column of mixed or nested types and integers beyond 64 bits come back as text
- protocol.json names the files instead of holding the rows; an older protocol holding the rows is still read;
  a missing file gives a warning and no result sets
- a protocol written again rewrites only the result sets that changed
- store: 'dataframe' and 'pandas' (pickles in earlier versions) are stored as Parquet

Run from the repository root: python -m unittest tests.test_resultsets
"""
import datetime
import decimal
import json
import os
import shutil
import tempfile
import unittest
from unittest import mock

from dbmsbenchmarker import resultsets, tools


class ResultSetFileTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.filename = os.path.join(self.folder, 'r.parquet')

    def round_trip(self, data):
        resultsets.write_result_sets(data, self.filename)
        return resultsets.read_result_sets(self.filename)

    def test_same_lists(self):
        cases = {
            'runs': [[['A', 'B'], [1, 2.5], [3, None]], [['A', 'B'], [4, 5.0]]],
            'repeated titles': [[['X', 'X'], [1, 2]]],
            'decimal and date': [[['D', 'T'], [decimal.Decimal('1.10'), datetime.date(2020, 1, 1)]]],
            'empty run between': [[['A'], [1]], [], [['A'], [2]]],
            'titles only': [[['A']]],
            'no result sets': [[], []],
            'hash': [[['hash'], ['0f3a']]],
        }
        for name, data in cases.items():
            with self.subTest(case=name):
                self.assertEqual(self.round_trip(data), data)

    def test_mixed_and_nested_columns_as_text(self):
        self.assertEqual(self.round_trip([[['V'], [1], ['a'], [None]]]), [[['V'], ['1'], ['a'], [None]]])
        self.assertEqual(self.round_trip([[['V'], [(1, 2)]]]), [[['V'], ['(1, 2)']]])
        self.assertEqual(self.round_trip([[['V'], [2**70]]]), [[['V'], [str(2**70)]]])

    def test_first_run_as_frame(self):
        resultsets.write_result_sets([[['A', 'B'], [1, 'x']], [['A', 'B'], [2, 'y']]], self.filename)
        df = resultsets.result_set_as_frame(self.filename)
        self.assertEqual(list(df.columns), ['A', 'B'])
        self.assertEqual(df.values.tolist(), [[1, 'x']])


class SameResultSetTest(unittest.TestCase):

    def test_values(self):
        cases = [
            ('number and text of it', 1, '1.0', True),
            ('texts', 'a', 'b', False),
            ('None and None', None, None, True),
            ('None and number', None, 0, False),
            ('NaN and NaN', float('nan'), 'nan', True),
            ('dates', datetime.date(2020, 1, 1), datetime.date(2020, 1, 2), False),
            ('beyond the default precision', 1.0, 1.0 + 1e-12, True),
        ]
        for name, a, b, same in cases:
            with self.subTest(case=name):
                self.assertEqual(resultsets.same_result_set([['V'], [a]], [['V'], [b]]), same)

    def test_empty(self):
        self.assertTrue(resultsets.same_result_set([], []))
        self.assertFalse(resultsets.same_result_set([], [['V']]))


class ProtocolFilesTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.stored = [[['A'], [1]]]
        self.received = [[['A'], [2]]]
        self.protocol = {'query': {'1': {'dataStorage': self.stored, 'resultSets': {'X': self.received, 'Y': []},
                                         'warnings': {'X': 'Different'}}},
                         'total': {}}

    def read_json(self):
        with open(os.path.join(self.folder, 'protocol.json')) as f:
            return json.load(f)

    def test_protocol_names_files(self):
        resultsets.write_protocol(self.protocol, self.folder)
        query = self.read_json()['query']['1']
        self.assertEqual(query['dataStorage'], 'query_1_datastorage.parquet')
        self.assertEqual(query['resultSets'], {'X': 'query_1_resultsets_X.parquet', 'Y': []})
        # the protocol in memory is not changed
        self.assertIs(self.protocol['query']['1']['dataStorage'], self.stored)
        self.assertEqual(resultsets.read_protocol(self.folder), self.protocol)

    def test_older_protocol_holding_rows(self):
        with open(os.path.join(self.folder, 'protocol.json'), 'w') as f:
            json.dump(self.protocol, f)
        self.assertEqual(resultsets.read_protocol(self.folder), self.protocol)

    def test_missing_file_gives_warning(self):
        resultsets.write_protocol(self.protocol, self.folder)
        os.remove(os.path.join(self.folder, 'query_1_datastorage.parquet'))
        with self.assertLogs('dbmsbenchmarker.resultsets', level='WARNING'):
            protocol = resultsets.read_protocol(self.folder)
        self.assertEqual(protocol['query']['1']['dataStorage'], [])
        self.assertEqual(protocol['query']['1']['resultSets']['X'], self.received)

    def test_only_changed_result_sets_are_written(self):
        files = resultsets.ProtocolFiles()
        resultsets.write_protocol(self.protocol, self.folder, files)
        with mock.patch.object(resultsets, 'write_result_sets') as write:
            resultsets.write_protocol(self.protocol, self.folder, files)
            write.assert_not_called()
            self.protocol['query']['1']['resultSets']['X'] = [[['A'], [3]]]
            resultsets.write_protocol(self.protocol, self.folder, files)
            write.assert_called_once()

    def test_copy_with_files(self):
        resultsets.write_protocol(self.protocol, self.folder)
        target = os.path.join(self.folder, 'sub')
        os.makedirs(target)
        resultsets.copy_protocol(self.folder, target)
        self.assertEqual(resultsets.read_protocol(target), self.protocol)


class StoreFormatsTest(unittest.TestCase):

    def test_formats(self):
        self.assertEqual(tools.store_formats('csv'), ['csv'])
        self.assertEqual(tools.store_formats(['parquet', 'csv']), ['parquet', 'csv'])

    def test_pickle_formats_become_parquet(self):
        for old in ['dataframe', 'pandas']:
            with self.subTest(store=old), self.assertLogs('dbmsbenchmarker.tools', level='WARNING'):
                self.assertEqual(tools.store_formats([old, 'csv']), ['parquet', 'csv'])

    def test_query_default_is_parquet(self):
        query = tools.query({'query': 'SELECT 1', 'timer': {'datatransfer': {'active': True, 'compare': 'result'}}})
        self.assertEqual(query.storeResultSetFormat, ['parquet'])


if __name__ == '__main__':
    unittest.main()
