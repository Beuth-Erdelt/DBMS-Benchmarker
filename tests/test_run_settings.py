"""
Settings of a run belong to the benchmarker object, not to the process (issue #290):

- the output options (-vq, -vs, -vr, -vp, -vn, -ve, -se) are an OutputOptions object per
  benchmarker; run_cli() no longer sets module globals, so a second run in the same
  process does not inherit the options of the first
- the query template (-pn, -sd, -dd) is given per benchmarker; tools.query.template is
  only a fallback, query objects no longer apply it, and an inspector never rewrites the
  queries.config of the result folder it reads

Run from the repository root: python -m unittest discover tests
"""
import os
import shutil
import tempfile
import unittest
import warnings
import zipfile
from types import SimpleNamespace
from unittest import mock

from dbmsbenchmarker import benchmarker, tools

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ZIP = os.path.join(REPO, 'tests', 'validations', 'sqlite_pipeline.zip')
CODE = '1700000000'


def new_benchmarker(folder, **kwargs):
    """A benchmarker that writes into a fresh result folder, without printing."""
    with mock.patch('builtins.print'):
        return benchmarker.benchmarker(result_path=folder, **kwargs)


class OutputOptionsTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

    def test_from_args(self):
        args = SimpleNamespace(verbose_queries=True, verbose_statistics=False, verbose_results=None,
                               verbose_process=1, verbose_none=False, verbose_explain=False, store_explain=True)
        self.assertEqual(benchmarker.OutputOptions._from_args(args),
                         benchmarker.OutputOptions(queries=True, process=True, store_explain=True))

    def test_each_benchmarker_has_its_own(self):
        loud = new_benchmarker(self.folder, output=benchmarker.OutputOptions(queries=True))
        default = new_benchmarker(self.folder)
        self.assertTrue(loud.output.queries)
        self.assertFalse(default.output.queries)

    def test_no_module_switches_are_set(self):
        # the switches only exist as deprecated names, always False
        for name in benchmarker._DEPRECATED_SWITCHES:
            with self.subTest(name=name):
                self.assertNotIn(name, vars(benchmarker))
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter('always')
                    self.assertFalse(getattr(benchmarker, name))
                self.assertTrue(any(issubclass(w.category, DeprecationWarning) for w in caught))
        with self.assertRaises(AttributeError):
            benchmarker.NO_SUCH_NAME  # noqa: B018

    def test_quiet_reaches_the_connections(self):
        connections = [{'name': 'A', 'active': True,
                        'JDBC': {'driver': 'org.example.Driver', 'url': 'jdbc:example', 'auth': ['', ''], 'jar': []}}]
        filename = os.path.join(self.folder, 'connections.config')
        with open(filename, 'w') as f:
            f.write(repr(connections))
        quiet = new_benchmarker(self.folder, output=benchmarker.OutputOptions(none=True))
        with mock.patch('builtins.print'):
            quiet.getConnectionsFromFile(filename)
        self.assertTrue(quiet.dbms['A'].quiet)


class QuietConnectTest(unittest.TestCase):

    def connect(self, quiet):
        connectiondata = {'name': 'A', 'init_SQL': ['SET a = 1'],
                          'JDBC': {'driver': 'org.example.Driver', 'url': 'jdbc:example', 'auth': ['', ''],
                                   'jar': 'example.jar', 'options': ['-Xmx1g']}}
        with mock.patch.object(tools.dbms, 'jars', []), \
                mock.patch.object(tools.jaydebeapi, 'connect', return_value=mock.MagicMock()), \
                mock.patch('builtins.print') as printed:
            if quiet:
                with self.assertNoLogs('dbmsbenchmarker', level='INFO'):
                    tools.dbms(connectiondata, quiet=quiet).connect()
                logged = []
            else:
                with self.assertLogs('dbmsbenchmarker.tools', level='INFO') as logs:
                    tools.dbms(connectiondata, quiet=quiet).connect()
                logged = logs.output
        self.assertFalse(printed.called)
        return logged

    def test_quiet_connection_logs_nothing(self):
        self.assertEqual(self.connect(quiet=True), [])

    def test_connection_logs_options_and_init_sql(self):
        logged = self.connect(quiet=False)
        self.assertTrue(any('JVM options' in line for line in logged))
        self.assertTrue(any('init_SQL' in line for line in logged))


class StreamOrderingOutputTest(unittest.TestCase):
    """The messages about the order of queries in a stream are logged, unless the output options say none."""

    def run_loop(self, method, none, queryconfig):
        holder = SimpleNamespace(output=benchmarker.OutputOptions(none=none), queries=[{}, {}, {}],
                                 queryconfig=queryconfig, stream_shuffle=1, stream_id=2, dbms={},
                                 overwrite=False, fixedQuery=None, fixedConnection=None,
                                 connectionmanagement={'singleConnection': True},
                                 init_random_seed=lambda stream_id: None, store_ordering=mock.Mock(),
                                 runBenchmark=mock.Mock(), generateReportsAll=mock.Mock())
        if none:
            with self.assertNoLogs('dbmsbenchmarker', level='INFO'):
                method(holder)
            logged = []
        else:
            with self.assertLogs('dbmsbenchmarker.benchmarker', level='INFO') as logs:
                method(holder)
            logged = logs.output
        return logged, holder.store_ordering.call_args.args[0]

    def test_ordering_from_query_file(self):
        queryconfig = {'stream_ordering': {1: [1, 2, 3], 2: [3, 1, 2]}}
        # the query file as stored in the result folder: JSON, keys are str
        stored = tools.parse_config(tools.config_to_text(queryconfig))
        for method in [benchmarker.benchmarker.runBenchmarksQuery, benchmarker.benchmarker.runBenchmarksConnection]:
            for config in [queryconfig, stored]:
                with self.subTest(method=method.__name__, keys=type(next(iter(config['stream_ordering']))).__name__):
                    logged, ordering = self.run_loop(method, False, config)
                    self.assertEqual(ordering, [3, 1, 2])
                    self.assertTrue(any('Ordering: [3, 1, 2]' in line for line in logged))
                    logged, ordering = self.run_loop(method, True, config)
                    self.assertEqual(ordering, [3, 1, 2])

    def test_stream_ordering_wraps_around(self):
        for ordering in [{1: [1, 2], 2: [2, 1]}, {'1': [1, 2], '2': [2, 1]}]:
            with self.subTest(ordering=ordering):
                self.assertEqual(tools.stream_ordering(ordering, 1), [1, 2])
                self.assertEqual(tools.stream_ordering(ordering, '2'), [2, 1])
                self.assertEqual(tools.stream_ordering(ordering, 3), [1, 2])

    def test_random_ordering(self):
        for method in [benchmarker.benchmarker.runBenchmarksQuery, benchmarker.benchmarker.runBenchmarksConnection]:
            with self.subTest(method=method.__name__):
                logged, ordering = self.run_loop(method, False, {})
                self.assertEqual(sorted(ordering), [1, 2, 3])
                self.assertTrue(any('We shuffle randomly' in line for line in logged))


class QueryTemplateFromArgsTest(unittest.TestCase):

    def args(self, num_run=0, store_data=None, discard_data=False):
        return SimpleNamespace(num_run=num_run, store_data=store_data, discard_data=discard_data)

    def test_no_option_gives_none(self):
        self.assertIsNone(benchmarker.query_template_from_args(self.args()))

    def test_options(self):
        self.assertEqual(benchmarker.query_template_from_args(self.args(num_run='5', store_data='csv')),
                         {'numRun': 5, 'timer': {'datatransfer': {'store': 'csv'}}})
        self.assertEqual(benchmarker.query_template_from_args(self.args(discard_data=True)),
                         {'timer': {'datatransfer': {'active': False, 'store': False}}})

    def test_discard_data_wins_over_the_query_file(self):
        template = benchmarker.query_template_from_args(self.args(discard_data=True))
        for datatransfer in [{'active': True}, {'active': True, 'compare': 'result', 'sorted': True, 'precision': 2},
                             {'active': True, 'store': ['csv', 'parquet']}]:
            with self.subTest(datatransfer=datatransfer):
                query = tools.query(tools.joinDicts({'query': 'SELECT 1', 'timer': {'datatransfer': datatransfer}}, template))
                self.assertFalse(query.withData)
                self.assertFalse(query.storeData)
                self.assertFalse(query.storeResultSet)
                self.assertEqual(query.storeResultSetFormat, [])


class QueryTemplateTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        with zipfile.ZipFile(ZIP) as z:
            z.extractall(self.folder)
        self.queries = os.path.join(self.folder, CODE, 'queries.config')
        with open(self.queries) as f:
            self.original = f.read()

    def num_runs(self):
        with open(self.queries) as f:
            return [q.get('numRun') for q in tools.parse_config(f.read())['queries']]

    def test_template_is_merged_into_queries_config(self):
        b = new_benchmarker(os.path.join(self.folder, CODE), query_template={'numRun': 7})
        with mock.patch('builtins.print'):
            b.getQueriesFromFile()
        self.assertEqual(set(self.num_runs()), {7})
        self.assertEqual(b.connectionmanagement['numRun'], 7)

    def test_query_objects_ignore_the_class_template(self):
        with mock.patch.object(tools.query, 'template', {'numRun': 99}):
            q = tools.query({'query': 'SELECT 1', 'numRun': 3})
        self.assertEqual(q.numRun, 3)

    def test_inspector_does_not_rewrite_queries_config(self):
        # a process that set the former class template, e.g. after a run with -pn
        with mock.patch.object(tools.query, 'template', {'numRun': 99}), mock.patch('builtins.print'):
            benchmarker.inspector(self.folder, CODE, silent=True)
        with open(self.queries) as f:
            self.assertEqual(f.read(), self.original)

    def test_class_template_is_still_a_fallback(self):
        # Bexhoma sets tools.query.template before it creates a benchmarker
        with mock.patch.object(tools.query, 'template', {'numRun': 5}):
            b = new_benchmarker(os.path.join(self.folder, CODE))
        self.assertEqual(b.query_template, {'numRun': 5})

    def test_template_is_copied(self):
        template = {'numRun': 2}
        b = new_benchmarker(os.path.join(self.folder, CODE), query_template=template)
        template['numRun'] = 3
        self.assertEqual(b.query_template, {'numRun': 2})


if __name__ == '__main__':
    unittest.main()
