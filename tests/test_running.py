"""
The public class Benchmarker (issues #378, #379, #381): reading the configuration, adding connections, preparing a result
folder for other benchmarkers, default parameters per experiment, and running.

RunTest needs a Java runtime and the SQLite JDBC driver, as test_benchmark_sqlite; the other tests run nothing.
Run from the repository root: python -m unittest tests.test_running
"""
import contextlib
import copy
import inspect
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import SEGMENTS, create_database, find_jar, find_java

import dbmsbenchmarker
from dbmsbenchmarker import Benchmarker, Experiment, Inspector, OutputOptions, benchmarker as engine, parameter
from dbmsbenchmarker.exceptions import ArgumentError, ConfigFileNotFoundError, ConfigurationError, ResultFormatError

TIMER = {'connection': {'active': True}, 'datatransfer': {'active': True, 'sorted': True, 'compare': 'result',
                                                           'store': 'parquet', 'precision': 0}}
QUERIES = {
    'name': 'Workload', 'defaultParameters': {'SF': '1', 'OTHER': 'x'},
    'connectionmanagement': {'timeout': 60, 'numProcesses': 1, 'runsPerConnection': 0, 'singleConnection': False},
    'queries': [
        {'title': 'Count', 'query': 'SELECT COUNT(*) AS c FROM orders', 'numRun': 2, 'timer': TIMER},
        {'title': 'Random segment', 'numRun': 8, 'timer': TIMER,
         'query': "SELECT COUNT(*) AS c, {SF} AS sf FROM customer WHERE segment = '{SEGMENT}'",
         'parameter': {'SEGMENT': {'type': 'list', 'size': 1, 'range': list(SEGMENTS)}}},
    ]}


def write(folder, queries=QUERIES, connections=('A',)):
    """Config files in a new folder; connections are names or configurations."""
    os.makedirs(folder, exist_ok=True)
    connections = [c if isinstance(c, dict) else {'name': c, 'active': True} for c in connections]
    for name, content in [('queries.config', queries), ('connections.config', connections)]:
        with open(f'{folder}/{name}', 'w') as file:
            json.dump(content, file)


class BenchmarkerTestCase(unittest.TestCase):

    def setUp(self):
        self.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-running-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        self.config = self.base + '/config'
        self.results = self.base + '/results'
        os.makedirs(self.results)
        write(self.config)
        # as after the start of the program
        patch = mock.patch.object(parameter, 'defaultParameters', {})
        patch.start()
        self.addCleanup(patch.stop)

    def load(self, result_path=None, config_folder='config', **kwargs):
        benchmarker = Benchmarker(result_path or self.results, batch=True, **kwargs)
        benchmarker.load_config(self.config if config_folder == 'config' else config_folder)
        return benchmarker

    def stored(self, benchmarker, name):
        with open(f'{benchmarker.path}/{name}') as file:
            return json.load(file)


class ConfigurationTest(BenchmarkerTestCase):

    def test_new_result_folder(self):
        benchmarker = self.load(code=1234)
        self.assertEqual((benchmarker.code, benchmarker.path), ('1234', self.results + '/1234'))
        self.assertEqual(list(benchmarker.queries), [1, 2])
        self.assertEqual(list(benchmarker.connections), ['A'])
        self.assertEqual(benchmarker.workload['name'], 'Workload')
        self.assertNotIn('queries', benchmarker.workload)
        self.assertEqual(sorted(os.listdir(benchmarker.path)), ['connections.config', 'queries.config'])
        self.assertIn('1234', repr(benchmarker))

    def test_folder_of_the_working_directory(self):
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.config)
        benchmarker = Benchmarker(code=7)
        benchmarker.load_config()
        self.assertEqual(list(benchmarker.connections), ['A'])
        self.assertTrue(os.path.isfile(self.config + '/7/queries.config'))
        # Windows does not delete the working directory
        os.chdir(self.base)

    def test_home_directory(self):
        with mock.patch.dict(os.environ, {'HOME': self.base, 'USERPROFILE': self.base}):
            benchmarker = Benchmarker('~/results', code=1)
            benchmarker.load_config('~/config')
        self.assertEqual(benchmarker.path, self.results + '/1')

    def test_existing_result_folder_uses_its_own_files(self):
        first = self.load(code=1)
        write(self.base + '/other', {**QUERIES, 'name': 'Other'}, ['B'])
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.base + '/other')
        again = self.load(first.path, config_folder=None)
        os.chdir(self.base)
        self.assertEqual((again.workload['name'], list(again.connections)), ('Workload', ['A']))
        self.assertEqual(again.code, '1')

    def test_names_of_files(self):
        write(self.base + '/other', connections=['B'])
        benchmarker = Benchmarker(self.results, code=1)
        benchmarker.load_config(connection_file=self.base + '/other/connections.config',
                                query_file=self.config + '/queries.config')
        self.assertEqual(list(benchmarker.connections), ['B'])

    def test_wrong_arguments(self):
        for name, call in {
            'folder': lambda: Benchmarker(self.base + '/missing'),
            'working': lambda: Benchmarker(self.results, working='queries'),
            'query': lambda: self.load(query=3).run(),
            'connection': lambda: self.load(connection='B').run(),
            'resume with new parameters': lambda: self.load().run(resume=True, recreate_parameters=True),
            'connection without name': lambda: self.load().add_connection({'active': True}),
        }.items():
            with self.subTest(name), self.assertRaises(ArgumentError):
                call()
        with self.assertRaises(TypeError):
            # all but the folder are given by name
            Benchmarker(self.results, 'query')

    def test_missing_files(self):
        with self.assertRaises(ConfigFileNotFoundError):
            self.load(config_folder=self.base + '/missing')

    def test_without_configuration(self):
        benchmarker = Benchmarker(self.results)
        for call in [benchmarker.run, benchmarker.prepare, lambda: benchmarker.workload,
                     lambda: benchmarker.add_connection({'name': 'B'})]:
            with self.assertRaisesRegex(ConfigurationError, 'load_config'):
                call()

    def test_newer_format(self):
        benchmarker = self.load(code=1)
        before = self.stored(benchmarker, 'queries.config')
        with open(benchmarker.path + '/protocol.json', 'w') as file:
            json.dump({'format_version': 99, 'query': {}}, file)
        # also if the folder is given by its code
        for arguments in [{'result_path': benchmarker.path}, {'code': 1}]:
            with self.subTest(**arguments), self.assertRaises(ResultFormatError):
                self.load(default_parameters={'SF': '5'}, **arguments)
        self.assertEqual(self.stored(benchmarker, 'queries.config'), before)


class PrepareTest(BenchmarkerTestCase):

    def test_prepare(self):
        benchmarker = self.load(code=1)
        benchmarker.add_connection({'name': 'B', 'info': 'added'})
        benchmarker.queries[1]['active'] = False
        benchmarker.workload['info'] = 'changed'
        benchmarker.prepare()
        connections = self.stored(benchmarker, 'connections.config')
        self.assertEqual([c['name'] for c in connections], ['A', 'B'])
        queries = self.stored(benchmarker, 'queries.config')
        self.assertEqual(queries['info'], 'changed')
        self.assertEqual([q['active'] for q in queries['queries']], [False, True])
        parameters = self.stored(benchmarker, 'protocol.json')['query']['2']['parameter']
        self.assertEqual(len(parameters), 8)
        self.assertLessEqual({p['SEGMENT'] for p in parameters}, set(SEGMENTS))

    def test_prepare_for_several_connections(self):
        # as Bexhoma does, one benchmarker per connection
        write(self.config, connections=[])
        parameters = []
        for name in ['A', 'B', 'B']:
            benchmarker = Benchmarker(self.results, code=1, connection=name, working='connection')
            exists = os.path.isfile(benchmarker.path + '/connections.config')
            benchmarker.load_config(None if exists else self.config)
            benchmarker.add_connection({'name': name})
            benchmarker.prepare()
            parameters.append(self.stored(benchmarker, 'protocol.json')['query']['2']['parameter'])
        self.assertEqual([c['name'] for c in self.stored(benchmarker, 'connections.config')], ['A', 'B'])
        # drawn once for all
        self.assertEqual(parameters[1:], parameters[:-1])

    def test_replaced_connection(self):
        benchmarker = self.load()
        benchmarker.add_connection({'name': 'A', 'info': 'new'})
        benchmarker.prepare()
        self.assertEqual([c['info'] for c in self.stored(benchmarker, 'connections.config')], ['new'])

    def test_seed(self):
        parameters = []
        for code in [1, 2]:
            benchmarker = self.load(code=code, seed=42)
            benchmarker.prepare()
            parameters.append(self.stored(benchmarker, 'protocol.json')['query']['2']['parameter'])
        self.assertEqual(*parameters)

    def test_query_template(self):
        benchmarker = self.load(query_template={'numRun': 3})
        self.assertEqual([q['numRun'] for q in benchmarker.queries.values()], [3, 3])
        # the template of the process is not used
        with mock.patch.object(engine.tools.query, 'template', {'numRun': 9}):
            self.assertEqual(self.load(code=5).queries[1]['numRun'], 2)

    def test_anonymous_names_of_added_connections(self):
        write(self.config, connections=['A', {'name': 'B', 'alias': 'Alias'}, 'C'])
        benchmarker = self.load(anonymize=True, unanonymize=['C'])
        for name in ['D', 'E', 'D']:
            benchmarker.add_connection({'name': name})
        names = benchmarker._engine.anonymizer
        self.assertEqual({name: names[name] for name in 'ABCE'},
                         {'A': 'DBMS A', 'B': 'Alias', 'C': 'C', 'E': 'DBMS C'})
        self.assertEqual(len(set(names.values())), 5)


class DefaultParametersTest(BenchmarkerTestCase):

    def test_argument_wins_and_is_stored(self):
        given = {'SF': '30'}
        benchmarker = self.load(default_parameters=given)
        self.assertEqual(benchmarker.workload['defaultParameters'], {'SF': '30', 'OTHER': 'x'})
        self.assertEqual(self.stored(benchmarker, 'queries.config')['defaultParameters'], {'SF': '30', 'OTHER': 'x'})
        self.assertEqual(given, {'SF': '30'})
        # an existing result folder keeps them
        self.assertEqual(self.load(benchmarker.path, None).workload['defaultParameters'], {'SF': '30', 'OTHER': 'x'})

    def test_two_experiments_do_not_influence_each_other(self):
        first, second = self.load(code=1, default_parameters={'SF': '10'}), self.load(code=2)
        for benchmarker in [first, second]:
            benchmarker.prepare()
        for benchmarker, scale_factor in [(first, '10'), (second, '1')]:
            self.assertIn(f'{scale_factor} AS sf', benchmarker._engine.getQueryString(2, 'A'))
        self.assertEqual(parameter.defaultParameters, {})

    def test_changed_in_the_workload(self):
        benchmarker = self.load()
        benchmarker.workload['defaultParameters'] = {'SF': '7'}
        benchmarker.prepare()
        self.assertIn('7 AS sf', benchmarker._engine.getQueryString(2, 'A'))
        self.assertEqual(self.stored(benchmarker, 'queries.config')['defaultParameters'], {'SF': '7'})

    def test_assigned_global_is_an_error(self):
        parameter.defaultParameters = {'SF': '30'}
        with self.assertRaisesRegex(ConfigurationError, 'default_parameters'):
            self.load()

    def test_global_of_the_old_classes_is_no_error(self):
        benchmarker = self.load(code=1)
        engine.inspector(self.results, '1', silent=True)
        self.assertEqual(parameter.defaultParameters, {'SF': '1', 'OTHER': 'x'})
        self.assertEqual(self.load(benchmarker.path, None, default_parameters={'SF': '2'}).workload['defaultParameters']['SF'], '2')


class RunTest(BenchmarkerTestCase):

    def setUp(self):
        super().setUp()
        jar = find_jar()
        if jar is None or not find_java():
            message = 'needs a Java runtime and the SQLite JDBC driver in tests/jars/ or DBMSBENCHMARKER_SQLITE_JAR'
            if os.environ.get('CI'):
                raise RuntimeError(message)
            raise unittest.SkipTest(message)
        create_database(self.base + '/shop.db')
        self.connection = {'name': 'A', 'active': True, 'JDBC': {
            'driver': 'org.sqlite.JDBC', 'url': f'jdbc:sqlite:{self.base}/shop.db', 'auth': ['', ''],
            'jar': [jar.replace('\\', '/')]}}
        write(self.config, connections=[self.connection])

    def run_quietly(self, benchmarker, **kwargs):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return benchmarker.run(**kwargs)

    def test_run_and_resume(self):
        first = self.run_quietly(self.load(code=1, default_parameters={'SF': '10'}, output=OutputOptions(none=True)))
        self.assertIsInstance(first, Experiment)
        self.assertEqual((first.code, list(first.connections)), ('1', ['A']))
        self.assertTrue(first.errors().empty, first.errors())
        self.assertEqual(first.successful_queries(), [1, 2])
        self.assertEqual({float(v) for v in first.reference_result_set(2)['SF']}, {10.0})
        self.assertEqual(first.workload['defaultParameters']['SF'], '10')
        # the evaluation is stored
        self.assertEqual(Inspector(self.results).load(1).times().to_dict(), first.times().to_dict())

        benchmarker = self.load(first.path, None)
        benchmarker.add_connection({**copy.deepcopy(self.connection), 'name': 'B'})
        second = self.run_quietly(benchmarker, resume=True)
        # only the new connection was run, with the parameters of the first one
        self.assertEqual(second.times(connections=['A']).to_dict('list'), first.times().to_dict('list'))
        self.assertEqual(second.successful_queries(), [1, 2])
        self.assertTrue(second.warnings().empty, second.warnings())
        self.assertEqual(second.parameters(2).to_dict(), first.parameters(2).to_dict())

    def test_run_uses_prepared_parameters_until_they_are_recreated(self):
        benchmarker = self.load(code=1, seed=1)
        benchmarker.prepare()
        prepared = [p['SEGMENT'] for p in self.stored(benchmarker, 'protocol.json')['query']['2']['parameter']]
        # query-wise, which used to draw new parameters
        experiment = self.run_quietly(benchmarker)
        self.assertEqual(experiment.parameters(2)['SEGMENT'].tolist(), prepared)
        self.assertEqual(experiment.successful_queries(), [1, 2])
        again = self.run_quietly(self.load(benchmarker.path, None, seed=2, query=2), recreate_parameters=True)
        self.assertNotEqual(again.parameters(2)['SEGMENT'].tolist(), prepared)
        # the other query was not run again
        self.assertEqual(again.times(query=1).to_dict('list'), experiment.times(query=1).to_dict('list'))
        self.assertNotEqual(again.times(query=2)['ms'].tolist(), experiment.times(query=2)['ms'].tolist())

    def test_subfolder_and_anonymized(self):
        write(self.config, connections=[self.connection, {**self.connection, 'name': 'B'}])
        benchmarker = self.load(code=1, subfolder='part', query=1, anonymize=True, unanonymize=['B'])
        experiment = self.run_quietly(benchmarker)
        self.assertEqual(os.path.basename(experiment.path), 'part')
        self.assertEqual(benchmarker.code, '1')
        self.assertEqual(list(experiment.connections), ['DBMS A', 'B'])
        self.assertEqual(experiment.successful_queries(), [1])
        # the result folder has the real names
        self.assertEqual(list(Inspector(self.results + '/1').load('part').connections), ['A', 'B'])


class PublicNamesTest(unittest.TestCase):

    def test_exported(self):
        self.assertLessEqual({'Benchmarker', 'OutputOptions'}, set(dbmsbenchmarker.__all__))
        self.assertIs(OutputOptions, engine.OutputOptions)

    def test_arguments(self):
        """The arguments are those listed in #379."""
        self.assertEqual(list(inspect.signature(Benchmarker).parameters), [
            'result_path', 'working', 'batch', 'query', 'connection', 'connection_alias', 'rename_connection',
            'rename_alias', 'anonymize', 'unanonymize', 'num_processes', 'num_streams', 'seed', 'code', 'subfolder',
            'stream_id', 'stream_shuffle', 'output', 'query_template', 'reconnect_wait', 'default_parameters'])


if __name__ == '__main__':
    unittest.main()
