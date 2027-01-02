"""
End-to-end test of the command dbmsbenchmarker (issue #385) against SQLite: a new experiment, resuming it, running it
again with other parameters, independent processes, and the benchmarkers of Bexhoma's pods with the merge after them.

Needs a Java runtime and the SQLite JDBC driver, see test_benchmark_sqlite.py.

Run from the repository root: python -m unittest tests.test_command_sqlite -v
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import CONNECTIONS, NUM_RUN, QUERIES, create_database, find_jar, find_java
from test_pipeline_sqlite import PODS, run

from dbmsbenchmarker import Benchmarker, Inspector


class CommandSQLiteTest(unittest.TestCase):

    def setUp(self):
        jar = find_jar()
        if jar is None or not find_java():
            message = 'needs a Java runtime and the SQLite JDBC driver in tests/jars/ or DBMSBENCHMARKER_SQLITE_JAR'
            if os.environ.get('CI'):
                raise RuntimeError(message)
            raise unittest.SkipTest(message)
        self.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-command-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        self.results = self.base + '/results'
        self.config = self.base + '/config'
        os.makedirs(self.results)
        os.makedirs(self.config)
        create_database(self.base + '/shop.db')
        self.connections = [{'name': name, 'active': True, 'JDBC': {
            'driver': 'org.sqlite.JDBC', 'url': f'jdbc:sqlite:{self.base}/shop.db', 'auth': ['', ''],
            'jar': [jar.replace('\\', '/')]}} for name in CONNECTIONS]
        self.write('connections.config', self.connections)
        self.write('queries.config', QUERIES)

    def write(self, name, content):
        with open(f'{self.config}/{name}', 'w') as file:
            json.dump(content, file)

    def command(self, *argv):
        process = run('-m', 'dbmsbenchmarker.scripts.command', *argv, '-r', self.results)
        self.assertEqual(process.returncode, 0, process.stdout[-3000:] + process.stderr[-3000:])
        return process.stdout

    def check(self, code, connections):
        experiment = Inspector(self.results).load(code)
        self.assertEqual(sorted(experiment.connections), sorted(connections))
        self.assertTrue(experiment.errors().empty, experiment.errors())
        self.assertTrue(experiment.warnings().empty, experiment.warnings())
        for query, num_run in NUM_RUN.items():
            self.assertEqual(experiment.measures(query, name='execution').shape, (len(connections), num_run))
        return experiment

    def test_run_resume_and_recreate(self):
        printed = self.command('run', '-f', self.config, '-b', '-c', CONNECTIONS[0], '--evaluation', 'yes')
        code, = os.listdir(self.results)
        self.assertIn(f'Experiment {code} for {CONNECTIONS[0]} has been finished', printed)
        first = Inspector(self.results).load(code)
        times = first.measures(3, name='execution').loc[CONNECTIONS[0]].to_list()
        # the other connection is missing
        self.command('run', '-e', code, '-b', '--resume', '--evaluation', 'yes')
        resumed = self.check(code, CONNECTIONS)
        np.testing.assert_allclose(resumed.measures(3, name='execution').loc[CONNECTIONS[0]], times, rtol=1e-9)
        self.assertEqual(resumed.parameters(3).to_dict(), first.parameters(3).to_dict())
        # all again: same parameters
        self.command('run', '-e', code, '-b', '--evaluation', 'yes', '-w', 'query')
        again = self.check(code, CONNECTIONS)
        self.assertNotEqual(again.measures(3, name='execution').loc[CONNECTIONS[0]].to_list(), times)
        self.assertEqual(again.parameters(3).to_dict(), first.parameters(3).to_dict())
        # 3 segments and 6 runs: the same parameters by chance with a probability of 1/729 each time
        for _ in range(3):
            self.command('run', '-e', code, '-b', '--evaluation', 'yes', '--recreate-parameters')
            if self.check(code, CONNECTIONS).parameters(3).to_dict() != first.parameters(3).to_dict():
                break
        else:
            self.fail('the parameters have not changed')
        self.assertEqual(os.listdir(self.results), [code])
        process = run('-m', 'dbmsbenchmarker.scripts.command', 'run', '-r', self.results, '-e', code, '-c', 'X')
        self.assertEqual(process.returncode, 1)
        self.assertIn("Error: Unknown connection 'X'", process.stderr)

    def test_parallel_processes(self):
        """The workload reconnects for each query, so each stream starts processes of its own."""
        self.assertIs(QUERIES['connectionmanagement']['singleConnection'], False)
        self.parallel_processes()

    def test_parallel_processes_with_a_single_connection(self):
        self.write('queries.config', {**QUERIES, 'connectionmanagement': {'timeout': 60}})
        self.parallel_processes()

    def parallel_processes(self):
        self.command('run', '-f', self.config, '-b', '-e', '77', '-p', '2', '--parallel-processes', '-s', '1234',
                     '--evaluation', 'yes')
        self.assertEqual(os.listdir(self.results), ['77'])
        self.check('77', [f'{connection}-{stream}' for connection in CONNECTIONS for stream in [1, 2]])

    def test_pods(self):
        """As Bexhoma: a prepared experiment, one benchmarker per connection with its own connection file."""
        benchmarker = Benchmarker(self.results, code='88')
        benchmarker.load_config(self.config)
        benchmarker.prepare()
        for connection in self.connections:
            self.write(f"{connection['name']}.config", [connection])
            self.command('run', '-e', '88', '-b', '-f', self.config, '--copy-subfolder',
                         '--subfolder', connection['name'], '--max-subfolders', '1', '-c', connection['name'],
                         '--connection-alias', connection['name'], '--connection-file', f"{connection['name']}.config",
                         '--stream-id', '1')
        # a surplus pod
        self.assertIn('No free subfolder', self.command(
            'run', '-e', '88', '--copy-subfolder', '--subfolder', CONNECTIONS[0], '--max-subfolders', '1',
            '-c', CONNECTIONS[0]))
        self.command('merge')
        self.command('read', '--evaluation', 'basic')
        self.check('88', PODS)


if __name__ == '__main__':
    unittest.main()
