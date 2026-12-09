"""
Config files (queries.config, connections.config) may be JSON or a Python literal; in the result folder they are JSON.

Run from the repository root: python -m unittest tests.test_config_formats -v
"""
import json
import os
import shutil
import tempfile
import unittest

import numpy as np

from dbmsbenchmarker import benchmarker, tools

CONNECTIONS = [{
    'name': 'PostgreSQL',
    'active': True,
    'JDBC': {'driver': 'org.postgresql.Driver', 'url': 'jdbc:postgresql://localhost:5432/DBMSBENCHMARKER_DATABASE',
             'auth': ['user', ''], 'jar': ['jars/postgresql.jar']},
    'monitoring': None,
}]


class ConfigFormatsTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-config-')

    def tearDown(self):
        shutil.rmtree(self.folder, ignore_errors=True)

    def write(self, name, text):
        filename = os.path.join(self.folder, name)
        with open(filename, 'w') as file:
            file.write(text)
        return filename

    def test_parse_json(self):
        self.assertEqual(tools.parse_config(json.dumps(CONNECTIONS)), CONNECTIONS)

    def test_parse_python_literal(self):
        self.assertEqual(tools.parse_config(repr(CONNECTIONS)), CONNECTIONS)

    def test_parse_python_literal_with_comment(self):
        self.assertEqual(tools.parse_config("{'name': 'TPC-H'} # workload\n"), {'name': 'TPC-H'})

    def test_copy_stores_json(self):
        for name, text in [('connections.json', json.dumps(CONNECTIONS, indent=2)),
                           ('connections.py.config', "# connections\n" + repr(CONNECTIONS))]:
            with self.subTest(source=name):
                source = self.write(name, text)
                target = os.path.join(self.folder, 'connections.config')
                benchmarker.copy_config_atomic(source, target)
                with open(target) as file:
                    self.assertEqual(json.loads(file.read()), CONNECTIONS)

    def test_config_to_text_is_json(self):
        config = {'tuple': (1, 2), 'numpy': np.float64(1.5), 'array': np.array([1, 2]), 'none': None, 'flag': True}
        self.assertEqual(json.loads(tools.config_to_text(config)),
                         {'tuple': [1, 2], 'numpy': 1.5, 'array': [1, 2], 'none': None, 'flag': True})

    def test_rename_connection(self):
        connections = [dict(CONNECTIONS[0], alias='DBMS A', JDBC=dict(CONNECTIONS[0]['JDBC'])),
                       {'name': 'Other', 'alias': 'DBMS B', 'JDBC': {'url': 'jdbc:x/DBMSBENCHMARKER_SCHEMA'}}]
        tools.rename_connection(connections, 'PostgreSQL', 'PostgreSQL-1', 'DBMS A', 'DBMS A-1', database='tpch',
                                schema='public')
        first, other = connections
        self.assertEqual(list(first)[:3], ['name', 'orig_name', 'active'])
        self.assertEqual((first['name'], first['orig_name'], first['alias'], first['orig_alias']),
                         ('PostgreSQL-1', 'PostgreSQL', 'DBMS A-1', 'DBMS A'))
        self.assertEqual(first['JDBC']['url'], 'jdbc:postgresql://localhost:5432/tpch')
        self.assertEqual((other['name'], other['alias']), ('Other', 'DBMS B'))
        self.assertNotIn('orig_name', other)
        self.assertEqual(other['JDBC']['url'], 'jdbc:x/public')


if __name__ == '__main__':
    unittest.main()
