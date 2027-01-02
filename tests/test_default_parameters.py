"""
Default parameters of a workload (defaultParameters in queries.config, e.g. the scale factor) belong to one experiment,
although parameter.defaultParameters is one dict for the process: loading an experiment must not hand them to the next
one. A program may set parameter.defaultParameters itself before it loads an experiment; then its values win. Loading
writes nothing to the result folder.

Run from the repository root: python -m unittest tests.test_default_parameters
"""
import json
import os
import shutil
import tempfile
import unittest
from unittest import mock

from dbmsbenchmarker import benchmarker, parameter


class DefaultParametersTest(unittest.TestCase):

    def setUp(self):
        self.results = tempfile.mkdtemp(prefix='dbmsbenchmarker-defaultparameters-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.results, ignore_errors=True)
        patch = mock.patch.object(parameter, 'defaultParameters', {})
        patch.start()
        self.addCleanup(patch.stop)

    def folder(self, code, defaults):
        config = {'name': 'test', 'queries': [{'title': 'Q1', 'query': 'SELECT {SF}', 'numRun': 1}]}
        if defaults is not None:
            config['defaultParameters'] = defaults
        os.makedirs(f'{self.results}/{code}')
        for name, content in [('queries.config', config), ('connections.config', [{'name': 'A', 'active': True}])]:
            with open(f'{self.results}/{code}/{name}', 'w') as file:
                json.dump(content, file)

    def load(self, code):
        experiment = benchmarker.inspector(self.results, code, silent=True)
        experiment.protocol['query']['1'] = {'parameter': [{'x': 1}]}
        return experiment

    def stored(self, code):
        with open(f'{self.results}/{code}/queries.config') as file:
            return json.load(file).get('defaultParameters')

    def test_loading_several_experiments_changes_none(self):
        self.folder('1', {'SF': '1', 'OTHER': 'x'})
        self.folder('2', {'SF': '10'})
        self.folder('3', None)
        for code in ['1', '2', '3', '1']:
            self.load(code)
        self.assertEqual([self.stored(code) for code in '123'], [{'SF': '1', 'OTHER': 'x'}, {'SF': '10'}, None])

    def test_parameters_of_the_experiment_loaded_last(self):
        # Bexhoma reads them after loading
        self.folder('1', {'SF': '1'})
        self.folder('2', {'SF': '10'})
        self.folder('3', None)
        for code, expected in [('1', {'SF': '1'}), ('2', {'SF': '10'}), ('3', {})]:
            self.load(code)
            self.assertEqual(parameter.defaultParameters, expected)

    def test_query_string_has_the_parameters_of_its_experiment(self):
        self.folder('1', {'SF': '1'})
        self.folder('2', {'SF': '10'})
        first, second = self.load('1'), self.load('2')
        self.assertEqual(first.getQueryString(1), 'SELECT 1')
        self.assertEqual(second.getQueryString(1), 'SELECT 10')

    def test_values_set_by_the_program_win(self):
        self.folder('1', {'SF': '1', 'OTHER': 'x'})
        self.folder('2', None)
        for code, expected in [('1', {'SF': '30', 'OTHER': 'x'}), ('2', {'SF': '30'})]:
            parameter.defaultParameters = {'SF': '30'}
            stored = self.stored(code)
            self.assertEqual(self.load(code).queryconfig['defaultParameters'], expected)
            self.assertEqual(self.stored(code), stored)
            self.assertEqual(parameter.defaultParameters, expected)

    def test_values_added_to_the_loaded_ones_stay_in_the_same_experiment(self):
        self.folder('1', {'SF': '1'})
        self.folder('2', {'SF': '10'})
        experiment = self.load('1')
        parameter.defaultParameters['STREAM'] = 2
        self.assertEqual(experiment.default_parameters(), {'SF': '1', 'STREAM': 2})
        self.assertEqual(self.load('1').default_parameters(), {'SF': '1', 'STREAM': 2})
        self.assertEqual(self.load('2').default_parameters(), {'SF': '10'})
        self.assertEqual([self.stored(code) for code in '12'], [{'SF': '1'}, {'SF': '10'}])


if __name__ == '__main__':
    unittest.main()
