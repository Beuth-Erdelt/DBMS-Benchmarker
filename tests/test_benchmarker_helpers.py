"""
Helpers of the benchmarker, as their docstrings describe them: connection management and
random parameters.

Run from the repository root: python -m unittest tests.test_benchmarker_helpers
"""
import logging
import unittest
from types import SimpleNamespace

import pandas as pd

from dbmsbenchmarker import benchmarker

Benchmarker = benchmarker.benchmarker


def fake_benchmarker(query, queryconfig=None, connection=None, seed=None):
    """The attributes of a benchmarker these helpers read."""
    fake = SimpleNamespace(
        queries=[query],
        queryconfig=queryconfig or {},
        connectionmanagement={'numProcesses': 1, 'runsPerConnection': 0, 'timeout': 600, 'singleConnection': True},
        dbms={'A': SimpleNamespace(connectiondata=connection or {})},
        protocol={'query': {'1': {'parameter': []}}},
        seed=seed,
        logger=logging.getLogger('test'),
    )
    fake.configuredConnectionManagement = lambda *args: Benchmarker.configuredConnectionManagement(fake, *args)
    fake.init_random_seed = lambda offset=0: Benchmarker.init_random_seed(fake, offset)
    return fake


class ConnectionManagerTest(unittest.TestCase):

    def manager(self, **kwargs):
        return Benchmarker.getConnectionManager(fake_benchmarker(**kwargs), 1, 'A')

    def test_defaults_of_the_benchmarker(self):
        result = self.manager(query={'numRun': 10})
        # runsPerConnection 0: all runs of a client in one connection
        self.assertEqual(result, {'numProcesses': 1, 'runsPerConnection': 10, 'timeout': 600, 'singleConnection': True})

    def test_workload_then_connection_then_query(self):
        result = self.manager(query={'numRun': 10, 'connectionmanagement': {'timeout': 5}},
                              queryconfig={'connectionmanagement': {'numProcesses': 4, 'timeout': 60, 'singleConnection': False}},
                              connection={'connectionmanagement': {'numProcesses': 2, 'runsPerConnection': 3}})
        self.assertEqual(result['numProcesses'], 2)
        self.assertEqual(result['runsPerConnection'], 3)
        self.assertEqual(result['timeout'], 5)

    def test_zero_means_one_client_and_no_limit(self):
        result = self.manager(query={'numRun': 9, 'connectionmanagement': {'numProcesses': 0, 'timeout': 0}})
        self.assertEqual((result['numProcesses'], result['timeout'], result['runsPerConnection']), (1, None, 9))

    def test_runs_split_over_clients_rounded_up(self):
        result = self.manager(query={'numRun': 10, 'connectionmanagement': {'numProcesses': 4, 'singleConnection': False}})
        self.assertEqual(result['runsPerConnection'], 3)

    def test_single_connection_is_one_client(self):
        """The runs are sent one after the other over one connection, whatever is configured (#365)."""
        management = {'numProcesses': 4, 'runsPerConnection': 5}
        for place in [dict(query={'numRun': 20, 'connectionmanagement': management}),
                      dict(query={'numRun': 20}, queryconfig={'connectionmanagement': management}),
                      dict(query={'numRun': 20}, connection={'connectionmanagement': management})]:
            with self.subTest(place=list(place)):
                result = self.manager(**place)
                self.assertEqual((result['numProcesses'], result['runsPerConnection']), (1, 20))
                fake = fake_benchmarker(**place)
                self.assertEqual(Benchmarker.configuredConnectionManagement(fake, 1, 'A')['numProcesses'], 4)

    def test_parallel_clients_per_connection(self):
        fake = fake_benchmarker({'numRun': 4}, connection={'connectionmanagement': {'numProcesses': 4, 'singleConnection': False}})
        fake.dbms['B'] = SimpleNamespace(connectiondata={'connectionmanagement': {'numProcesses': 4}})
        fake.queries.append({'numRun': 4, 'active': False, 'connectionmanagement': {'numProcesses': 9}})
        fake.getConnectionManager = lambda *args: Benchmarker.getConnectionManager(fake, *args)
        self.assertEqual(benchmarker.parallel_clients(fake), {'A': 4, 'B': 1})


class ParametersTest(unittest.TestCase):

    QUERY = {'numRun': 5, 'parameter': {'X': {'type': 'integer', 'range': [1, 1000]}}}

    def draw(self, seed, overwrite=False, fake=None):
        fake = fake or fake_benchmarker(dict(self.QUERY, parameter={'X': dict(self.QUERY['parameter']['X'])}), seed=seed)
        Benchmarker.generateAllParameters(fake, overwrite=overwrite)
        return fake

    def test_one_set_per_run_and_repeatable_with_a_seed(self):
        first = self.draw(seed=7).protocol['query']['1']['parameter']
        self.assertEqual(len(first), 5)
        self.assertEqual(self.draw(seed=7).protocol['query']['1']['parameter'], first)

    def test_kept_unless_overwrite(self):
        fake = self.draw(seed=7)
        kept = fake.protocol['query']['1']['parameter']
        fake.seed = 8
        self.assertIs(self.draw(seed=None, fake=fake).protocol['query']['1']['parameter'], kept)
        self.assertIsNot(self.draw(seed=None, overwrite=True, fake=fake).protocol['query']['1']['parameter'], kept)

    def test_random_run(self):
        runs = {Benchmarker.getRandomRun(fake_benchmarker({'numRun': 3}), 1) for _ in range(200)}
        self.assertEqual(runs, {0, 1, 2})


class SummaryTest(unittest.TestCase):
    """The parts of the summary that are more than a method of the experiment."""

    def test_pods_of_a_connection_are_merged(self):
        measures = pd.DataFrame({1: [10., 30., 5.], 2: [20., 40., 5.]}, index=['B-1', 'B-2', 'A'])
        experiment = SimpleNamespace(
            measures=lambda query: measures,
            connection_config=lambda: {'A': {'name': 'A'}, 'B-1': {'name': 'B-1', 'orig_name': 'B'},
                                       'B-2': {'name': 'B-2', 'orig_name': 'B'}})
        df = benchmarker.statistics_of_original_connections(experiment, 1)
        self.assertEqual(list(df.index), ['A', 'B'])
        self.assertEqual(df.loc['B', ['factor', 'n', 'Mean', 'Min', 'Max', '1st', 'Last']].to_list(),
                         [5, 4, 25, 10, 40, 10, 40])
        measures = measures.iloc[:0]
        self.assertTrue(benchmarker.statistics_of_original_connections(experiment, 1).empty)

    def test_message_flags(self):
        experiment = SimpleNamespace(queries={2: {}, 5: {}}, connections={'B': {}, 'A': {}})
        messages = pd.DataFrame([[5, 'B', 'x']], columns=['query', 'connection', 'message'])
        flags = benchmarker.message_flags(experiment, messages)
        self.assertEqual(flags.to_dict('index'), {'Q2': {'A': False, 'B': False}, 'Q5': {'A': False, 'B': True}})
        self.assertEqual(list(benchmarker.message_flags(experiment, messages, ['A']).columns), ['A'])


if __name__ == '__main__':
    unittest.main()
