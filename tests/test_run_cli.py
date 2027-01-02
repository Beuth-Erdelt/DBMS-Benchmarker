"""
benchmarker.run_cli() and its parts (issue #302): the modes, a free subfolder for a stream (-cs, -sf, -ms),
sleeping and the start time, workload header and fixed database, reports, evaluation, and the parallel processes
of -pp. The benchmarker, the process pool, the merge and the evaluation are replaced by mocks; a real run is in
test_benchmark_sqlite and test_pipeline_sqlite.

Run from the repository root: python -m unittest tests.test_run_cli
"""
import contextlib
import io
import os
import shutil
import tempfile
import unittest
from unittest import mock

from dbmsbenchmarker import benchmarker
from dbmsbenchmarker.exceptions import ConfigurationError, NoFreeSubfolderError


def options(**kwargs):
    """The options of the command line, as scripts/cli.py passes them."""
    values = dict(mode='run', debug=False, batch=True, parallel_processes=False, numProcesses=None, verbose_none=False,
                  result_folder=None, config_folder=None, connection=None, connection_alias='', sleep=0,
                  subfolder=None, copy_subfolder=False, start_time=None, stream_id=None, max_subfolders=None,
                  working='connection', query=None, stream_shuffle=None, seed=None, workload_intro='',
                  workload_name='', fix_database='', fix_schema='', connection_file='connections.config',
                  query_file='queries.config', metrics=False, metrics_per_stream=False, generate_evaluation='no',
                  verbose_queries=False, verbose_statistics=False, verbose_results=False, verbose_process=False,
                  verbose_explain=False, store_explain=False, num_run=0, store_data=None, discard_data=False)
    values.update(kwargs)
    return values


def quietly(function, *args, **kwargs):
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        result = function(*args, **kwargs)
    return result, output.getvalue()


class FolderTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix='dbmsbenchmarker-runcli-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.config = self.folder + '/config'
        os.makedirs(self.config)
        with open(self.config + '/connections.config', 'w') as file:
            file.write(repr([{'name': 'A'}, {'name': 'B'}]))
        with open(self.config + '/queries.config', 'w') as file:
            file.write(repr({'name': 'w', 'queries': []}))


class RunModeTest(unittest.TestCase):

    def experiments(self, continuing=False):
        return mock.Mock(code='123', continuing=continuing)

    def test_messages_of_a_run(self):
        for stream, connection, message in [(None, None, 'Experiment 123 has been finished'),
                                            (2, None, 'Experiment 123 stream 2 has been finished'),
                                            (None, 'A', 'Experiment 123 for A has been finished'),
                                            (2, 'A', 'Experiment 123 stream 2 for A has been finished')]:
            with self.subTest(stream=stream, connection=connection):
                experiments = self.experiments()
                _, printed = quietly(benchmarker.run_mode, experiments,
                                     benchmarker.SimpleNamespace(mode='run', stream_id=stream, connection=connection))
                self.assertEqual(printed.strip(), message)
                experiments.runBenchmarks.assert_called_once_with()

    def test_run_continues_an_existing_folder(self):
        experiments = self.experiments(continuing=True)
        quietly(benchmarker.run_mode, experiments, benchmarker.SimpleNamespace(mode='run', stream_id=None, connection=None))
        experiments.continueBenchmarks.assert_called_once_with(overwrite=True)

    def test_read_and_continue(self):
        experiments = self.experiments(continuing=True)
        benchmarker.run_mode(experiments, benchmarker.SimpleNamespace(mode='read'))
        experiments.readBenchmarks.assert_called_once_with()
        benchmarker.run_mode(experiments, benchmarker.SimpleNamespace(mode='continue'))
        experiments.continueBenchmarks.assert_called_once_with(overwrite=False)
        _, printed = quietly(benchmarker.run_mode, self.experiments(), benchmarker.SimpleNamespace(mode='continue'))
        self.assertEqual(printed.strip(), 'Continue needs result folder')


class ClaimSubfolderTest(FolderTest):

    def args(self, **kwargs):
        return benchmarker.SimpleNamespace(**options(result_folder=self.folder, subfolder='pod', connection='A',
                                                     connection_alias='a', **kwargs))

    def test_first_free_number(self):
        os.makedirs(self.folder + '/pod-1')
        with mock.patch.object(benchmarker.time, 'sleep') as sleep:
            found, printed = quietly(benchmarker.claim_subfolder, self.args())
        self.assertEqual(found, ('pod-2', 'A-2', 'a-2'))
        self.assertTrue(os.path.isdir(self.folder + '/pod-2'))
        sleep.assert_called_once()
        self.assertIn('pod-2 is a suitable folder for free job number', printed)
        self.assertIn('Rename connection A to A-2', printed)

    def test_starts_at_the_stream(self):
        found, _ = quietly(benchmarker.claim_subfolder, self.args(stream_id='3', verbose_none=True))
        self.assertEqual(found, ('pod-3', 'A-3', 'a-3'))

    def test_no_free_number(self):
        os.makedirs(self.folder + '/pod-1')
        with mock.patch.object(benchmarker.time, 'sleep'), self.assertRaises(NoFreeSubfolderError) as raised:
            quietly(benchmarker.claim_subfolder, self.args(max_subfolders='1'))
        self.assertIn('pod-<number>', str(raised.exception))

    def test_needs_a_result_folder(self):
        args = self.args(copy_subfolder=True)
        args.result_folder = None
        with self.assertRaisesRegex(ConfigurationError, 'result folder'):
            benchmarker.check_subfolder_options(args)


class ContradictingOptionsTest(FolderTest):

    def test_discard_and_store_data(self):
        """Stops before anything is created."""
        with self.assertRaises(ConfigurationError) as stopped:
            quietly(benchmarker.run_cli, options(result_folder=self.folder + '/new', config_folder=self.config,
                                                 discard_data=True, store_data='csv'))
        self.assertIn('--discard-data', str(stopped.exception))
        self.assertEqual(os.listdir(self.folder), ['config'])


class RunCliTest(FolderTest):

    def run_cli(self, **kwargs):
        experiments = mock.Mock(continuing=False, code='123', workload={}, reporter=[])
        with mock.patch.object(benchmarker, 'benchmarker', return_value=experiments) as created, \
                mock.patch.object(benchmarker, 'run_evaluation') as evaluation, \
                mock.patch.object(benchmarker, 'run_basic_evaluation') as basic, \
                mock.patch.object(benchmarker, 'wait_until') as wait, \
                mock.patch.object(benchmarker.time, 'sleep') as sleep, \
                mock.patch.object(benchmarker.reporter, 'metricer') as metricer:
            result, printed = quietly(benchmarker.run_cli, options(**kwargs))
        self.assertIs(result, experiments)
        return SimpleCalls(experiments, created, evaluation, basic, wait, sleep, metricer, printed)

    def test_run_in_a_new_result_folder(self):
        results = self.folder + '/results'
        calls = self.run_cli(result_folder=results, config_folder=self.config, sleep='2', start_time='2026-01-01 00:00:00',
                             workload_intro='intro', workload_name='name', fix_database='db', fix_schema='s',
                             metrics=True, metrics_per_stream=True, generate_evaluation='yes', num_run='3')
        self.assertTrue(os.path.isfile(results + '/connections.config'))
        self.assertTrue(os.path.isfile(results + '/queries.config'))
        calls.sleep.assert_called_once_with(2)
        calls.wait.assert_called_once()
        kwargs = calls.created.call_args.kwargs
        self.assertEqual((kwargs['subfolder'], kwargs['numStreams'], kwargs['query_template']), (None, 1, {'numRun': 3}))
        self.assertEqual(calls.experiments.workload, {'intro': 'intro', 'name': 'name'})
        self.assertEqual((calls.experiments.fixed_database, calls.experiments.fixed_schema), ('db', 's'))
        self.assertIn('Replace database by db', calls.printed)
        calls.experiments.getConfig.assert_called_once_with(self.config, 'connections.config', 'queries.config')
        calls.experiments.runBenchmarks.assert_called_once_with()
        self.assertEqual(calls.metricer.call_count, 2)
        self.assertEqual(calls.experiments.generateReportsAll.call_count, 2)
        calls.evaluation.assert_called_once_with(calls.experiments, True, skip_component_metrics=False)

    def test_stream_in_a_subfolder(self):
        calls = self.run_cli(result_folder=self.folder, config_folder=self.config, subfolder='pod', copy_subfolder=True,
                             connection='A', connection_alias='a', stream_id='2', numStreams=4)
        kwargs = calls.created.call_args.kwargs
        self.assertEqual((kwargs['subfolder'], kwargs['rename_connection'], kwargs['rename_alias']), ('pod-2', 'A-2', 'a-2'))
        self.assertEqual(kwargs['numStreams'], 4)
        self.assertIn('Experiment 123 stream 2 for A has been finished', calls.printed)

    def test_subfolder_needs_a_connection_and_a_name(self):
        for kwargs in [dict(subfolder='pod'), dict(connection='A')]:
            with self.subTest(kwargs=kwargs):
                with mock.patch.object(benchmarker, 'benchmarker') as created, self.assertRaises(ConfigurationError):
                    quietly(benchmarker.run_cli, options(result_folder=self.folder, config_folder=self.config,
                                                         copy_subfolder=True, **kwargs))
                created.assert_not_called()
                self.assertEqual(os.listdir(self.folder), ['config'])

    def test_read(self):
        calls = self.run_cli(mode='read', result_folder=self.folder, sleep='5', start_time='x')
        calls.sleep.assert_not_called()
        calls.wait.assert_not_called()
        calls.experiments.readBenchmarks.assert_called_once_with()
        self.assertIsNone(calls.created.call_args.kwargs['subfolder'])
        calls.evaluation.assert_not_called()
        calls.basic.assert_not_called()

    def test_basic_evaluation(self):
        calls = self.run_cli(mode='read', result_folder=self.folder, generate_evaluation='basic',
                             skip_component_metrics=True)
        calls.basic.assert_called_once_with(calls.experiments, skip_component_metrics=True)
        calls.evaluation.assert_not_called()


class SimpleCalls:
    def __init__(self, experiments, created, evaluation, basic, wait, sleep, metricer, printed):
        self.experiments, self.created, self.evaluation, self.basic = experiments, created, evaluation, basic
        self.wait, self.sleep, self.metricer, self.printed = wait, sleep, metricer, printed


class FakePool:
    """mp.Pool that runs nothing and records the arguments of the processes."""
    calls = []

    def __init__(self, processes, initializer=None, initargs=()):
        self.processes = processes

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def starmap_async(self, function, args):
        FakePool.calls.append((self.processes, function, args))
        return mock.Mock(get=mock.Mock(return_value=[]))

    def close(self):
        pass

    def join(self):
        pass


class ParallelProcessesTest(FolderTest):

    def run_parallel(self, **kwargs):
        FakePool.calls = []
        experiments = mock.Mock()
        with mock.patch.object(benchmarker.mp, 'Pool', FakePool), \
                mock.patch.object(benchmarker.tools, 'merge_partial_results', return_value=['broken']) as merge, \
                mock.patch.object(benchmarker, 'benchmarker', return_value=experiments) as created, \
                mock.patch.object(benchmarker, 'run_evaluation') as evaluation, \
                mock.patch.object(benchmarker.time, 'time', return_value=1700000000), \
                self.assertLogs('dbmsbenchmarker.benchmarker', level='ERROR') as logs:
            result, printed = quietly(benchmarker.run_cli, options(parallel_processes=True, numProcesses='3',
                                                                   result_folder=self.folder, config_folder=self.config,
                                                                   **kwargs))
        return result, printed, merge, created, evaluation, logs.output, experiments

    def test_streams_per_connection(self):
        result, printed, merge, created, evaluation, logged, _ = self.run_parallel()
        self.assertIsNone(result)
        self.assertIn('Start 3 independent processes', printed)
        self.assertTrue(os.path.isfile(self.folder + '/1700000000/queries.config'))
        # one pool per connection, its processes are the streams
        self.assertEqual([args[0][0]['connection'] for _, _, args in FakePool.calls], ['A', 'B'])
        processes, function, args = FakePool.calls[0]
        self.assertEqual((processes, function), (3, benchmarker.run_cli))
        streams = [a[0] for a in args]
        self.assertEqual([s['stream_id'] for s in streams], [1, 2, 3])
        first = streams[0]
        self.assertEqual((first['parallel_processes'], first['numProcesses'], first['numStreams'], first['subfolder'],
                          first['copy_subfolder'], first['generate_evaluation'], first['result_folder']),
                         (False, None, 3, 'A', True, 'no', self.folder + '/1700000000'))
        self.assertRegex(first['start_time'], r'^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d$')
        merge.assert_called_once_with(self.folder + '/', '1700000000', quiet=False)
        self.assertIn('1 problem(s) when merging the result folder 1700000000', logged[0])
        created.assert_not_called()
        evaluation.assert_not_called()

    def test_one_connection_and_evaluation(self):
        result, _, _, created, evaluation, _, experiments = self.run_parallel(connection='B', generate_evaluation='yes')
        self.assertEqual([args[0][0]['connection'] for _, _, args in FakePool.calls], ['B'])
        self.assertIs(result, experiments)
        self.assertEqual(created.call_args.kwargs['code'], '1700000000')
        # the merged connections, not a connections.config of the working directory
        experiments.getConfig.assert_called_once_with(experiments.path)
        experiments.readBenchmarks.assert_called_once_with()
        evaluation.assert_called_once_with(experiments, show_query_statistics=True)

    def test_fewer_subfolders_than_processes(self):
        """Stops before anything is created; a process without a subfolder would fail later."""
        with self.assertRaisesRegex(ConfigurationError, '--max-subfolders'):
            quietly(benchmarker.run_cli, options(parallel_processes=True, numProcesses='3', max_subfolders='2',
                                                 result_folder=self.folder, config_folder=self.config))
        self.assertEqual(os.listdir(self.folder), ['config'])

    def test_basic_evaluation(self):
        with mock.patch.object(benchmarker, 'run_basic_evaluation') as basic:
            result, _, _, _, evaluation, _, experiments = self.run_parallel(connection='B', generate_evaluation='basic')
        self.assertIs(result, experiments)
        basic.assert_called_once_with(experiments, skip_component_metrics=False)
        evaluation.assert_not_called()


if __name__ == '__main__':
    unittest.main()
