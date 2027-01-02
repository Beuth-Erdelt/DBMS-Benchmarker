"""
The public classes Inspector and Experiment (issues #378, #379).

* Their numbers are those of the old inspector, on the recorded experiments. ``differences_to_old()`` can also be used
  for other result folders.
* Queries and runs are counted from 1, a wrong argument raises an ArgumentError, and no data gives an empty table.
* Several experiments can be used side by side, names can be anonymized, and reading writes nothing.

Run from the repository root: python -m unittest tests.test_experiment
"""
import inspect
import os
import shutil
import sys
import tempfile
import unittest
import warnings
import zipfile
from unittest import mock

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import CONNECTIONS, NUM_RUN
from test_formats import OLD_CODE, OLD_ZIP
from test_pipeline_sqlite import CODE, METRIC, PODS
from test_reading_does_not_write import ReadingTestCase, changed, files_of, read, write

import dbmsbenchmarker
from dbmsbenchmarker import Experiment, Inspector, evaluationfiles, experiment as experiment_module, inspector, tools
from dbmsbenchmarker.exceptions import ArgumentError, BenchmarkerError, ConfigFileNotFoundError, EvaluationNotFoundError

#: component of the evaluation to the method of the old inspector
COMPONENTS = {'loading': 'get_loading_metrics', 'benchmarking': 'get_streaming_metrics', 'loader': 'get_loader_metrics',
              'benchmarker': 'get_benchmarker_metrics', 'datagenerator': 'get_datagenerator_metrics'}
TIMERS = ['run', 'session', 'execution', 'datatransfer', 'connection']


def same_table(old, new):
    """Whether two tables have the same names and, up to rounding, numbers; the order of the rows may differ."""
    old = pd.DataFrame() if old is None else old
    if old.empty or new.empty:
        return old.empty and new.empty
    if set(old.index) != set(new.index) or [str(c) for c in old.columns] != [str(c) for c in new.columns]:
        return False
    return np.allclose(old.to_numpy(float), new.loc[old.index].to_numpy(float), rtol=1e-9, atol=1e-12, equal_nan=True)


def from_one(dataframe):
    """The table with the runs as columns counted from 1."""
    return dataframe if dataframe.empty else dataframe.rename(columns=lambda run: run+1)


def compare_connections(check, old, new):
    """Attributes, groups of connections, workflow and logs."""
    check('connections', sorted(new.connections) == old.get_experiment_list_connections())
    check('queries', list(new.queries) == old.get_experiment_list_queries())
    # the time of the evaluation is another one if it is computed again
    check('workload', {**old.workload, **new.workload, 'now': ''} == {**old.workload, 'now': ''})
    check('config', all(new.connection_config(c) is old.benchmarks.dbms[c].connectiondata
                        or new.connection_config(c) == old.benchmarks.dbms[c].connectiondata for c in new.connections))
    groups = new.group_connections('dbms')
    check('by dbms', groups == old.get_experiment_list_connections_by_dbms())
    check('by script', new.group_connections('script') == old.get_experiment_list_connections_by_script())
    check('by node', new.group_connections('node') == old.get_experiment_list_connections_by_node())
    check('by clients', new.group_connections('connectionmanagement', 'numProcesses')
          == old.get_experiment_list_connections_by_connectionmanagement('numProcesses'))
    check('by CPU', new.group_connections('hostsystem', 'CPU') == old.get_experiment_list_connections_by_hostsystem('CPU'))
    check('colors', new.connection_colors(groups) == old.get_experiment_list_connection_colors(groups))
    check('workflow', same_text(old.get_experiment_workflow(), new.workflow()))
    for c in new.connections:
        check(f'init script {c}', new.init_script(c) == old.get_experiment_initscript(c))


def compare_measures(check, old, new, metrics):
    """Times, measures and statistics of each query."""
    times = new.times()
    some = list(new.connections)[:2]
    kinds = [('time', 'timer', t) for t in TIMERS] + [('throughput', 'throughput', 'run')]
    kinds += [('monitoring', 'monitoring', m) for m in metrics]
    for query in new.queries:
        for kind, old_kind, name in kinds:
            for warmup, cooldown, connections in [(0, 0, None), (1, 1, some)]:
                call = f'({query}, {kind}, {name}, {warmup}, {cooldown}, {connections})'
                arguments = {'warmup': warmup, 'cooldown': cooldown}
                measures, statistics = old.get_measures_and_statistics(
                    query, old_kind, name, dbms_filter=connections or [], **arguments)
                observed = new.measures(query, kind, name, connections, **arguments)
                check('measures'+call, same_table(measures if kind == 'monitoring' else from_one(measures), observed))
                check('statistics'+call, same_table(statistics, new.statistics(query, kind, name, connections, **arguments)))
                if kind == 'time' and name in ['execution', 'datatransfer', 'connection'] and warmup == 0 and not measures.empty:
                    wide = times[(times.timer == name) & (times['query'] == query)].pivot(
                        index='connection', columns='run', values='ms').loc[observed.index]
                    check('times'+call, same_table(observed, wide))


def compare_results(check, old, new):
    """Parameters, texts and result sets of each query."""
    for query in new.queries:
        check(f'parameters {query}', same_text(old.get_parameter_df(query).drop(columns='numRun', errors='ignore'),
                                               new.parameters(query)))
        num_run = tools.query(new.queries[query]).numRun
        for run in sorted({1, num_run}):
            if run == 1 or len(new.parameters(query)) > 0:
                check(f'reference {query} {run}', same_text(old.get_datastorage_df(query, run-1),
                                                            new.reference_result_set(query, run)))
            for c in new.connections:
                check(f'text {query} {c} {run}', new.query_text(query, c, run) == old.get_querystring(query, c, run-1))
                kept = old.get_resultset_dict(query).get(c, [])
                check(f'result set {query} {c} {run}',
                      same_text(old.get_resultset_df(query, c, run-1) if len(kept) >= run and len(kept[run-1]) > 0
                                else pd.DataFrame(), new.result_set(query, c, run)))


def compare_messages(check, old, new):
    """Errors, warnings and plans."""
    for new_part, old_part, column in [(new.errors(), old.get_error, 'message'), (new.warnings(), old.get_warning, 'message'),
                                       (new.plans(), old.get_explain, 'plan')]:
        expected = [(q, c, text) for q in new.queries for c, text in _messages(old_part, q).items() if text]
        check(f'{old_part.__name__}', sorted(expected, key=str) == sorted(
            zip(new_part['query'], new_part['connection'], new_part[column]), key=str))


def compare_aggregated(check, old, new):
    """Successful queries, and statistics over queries and connections."""
    successful = dict(zip([t.name for t in old.benchmarks.timers], old.get_experiment_queries_successful()))
    for timer in TIMERS:
        check(f'successful {timer}', new.successful_queries(timer) == [q+1 for q in successful[timer]])
    some = list(new.connections)[:2]
    for kind, old_kind, name in [('time', 'timer', 'run'), ('time', 'timer', 'execution'), ('throughput', 'throughput', 'run')]:
        for connections in [None, some]:
            arguments = {'type': old_kind, 'name': name, 'dbms_filter': connections or []}
            for statistic in ['Mean', 'P95', 'factor']:
                table = new.query_statistics(statistic, kind, name, connections)
                check(f'query_statistics({statistic}, {kind}, {name}, {connections})',
                      same_table(old.get_aggregated_query_statistics(query_aggregate=statistic, **arguments), table))
            expected = old.get_aggregated_experiment_statistics(query_aggregate='Mean', total_aggregate='Geo', **arguments)
            check(f'experiment_statistics({kind}, {name}, {connections})', same_table(
                expected.rename(columns=lambda c: c.replace('total_timer', 'total_time')),
                new.experiment_statistics('Mean', 'Geo', kind, name, connections)))
    table = new.query_statistics()
    if not table.empty:
        for aggregate in [None, {name: [c for c in members if c in table.index] for name, members in new.group_connections('dbms').items()}]:
            check(f'aggregate_connections({aggregate})', same_table(
                old.get_aggregated_by_connection(table, aggregate or [], 'Median'),
                new.aggregate_connections(table, aggregate, 'Median')))


def compare_totals(check, old, new):
    """Total times and sizes of result sets."""
    check('total times', same_table(old.get_total_times(), new.total_times()))
    check('total times / sum', same_table(old.get_total_times_normalized()/100, new.total_times('sum')))
    check('total times / mean', same_table(old.get_total_times_relative()/100, new.total_times('mean')))
    check('sizes', same_table(old.get_total_resultsize(), new.result_set_sizes().fillna(0)))
    check('sizes / min', same_table(old.get_total_resultsize_normalized(), new.result_set_sizes('min')))


def compare_monitoring(check, old, new):
    """Monitoring over time, its means, and the host system."""
    means = old.get_survey_monitoring()
    check('monitoring means', same_table(means.loc[[i for i in means.index if i in new.connections]] if len(means) else means,
                                         new.monitoring_means().fillna(0)))
    try:
        host = old.get_survey_hostdata()
    except (KeyError, TypeError, ValueError):
        # the old method fails at properties Bexhoma has added since
        host = None
    if host is not None and not host.empty:
        check('host data', same_table(host.loc[list(new.connections)], new.host_data()[list(host.columns)].fillna(0)))
    components = new.monitoring_components()
    check('components', components == old.get_monitoring_components())
    for component, definitions in components.items():
        for metric in definitions:
            values = new.monitoring(metric, component)
            check(f'monitoring({metric}, {component})', same_table(old.get_monitoring_metric(metric, component), values))
            # the evaluation may have been computed without the metrics of the components
            if component in COMPONENTS:
                expected = getattr(old, COMPONENTS[component])(metric).T
                if not expected.empty:
                    # the evaluation leaves out connections with the same values as another one
                    check(f'{COMPONENTS[component]}({metric})',
                          set(expected.columns) <= set(values.columns) and same_table(
                              expected.reset_index(drop=True), values[list(expected.columns)]))


def differences_to_old(old, new, metrics=()):
    """
    Names of the calls for which the new interface returns something else than the old one.

    :param old: inspector.inspector with the experiment loaded
    :param new: Experiment
    :param metrics: Names of metrics to compare per query
    :return: List of texts, and the number of comparisons
    """
    checks = []

    def check(name, equal):
        """Records a comparison."""
        checks.append((name, equal))

    for compare in [compare_connections, compare_results, compare_messages, compare_aggregated, compare_totals,
                    compare_monitoring]:
        compare(check, old, new)
    compare_measures(check, old, new, metrics)
    return [name for name, equal in checks if not equal], len(checks)


def _messages(function, query):
    """Messages of a query by connection, {} if the protocol does not have this part (plans in old folders)."""
    try:
        return function(query)
    except KeyError:
        return {}


def same_text(old, new):
    """Whether two tables have the same content, as rows of texts, and column names."""
    if old.empty or new.empty:
        return len(old) == 0 and len(new) == 0
    return [str(c) for c in old.columns] == [str(c) for c in new.columns] and \
        old.astype(str).to_numpy().tolist() == new.astype(str).to_numpy().tolist()


class ExperimentTestCase(ReadingTestCase):
    """The recorded experiment, merged, evaluated and with monitoring metrics of one query and the loading phase."""

    @classmethod
    def setUpClass(cls):
        # prepared once, each test gets a copy
        cls.template = tempfile.mkdtemp(prefix='dbmsbenchmarker-experiment-').replace('\\', '/')
        cls.addClassCleanup(shutil.rmtree, cls.template, ignore_errors=True)
        recorded = ReadingTestCase()
        try:
            ReadingTestCase.setUp(recorded)
            recorded.evaluate()
            shutil.copytree(recorded.results, cls.template + '/results')
        finally:
            recorded.doCleanups()

    def setUp(self):
        self.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-experiment-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        self.results = self.base + '/results'
        self.folder = self.results + '/' + CODE
        shutil.copytree(self.template + '/results', self.results)

    def load(self, **kwargs):
        with self.quiet():
            return Inspector(self.results, **kwargs).load(CODE)

    def load_old(self, code=CODE):
        old = inspector.inspector(self.results)
        with self.quiet():
            old.load_experiment(code)
        return old

    def extract_old_experiment(self):
        with zipfile.ZipFile(OLD_ZIP) as archive:
            archive.extractall(self.results)

    def change_protocol(self, change):
        protocol = tools.parse_config(read(self.folder + '/protocol.json'))
        change(protocol)
        write(self.folder + '/protocol.json', tools.config_to_text(protocol))


class SameAsOldTest(ExperimentTestCase):

    def assert_same(self, old, new, metrics=()):
        with warnings.catch_warnings(), self.quiet():
            warnings.simplefilter('ignore')
            found, count = differences_to_old(old, new, metrics)
        self.assertEqual(found, [])
        self.assertGreater(count, 100)

    def test_recorded_experiment(self):
        self.assert_same(self.load_old(), self.load(), [METRIC])

    def test_recomputed(self):
        with self.quiet():
            new = self.assert_writes([], Inspector(self.results).load, CODE, recompute=True)
        self.assert_same(self.load_old(), new, [METRIC])

    def test_experiment_of_an_old_version(self):
        self.extract_old_experiment()
        with self.quiet(), self.assertLogs('dbmsbenchmarker', 'WARNING'):
            new = Inspector(self.results).load(OLD_CODE)
        self.assert_same(self.load_old(OLD_CODE), new)

    def test_times_are_those_of_the_file(self):
        stored = pd.read_parquet(f'{self.folder}/{evaluationfiles.TIMES}')
        observed = self.load().times()
        self.assertEqual(list(observed.columns), list(stored.columns))
        keys = ['timer', 'query', 'connection', 'run']
        merged = stored.merge(observed, on=keys, how='outer', suffixes=('', '_observed'), indicator=True)
        self.assertEqual(set(merged['_merge']), {'both'})
        np.testing.assert_allclose(merged['ms'], merged['ms_observed'])


class InspectorTest(ExperimentTestCase):

    def test_experiments_and_overview(self):
        self.extract_old_experiment()
        os.makedirs(self.results + '/1600000000')
        os.makedirs(self.results + '/notes')
        folder = Inspector(self.results)
        self.assertEqual(folder.experiments, [OLD_CODE, CODE, '1600000000'])
        overview = folder.overview()
        # without config files, a folder is left out
        self.assertEqual(list(overview.index), [OLD_CODE, CODE])
        self.assertEqual(overview.astype(str).to_dict(),
                         inspector.inspector(self.results).get_experiments_preview().astype(str).to_dict())
        self.assertEqual(overview.loc[CODE, 'connections'], len(PODS))

    def test_home_directory(self):
        with mock.patch.dict(os.environ, {'HOME': self.base, 'USERPROFILE': self.base}):
            self.assertEqual(Inspector('~/results').experiments, [CODE])

    def test_empty_folder(self):
        os.makedirs(self.base + '/empty')
        folder = Inspector(self.base + '/empty')
        self.assertEqual(folder.experiments, [])
        self.assertTrue(folder.overview().empty)
        self.assertIn('queries', folder.overview().columns)

    def test_missing_experiment(self):
        with self.assertRaises(ConfigFileNotFoundError):
            Inspector(self.results).load('1')
        self.assertFalse(os.path.exists(self.results + '/1'))

    def test_experiment_without_evaluation(self):
        os.remove(self.folder + '/evaluation.json')
        with self.assertRaisesRegex(EvaluationNotFoundError, 'recompute=True'):
            Inspector(self.results).load(CODE)
        with self.quiet():
            self.assertEqual(list(Inspector(self.results).load(CODE, recompute=True).connections), PODS)

    def test_written_files_have_linux_line_ends(self):
        before = files_of(self.results)
        with self.quiet():
            Inspector(self.results).load(CODE, recompute=True, store=True)
            tools.merge_partial_results(self.results + '/', CODE, quiet=True)
        after = files_of(self.results)
        written = [name for name in changed(before, after) if name.endswith(('.json', '.csv', '.config'))]
        self.assertIn(os.path.join(CODE, 'evaluation.json'), written)
        self.assertEqual([name for name in written if b'\r' in after[name][0]], [])

    def test_store(self):
        os.remove(self.folder + '/evaluation.json')
        folder = Inspector(self.results)
        with self.assertRaises(ArgumentError):
            folder.load(CODE, store=True)
        with self.quiet():
            folder.load(int(CODE), recompute=True, store=True)
        self.assertTrue(os.path.isfile(self.folder + '/evaluation.json'))


class ExperimentTest(ExperimentTestCase):

    def test_attributes(self):
        experiment = self.load()
        self.assertEqual((experiment.code, experiment.path), (CODE, self.folder))
        self.assertEqual(list(experiment.connections), PODS)
        self.assertTrue(all(isinstance(number, int) for number in experiment.queries))
        self.assertIn('name', experiment.workload)
        self.assertEqual(set(experiment.workload) & experiment_module.NOT_WORKLOAD, set())
        self.assertIn(CODE, repr(experiment))

    def test_runs_are_counted_from_1(self):
        experiment = self.load()
        runs = list(range(1, NUM_RUN[3]+1))
        self.assertEqual(list(experiment.measures(3).columns), runs)
        self.assertEqual(list(experiment.measures(3, warmup=1).columns), runs[1:])
        self.assertEqual(list(experiment.measures(3, cooldown=NUM_RUN[3]+1).columns), [])
        self.assertEqual(sorted(experiment.times(query=3)['run'].unique()), runs)
        self.assertEqual(list(experiment.experiment_statistics(None).columns), list(range(1, max(NUM_RUN.values())+1)))
        parameters = experiment.parameters(3)
        self.assertEqual(list(parameters.index), runs)
        # the texts have the parameters of the run, and filling them in does not change the table
        for run in runs:
            for value in parameters.loc[run]:
                self.assertIn(str(value), experiment.query_text(3, PODS[0], run))
        self.assertEqual(list(experiment.parameters(3).columns), list(parameters.columns))

    def test_reference_of_a_query_without_parameters_holds_for_all_runs(self):
        experiment = self.load()
        query = next(q for q in experiment.queries if experiment.parameters(q).empty and NUM_RUN[q] > 1)
        first = experiment.reference_result_set(query)
        self.assertFalse(first.empty)
        pd.testing.assert_frame_equal(first, experiment.reference_result_set(query, NUM_RUN[query]))

    def test_wrong_arguments(self):
        experiment = self.load()
        table = experiment.query_statistics()
        for name, call in {
            'query 0': lambda: experiment.measures(0),
            'query as text': lambda: experiment.measures('1'),
            'unknown query': lambda: experiment.statistics(99),
            'times of a query': lambda: experiment.times(query=99),
            'parameters of a query': lambda: experiment.parameters(99),
            'kind': lambda: experiment.measures(1, kind='latency'),
            'kind of all queries': lambda: experiment.query_statistics(kind='timer'),
            'kind per run': lambda: experiment.experiment_statistics(None, kind='timer'),
            'timer': lambda: experiment.measures(1, name='total'),
            'timer of times': lambda: experiment.times('total'),
            'timer of successful queries': lambda: experiment.successful_queries('total'),
            'metric': lambda: experiment.measures(1, 'monitoring', 'run'),
            'connection': lambda: experiment.measures(1, connections=['Other']),
            'connections as text': lambda: experiment.measures(1, connections=PODS[0]),
            'config': lambda: experiment.connection_config('Other'),
            'init script': lambda: experiment.init_script('Other'),
            'statistic': lambda: experiment.query_statistics('mean'),
            'factor of factor': lambda: experiment.statistics(1, factor_base='factor'),
            'total statistic': lambda: experiment.experiment_statistics(total_statistic='factor'),
            'aggregate': lambda: experiment.aggregate_connections(table, statistic='mean'),
            'group': lambda: experiment.aggregate_connections(table, {'A': ['Other']}),
            'grouping': lambda: experiment.group_connections('docker'),
            'no key': lambda: experiment.group_connections('hostsystem'),
            'needless key': lambda: experiment.group_connections('node', 'CPU'),
            'relative_to': lambda: experiment.total_times('max'),
            'relative_to of sizes': lambda: experiment.result_set_sizes('max'),
            'run 0': lambda: experiment.query_text(1, PODS[0], 0),
            'run of reference': lambda: experiment.reference_result_set(1, NUM_RUN[1]+1),
            'run of result set': lambda: experiment.result_set(1, PODS[0], NUM_RUN[1]+1),
            'metric over time': lambda: experiment.monitoring('other', 'loading'),
            'component': lambda: experiment.monitoring(METRIC, 'other'),
        }.items():
            with self.subTest(name), self.assertRaises(ArgumentError) as raised:
                call()
            self.assertIsInstance(raised.exception, (ValueError, BenchmarkerError))

    def test_no_data_gives_an_empty_table(self):
        experiment = self.load()
        tables = {
            'workflow': experiment.workflow(),
            'plans': experiment.plans(),
            'errors': experiment.errors(),
            'metric of a query': experiment.measures(2, 'monitoring', METRIC),
            'statistics of a metric': experiment.statistics(2, 'monitoring', METRIC),
            'metric of all queries': experiment.query_statistics(kind='monitoring', name=METRIC),
            'total of a metric': experiment.experiment_statistics(kind='monitoring', name=METRIC),
            'component': experiment.monitoring(METRIC, 'loader'),
            'result set': experiment.result_set(1, PODS[0]),
            'parameters': experiment.parameters(1),
        }
        for name, call in {
            'times': experiment.times, 'query_statistics': experiment.query_statistics,
            'experiment_statistics': experiment.experiment_statistics,
            'per run': lambda connections: experiment.experiment_statistics(None, connections=connections),
            'measures': lambda connections: experiment.measures(1, connections=connections),
            'statistics': lambda connections: experiment.statistics(1, connections=connections),
        }.items():
            tables['no connections: '+name] = call(connections=[])
        for name, table in tables.items():
            with self.subTest(name):
                self.assertIsInstance(table, pd.DataFrame)
                self.assertTrue(table.empty)
        self.assertEqual(list(experiment.errors().columns), ['query', 'connection', 'message'])
        self.assertEqual(list(experiment.plans().columns), ['query', 'connection', 'plan'])
        self.assertEqual(experiment.successful_queries(connections=[]), [])
        self.assertEqual(experiment.init_script(PODS[0]), '')

    def test_no_successful_query(self):
        for name in os.listdir(self.folder):
            if name.endswith(('_execution.csv', '_connection.csv', '_datatransfer.csv')):
                os.remove(f'{self.folder}/{name}')
        with self.quiet():
            experiment = Inspector(self.results).load(CODE, recompute=True)
        self.assertEqual(experiment.successful_queries(), [])
        for name, table in {'times': experiment.times(), 'measures': experiment.measures(1),
                            'throughput': experiment.measures(1, 'throughput'), 'statistics': experiment.statistics(1),
                            'statistics of throughput': experiment.statistics(1, 'throughput'),
                            'query_statistics': experiment.query_statistics(),
                            'experiment_statistics': experiment.experiment_statistics(),
                            'per run': experiment.experiment_statistics(None),
                            'total_times': experiment.total_times('mean')}.items():
            with self.subTest(name):
                self.assertTrue(table.empty)

    def test_messages(self):
        def change(protocol):
            protocol['query']['1']['errors'][PODS[0]] = 'broken'
            protocol['query']['2']['warnings'][PODS[1]] = 'different'
            protocol['query']['2']['explain'] = {PODS[1]: 'SCAN'}
            protocol['query']['2']['resultSets'][PODS[1]] = [[['A', 'B'], [1, 'x'], [2, 'y']]]
        self.change_protocol(change)
        experiment = self.load()
        self.assertEqual(experiment.errors().values.tolist(), [[1, PODS[0], 'broken']])
        self.assertIn([2, PODS[1], 'different'], experiment.warnings().values.tolist())
        self.assertEqual(experiment.plans().values.tolist(), [[2, PODS[1], 'SCAN']])
        kept = experiment.result_set(2, PODS[1])
        self.assertEqual((list(kept.columns), kept.values.tolist()), (['A', 'B'], [[1, 'x'], [2, 'y']]))

    def test_relative_values_are_factors(self):
        experiment = self.load()
        np.testing.assert_allclose(experiment.total_times('sum').sum(), 1)
        np.testing.assert_allclose(experiment.total_times('mean').mean(), 1)
        np.testing.assert_allclose(experiment.total_times('min').min(), 1)
        pd.testing.assert_frame_equal(experiment.total_times(connections=PODS[:1]), experiment.total_times().loc[PODS[:1]])
        np.testing.assert_allclose(experiment.result_set_sizes('min').min().dropna(), 1)

    def test_statistics_without_factor(self):
        experiment = self.load()
        self.assertEqual(list(experiment.statistics(1).columns), ['factor', *experiment_module.STATISTICS])
        self.assertEqual(list(experiment.statistics(1, factor_base=None).columns), experiment_module.STATISTICS)

    def test_statistics_per_run(self):
        experiment = self.load()
        observed = experiment.experiment_statistics(None, 'Sum', name='execution')
        times = experiment.times('execution')
        for (connection, run), ms in times.groupby(['connection', 'run'])['ms'].sum().items():
            self.assertAlmostEqual(observed.loc[connection, run], ms)

    def test_group_connections(self):
        config = tools.parse_config(read(self.folder + '/connections.config'))
        config[0]['hostsystem'] = {'node': 'worker-1', 'args': ['-x'], 'Cores': 8, 'RAM': 2*1024*1024,
                                   'resources': {'requests': {'cpu': 4}, 'limits': {'memory': '8Gi'}}}
        config[0]['parameter'] = {'size': 3}
        config[0]['priceperhourdollar'] = 2.0
        write(self.folder + '/connections.config', tools.config_to_text(config))
        with self.quiet():
            experiment = Inspector(self.results).load(CODE, recompute=True)
        first, other = config[0]['name'], config[1]['name']
        for by, key, value in [('node', None, 'worker-1'), ('hostsystem', 'Cores', 8), ('hostsystem', 'args', "['-x']"),
                               ('resource_requests', 'cpu', 4), ('resource_limits', 'memory', '8Gi'), ('parameter', 'size', 3)]:
            with self.subTest(by=by, key=key):
                # a connection without the property is not lost
                self.assertEqual(experiment.group_connections(by, key), {value: [first], '': [other]})
        self.assertEqual(experiment.group_connections('parameter', 'other'), {'': PODS})
        host = experiment.host_data()
        self.assertEqual((host.loc[first, 'Cores'], host.loc[first, 'RAM']), (8, 2))
        self.assertGreater(host.loc[first, 'benchmark_usd'], 0)
        # without a host system or price, the times are known
        self.assertTrue(np.isnan(host.loc[other, 'benchmark_usd']))
        self.assertGreater(host.loc[other, 'benchmark_time_s'], 0)

    def test_more_groups_than_colors(self):
        names = [str(i) for i in range(len(inspector.color_ranges)+1)]
        self.assertEqual(set(self.load().connection_colors({name: [name] for name in names})), set(names))

    def test_monitoring(self):
        experiment = self.load()
        self.assertEqual(list(experiment.monitoring_components()), ['loading'])
        # the loading phase is measured before the connections are renamed; one row per second, on Windows too
        self.assertEqual(experiment.monitoring(METRIC, 'loading').to_dict('list'),
                         {name: [i+1.5, 2.5] for i, name in enumerate(CONNECTIONS)})
        of_query = experiment.measures(1, 'monitoring', METRIC)
        self.assertEqual((of_query.index.tolist(), of_query.columns.tolist()), (PODS, [0, 1]))
        self.assertEqual(experiment.measures(1, 'monitoring', METRIC, connections=PODS[1:]).values.tolist(), [[2.5, 2.5]])

    def test_monitoring_without_extension(self):
        config = tools.parse_config(read(self.folder + '/connections.config'))
        values = {PODS[0]: [1, 2, 3, 4, 5, None], PODS[1]: [1, 2, 3, 4, 5, 6]}
        for connection in config:
            connection['monitoring']['extend'] = 1
        write(self.folder + '/connections.config', tools.config_to_text(config))
        experiment = self.load()
        with mock.patch.object(evaluationfiles, 'read_hardware', return_value=values):
            observed = experiment.measures(1, 'monitoring', METRIC)
        self.assertEqual(observed.columns.tolist(), [1, 2, 3, 4])
        self.assertEqual(observed.loc[PODS[0]].dropna().tolist(), [2, 3, 4])
        self.assertEqual(observed.loc[PODS[1]].tolist(), [2, 3, 4, 5])
        with mock.patch.object(evaluationfiles, 'read_hardware', return_value={PODS[0]: [1, 2]}):
            self.assertTrue(experiment.measures(1, 'monitoring', METRIC).empty)

    def test_side_by_side(self):
        self.extract_old_experiment()
        folder, anonymized = Inspector(self.results), Inspector(self.results, anonymize=True)
        with self.quiet():
            first = folder.load(CODE)
            expected = first.statistics(1), first.total_times(), first.query_text(3, PODS[0])
            second, hidden = folder.load(OLD_CODE), anonymized.load(CODE)
        for before, after in zip(expected, (first.statistics(1), first.total_times(), first.query_text(3, PODS[0]))):
            self.assertEqual(str(before), str(after))
        self.assertNotEqual(list(second.connections), PODS)
        self.assertEqual(hidden.query_text(3, list(hidden.connections)[0]), expected[2])

    def test_anonymized(self):
        real = self.load()
        for recompute in [False, True]:
            with self.subTest(recompute=recompute), self.quiet():
                experiment = Inspector(self.results, anonymize=True).load(CODE, recompute=recompute)
                shown = list(experiment.connections)
                names = dict(zip(PODS, shown))
                self.assertEqual(set(shown) & set(PODS), set())
                self.assertEqual([properties['name'] for properties in experiment.connections.values()], shown)
                self.assertEqual(list(experiment.connection_config()), shown)
                for name, call in {
                    'measures': lambda e: e.measures(1),
                    'throughput': lambda e: e.measures(1, 'throughput'),
                    'statistics': lambda e: e.statistics(1),
                    'monitoring of a query': lambda e: e.measures(1, 'monitoring', METRIC),
                    'query_statistics': lambda e: e.query_statistics(),
                    'experiment_statistics': lambda e: e.experiment_statistics(),
                    'total_times': lambda e: e.total_times(),
                    'result_set_sizes': lambda e: e.result_set_sizes(),
                    'monitoring_means': lambda e: e.monitoring_means(),
                    'host_data': lambda e: e.host_data(),
                }.items():
                    self.assertTrue(same_table(call(real).rename(index=names), call(experiment)), name)
                self.assertEqual(set(experiment.times()['connection']), set(shown))
                self.assertEqual(experiment.measures(1, connections=shown[:1]).index.tolist(), shown[:1])
                self.assertEqual(sum(experiment.group_connections('dbms').values(), []), shown)
                with self.assertRaises(ArgumentError):
                    experiment.measures(1, connections=PODS)
                columns = experiment.monitoring(METRIC, 'loading').columns
                self.assertLessEqual(set(columns), set(shown))

    def test_anonymized_monitoring_of_derived_connections(self):
        config = tools.parse_config(read(self.folder + '/connections.config'))
        for connection in config:
            connection['orig_name'] = CONNECTIONS[0]
        write(self.folder + '/connections.config', tools.config_to_text(config))
        experiment = self.load(anonymize=True)
        # the connections share a column; one that belongs to no connection is not shown with its real name
        self.assertEqual(experiment.monitoring(METRIC, 'loading').columns.tolist(), list(experiment.connections)[:1])

    def test_anonymized_evaluation_is_stored_with_the_real_names(self):
        with self.quiet():
            Inspector(self.results, anonymize=True).load(CODE, recompute=True, store=True)
            self.assertEqual(self.load().measures(1).index.tolist(), PODS)
        self.assertEqual([c['name'] for c in self.load().connections.values()], PODS)

    def test_nothing_is_written(self):
        folder = Inspector(self.results)
        experiment = self.assert_writes([], folder.load, CODE)
        self.assert_writes([], folder.overview)
        self.assert_writes([], lambda: differences_to_old(self.load_old(), experiment, [METRIC]))


class PublicNamesTest(unittest.TestCase):

    def test_exported(self):
        self.assertLessEqual({'Inspector', 'Experiment'}, set(dbmsbenchmarker.__all__))
        self.assertIs(dbmsbenchmarker.Experiment, experiment_module.Experiment)
        # the module keeps its name
        self.assertTrue(inspect.ismodule(dbmsbenchmarker.inspector))
        with self.assertRaises(AttributeError):
            _ = dbmsbenchmarker.Other

    def test_methods(self):
        """The public methods are those listed in #378."""
        public = [name for name, _ in inspect.getmembers(Experiment, inspect.isfunction) if not name.startswith('_')]
        self.assertEqual(public, [
            'aggregate_connections', 'connection_colors', 'connection_config', 'errors', 'experiment_statistics',
            'group_connections', 'host_data', 'init_script', 'measures', 'monitoring', 'monitoring_components',
            'monitoring_means', 'parameters', 'plans', 'query_statistics', 'query_text', 'reference_result_set',
            'result_set', 'result_set_sizes', 'statistics', 'successful_queries', 'times', 'total_times', 'warnings',
            'workflow'])


if __name__ == '__main__':
    unittest.main()
