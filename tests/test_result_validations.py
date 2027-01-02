"""
Evaluations of a recorded result folder are compared with a snapshot.

``tests/validations/sqlite_pipeline.zip`` is a result folder as Bexhoma's benchmarker
pods leave it (recorded by ``tests/make_validation_result.py`` from the benchmark of
``tests/test_pipeline_sqlite.py``). This test runs the rest of the chain on a copy,
``metrics.evaluation.py``, ``merge.py``, ``benchmark.py read -e yes -scm`` and
``evaluate.py``, and then compares

* ``evaluation.json`` (except the time and folder of the evaluation), and
* what the inspector computes from it: timers, latencies, throughputs, statistics,
  totals, factors, surveys, result sets and parameters,

with ``tests/snapshots/sqlite_pipeline.json``. Numbers are compared with a relative
tolerance of 1e-9. A difference means the same raw results give other evaluated values:
if that is deliberate, name the affected metrics in the pull request and update the
snapshot, then review its diff:

    DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_result_validations

Needs no Java. Run from the repository root: python -m unittest tests.test_result_validations
"""
import contextlib
import io
import json
import math
import os
import re
import shutil
import sys
import tempfile
import unittest
import warnings
import zipfile
from unittest import mock

import pandas as pd

from dbmsbenchmarker import tools

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import NUM_RUN, REPO
from test_pipeline_sqlite import CODE, PODS, evaluate_result_folder, run

ZIP = os.path.join(REPO, 'tests', 'validations', 'sqlite_pipeline.zip')
SNAPSHOT = os.path.join(REPO, 'tests', 'snapshots', 'sqlite_pipeline.json')
UPDATE = os.environ.get('DBMSBENCHMARKER_UPDATE_SNAPSHOTS') == '1'
#: entries of evaluation.json that belong to the evaluation, not to the result
VOLATILE = {('general', 'now'), ('general', 'path')}
#: the same on the top level of evaluation.json
VOLATILE_TOP = {'dbmsbenchmarker_version'}
TIMERS = ['connection', 'execution', 'datatransfer']
REL_TOL = 1e-9


def plain(value):
    """A value as JSON data: dataframes as index, columns and rows, NaN as None."""
    if isinstance(value, pd.DataFrame):
        return {'index': [str(i) for i in value.index], 'columns': [str(c) for c in value.columns],
                'data': [plain(row) for row in value.values.tolist()]}
    if isinstance(value, pd.Series):
        return {'index': [str(i) for i in value.index], 'data': plain(value.tolist())}
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if hasattr(value, 'item'):
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def differences(expected, observed, path='', found=None):
    """Paths where two JSON values differ; numbers within the relative tolerance are equal."""
    found = [] if found is None else found
    if isinstance(expected, dict) and isinstance(observed, dict):
        for key in sorted(set(expected) | set(observed)):
            if key not in observed:
                found.append(f'{path}/{key}: missing')
            elif key not in expected:
                found.append(f'{path}/{key}: new')
            else:
                differences(expected[key], observed[key], f'{path}/{key}', found)
    elif isinstance(expected, list) and isinstance(observed, list):
        if len(expected) != len(observed):
            found.append(f'{path}: {len(expected)} entries, now {len(observed)}')
        else:
            for i, (e, o) in enumerate(zip(expected, observed)):
                differences(e, o, f'{path}[{i}]', found)
    elif isinstance(expected, bool) or isinstance(observed, bool):
        # True == 1 in Python, but a flag that becomes a number is a change
        if type(expected) is not type(observed) or expected != observed:
            found.append(f'{path}: {expected!r}, now {observed!r}')
    elif isinstance(expected, (int, float)) and isinstance(observed, (int, float)):
        if not math.isclose(expected, observed, rel_tol=REL_TOL, abs_tol=1e-12):
            found.append(f'{path}: {expected!r}, now {observed!r}')
    elif expected != observed:
        found.append(f'{path}: {expected!r}, now {observed!r}')
    return found


def without_volatile(evaluation):
    evaluation = json.loads(json.dumps(evaluation))
    for section, key in VOLATILE:
        evaluation.get(section, {}).pop(key, None)
    for key in VOLATILE_TOP:
        evaluation.pop(key, None)
    return evaluation


def observe(evaluate):
    """What the inspector computes from the result folder, by name of the call."""
    connections = evaluate.get_experiment_list_connections()
    queries = evaluate.get_experiment_list_queries()
    calls = {
        'get_experiment_list_queries()': lambda: queries,
        'get_experiment_list_connections()': lambda: connections,
        'get_experiment_list_connections_by_dbms()': evaluate.get_experiment_list_connections_by_dbms,
        'get_experiment_workload_properties()[name]': lambda: evaluate.get_experiment_workload_properties()['name'],
        'get_total_times()': evaluate.get_total_times,
        'get_total_times_normalized()': evaluate.get_total_times_normalized,
        'get_total_times_relative()': evaluate.get_total_times_relative,
        'get_total_lat()': evaluate.get_total_lat,
        'get_total_throughput()': evaluate.get_total_throughput,
        'get_total_queuesize()': evaluate.get_total_queuesize,
        'get_total_resultsize()': evaluate.get_total_resultsize,
        'get_total_resultsize_normalized()': evaluate.get_total_resultsize_normalized,
        'get_total_errors()': evaluate.get_total_errors,
        'get_total_warnings()': evaluate.get_total_warnings,
        'get_survey_arithmetic()': evaluate.get_survey_arithmetic,
        'get_survey_geometrics()': evaluate.get_survey_geometrics,
        'get_survey_ranking()': evaluate.get_survey_ranking,
        'get_survey_successful()': evaluate.get_survey_successful,
        'get_experiment_queries_successful()': evaluate.get_experiment_queries_successful,
        'get_parameter_df(3)': lambda: evaluate.get_parameter_df(3),
    }
    for timer in TIMERS:
        calls[f'get_total_timer_factors({timer})'] = lambda timer=timer: evaluate.get_total_timer_factors(timer)
    for kind, name in [('timer', 'execution'), ('timer', 'run'), ('latency', 'run'), ('throughput', 'run')]:
        calls[f'get_aggregated_query_statistics({kind}, {name})'] = (
            lambda kind=kind, name=name: evaluate.get_aggregated_query_statistics(type=kind, name=name))
        calls[f'get_aggregated_experiment_statistics({kind}, {name})'] = (
            lambda kind=kind, name=name: evaluate.get_aggregated_experiment_statistics(type=kind, name=name))
    for query in queries:
        for timer in TIMERS:
            calls[f'get_timer({query}, {timer})'] = lambda q=query, t=timer: evaluate.get_timer(q, t)
            calls[f'get_measures_and_statistics({query}, timer, {timer})'] = (
                lambda q=query, t=timer: evaluate.get_measures_and_statistics(q, type='timer', name=t))
        calls[f'get_lat({query})'] = lambda q=query: evaluate.get_lat(q)
        calls[f'get_tp({query})'] = lambda q=query: evaluate.get_tp(q)
        calls[f'get_measures_and_statistics_merged({query}, timer, run)'] = (
            lambda q=query: evaluate.get_measures_and_statistics_merged(q, type='timer', name='run'))
        calls[f'get_received_sizes({query})'] = lambda q=query: evaluate.get_received_sizes(q)
        calls[f'get_datastorage_size({query})'] = lambda q=query: evaluate.get_datastorage_size(q)
        for num_run in range(NUM_RUN[query] if query == 3 else 1):
            calls[f'get_datastorage_df({query}, {num_run})'] = (
                lambda q=query, n=num_run: evaluate.get_datastorage_df(q, n))
            calls[f'get_querystring({query}, {PODS[0]}, {num_run})'] = (
                lambda q=query, n=num_run: evaluate.get_querystring(q, PODS[0], n))
    observed = {}
    with warnings.catch_warnings(), contextlib.redirect_stdout(io.StringIO()):
        warnings.simplefilter('ignore')
        for name, call in calls.items():
            observed[name] = plain(call())
    return observed


class ResultValidationTest(unittest.TestCase):
    """Evaluates the recorded result folder once, then compares parts of it with the snapshot."""

    maxDiff = None

    @classmethod
    def setUpClass(cls):
        cls.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-validation-').replace('\\', '/')
        cls.results = cls.base + '/results'
        cls.folder = cls.results + '/' + CODE
        with zipfile.ZipFile(ZIP) as archive:
            archive.extractall(cls.results)
        cls.steps = evaluate_result_folder(cls.results)
        cls.observed = None
        if all(process.returncode == 0 for process in cls.steps.values()):
            from dbmsbenchmarker import inspector
            evaluate = inspector.inspector(cls.results)
            with contextlib.redirect_stdout(io.StringIO()):
                evaluate.load_experiment(CODE)
            with open(cls.folder + '/evaluation.json') as file:
                evaluation = without_volatile(json.load(file))
            cls.observed = {'evaluation.json': evaluation, 'inspector': observe(evaluate)}
            if UPDATE:
                os.makedirs(os.path.dirname(SNAPSHOT), exist_ok=True)
                with open(SNAPSHOT, 'w', encoding='utf-8', newline='\n') as file:
                    json.dump(cls.observed, file, indent=1, sort_keys=True)
                    file.write('\n')
        with open(SNAPSHOT, encoding='utf-8') as file:
            cls.expected = json.load(file)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.base, ignore_errors=True)

    def setUp(self):
        for step, process in self.steps.items():
            if process.returncode != 0:
                self.fail(f'step "{step}" failed (exit code {process.returncode}):\n'
                          f'{process.stdout[-3000:]}\n{process.stderr[-3000:]}')

    def assert_like_snapshot(self, part):
        found = differences(self.expected[part], self.observed[part], part)
        self.assertEqual(found[:30], [], f'{len(found)} differences; if deliberate, update the snapshot '
                                         '(DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1) and name the metrics in the PR')

    def test_evaluation_json(self):
        self.assert_like_snapshot('evaluation.json')

    def test_inspector(self):
        self.assert_like_snapshot('inspector')

    def test_basic_evaluation(self):
        """-e basic leaves out the statistics and the report; the inspector returns the same (#355)."""
        from dbmsbenchmarker import inspector
        observed = {}
        for mode in ['yes', 'basic']:
            results = f'{self.base}/{mode}'
            folder = f'{results}/{CODE}'
            shutil.copytree(self.folder, folder)
            os.remove(folder + '/evaluation.json')
            # hardware metrics of one query only
            for i, pod in enumerate(PODS):
                with open(f'{folder}/query_1_metric_total_cpu_util_{pod}.csv', 'w') as file:
                    file.write(f'{pod}\n{i + 1}.5\n2.5\n')
            process = run('benchmark.py', 'read', '-e', mode, '-r', folder)
            self.assertEqual(process.returncode, 0, msg=process.stderr[-3000:])
            self.assertEqual('Show Evaluation' in process.stdout, mode == 'yes')
            self.assertFalse(os.path.isfile(folder + '/evaluation.dict'))
            with open(folder + '/evaluation.json') as file:
                evaluation = without_volatile(json.load(file))
            measures = [timer for query in evaluation['query'].values() for timer in query.get('benchmarks', {}).values()]
            self.assertGreater(len(measures), 0)
            for timer in measures:
                self.assertEqual(timer.pop('statistics', None) is not None, mode == 'yes')
            evaluate = inspector.inspector(results)
            with contextlib.redirect_stdout(io.StringIO()):
                evaluate.load_experiment(CODE)
            self.assertEqual(evaluate.get_hardware_metrics(1, 'total_cpu_util').values.tolist(),
                             [[i + 1.5, 2.5] for i in range(len(PODS))])
            self.assertTrue(evaluate.get_hardware_metrics(2, 'total_cpu_util').empty)
            observed[mode] = {'evaluation.json': evaluation, 'inspector': observe(evaluate)}
            with self.subTest(mode=mode, files='CSV'):
                # without the Parquet files, as in a folder of an earlier version (#81); -e basic has the hardware
                # metrics only there
                names = evaluation['general']['files']
                self.assertEqual(names, ['evaluation_times.parquet', 'evaluation_hardware.parquet'])
                for name in names:
                    os.remove(f'{folder}/{name}')
                with contextlib.redirect_stdout(io.StringIO()), self.assertLogs('dbmsbenchmarker', 'WARNING'):
                    evaluate.load_experiment(CODE)
                self.assertEqual(differences(observed[mode]['inspector'], observe(evaluate)), [])
                with self.assertLogs('dbmsbenchmarker', 'WARNING'):
                    self.assertEqual(evaluate.get_hardware_metrics(1, 'total_cpu_util').empty, mode == 'basic')
            hardware = {i: query.pop('hardwaremetrics', None) for i, query in evaluation['query'].items()}
            self.assertEqual(hardware['1']['total_cpu_util'] == {}, mode == 'basic')
        self.assertEqual(differences(observed['yes'], observed['basic']), [])
        # the other tests compare the full evaluation with the snapshot
        self.assertEqual(differences(self.expected['inspector'], observed['basic']['inspector']), [])

    def test_times_are_read_from_the_parquet_file(self):
        """Loading an experiment does not need the CSV files of the timers (#81)."""
        from dbmsbenchmarker import inspector
        folder = f'{self.base}/parquet/{CODE}'
        shutil.copytree(self.folder, folder)
        for name in os.listdir(folder):
            if re.fullmatch(r'query_\d+_(connection|execution|datatransfer)\.csv', name):
                os.remove(f'{folder}/{name}')
        evaluate = inspector.inspector(f'{self.base}/parquet')
        with contextlib.redirect_stdout(io.StringIO()):
            evaluate.load_experiment(CODE)
        self.assertEqual(differences(self.expected['inspector'], observe(evaluate)), [])

    def test_evaluate_script(self):
        for mode in ['errors', 'warnings', 'resultsets', 'query']:
            with self.subTest(mode=mode):
                args = ['-q', '3', '-c', PODS[0], '-n', '1'] if mode == 'query' else []
                process = run('evaluate.py', '-r', self.results, '-e', CODE, *args, mode)
                self.assertEqual(process.returncode, 0, msg=process.stderr[-3000:])
                self.assertNotIn('Traceback', process.stdout + process.stderr)

    def test_merge_does_not_depend_on_the_order_of_listdir(self):
        """listdir() lists in no fixed order on Linux; the merged result must be the same."""
        from dbmsbenchmarker import tools
        merged = {}
        for order in ['sorted', 'reversed']:
            results = f'{self.base}/{order}/'
            with zipfile.ZipFile(ZIP) as archive:
                archive.extractall(results)

            def listing(path, order=order):
                return sorted(os.listdir(path), reverse=order == 'reversed')
            with mock.patch.object(tools, 'listdir', listing), contextlib.redirect_stdout(io.StringIO()):
                tools.merge_partial_results(results, CODE)
            with open(results + CODE + '/connections.config') as file:
                connections = json.loads(file.read())
            with open(results + CODE + '/protocol.json') as file:
                protocol = json.load(file)
            merged[order] = {'connections': [c['name'] for c in connections], 'protocol': protocol}
        self.assertEqual(merged['sorted']['connections'], PODS)
        self.assertEqual(merged['reversed'], merged['sorted'])

    def test_recorded_results_hold_no_credentials_or_local_paths(self):
        """Result folders contain connection data; recorded ones are published with the repository."""
        # a drive letter, not the end of a word as in jdbc:sqlite:/data
        local_path = re.compile(rb'(?<![A-Za-z])[A-Za-z]:[\\/]|/home/|/Users/|\\\\Users\\\\|AppData')
        for name in sorted(os.listdir(os.path.dirname(ZIP))):
            if not name.endswith('.zip'):
                continue
            with zipfile.ZipFile(os.path.join(os.path.dirname(ZIP), name)) as archive:
                for member in archive.namelist():
                    with self.subTest(zip=name, file=member):
                        data = archive.read(member)
                        self.assertIsNone(local_path.search(data))
                        if member.endswith('connections.config'):
                            for connection in tools.parse_config(data.decode()):
                                self.assertEqual(connection['JDBC']['auth'], ['', ''])

    def test_the_comparison_sees_differences(self):
        """Guards against a comparison that silently accepts everything."""
        self.assertEqual(differences({'a': [1.0, 'x']}, {'a': [1.0 + 1e-12, 'x']}), [])
        self.assertEqual(differences({'a': [1.0]}, {'a': [1.001]}), ['/a[0]: 1.0, now 1.001'])
        self.assertEqual(differences({'a': 1}, {'b': 1}), ['/a: missing', '/b: new'])
        self.assertEqual(differences([True], [1]), ['[0]: True, now 1'])
        self.assertEqual(plain(pd.DataFrame({'x': [float('nan')]})), {'index': ['0'], 'columns': ['x'],
                                                                     'data': [[None]]})
        # the snapshot holds the evaluated numbers, not only names
        self.assertGreater(len(self.expected['inspector']), 50)
        self.assertIn('metrics', self.expected['evaluation.json']['dbms'][PODS[0]])


if __name__ == '__main__':
    unittest.main()
