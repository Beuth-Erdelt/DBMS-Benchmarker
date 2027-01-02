"""
The dashboard's graphs and callbacks, called as functions without a browser (issue #303).

The recorded result folder ``tests/validations/sqlite_pipeline.zip`` is evaluated once, as
in test_result_validations, and the dashboard reads it as ``dbmsdashboard -r`` would.
Callbacks that ask Dash which input fired get a replaced ``dash.callback_context``.

Needs no Java. Run from the repository root: python -m unittest tests.test_dashboard_callbacks
"""
import base64
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
import urllib.parse
import zipfile
from types import SimpleNamespace
from unittest import mock

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import REPO  # noqa: E402
from test_pipeline_sqlite import CODE, evaluate_result_folder  # noqa: E402

from dash.exceptions import PreventUpdate  # noqa: E402
from plotly.utils import PlotlyJSONEncoder  # noqa: E402

from dbmsbenchmarker import Inspector  # noqa: E402
from dbmsbenchmarker.exceptions import ArgumentError  # noqa: E402
from dbmsbenchmarker.scripts import dashboardcli as d  # noqa: E402

ZIP = os.path.join(REPO, 'tests', 'validations', 'sqlite_pipeline.zip')

#: the graph types of the settings menu, and the presets
GRAPH_TYPES = ['Boxplot', 'Histogram', 'Line Chart', 'Bar Chart', 'Heatmap']
TABLE_TYPES = ['Table Measures', 'Table Statistics']
PRESETS = ['heatmap_errors', 'heatmap_warnings', 'heatmap_result_set_size', 'heatmap_total_time',
           'heatmap_latency_run', 'heatmap_throughput_run', 'heatmap_timer_run_factor', 'barchart_run_drill',
           'barchart_ingestion_time']
STREAM = 'linechart_monitoring_stream'


def triggered(*prop_ids):
    """A replaced dash.callback_context with the inputs that fired."""
    return mock.patch.object(d.dash, 'callback_context', SimpleNamespace(triggered=[{'prop_id': p} for p in prop_ids]))


class DashboardTestCase(unittest.TestCase):
    """Evaluates the recorded result folder once and points the dashboard at it."""

    @classmethod
    def setUpClass(cls):
        cls.base = tempfile.mkdtemp(prefix='dbmsbenchmarker-dashboard-').replace('\\', '/')
        cls.results = cls.base + '/results'
        with zipfile.ZipFile(ZIP) as archive:
            archive.extractall(cls.results)
        steps = evaluate_result_folder(cls.results)
        failed = {name: p.stderr[-2000:] for name, p in steps.items() if p.returncode != 0}
        if failed:
            raise AssertionError(f'evaluating the result folder failed: {failed}')
        with contextlib.redirect_stdout(io.StringIO()):
            cls.evaluate = Inspector(cls.results)
            cls.preview = cls.evaluate.overview()
        cls.patches = [mock.patch.object(d, 'evaluate', cls.evaluate, create=True),
                       mock.patch.object(d, 'preview', cls.preview, create=True)]
        for patch in cls.patches:
            patch.start()
        d.loaded_experiments.clear()
        cls.e = d.load_experiment(CODE)
        cls.connections = sorted(cls.e.connections)
        cls.queries = list(cls.e.queries)

    @classmethod
    def tearDownClass(cls):
        for patch in cls.patches:
            patch.stop()
        shutil.rmtree(cls.base, ignore_errors=True)

    def graph(self, **kwargs):
        values = dict(connection_ids=list(self.connections), connection_indices=list(range(len(self.connections))))
        values.update(kwargs)
        return d.Graph(**values)


class HelpersTest(DashboardTestCase):

    def test_load_experiment_keeps_the_loaded_one(self):
        with mock.patch.object(Inspector, 'load') as load:
            self.assertIs(d.load_experiment(CODE), self.e)
        load.assert_not_called()
        for code in [None, -1]:  # nothing selected yet
            with self.subTest(code=code), self.assertRaises(PreventUpdate):
                d.load_experiment(code)

    def test_connections_by_filter(self):
        for filter_by in ['DBMS', 'Node', 'Script', 'GPU', 'Client', 'CPU', 'CPU Limit', 'Docker Image', 'Experiment Run']:
            with self.subTest(filter_by=filter_by):
                found = d.get_connections_by_filter(filter_by, self.e)
                self.assertEqual(sorted(c for cs in found.values() for c in cs), sorted(self.connections))
        with self.assertRaises(KeyError):
            d.get_connections_by_filter('Unknown', self.e)

    def test_connection_colors(self):
        colors = d.get_connection_colors(None, [], self.e)
        self.assertEqual(sorted(colors), sorted(self.connections))
        colors, legend, by_connection = d.get_connection_colors('DBMS', self.connections[:1], self.e, inc_lists=True)
        self.assertEqual(list(colors), self.connections[:1])
        self.assertEqual(list(by_connection), self.connections[:1])
        self.assertEqual(len(legend), 1)
        colors, legend, by_connection = d.get_connection_colors(None, [], self.e, inc_lists=True)
        self.assertIsNone(legend)
        self.assertIsNone(by_connection)

    def test_connections_without_the_property(self):
        """A connection without the property has a color, too."""
        with mock.patch.dict(self.e.connections[self.connections[1]], hostsystem={'node': 'worker'}):
            self.assertEqual(d.get_connections_by_filter('Node', self.e)['worker'], self.connections[1:2])
            self.assertEqual(d.get_connections_by_filter('Node', self.e)[''], self.connections[:1] + self.connections[2:])
            self.assertEqual(sorted(d.get_connection_colors('Node', [], self.e)), self.connections)

    def test_sort_df_by_list(self):
        df = pd.DataFrame({'v': [1, 2, 3]}, index=['b', 'c', 'a'])
        self.assertEqual(list(d.sort_df_by_list(df, ['a', 'b', 'c']).index), ['a', 'b', 'c'])

    def test_new_indices(self):
        self.assertEqual(d.get_new_indices({}), [0])
        self.assertEqual(d.get_new_indices({'0': {}, '4': {}}, 2), [5, 6])

    def test_predefined_graphs(self):
        self.assertEqual(sorted(g['preset'] for g in d.predefined_dashboard([0]).values()), sorted(PRESETS))
        self.assertEqual(len(d.investigate_q1([0])), 4)

    def test_graph_rejects_unknown_settings(self):
        with self.assertRaises(KeyError):
            d.Graph(colour='red')


class TwoExperimentsTestCase(DashboardTestCase):
    """A result folder that can get a second experiment."""

    OTHER = '1000000000'

    def setUp(self):
        self.addCleanup(d.read_result_folder, self.results)
        self.addCleanup(shutil.rmtree, self.results + '/' + self.OTHER, ignore_errors=True)
        d.loaded_experiments.clear()

    def copy_experiment(self, factor):
        """A copy of the experiment whose measured times are multiplied by factor."""
        folder = self.results + '/' + self.OTHER
        shutil.copytree(self.results + '/' + CODE, folder, dirs_exist_ok=True)
        with open(folder + '/evaluation.json') as f:
            evaluation = json.load(f)
        for query in evaluation['query'].values():
            for runs in query['benchmarks']['run']['benchmarks'].values():
                runs.update({run: value * factor for run, value in runs.items()})
        with open(folder + '/evaluation.json', 'w') as f:
            json.dump(evaluation, f)


class SeveralExperimentsTest(TwoExperimentsTestCase):
    """Browser sessions look at different experiments (issue #47), the result folder is read again (issue #48)."""

    def test_experiments_are_independent(self):
        self.copy_experiment(2)
        first = d.load_experiment(CODE)
        expected = first.measures(1)
        other = d.load_experiment(self.OTHER)
        pd.testing.assert_frame_equal(first.measures(1), expected)
        pd.testing.assert_frame_equal(other.measures(1), expected * 2)
        self.assertIs(d.load_experiment(CODE), first)

    def test_evaluated_again(self):
        self.copy_experiment(2)
        before = d.load_experiment(self.OTHER)
        self.copy_experiment(1000)
        after = d.load_experiment(self.OTHER)
        self.assertIsNot(after, before)
        self.assertGreater(after.measures(1).iloc[0, 0], before.measures(1).iloc[0, 0])

    def test_limit_of_loaded_experiments(self):
        self.copy_experiment(2)
        with mock.patch.object(d, 'MAX_LOADED_EXPERIMENTS', 1):
            d.load_experiment(CODE)
            d.load_experiment(self.OTHER)
        self.assertEqual(list(d.loaded_experiments), [self.OTHER])

    def test_reload(self):
        with self.assertRaises(PreventUpdate):
            d.reload_result_folder(None)
        self.assertEqual([row['id'] for row in d.reload_result_folder(1)[0]], [CODE])
        self.copy_experiment(2)
        data, selected = d.reload_result_folder(2)
        self.assertEqual(sorted(row['id'] for row in data), sorted([CODE, self.OTHER]))
        self.assertEqual(selected, [])
        self.assertIn(self.OTHER, d.preview.index)


class AnonymizedTest(TwoExperimentsTestCase):
    """Each experiment has its own anonymized names, whatever else is loaded (issue #47)."""

    def setUp(self):
        super().setUp()
        self.copy_experiment(2)
        # without aliases the names are DBMS A, DBMS B, ...
        for code in [CODE, self.OTHER]:
            path = f'{self.results}/{code}/connections.config'
            with open(path) as f:
                text = f.read()
            connections = d.tools.parse_config(text)
            for connection in connections:
                connection.pop('alias', None)
            self.addCleanup(self.write, path, text)
            self.write(path, d.tools.config_to_text(connections))
        d.read_result_folder(self.results, anonymize=True)
        self.names = [f'DBMS {chr(65 + i)}' for i in range(len(self.connections))]

    @staticmethod
    def write(path, text):
        if os.path.isdir(os.path.dirname(path)):
            with open(path, 'w') as f:
                f.write(text)

    def test_names_do_not_depend_on_other_experiments(self):
        first = d.load_experiment(CODE)
        before = d.names_to_show(first, self.connections)
        self.assertEqual(sorted(before), self.names)
        other = d.load_experiment(self.OTHER)
        self.assertEqual(sorted(d.names_to_show(other, self.connections)), self.names)
        # another experiment of the process gives the same connections other names
        with mock.patch.object(d.tools.dbms, 'anonymizer', dict.fromkeys(self.connections, 'wrong')):
            self.assertEqual(d.names_to_show(first, self.connections), before)
            for preset in ['heatmap_errors', 'heatmap_total_time']:
                _, df = self.graph(graph_type='Preset', preset=preset).render(CODE, 'session', 0)
                self.assertEqual(list(df.index), self.names)

    def test_browser_gets_no_real_names(self):
        _, data = d.render_connection_table(CODE, 'session')
        self.assertEqual(data, [{'connection': name, 'id': name} for name in self.names])
        _, df = self.graph(graph_type='Preset', preset='heatmap_total_time', connection_ids=self.names[1:2]).render(
            CODE, 'session', 0)
        self.assertEqual(list(df.index), self.names[1:2])

    def test_favorite_with_real_names(self):
        """A favorite saved without anonymization, or by an earlier version, still selects its connections."""
        _, df = self.graph(graph_type='Preset', preset='heatmap_total_time', connection_ids=self.connections[:1]).render(
            CODE, 'session', 0)
        self.assertEqual(list(df.index), d.names_to_show(d.load_experiment(CODE), self.connections[:1]))

    def test_alias_ignores_case_and_is_unique(self):
        path = f'{self.results}/{self.OTHER}/connections.config'
        with open(path) as f:
            connections = d.tools.parse_config(f.read())
        for connection in connections:
            connection.update(alias='DBMS X', docker=connection['name'].upper(), docker_alias='Row-Store')
        self.write(path, d.tools.config_to_text(connections))
        names = d.names_to_show(d.load_experiment(self.OTHER), self.connections)
        self.assertIn('Row-Store', names)
        self.assertEqual(len(set(names)), len(names))
        self.assertTrue(all(name.startswith('Row-Store') for name in names))

    def test_docker_images(self):
        e = d.load_experiment(CODE)
        images = {f'postgres:{i}': [c] for i, c in enumerate(self.names)}
        with mock.patch.object(e, 'group_connections', return_value=images):
            for alias in ['Row-Store', None]:
                aliases = [mock.patch.dict(e.connection_config(c), docker_alias=alias) for c in self.names]
                with self.subTest(alias=alias), contextlib.ExitStack() as stack:
                    for patch in aliases:
                        stack.enter_context(patch)
                    groups = d.get_connections_by_filter('Docker Image', e)
                    name = alias or 'Image'
                    self.assertEqual(list(groups), [name] + [f'{name} ({i})' for i in range(2, len(images) + 1)])
                    self.assertEqual(list(groups.values()), list(images.values()))
        self.assertEqual(d.anonymize_images(e, {'': self.connections}), {'': self.connections})

    def test_info_windows(self):
        e = d.load_experiment(CODE)
        dockers = {config.get('docker') for config in e.connection_config().values()} - {None, ''}
        cells = [('btn_connection_info.n_clicks', None, {'row_id': c}) for c in self.names]
        cells += [('btn_query_info.n_clicks', {'row_id': q}, None) for q in self.queries]
        cells += [('btn_experiment_info.n_clicks', None, None)]
        for prop_id, query_cell, connection_cell in cells:
            with self.subTest(prop=prop_id, query=query_cell, connection=connection_cell), triggered(prop_id):
                _, content, _ = d.toggle_info_modal(1, 1, 1, 1, 1, CODE, 'session', query_cell, connection_cell)
                text = json.dumps(content, cls=PlotlyJSONEncoder).lower()
                for name in [*self.connections, *dockers]:
                    self.assertNotIn(name.lower(), text)
        properties = {'version': '16.3', 'docker': self.connections[0].upper(), 'nested': [{'args': ['-c'], 'number': 3}]}
        self.assertEqual(d.anonymize_info(e, properties),
                         {'version': d.HIDDEN_TEXT, 'docker': d.names_to_show(e, self.connections[:1])[0],
                          'nested': [{'args': d.HIDDEN_TEXT, 'number': 3}]})
        d.read_result_folder(self.results)
        self.assertIs(d.anonymize_info(d.load_experiment(CODE), properties), properties)

    def test_presets(self):
        for preset in PRESETS:
            for aggregate in [None, 'Mean']:
                settings = dict(graph_type='Preset', preset=preset, query_aggregate='Mean', total_aggregate='Mean',
                                type='timer', colorby='DBMS', connection_aggregate=aggregate)
                if preset.startswith('heatmap_') and preset.endswith(('_run', '_factor')):
                    settings.update(query_aggregate='factor', total_aggregate=None)
                with self.subTest(preset=preset, aggregate=aggregate):
                    _, df = self.graph(**settings).render(CODE, 'session', 0)
                    self.assertFalse(df.empty)
                    self.assertFalse(set(df.index) & set(self.connections))
                    if aggregate is None:
                        self.assertEqual(sorted(df.index), self.names)


class GraphTest(DashboardTestCase):

    def render(self, graph):
        widget, df = graph.render(CODE, 'session', 0)
        self.assertIsInstance(df, pd.DataFrame)
        return widget, df

    def test_graph_types(self):
        for graph_type in GRAPH_TYPES:
            for xaxis in ['Connection', 'Query']:
                for colorby in [None, 'DBMS']:
                    settings = dict(graph_type=graph_type, type='timer', name='run', query_aggregate='Mean',
                                    xaxis=xaxis, colorby=colorby)
                    with self.subTest(**settings):
                        widget, df = self.render(self.graph(**settings))
                        self.assertEqual(widget.figure.layout.title.text, d.Graph(**settings).construct_title()
                                         .replace('#connections: 0', f'#connections: {len(self.connections)}'))
                        self.assertFalse(df.empty)

    def test_one_query(self):
        for graph_type in GRAPH_TYPES:
            with self.subTest(graph_type=graph_type):
                _, df = self.render(self.graph(graph_type=graph_type, type='timer', name='run', query_id=1,
                                               colorby='DBMS'))
                self.assertEqual(sorted(df.index), sorted(self.connections))

    def test_total_aggregate(self):
        _, df = self.render(self.graph(graph_type='Bar Chart', type='timer', name='run', query_aggregate='Mean',
                                       total_aggregate='Mean'))
        self.assertEqual(len(df.columns), 1)

    def test_connection_aggregate(self):
        for graph_type in GRAPH_TYPES:
            for colorby in [None, 'DBMS']:
                with self.subTest(graph_type=graph_type, colorby=colorby):
                    self.render(self.graph(graph_type=graph_type, type='timer', name='run', query_aggregate='Mean',
                                           connection_aggregate='Mean', colorby=colorby))

    def test_other_measures(self):
        for kind, name in [('latency', 'run'), ('throughput', 'run'), ('timer', 'execution'), ('timer', 'connection'),
                           ('timer', 'datatransfer')]:
            with self.subTest(type=kind, name=name):
                self.render(self.graph(graph_type='Bar Chart', type=kind, name=name, query_aggregate='Mean'))

    def test_tables(self):
        for graph_type in TABLE_TYPES:
            for xaxis in ['Connection', 'Query']:
                for colorby, aggregate in [(None, None), ('DBMS', None), ('DBMS', 'Mean'), (None, 'Mean')]:
                    settings = dict(graph_type=graph_type, type='timer', name='run', query_aggregate='Mean',
                                    xaxis=xaxis, colorby=colorby, connection_aggregate=aggregate)
                    with self.subTest(**settings):
                        widget, _ = self.render(self.graph(**settings))
                        self.assertTrue(widget.children[1].data)

    def test_presets(self):
        for preset in PRESETS:
            for query_id in [None, 1]:
                settings = dict(graph_type='Preset', preset=preset, query_id=query_id, query_aggregate='Mean',
                                total_aggregate='Mean', type='timer')
                if preset.startswith('heatmap_') and preset.endswith(('_run', '_factor')):
                    settings.update(query_aggregate='factor', total_aggregate=None)
                with self.subTest(preset=preset, query_id=query_id):
                    self.render(self.graph(**settings))

    def test_preset_aggregates_and_colors(self):
        for colorby, aggregate in [(None, None), ('DBMS', None), ('DBMS', 'Mean'), (None, 'Mean')]:
            with self.subTest(colorby=colorby, connection_aggregate=aggregate):
                self.render(self.graph(graph_type='Preset', preset='barchart_ingestion_time', colorby=colorby,
                                       connection_aggregate=aggregate))
        self.render(self.graph(graph_type='Preset', preset='heatmap_total_time', connection_aggregate='Mean',
                               colorby='DBMS'))

    def test_bar_colors_of_connections(self):
        """Color by with the connections on the x-axis colors the bars by group (issues #62, #91)."""
        groups = {'A': self.connections[:1], 'B': self.connections[1:]}
        with mock.patch.object(d, 'get_connections_by_filter', return_value=groups):
            colors, _, group_of = d.get_connection_colors('DBMS', [], self.e, inc_lists=True)
            for aggregate in [None, 'Mean']:
                with self.subTest(connection_aggregate=aggregate):
                    widget, _ = self.render(self.graph(graph_type='Bar Chart', type='timer', name='run',
                                                       query_aggregate='Mean', xaxis='Connection', colorby='DBMS',
                                                       connection_aggregate=aggregate))
                    bars = [t for t in widget.figure.data if t.type == 'bar']
                    # the bars of the queries stand side by side
                    self.assertEqual(widget.figure.layout.barmode, 'group')
                    self.assertEqual({t.offsetgroup for t in bars}, {None})
                    legend = {t.name: t.marker.color for t in widget.figure.data if t.showlegend}
                    self.assertEqual(sorted(legend), ['A', 'B'])
                    self.assertEqual(len(set(legend.values())), 2)
                    self.assertTrue(bars)
                    for bar in bars:
                        expected = [legend[x] if aggregate else colors[x] for x in bar.x]
                        self.assertEqual(list(bar.marker.color), expected)
                        self.assertEqual({group_of.get(x, x) for x in bar.x}, {'A', 'B'})

    def test_sorted_ingestion(self):
        """The setting Sort applies to the ingestion times (issue #61)."""
        widget, _ = self.render(self.graph(graph_type='Preset', preset='barchart_ingestion_time',
                                           order='total descending'))
        self.assertEqual(widget.figure.layout.xaxis.categoryorder, 'total descending')

    def test_total_time_of_selected_connections(self):
        """A query is shown if the selected connections ran it, whatever happened to the others."""
        everything = list(self.e.total_times().columns)
        times = next(t for t in self.e._benchmarks.timers if t.name == 'execution').times[0]
        with mock.patch.dict(times, {self.connections[0]: []}):
            for ids, expected in [([], everything[1:]), (self.connections[1:], everything)]:
                with self.subTest(connection_ids=ids):
                    _, df = self.render(self.graph(graph_type='Preset', preset='heatmap_total_time', connection_ids=ids))
                    self.assertEqual(list(df.columns), expected)

    def test_runs_are_counted_from_1(self):
        _, df = self.render(self.graph(graph_type='Bar Chart', type='timer', name='run', query_id=1))
        self.assertEqual(list(df.columns), list(range(1, len(df.columns) + 1)))

    def test_messages(self):
        messages = pd.DataFrame([(1, self.connections[0], 'broken')], columns=['query', 'connection', 'message'])
        for preset, method in [('heatmap_errors', 'errors'), ('heatmap_warnings', 'warnings')]:
            with self.subTest(preset=preset), mock.patch.object(self.e, method, return_value=messages):
                for query_id in [None, 1, 2]:
                    widget, df = self.render(self.graph(graph_type='Preset', preset=preset, xaxis='Query', query_id=query_id))
                    self.assertEqual(int(df.to_numpy().sum()), 0 if query_id == 2 else 1)
                    texts = [text for row in widget.figure.data[0].text for text in row if text]
                    self.assertEqual(texts, [] if query_id == 2 else ['broken'])

    def test_unknown_connection(self):
        with self.assertRaises(ArgumentError):
            self.graph(graph_type='Bar Chart', type='timer', name='run', query_aggregate='Mean',
                       connection_ids=['other']).render(CODE, 'session', 0)

    def test_nothing_to_render(self):
        for settings in [dict(), dict(graph_type='Preset'), dict(graph_type='Bar Chart', type='timer'),
                         dict(graph_type='Bar Chart', type='timer', name='run'),
                         dict(graph_type='Preset', preset='barchart_run_drill', query_aggregate='Mean'),
                         dict(graph_type='Preset', preset='barchart_run_drill', query_id=1),
                         dict(graph_type='Preset', preset='barchart_run_drill', query_id=1, query_aggregate='Mean',
                              type='monitoring'),
                         dict(graph_type='Bar Chart', type='timer', name='run', query_id=1, total_aggregate='Mean')]:
            with self.subTest(**settings), self.assertRaises(PreventUpdate):
                self.graph(**settings).render(CODE, 'session', 0)

    def test_titles(self):
        self.assertEqual(d.Graph(graph_type='Preset', preset='heatmap_errors').construct_title(), 'heatmap_errors [bool]')
        title = d.Graph(type='monitoring', name='total_cpu_util', query_id=2, query_aggregate='factor',
                        total_aggregate='Mean', connection_aggregate='Max').construct_title()
        self.assertIn('| Q2 ', title)
        # the title of the metric, no unit: factors have none
        self.assertTrue(title.startswith('monitoring - CPU Util [%] | '))
        self.assertIn('run: factor | query: Mean | config: Max', title)
        self.assertIn('run_drilldown', d.Graph(graph_type='Preset', preset='barchart_run_drill', type='timer').construct_title())


class MonitoringStreamTest(DashboardTestCase):
    """Monitoring metrics over the time of a phase (issue #59)."""

    METRICS = {'total_cpu_util': {'type': 'cluster', 'metric': 'gauge', 'title': 'CPU Utilization [CPUs]'},
               'total_network_rx': {'type': 'cluster', 'metric': 'counter', 'title': 'Net Rx [MiB]'},
               'cache_hits': {'type': 'application', 'metric': 'gauge', 'title': 'Buffer Hits'}}

    def setUp(self):
        self.addCleanup(d.read_result_folder, self.results)
        self.start()

    def start(self, anonymize=False, shared=False):
        """Loads the experiment with monitoring; shared: all connections are clients of the same DBMS."""
        d.read_result_folder(self.results, anonymize=anonymize)
        e = d.load_experiment(CODE)
        for name in self.connections:
            data = e.connection_config(*d.names_to_show(e, [name]))
            data['monitoring'] = {'prometheus_url': 'x', 'metrics': self.METRICS}
            data.pop('orig_name', None)
            if shared:
                data['orig_name'] = 'origin'
        self.origins = ['origin'] if shared else self.connections
        return e

    def write(self, component, metric, *columns, end=''):
        path = f'{self.results}/{CODE}/query_{component}_metric_{metric}{end}.csv'
        self.addCleanup(lambda: os.path.exists(path) and os.remove(path))
        pd.DataFrame(dict(zip(self.origins, columns))).to_csv(path, index=False)

    def stream(self, **kwargs):
        widget, df = self.graph(graph_type='Preset', preset=STREAM, **kwargs).render(CODE, 'session', 0)
        return widget.figure, df

    def test_lines(self):
        self.write('benchmarking', 'total_cpu_util', [1, None, 3], [4, 5, None])
        fig, df = self.stream()
        self.assertEqual([t.name for t in fig.data], self.connections[:2])
        self.assertEqual(list(fig.data[0].x), [0, 1, 2])
        self.assertEqual(df[self.connections[1]].tolist()[:2], [4, 5])
        self.assertTrue(pd.isna(fig.data[0].y[1]))  # a gap
        self.assertEqual(fig.layout.title.text,
                         f'benchmarking - CPU Utilization [CPUs] | #connections: {len(self.connections)}')
        fig, df = self.stream(connection_ids=self.connections[1:2])
        self.assertEqual(list(df.columns), self.connections[1:2])

    def test_missing_value_of_a_single_connection(self):
        self.origins = self.connections[:1]
        path = f'{self.results}/{CODE}/query_benchmarking_metric_total_cpu_util.csv'
        self.write('benchmarking', 'total_cpu_util', [1])
        for empty in ['""', '']:
            with open(path, 'w') as f:
                f.write(f'{self.connections[0]}\n1\n{empty}\n3\n')
            with self.subTest(empty=empty):
                _, df = self.stream()
                self.assertEqual(df.iloc[:, 0].fillna(-1).tolist(), [1, -1, 3])

    def test_counter(self):
        """A counter starts at 0, a restart does not count."""
        self.write('loading', 'total_network_rx', [None, 100, 107, None, 2, 5], [7, 7, 7, 7, 7, 7])
        fig, df = self.stream(component='loading', metric='total_network_rx')
        self.assertEqual(df[self.connections[0]].fillna(-1).tolist(), [-1, 0, 7, -1, 7, 10])
        self.assertEqual(df[self.connections[1]].tolist(), [0] * 6)
        self.assertEqual(fig.layout.yaxis.title.text, 'Increase since start')

    def test_colors(self):
        self.write('benchmarking', 'total_cpu_util', *[[1, 2]] * len(self.connections))
        groups = {'A': self.connections, 'B': []}
        with mock.patch.object(d, 'get_connections_by_filter', return_value=groups):
            fig, _ = self.stream(colorby='Node')
        self.assertEqual({t.name for t in fig.data}, {'A'})
        self.assertEqual(sum(t.showlegend for t in fig.data), 1)
        self.assertEqual([t.hovertext for t in fig.data], self.connections)
        self.assertEqual(fig.layout.legend.title.text, 'Node')

    def test_parallel_clients_share_a_line(self):
        self.start(shared=True)
        self.write('benchmarking', 'total_cpu_util', [1, 2])
        for selected in [[], self.connections[:1], self.connections]:
            with self.subTest(selected=selected):
                self.assertEqual(list(self.stream(connection_ids=selected)[1].columns), ['origin'])
        e = self.start(anonymize=True, shared=True)
        first = d.list_connections(e)[0]
        fig, df = self.stream()
        self.assertEqual(list(df.columns), [f'{first} (+{len(self.connections) - 1})'])
        self.assertEqual(fig.data[0].name, df.columns[0])

    def test_no_data(self):
        self.write('benchmarking', 'total_cpu_util', [None, None], [None, None])
        for settings in [dict(), dict(component='loading'), dict(metric='unknown'), dict(component=None, metric=None)]:
            with self.subTest(**settings):
                fig, df = self.stream(**settings)
                self.assertTrue(df.empty)
                self.assertIn('No monitoring data', fig.layout.annotations[0].text)

    def test_options(self):
        with self.assertRaises(PreventUpdate):
            d.fill_monitoring_dropdowns(None, None)
        # the recorded experiment has a phase stream without values
        phases, metrics = d.fill_monitoring_dropdowns(CODE, 'benchmarking')
        self.assertEqual([o['value'] for o in phases], ['stream'])
        self.assertEqual([o['disabled'] for o in metrics], [True])
        self.write('tikvbenchmarking', 'total_cpu_util', [1])
        self.write('loading', 'total_cpu_util', [None])
        self.write('loading', 'total_network_rx', [1])
        self.write('benchmarking', 'cache_hits', [1])
        self.write('benchmarking', 'cache_hits', [1], end='_' + self.connections[0])
        self.write('1', 'total_cpu_util', [1])
        phases, metrics = d.fill_monitoring_dropdowns(CODE, 'loading')
        self.assertEqual([o['value'] for o in phases], ['benchmarking', 'stream', 'loading', 'tikvbenchmarking'])
        self.assertEqual([(o['value'], o['disabled']) for o in metrics],
                         [('total_network_rx', False), ('cache_hits', True), ('total_cpu_util', True)])
        self.assertEqual(metrics[2]['label'], 'CPU Utilization [CPUs] (no data)')

    def test_anonymized(self):
        """What belongs to a certain DBMS is neither offered nor shown."""
        e = self.start(anonymize=True)
        for component, metric in [('benchmarking', 'total_cpu_util'), ('benchmarking', 'cache_hits'),
                                  ('tikvbenchmarking', 'total_cpu_util')]:
            self.write(component, metric, [1, 2], [3, 4])
        phases, metrics = d.fill_monitoring_dropdowns(CODE, 'benchmarking')
        self.assertEqual([o['value'] for o in phases], ['benchmarking', 'stream'])
        self.assertEqual([o['value'] for o in metrics], ['total_cpu_util'])
        self.assertTrue(self.stream(metric='cache_hits')[1].empty)
        self.assertTrue(self.stream(component='tikvbenchmarking')[1].empty)
        fig, df = self.stream()
        self.assertEqual(list(df.columns), d.names_to_show(e, self.connections[:2]))
        text = json.dumps(fig, cls=PlotlyJSONEncoder)
        for name in self.connections:
            self.assertNotIn(name, text)


class ExperimentSelectionTest(DashboardTestCase):

    def table(self):
        return [{'code': CODE, 'id': CODE}]

    def test_select_from_session(self):
        self.assertEqual(d.load_code_from_session(1, self.table(), [], CODE), [0])
        self.assertEqual(d.load_code_from_session(1, self.table(), None, -1), [])
        for code, selected in [(None, []), (CODE, [0]), ('other', [])]:
            with self.subTest(code=code, selected=selected), self.assertRaises(PreventUpdate):
                d.load_code_from_session(1, self.table(), selected, code)

    def test_load_selected(self):
        self.assertEqual(d.load_selected_experiment([0], self.table(), 'session'), CODE)
        self.assertEqual(d.highlight_selected_experiment([0])[0]['if'], {'row_index': 0})
        for rows in [None, []]:
            with self.subTest(rows=rows):
                with self.assertRaises(PreventUpdate):
                    d.load_selected_experiment(rows, self.table(), 'session')
                self.assertEqual(d.highlight_selected_experiment(rows), [])

    def test_overlay(self):
        cases = [('table_experiment_preview.selected_rows', [0], '0%'),
                 ('table_experiment_preview.selected_rows', [], '100%'),
                 ('btn_toggle_experiment_overlay.n_clicks', [0], '100%'),
                 ('experiment_overlay.n_clicks', [0], '0%')]
        for prop_id, rows, height in cases:
            with self.subTest(prop=prop_id, rows=rows), triggered(prop_id):
                self.assertEqual(d.toggle_select_experiment_overlay(1, 1, 1, rows), {'height': height})
        with triggered('experiment_overlay_content.n_clicks'), self.assertRaises(PreventUpdate):
            d.toggle_select_experiment_overlay(1, 1, 1, [0])

    def test_workflow_name(self):
        self.assertEqual(d.show_workflow_name(CODE, 'session'),
                         self.e.workload['name'])


class FilterMenuTest(DashboardTestCase):

    def config(self, graphs):
        return {CODE: {str(k): v for k, v in graphs.items()}}

    def test_query_table(self):
        columns, data = d.render_query_table(CODE, 'session')
        self.assertEqual([c['id'] for c in columns], ['numQuery', 'title'])
        self.assertEqual([row['numQuery'] for row in data], self.queries)
        with self.assertRaises(PreventUpdate):
            d.render_query_table(None, 'session')

    def test_query_selection_follows_the_active_graph(self):
        config = self.config({0: {'query_index': [1]}, 1: {'query_index': [1]}, 2: {'query_index': [0]}})
        with triggered('store_active_graph.data'):
            self.assertEqual(d.filter_query(None, [0], CODE, config, {}), [1])
            self.assertEqual(d.filter_query(None, [0, 1], CODE, config, {}), [1])
            self.assertEqual(d.filter_query(None, [0, 2], CODE, config, {}), [])
            # a graph that is being added is not in the config yet
            self.assertEqual(d.filter_query(None, [5], CODE, config, {'add': {'5': {'query_index': [2]}}}), [2])
            with self.assertRaises(PreventUpdate):
                d.filter_query(None, [], CODE, config, {})
        with triggered('btn_deselect_query.n_clicks'):
            self.assertEqual(d.filter_query(1, [0], CODE, config, {}), [])

    def test_connection_table(self):
        _, data = d.render_connection_table(CODE, 'session')
        self.assertEqual([row['id'] for row in data], self.connections)
        with self.assertRaises(PreventUpdate):
            d.render_connection_table(None, 'session')

    def test_filter_options(self):
        found = d.set_connection_table_filter_options(CODE, 'session')
        self.assertEqual(len(found), 10)
        self.assertTrue(all(height >= 35 for height in found[5:]))
        self.assertTrue(found[0])
        with self.assertRaises(PreventUpdate):
            d.set_connection_table_filter_options(None, 'session')

    def filter(self, prop_id, active_graph=None, config=None, selected=None, **values):
        table = [{'id': c} for c in self.connections]
        filters = [values.get(k) for k in ['dbms', 'node', 'client', 'gpu', 'cpu']]
        selected = list(range(len(table))) if selected is None else selected
        with triggered(prop_id):
            return d.filter_connections(1, 1, 1, active_graph, config or {}, *filters, table, selected, CODE,
                                        'session', {})

    def test_select_connections(self):
        everything = list(range(len(self.connections)))
        self.assertEqual(self.filter('btn_select_all_connections.n_clicks')[0], everything)
        self.assertEqual(self.filter('btn_deselect_all_connections.n_clicks')[0], [])
        config = self.config({0: {'connection_indices': [0]}, 1: {'connection_indices': [0]},
                              2: {'connection_indices': [1]}})
        self.assertEqual(self.filter('store_active_graph.data', [0], config)[0], [0])
        self.assertEqual(self.filter('store_active_graph.data', [0, 1], config)[0], [0])
        self.assertEqual(self.filter('store_active_graph.data', [0, 2], config)[0], [])
        for prop_id in ['.', 'store_active_graph.data', 'other.n_clicks']:
            with self.subTest(prop=prop_id), self.assertRaises(PreventUpdate):
                self.filter(prop_id, [])

    def test_apply_filters(self):
        """Each option the filter dropdowns offer selects the connections it stands for."""
        options = d.set_connection_table_filter_options(CODE, 'session')
        for name, choices in zip(['dbms', 'node', 'client', 'gpu', 'cpu'], options[:5]):
            for choice in choices:
                with self.subTest(filter=name, value=choice['value']):
                    selected = self.filter('btn_apply_filter.n_clicks', **{name: [choice['value']]})
                    self.assertEqual(selected[1:], [None] * 5)
                    self.assertTrue(selected[0])
                    self.assertTrue(set(selected[0]) <= set(range(len(self.connections))))
        # only rows that were selected stay selected
        self.assertEqual(self.filter('btn_apply_filter.n_clicks', selected=[])[0], [])


class SettingsMenuTest(DashboardTestCase):

    def test_names_of_a_type(self):
        self.assertIn('run', [o['value'] for o in d.fill_name_dropdown('timer')])
        self.assertEqual([o['value'] for o in d.fill_name_dropdown('monitoring')], list(d.monitor.metrics.metrics))
        with self.assertRaises(PreventUpdate):
            d.fill_name_dropdown(None)

    def shown(self, *graphs):
        config = {CODE: {str(i): g for i, g in enumerate(graphs)}}
        styles = d.toggle_settings_visibility(list(range(len(graphs))), config, CODE)
        self.assertEqual(len(styles), 31)
        return {i for i, style in enumerate(styles) if style != {'display': 'none'}}

    def test_visible_settings(self):
        self.assertEqual(d.toggle_settings_visibility([], {}, CODE), [{'display': 'none'}] * 31)
        self.assertIn(25, self.shown({}, {}))
        self.assertIn(17, self.shown({'graph_type': 'Boxplot'}))
        self.assertIn(19, self.shown({'graph_type': 'Bar Chart'}))
        self.assertIn(24, self.shown({'graph_type': 'Heatmap'}))
        for preset in PRESETS:
            for query_id in [None, 1]:
                with self.subTest(preset=preset, query_id=query_id):
                    visible = self.shown({'graph_type': 'Preset', 'preset': preset, 'query_id': query_id})
                    self.assertIn(21, visible)
                    annotate = 'heatmap' in preset and preset not in ['heatmap_errors', 'heatmap_warnings']
                    self.assertEqual(24 in visible, annotate)
                    self.assertEqual(19 in visible, 'barchart' in preset)
                    self.assertNotIn(28, visible)
        self.assertNotIn(7, self.shown({'graph_type': 'Preset', 'preset': 'barchart_run_drill', 'query_id': 1}))
        # graph type, color by, presets, phase and metric
        self.assertEqual(self.shown({'graph_type': 'Preset', 'preset': STREAM, 'query_id': None}),
                         {9, 10, 15, 16, 21, 27, 28, 29, 30})

    def test_settings_of_the_active_graph(self):
        graph = d.Graph(type='timer', name='run', graph_type='Heatmap', annotated=True).__dict__
        config = {CODE: {'0': graph}}
        self.assertEqual(d.pre_set_settings([0], config, CODE, {}), (None, 1))
        preset = dict(graph, graph_type='Preset', preset='heatmap_errors')
        self.assertEqual(d.pre_set_settings([0], {CODE: {'0': preset}}, CODE, {}), ('heatmap_errors', 1))
        self.assertEqual(d.pre_set_settings([0, 1], config, CODE, {}), (None, 1))
        with triggered('radio_preset_graph.value', 'signal_pre_settings.data'):
            values = d.set_settings(None, 1, config, CODE, [0], {})
            self.assertEqual(values[:2], ('timer', 'run'))
            self.assertEqual(values[-3:], (['annotate'], 'benchmarking', 'total_cpu_util'))
            self.assertEqual(d.set_settings(None, 1, config, CODE, [0, 1], {}), (None,) * 12 + ([], None, None))
            with self.assertRaises(PreventUpdate):
                d.set_settings(None, 1, config, CODE, [], {})
        with triggered('radio_preset_graph.value'):
            for preset, query_aggregate, total_aggregate in [('heatmap_errors', None, None),
                                                              ('heatmap_latency_run', 'factor', None),
                                                              ('barchart_run_drill', 'Mean', 'Mean')]:
                with self.subTest(preset=preset):
                    values = d.set_settings(preset, 1, config, CODE, [0], {})
                    self.assertEqual(values[2:4], (query_aggregate, total_aggregate))
                    self.assertEqual(values[5], 'Preset')
                    self.assertEqual(values[-2:], (d.no_update, d.no_update))
            values = d.set_settings(STREAM, 1, config, CODE, [0], {})
            self.assertEqual(values[-2:], ('benchmarking', 'total_cpu_util'))
        with triggered('signal_pre_settings.data'), self.assertRaises(PreventUpdate):
            d.set_settings(None, 1, config, CODE, [0], {})

    def settings_input(self, prop_ids, **values):
        names = ['type', 'name', 'query_aggregate', 'total_aggregate', 'connection_aggregate', 'graph_type',
                 'xaxis', 'colorby', 'warmup', 'cooldown', 'boxpoints', 'order', 'connection_rows', 'query_rows',
                 'annotate', 'component', 'metric']
        tables = ([{'id': c} for c in self.connections], [{'numQuery': q} for q in self.queries])
        with triggered(*([prop_ids] if isinstance(prop_ids, str) else prop_ids)):
            return d.process_settings_input(*[values.get(n) for n in names], *tables, values.get('preset'))

    def test_settings_input(self):
        cases = [('dd_type.value', dict(type='timer', name='run'), {'type': 'timer'}),
                 ('dd_type.value', dict(type='monitoring', name='run'), {'type': 'monitoring', 'name': None}),
                 ('dd_name.value', dict(name='run'), {'name': 'run'}),
                 ('dd_query_aggregate.value', dict(query_aggregate='Mean'), {'query_aggregate': 'Mean'}),
                 ('dd_total_aggregate.value', dict(total_aggregate='Max'), {'total_aggregate': 'Max'}),
                 ('dd_connection_aggregate.value', dict(connection_aggregate='Min'), {'connection_aggregate': 'Min'}),
                 ('dd_graph_type.value', dict(graph_type='Boxplot'), {'graph_type': 'Boxplot'}),
                 ('dd_graph_xaxis.value', dict(xaxis='Query'), {'xaxis': 'Query'}),
                 ('dd_graph_colorby.value', dict(colorby='DBMS'), {'colorby': 'DBMS'}),
                 ('slider_warmup.value', dict(warmup=1), {'warmup': 1}),
                 ('slider_cooldown.value', dict(cooldown=2), {'cooldown': 2}),
                 ('dd_boxpoints.value', dict(boxpoints='all'), {'boxpoints': 'all'}),
                 ('dd_order.value', dict(order='total'), {'order': 'total'}),
                 ('table_dbms.selected_rows', dict(connection_rows=[1]),
                  {'connection_ids': [self.connections[1]], 'connection_indices': [1]}),
                 ('table_query.selected_rows', dict(query_rows=[0]), {'query_id': self.queries[0], 'query_index': [0]}),
                 ('table_query.selected_rows', dict(query_rows=[]), {'query_id': None, 'query_index': []}),
                 ('checklist_annotate.value', dict(annotate=['annotate']), {'annotated': True}),
                 ('dd_component.value', dict(component='loading'), {'component': 'loading'}),
                 ('dd_metric.value', dict(metric='total_network_rx'), {'metric': 'total_network_rx'})]
        for prop_id, values, expected in cases:
            with self.subTest(prop=prop_id, values=values):
                self.assertEqual(self.settings_input(prop_id, **values), expected)

    def test_preset_change(self):
        found = self.settings_input(['radio_preset_graph.value', 'dd_graph_type.value'], preset='heatmap_errors',
                                    graph_type='Preset')
        self.assertEqual((found['preset'], found['graph_type']), ('heatmap_errors', 'Preset'))
        self.assertNotIn('component', found)
        found = self.settings_input(['dd_component.value', 'dd_metric.value'], preset=STREAM, graph_type='Preset',
                                    component='benchmarking', metric='total_cpu_util')
        self.assertEqual((found['preset'], found['component'], found['metric']),
                         (STREAM, 'benchmarking', 'total_cpu_util'))
        # activating a graph sets all settings at once: nothing to store
        with self.assertRaises(PreventUpdate):
            self.settings_input([f'p{i}.value' for i in range(15)])

    def test_resize_all(self):
        ids = [{'index': 0}, {'index': 1}]
        with triggered('input_gridColumn_all.value'):
            self.assertEqual(d.resize_all(6, 2, ids), ([6, 6], [d.no_update] * 2))
        with triggered('input_gridRow_all.value'):
            self.assertEqual(d.resize_all(6, 2, ids), ([d.no_update] * 2, [2, 2]))
        with triggered('.'), self.assertRaises(PreventUpdate):
            d.resize_all(6, 2, ids)


def pattern(kind, index, attribute='n_clicks'):
    """The prop_id Dash gives a pattern-matching input."""
    return json.dumps({'index': index, 'type': kind}, separators=(',', ':')) + '.' + attribute


class GraphIconsTest(DashboardTestCase):

    def test_move(self):
        config = {CODE: {'0': {}, '3': {}, '5': {}}}
        with triggered(pattern('icon_move_up', 3)):
            self.assertEqual(d.process_move_input([1], [None], {}, [], [], config, CODE), {3: 5, 5: 3})
        with triggered(pattern('icon_move_down', 3)):
            self.assertEqual(d.process_move_input([None], [1], {}, [], [], config, CODE), {3: 0, 0: 3})
        for prop_id in [pattern('icon_move_up', 5), '.']:
            with self.subTest(prop=prop_id), triggered(prop_id), self.assertRaises(PreventUpdate):
                d.process_move_input([1], [None], {}, [], [], config, CODE)

    def test_resize(self):
        ids = [{'index': 0}, {'index': 1}]
        with triggered(pattern('input_gridColumn', 1, 'value')):
            self.assertEqual(d.process_resize_input([1, 1], [12, 6], {}, ids, ids),
                             {'key': 'gridColumn', 'index': [1], 'value': 6})
        with triggered(pattern('input_gridRow', 0, 'value'), pattern('input_gridRow', 1, 'value')):
            self.assertEqual(d.process_resize_input([2, 2], [12, 6], {}, ids, ids),
                             {'key': 'gridRow', 'index': [0, 1], 'value': 2})
        with triggered(pattern('input_gridRow', 0, 'value')), self.assertRaises(PreventUpdate):
            d.process_resize_input([None, 2], [12, 6], {}, ids, ids)
        with triggered(pattern('input_gridColumn', 0, 'value')), self.assertRaises(PreventUpdate):
            d.process_resize_input([1, 1], [None, 6], {}, ids, ids)
        with triggered('.', 'x.value'), self.assertRaises(PreventUpdate):
            d.process_resize_input([1, 1], [12, 6], {}, ids, ids)

    def test_delete(self):
        ids = [{'index': 0}, {'index': 4}]
        with triggered('btn_close_all_active.n_clicks'):
            self.assertEqual(d.process_delete_input([None, None], 1, {}, ids, [0, 4]), [0, 4])
        with triggered(pattern('icon_delete', 4)):
            self.assertEqual(d.process_delete_input([None, 1], None, {}, ids, [0]), [4])
            with self.assertRaises(PreventUpdate):
                d.process_delete_input([None, None], None, {}, ids, [0])
        with triggered('.'), self.assertRaises(PreventUpdate):
            d.process_delete_input([None, 1], None, {}, ids, [0])


class ActiveGraphTest(DashboardTestCase):

    ids = [{'index': 0}, {'index': 1}, {'index': 2}]

    def checklist(self, *prop_ids, **kwargs):
        values = dict(signal_delete=None, signal_add_graph=None, signal_move=None, active=[0])
        values.update(kwargs)
        with triggered(*prop_ids):
            return d.set_checklist_active(None, None, values['signal_delete'], values['signal_add_graph'],
                                          values['signal_move'], self.ids, {CODE: {'0': {}, '2': {}}}, CODE,
                                          values['active'])

    def test_checklist(self):
        self.assertEqual(self.checklist('btn_activate_all.n_clicks'), [['active'], [], ['active']])
        self.assertEqual(self.checklist('signal_delete.data', signal_delete=[1]), [d.no_update, [], d.no_update])
        self.assertEqual(self.checklist('signal_add_graph.data', signal_add_graph={'activate': [2]}),
                         [[], [], ['active']])
        self.assertEqual(self.checklist('signal_move.data', signal_move={'0': 1, '1': 0}), [[], ['active'], []])
        self.assertEqual(self.checklist(pattern('icon_activate', 1)), [[], ['active'], []])
        for prop_ids in [['.'], ['a.n_clicks', 'b.n_clicks']]:
            with self.subTest(props=prop_ids), self.assertRaises(PreventUpdate):
                self.checklist(*prop_ids)
        with self.assertRaises(PreventUpdate):
            self.checklist('signal_move.data', signal_move={'1': 2, '2': 1})

    def test_active_graphs(self):
        with triggered(pattern('checklist_active', 2, 'value')):
            self.assertEqual(d.checklist_active_to_active_graph([['active'], [], ['active']], None, self.ids), [0, 2])
        with triggered('signal_add_graph.data'):
            self.assertEqual(d.checklist_active_to_active_graph([], {'activate': [7]}, self.ids), [7])

    def test_highlight(self):
        ids = [{'index': 0}, {'index': 1}]
        self.assertEqual(d.highlight_active_graphs([1], ids, ['active-graph', '']), ['', ' active-graph'])
        with self.assertRaises(PreventUpdate):
            d.highlight_active_graphs([1], [], [])


class HybridTest(DashboardTestCase):

    def test_side_menus(self):
        with triggered('btn_toggle_filter.n_clicks'):
            self.assertEqual(d.toggle_side_menus(1, None, None, 'side', 's')[:2], (' m-l', 'side open'))
            self.assertEqual(d.toggle_side_menus(2, None, ' m-l', 'side open', 's')[:2], (' ', 'side '))
        with triggered('btn_toggle_settings.n_clicks'):
            grid, _, side = d.toggle_side_menus(None, 1, None, 'f', 'side')
            self.assertEqual((grid, side), (' m-r', 'side open'))
            grid, _, side = d.toggle_side_menus(None, 2, ' m-r', 'f', 'side open')
            self.assertEqual((grid, side), (' ', 'side '))
        with triggered('.'), self.assertRaises(PreventUpdate):
            d.toggle_side_menus(None, None, '', '', '')

    def modal(self, prop_id, code=CODE, query_cell=None, connection_cell=None):
        with triggered(prop_id):
            return d.toggle_info_modal(1, 1, 1, 1, 1, code, 'session', query_cell, connection_cell)

    def test_info_modal(self):
        self.assertEqual(self.modal('span_close_modal.n_clicks'), ({'display': 'none'}, [], {}))
        style, content, _ = self.modal('btn_connection_info.n_clicks', connection_cell={'row_id': self.connections[0]})
        self.assertEqual((style, len(content)), ({'display': 'block'}, 2))
        for num_query in self.queries:
            with self.subTest(query=num_query):
                _, content, _ = self.modal('btn_query_info.n_clicks', query_cell={'row_id': num_query})
                self.assertEqual(len(content), 5)
        _, content, _ = self.modal('btn_experiment_info.n_clicks')
        self.assertEqual(len(content), 2)
        for prop_id, code in [('btn_connection_info.n_clicks', CODE), ('btn_query_info.n_clicks', CODE),
                              ('btn_experiment_info.n_clicks', None), ('info_modal.n_clicks', CODE)]:
            with self.subTest(prop=prop_id), self.assertRaises(PreventUpdate):
                self.modal(prop_id, code)


class ConfigStoreTest(DashboardTestCase):

    def add(self, prop_id, active_graph=None, config=None, predefined=False, favorite=None):
        with triggered(prop_id):
            return d.process_add_graph(CODE, 1, 1, 1, 1, 1, favorite, active_graph or [], config or {}, predefined)

    def test_no_experiment_selected(self):
        with triggered('.'), self.assertRaises(PreventUpdate):
            d.process_add_graph(-1, None, None, None, None, None, None, [], {}, False)

    def test_experiment_loaded(self):
        signal = self.add('store_loaded_experiment.data')
        self.assertEqual((list(signal['add']), signal['activate'], signal['reset']), ([0], [0], True))
        self.assertEqual(len(self.add('store_loaded_experiment.data', predefined=True)['add']), len(PRESETS))
        stored = {CODE: {'3': {'graph_type': 'Bar Chart'}}}
        self.assertEqual(list(self.add('store_loaded_experiment.data', config=stored)['add']), [3])
        with self.assertRaises(PreventUpdate):
            self.add('store_loaded_experiment.data', config={CODE: {}})

    def test_add_graphs(self):
        config = {CODE: {'0': d.Graph(graph_type='Bar Chart').__dict__, '1': d.Graph().__dict__}}
        signal = self.add('btn_add_preset.n_clicks', config=config)
        self.assertEqual((list(signal['add']), signal['activate']), ([2], [2]))
        self.assertEqual(signal['add'][2]['preset'], 'heatmap_errors')
        self.assertIsNone(self.add('btn_add_empty.n_clicks', config=config)['add'][2]['graph_type'])
        signal = self.add('btn_duplicate_graph.n_clicks', active_graph=[0, 1], config=config)
        self.assertEqual((sorted(signal['add']), signal['activate']), ([2, 3], [3]))
        self.assertEqual(signal['add'][2]['graph_type'], 'Bar Chart')
        signal = self.add('btn_add_table.n_clicks', active_graph=[0], config=config)
        self.assertEqual(signal['add'][2]['graph_type'], 'Table Statistics')
        self.assertEqual(self.add('btn_add_investigate_q1.n_clicks', config=config)['activate'], [2, 3, 4, 5])
        with self.assertRaises(PreventUpdate):
            self.add('other.n_clicks', config=config)

    def test_load_favorite(self):
        favorite = {'config': {'0': {'a': 1}, '4': {'b': 2}}, 'active_graphs': [4]}
        signal = self.add('signal_load_favorite.data', config={CODE: {'0': {}}}, favorite=dict(favorite, reset=True))
        self.assertEqual((signal['add'], signal['activate'], signal['reset']), (favorite['config'], [4], True))
        signal = self.add('signal_load_favorite.data', config={CODE: {'0': {}}}, favorite=dict(favorite, reset=False))
        self.assertEqual((signal['add'], signal['activate']), ({1: {'a': 1}, 2: {'b': 2}}, [2]))

    def store(self, prop_id, config, active_graph=(0,), **signals):
        with triggered(prop_id):
            return d.update_store(signals.get('resize'), signals.get('move'), signals.get('settings'),
                                  signals.get('delete'), signals.get('add'), list(active_graph), config, CODE)

    def test_update_store(self):
        config, signal = self.store('signal_add_graph.data', {}, add={'add': {0: {'graph_type': None}}, 'reset': True})
        self.assertEqual((config, signal), ({CODE: {'0': {'graph_type': None}}}, {'create': [0], 'reset': True}))
        config, signal = self.store('signal_resize.data', config, resize={'key': 'gridRow', 'index': [0], 'value': 2})
        self.assertEqual((config[CODE]['0']['gridRow'], signal), (2, d.no_update))
        config[CODE]['1'] = {'graph_type': 'Preset', 'preset': 'barchart_run_drill'}
        config, signal = self.store('signal_move.data', config, move={'0': 1, '1': 0})
        self.assertEqual((config[CODE]['0']['graph_type'], signal), ('Preset', {'swap': {'0': 1, '1': 0}}))
        config[CODE]['0'], config[CODE]['1'] = config[CODE]['1'], config[CODE]['0']
        config[CODE]['2'] = {'graph_type': 'Preset', 'preset': 'heatmap_errors'}
        config, signal = self.store('signal_update_settings.data', config, active_graph=(0, 1, 2),
                                    settings={'type': 'latency', 'name': 'run'})
        # a preset keeps its type and name, only the drilldown takes a type
        self.assertEqual((config[CODE]['0']['type'], config[CODE]['0']['name']), ('latency', 'run'))
        self.assertEqual((config[CODE]['1']['type'], config[CODE]['1'].get('name')), ('latency', None))
        self.assertNotIn('type', config[CODE]['2'])
        self.assertEqual(sorted(signal['update']), [0, 1])
        config, signal = self.store('signal_delete.data', config, delete=[1])
        self.assertEqual((sorted(config[CODE]), signal), (['0', '2'], {'delete': [1]}))
        for prop_ids in [['.'], ['signal_move.data', 'signal_delete.data']]:
            with self.subTest(props=prop_ids), triggered(*prop_ids), self.assertRaises(PreventUpdate):
                d.update_store(None, None, None, None, None, [], config, CODE)


class WidgetsTest(DashboardTestCase):

    def test_create_update_swap_delete(self):
        """Only the graphs that change are sent to the browser (issue #58)."""
        graph = d.Graph(type='timer', name='run', graph_type='Bar Chart', query_aggregate='Mean',
                        connection_ids=self.connections)
        table = d.Graph(graph_type='Table Statistics', type='timer', name='run', query_aggregate='Mean',
                        connection_ids=self.connections)
        config = {CODE: {'0': graph.__dict__, '1': table.__dict__}}
        ids = [{'index': 0}, {'index': 1}]
        keep = d.no_update
        for index in [0, 1]:
            _, href, filename = d.update_figure(1, config, CODE, 'session', {'index': index})
            self.assertTrue(href.startswith('data:text/csv;charset=utf-8,'))
            self.assertTrue(filename.startswith(CODE + '_') and filename.endswith('.csv'))
        with triggered('signal_update_graphs.data'):
            grid, cells, updates = d.create_widgets({'create': [0, 1], 'reset': True}, config, ids, CODE, ids, [1])
            self.assertEqual(([c.id for c in grid], cells, updates),
                             ([{'type': 'cell', 'index': 0}, {'type': 'cell', 'index': 1}], [keep] * 2, [1, 1]))
            # the newest graph is shown first
            self.assertEqual([c.children.style['order'] for c in grid], [0, -1])
            self.assertEqual(d.create_widgets({'update': [1]}, config, ids, CODE, ids, [1]),
                             (keep, [keep] * 2, [keep, 1]))
            self.assertEqual(d.create_widgets({'swap': {'0': 1, '1': 0}}, config, ids, CODE, ids, []),
                             (keep, [keep] * 2, [1, 1]))
            self.assertEqual(d.create_widgets({'delete': [1]}, config, ids, CODE, ids, []),
                             (keep, [keep, []], [keep] * 2))
            # a new graph is appended
            grid, cells, updates = d.create_widgets({'create': [1]}, config, ids[:1], CODE, ids[:1], [1])
            operations = grid.to_plotly_json()['operations']
            self.assertEqual([o['operation'] for o in operations], ['Append'])
            self.assertEqual((cells, updates), ([keep], [keep]))
            # or fills the empty cell of a deleted graph with the same index
            grid, cells, updates = d.create_widgets({'create': [1]}, config, ids, CODE, ids[:1], [1])
            self.assertEqual((grid, cells[0], cells[1].id['index'], updates), (keep, keep, 1, [keep]))

    @triggered('signal_resize.data')
    def test_shape(self):
        ids = [{'index': 0}, {'index': 1}]
        div_style, graph_style = d.change_graph_shape({'key': 'gridRow', 'index': [0], 'value': 2}, ids, [{}, {}],
                                                      [{}, {}])
        self.assertEqual(div_style[0], {'gridRow': 'span 2'})
        # without spaces around + and - the browser ignores the height
        self.assertEqual(graph_style[0], {'height': 'calc((100vh - 100px) / 3 * 2 + -35px)'})
        self.assertEqual((div_style[1], graph_style[1]), (d.no_update, d.no_update))
        div_style, _ = d.change_graph_shape({'key': 'gridColumn', 'index': [1], 'value': 6}, ids, [{}, {}], [{}, {}])
        self.assertEqual(div_style[1], {'gridColumn': 'span 6'})
        with self.assertRaises(PreventUpdate):
            d.change_graph_shape(None, ids, [], [])


class FavoritesTest(DashboardTestCase):

    def change(self, prop_id, favorites, selected=None, contents=None, filename='favorites.json'):
        table = [{'fav_id': key} for key in (favorites or {}).get(CODE, {})]
        config = {CODE: {'0': {'graph_type': 'Bar Chart'}}}
        with triggered(prop_id):
            return d.change_favorites(1, 1, contents, CODE, selected, table, favorites, [0], config, 'note', filename)

    def test_add_show_load_remove(self):
        favorites, filename, _, alert = self.change('btn_add_favorite.n_clicks', None)
        self.assertEqual((filename, alert), (f'favorites_{CODE}.json', False))
        favorites, *_ = self.change('btn_add_favorite.n_clicks', favorites)
        self.assertEqual(list(favorites[CODE]), [0, 1])
        data, style = d.render_favorites_table(CODE, favorites)
        self.assertEqual((len(data), style, data[0]['number_graphs']), (2, {'display': 'block'}, 1))
        with triggered('btn_load_favorite.n_clicks'):
            self.assertTrue(d.load_favorite(1, None, [1], data, favorites, CODE)['reset'])
        with triggered('btn_load_append_favorite.n_clicks'):
            self.assertFalse(d.load_favorite(None, 1, [1], data, favorites, CODE)['reset'])
        favorites, *_ = self.change('btn_remove_favorite.n_clicks', favorites, selected=[0])
        self.assertEqual(list(favorites[CODE]), [1])

    def upload(self, content):
        return 'data:application/json;base64,' + base64.b64encode(content.encode()).decode()

    def test_upload(self):
        _, _, href, _ = self.change('btn_add_favorite.n_clicks', {'other': {}})
        downloaded = urllib.parse.unquote(href.split(',', 1)[1])
        for favorites in [{}, None]:
            with self.subTest(favorites=favorites):
                uploaded, _, _, alert = self.change('upload_favorites.contents', favorites,
                                                    contents=self.upload(downloaded))
                self.assertFalse(alert)
                self.assertEqual(list(uploaded[CODE]), ['0'])
        self.assertTrue(self.change('upload_favorites.contents', {}, contents=self.upload(downloaded),
                                    filename='x.txt')[3])
        self.assertTrue(self.change('upload_favorites.contents', {}, contents=self.upload('{"experiment": "1"}'))[3])

    def test_nothing_to_do(self):
        for code, favorites in [(None, {}), (CODE, None), (CODE, {}), (CODE, {CODE: {}})]:
            with self.subTest(code=code, favorites=favorites):
                self.assertEqual(d.render_favorites_table(code, favorites), (d.no_update, {'display': 'none'}))
        with self.assertRaises(PreventUpdate):
            d.load_favorite(None, None, [0], [], {}, CODE)
        with self.assertRaises(PreventUpdate):
            d.load_favorite(1, None, [], [], {}, CODE)
        with self.assertRaises(PreventUpdate):
            self.change('btn_remove_favorite.n_clicks', {CODE: {}})
        with self.assertRaises(PreventUpdate):
            self.change('.', {CODE: {}})


class LayoutTest(DashboardTestCase):

    def test_layout_of_the_experiments(self):
        page = d.layout.serve_layout(self.preview)
        self.assertIn('table_experiment_preview', str(page))


if __name__ == '__main__':
    unittest.main()
