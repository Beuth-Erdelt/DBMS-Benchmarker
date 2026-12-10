"""
Tests for helper functions of the inspector that the notebooks use.

completeSort() sorts a dataframe by all of its columns. plot_measures() draws
the monitoring measures of the connections (rows) over time (columns) with
plotly and prints their statistics. color_range() and
get_experiment_list_connection_colors() give the colours of the connections.

Run from the repository root: python -m unittest discover tests
"""
import contextlib
import io
import unittest
from unittest import mock

import pandas as pd

from dbmsbenchmarker import inspector


class CompleteSortTest(unittest.TestCase):
    """Rows are ordered by the first column, ties by the next ones."""

    def test_sorts_by_all_columns(self):
        df = pd.DataFrame({'a': [2, 1, 1], 'b': ['x', 'z', 'y']})
        result = inspector.completeSort(df)
        self.assertEqual(result.values.tolist(), [[1, 'y'], [1, 'z'], [2, 'x']])

    def test_any_column_names(self):
        df = pd.DataFrame([[3, 1], [3, 0]], columns=['col_1', 'other'])
        result = inspector.completeSort(df)
        self.assertEqual(result['other'].tolist(), [0, 1])


class PlotMeasuresTest(unittest.TestCase):
    """One line per connection; the figure is shown, not returned."""

    def test_one_trace_per_connection(self):
        measures = pd.DataFrame([[1.0, 2.0, 3.0], [2.0, 2.0, 4.0]], index=['PostgreSQL', 'MySQL'],
                                columns=[0, 1, 2])
        colors = {'PostgreSQL': '#ff0000', 'MySQL': '#00ff00'}
        # only get_number_of_measures() of the instance is used
        fake_inspector = mock.Mock()
        fake_inspector.get_number_of_measures = lambda df: inspector.inspector.get_number_of_measures(None, df)
        with mock.patch('plotly.graph_objects.Figure.show', autospec=True) as show, \
                contextlib.redirect_stdout(io.StringIO()):
            inspector.inspector.plot_measures(fake_inspector, measures, colors)
        show.assert_called_once()
        figure = show.call_args.args[0]
        self.assertEqual([trace.name for trace in figure.data], ['PostgreSQL', 'MySQL'])
        self.assertEqual(figure.data[1].line.color, '#00ff00')



class ColorRangeTest(unittest.TestCase):
    """The colours of the connections, as the package colour gave them before (color_range() adapts its HSL conversion)."""

    # five colours of each of the nine ranges in inspector.color_ranges
    EXPECTED_5 = [
        ['#ff0000', '#ff3232', '#ff6565', '#ff9999', '#fecccc'],
        ['#006600', '#00bf00', '#19ff19', '#72ff72', '#cbffcb'],
        ['#000066', '#0000bf', '#1919ff', '#7272ff', '#cbcbff'],
        ['#666500', '#bfbf00', '#fffe19', '#fffe72', '#ffffcb'],
        ['#660065', '#bf00bf', '#ff19fe', '#ff72fe', '#ffcbff'],
        ['#006566', '#00bfbf', '#19feff', '#72feff', '#cbffff'],
        ['#000000', '#3f3f3f', '#7f7f7f', '#bfbfbf', '#ffffff'],
        ['#666666', '#7f7f7f', '#999999', '#b2b2b2', '#cccccc'],
        ['#2188aa', '#23a0df', '#4ba9ee', '#78b7f9', '#a9cbff'],
    ]

    def test_five_colours_of_each_range(self):
        for i, expected in enumerate(self.EXPECTED_5):
            with self.subTest(range=inspector.color_ranges[i]):
                self.assertEqual(inspector.color_range(*inspector.color_ranges[i], 5), expected)

    def test_one_colour_is_the_first(self):
        self.assertEqual(inspector.color_range('#666600', '#ffffcc', 1), ['#666500'])
        self.assertEqual(inspector.color_range('#ff0000', '#ffcccc', 1), ['#ff0000'])

    def test_connection_colors_per_group(self):
        groups = {'PostgreSQL': ['PostgreSQL-1', 'PostgreSQL-2'], 'MySQL': ['MySQL-1']}
        colors = inspector.inspector.get_experiment_list_connection_colors(None, groups)
        self.assertEqual(colors, {'PostgreSQL-1': '#ff0000', 'PostgreSQL-2': '#fecccc', 'MySQL-1': '#006600'})


if __name__ == '__main__':
    unittest.main()
