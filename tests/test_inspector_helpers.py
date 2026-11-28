"""
Tests for helper functions of the inspector that the notebooks use.

completeSort() sorts a dataframe by all of its columns. plot_measures() draws
the monitoring measures of the connections (rows) over time (columns) with
plotly and prints their statistics.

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


if __name__ == '__main__':
    unittest.main()
