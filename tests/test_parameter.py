"""
Random parameters of queries, as the docstrings of dbmsbenchmarker/parameter.py describe them.

Run from the repository root: python -m unittest tests.test_parameter
"""
import random
import unittest

from dbmsbenchmarker import parameter


def draw(definition):
    return parameter.randomizer(dict(definition, size=definition.get('size', 1))).value


class RandomizerTest(unittest.TestCase):

    def setUp(self):
        random.seed(42)

    def test_integer_range_includes_both_ends(self):
        values = {draw({'type': 'integer', 'range': [1, 3]}) for _ in range(200)}
        self.assertEqual(values, {1, 2, 3})

    def test_integer_size_without_repetition(self):
        values = draw({'type': 'integer', 'range': [1, 5], 'size': 5})
        self.assertEqual(sorted(values), [1, 2, 3, 4, 5])

    def test_float(self):
        value = draw({'type': 'float', 'range': [1, 2]})
        self.assertIsInstance(value, float)
        self.assertTrue(1 <= value <= 2)

    def test_list(self):
        self.assertIn(draw({'type': 'list', 'range': ['a', 'b']}), ['a', 'b'])
        self.assertEqual(sorted(draw({'type': 'list', 'range': ['a', 'b'], 'size': 2})), ['a', 'b'])

    def test_dates(self):
        day = draw({'type': 'date', 'range': ['2008-01-01', '2008-01-31']})
        self.assertRegex(day, r'^2008-01-\d\d$')
        months = {draw({'type': 'firstofmonth', 'range': ['2008-01-01', '2008-03-01']}) for _ in range(100)}
        self.assertEqual(months, {'2008-01-01', '2008-02-01', '2008-03-01'})
        # only complete months are added to the start date
        months = {draw({'type': 'firstofmonth', 'range': ['2008-01-15', '2008-03-01']}) for _ in range(100)}
        self.assertEqual(months, {'2008-01-01', '2008-02-01'})
        years = {draw({'type': 'firstofyear', 'range': [2000, 2001]}) for _ in range(100)}
        self.assertEqual(years, {'2000-01-01', '2001-01-01'})

    def test_hexcode(self):
        self.assertEqual(draw({'type': 'hexcode', 'range': [255, 255]}), 'FF')

    def test_dict_gives_key_and_entry(self):
        key, entry = draw({'type': 'dict', 'range': {'EUROPE': ['FRANCE'], 'ASIA': ['JAPAN']}})
        self.assertIn((key, entry), [('EUROPE', 'FRANCE'), ('ASIA', 'JAPAN')])


class GenerateParametersTest(unittest.TestCase):

    def test_one_dict_per_run_and_numbered_names_for_lists(self):
        random.seed(1)
        definitions = {
            'SEGMENT': {'type': 'list', 'range': ['A', 'B']},
            'REGION': {'type': 'dict', 'range': {'EUROPE': ['FRANCE']}},
            'DAYS': {'type': 'integer', 'range': [1, 9], 'size': 2},
        }
        runs = parameter.generateParameters(definitions, 3)
        self.assertEqual(len(runs), 3)
        for run in runs:
            self.assertEqual(sorted(run), ['DAYS1', 'DAYS2', 'REGION1', 'REGION2', 'SEGMENT'])
            self.assertEqual((run['REGION1'], run['REGION2']), ('EUROPE', 'FRANCE'))
        # a definition without size gets size 1
        self.assertEqual(definitions['SEGMENT']['size'], 1)


if __name__ == '__main__':
    unittest.main()
