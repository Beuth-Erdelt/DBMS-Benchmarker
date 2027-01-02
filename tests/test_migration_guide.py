"""
The migration guide docs/Migration.md names every public method of the former inspector, and what it says about the
new classes is true: their methods and arguments exist, and all exceptions are listed (issue #387).

Run from the repository root: python -m unittest tests.test_migration_guide
"""
import ast
import inspect
import os
import re
import unittest

import dbmsbenchmarker
from dbmsbenchmarker import Benchmarker, Experiment, Inspector, exceptions, inspector

GUIDE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'docs', 'Migration.md')
#: names of Experiment that are not methods
ATTRIBUTES = {'workload', 'connections', 'queries', 'protocol'}
#: public functions of the package
FUNCTIONS = ['parse_config', 'config_to_text', 'read_metrics', 'write_metrics', 'read_result_sets']


def rows(text):
    """Cells of each row of the tables."""
    return [[cell.strip() for cell in line.strip('|').split(' | ')] for line in text.splitlines()
            if line.startswith('| ') and not line.startswith('|---')]


def calls(text):
    """Name, number of positional arguments and keywords of each call in backticks."""
    for code in re.findall(r'`([^`]+\([^`]*\))`', text):
        for node in ast.walk(ast.parse(code.replace('...', ''), mode='eval')):
            if isinstance(node, ast.Call):
                function = node.func
                name = function.attr if isinstance(function, ast.Attribute) else function.id
                yield name, len(node.args), [k.arg for k in node.keywords]


class MigrationGuideTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        with open(GUIDE, encoding='utf-8') as file:
            cls.guide = file.read()

    def test_every_former_method_is_named(self):
        former = {name for name, _ in inspect.getmembers(inspector.inspector, inspect.isfunction) if not name.startswith('_')}
        named = {name for row in rows(self.guide) for name in re.findall(r'`(\w+)', row[0])}
        self.assertEqual(former - named, set())

    def test_new_calls_are_valid(self):
        """Each call in the text and the tables has a name and arguments of the new classes."""
        functions = {name: inspect.signature(getattr(dbmsbenchmarker, name)) for name in FUNCTIONS}
        for cls in [Inspector, Experiment, Benchmarker]:
            functions[cls.__name__] = inspect.signature(cls)
            for name, function in inspect.getmembers(cls, inspect.isfunction):
                if not name.startswith('_'):
                    signature = inspect.signature(function)
                    functions[name] = signature.replace(parameters=list(signature.parameters.values())[1:])
        found = [call for call in calls(self.guide) if call[0] != 'sorted' and call[0] != 'list']
        self.assertGreater(len(found), 50)
        for name, num_args, keywords in found:
            with self.subTest(call=name, keywords=keywords):
                functions[name].bind_partial(*[None]*num_args, **dict.fromkeys(keywords))

    def test_every_method_of_experiment_is_named(self):
        named = set(re.findall(r'`(?:experiment\.)?(\w+)', self.guide))
        methods = {name for name, _ in inspect.getmembers(Experiment, inspect.isfunction) if not name.startswith('_')}
        self.assertEqual((methods | ATTRIBUTES) - named, set())

    def test_every_exception_is_named(self):
        names = {name for name, cls in inspect.getmembers(exceptions, inspect.isclass)}
        self.assertEqual({name for name in names if f'`{name}`' not in self.guide}, set())


if __name__ == '__main__':
    unittest.main()
