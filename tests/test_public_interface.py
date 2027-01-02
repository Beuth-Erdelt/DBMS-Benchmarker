"""
The public Python interface (issue #378): the names exported from ``dbmsbenchmarker`` and the exceptions.

Their arguments with default values, and the methods, properties and attributes of the classes, are compared with
``tests/snapshots/public_interface.json``. ``docs/api.rst`` shows these names and no others.

A deliberate change updates the snapshot; review its diff:

    DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_public_interface

Run from the repository root: python -m unittest tests.test_public_interface
"""
import inspect
import json
import os
import re
import unittest

import dbmsbenchmarker
from dbmsbenchmarker import exceptions

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAPSHOT = os.path.join(REPO, 'tests', 'snapshots', 'public_interface.json')
UPDATE = os.environ.get('DBMSBENCHMARKER_UPDATE_SNAPSHOTS') == '1'


def arguments(function):
    """Arguments of a function or class as in its definition, without annotations: their text depends on the Python version."""
    signature = inspect.signature(function)
    parameters = [p.replace(annotation=inspect.Parameter.empty) for p in signature.parameters.values()]
    return str(signature.replace(parameters=parameters, return_annotation=inspect.Signature.empty))


def describe_class(cls):
    """Arguments, methods, properties and attributes of a class as JSON data."""
    methods, properties = {}, []
    for name, member in vars(cls).items():
        if name.startswith('_'):
            continue
        if isinstance(member, property):
            properties.append(name)
        elif callable(getattr(cls, name)):
            methods[name] = arguments(getattr(cls, name))
    # what the methods assign, e.g. self.code = ...
    attributes = set(re.findall(r'self\.([a-z]\w*)(?:, self\.\w+)* = ', inspect.getsource(cls)))
    return {'arguments': arguments(cls), 'methods': methods, 'properties': sorted(properties),
            'attributes': sorted(attributes)}


def describe():
    """The public interface as JSON data."""
    interface = {}
    for name in dbmsbenchmarker._PUBLIC:
        member = getattr(dbmsbenchmarker, name)
        interface[name] = describe_class(member) if inspect.isclass(member) else {'arguments': arguments(member)}
    for name, cls in inspect.getmembers(exceptions, inspect.isclass):
        interface[f'exceptions.{name}'] = {'bases': [base.__name__ for base in cls.__bases__]}
    return interface


class PublicInterfaceTest(unittest.TestCase):

    maxDiff = None

    @classmethod
    def setUpClass(cls):
        cls.observed = describe()
        if UPDATE:
            with open(SNAPSHOT, 'w', encoding='utf-8', newline='\n') as file:
                json.dump(cls.observed, file, indent=1, sort_keys=True)
                file.write('\n')
        with open(SNAPSHOT, encoding='utf-8') as file:
            cls.expected = json.load(file)

    def test_names(self):
        self.assertEqual(sorted(self.observed), sorted(self.expected))

    def test_interface(self):
        for name, expected in self.expected.items():
            with self.subTest(name=name):
                self.assertEqual(self.observed.get(name), expected)

    def test_docs_show_the_public_names_only(self):
        with open(os.path.join(REPO, 'docs', 'api.rst'), encoding='utf-8') as file:
            shown = re.findall(r'^\.\. auto(\w+):: dbmsbenchmarker\.([\w.]+)$', file.read(), re.MULTILINE)
        expected = [('class' if inspect.isclass(getattr(dbmsbenchmarker, name)) else 'function', name)
                    for name in dbmsbenchmarker._PUBLIC]
        self.assertEqual(sorted(shown), sorted([*expected, ('module', 'exceptions')]))

    def test_public_names_have_docstrings(self):
        for name in dbmsbenchmarker._PUBLIC:
            member = getattr(dbmsbenchmarker, name)
            members = [member]
            if inspect.isclass(member):
                members += [value for key, value in vars(member).items()
                            if not key.startswith('_') and (isinstance(value, property) or inspect.isfunction(value))]
            for documented in members:
                with self.subTest(name=name, member=documented):
                    self.assertTrue(inspect.getdoc(documented))


if __name__ == '__main__':
    unittest.main()
