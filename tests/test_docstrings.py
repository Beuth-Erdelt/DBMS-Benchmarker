"""
The number of public functions, methods and classes without docstring may only shrink.

For each module of the package, the names without a docstring (not starting with ``_``) are
counted and compared with ``tests/snapshots/docstrings_missing.json``:

* more than recorded: document the new function (see Code style in CONTRIBUTING);
* fewer than recorded: lower the baseline in the same pull request, so it stays tight:

    DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_docstrings

Run from the repository root: python -m unittest tests.test_docstrings
"""
import ast
import json
import os
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
BASELINE = REPO / 'tests' / 'snapshots' / 'docstrings_missing.json'
UPDATE = os.environ.get('DBMSBENCHMARKER_UPDATE_SNAPSHOTS') == '1'


def missing_docstrings(source):
    """Names of the public functions, methods and classes of a module that have no docstring."""
    tree = ast.parse(source)
    return sorted(node.name for node in ast.walk(tree)
                  if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
                  and not node.name.startswith('_') and ast.get_docstring(node) is None)


def count_missing():
    """Number of names without docstring per module of the package."""
    counts = {}
    for path in sorted((REPO / 'dbmsbenchmarker').rglob('*.py')):
        counts[path.relative_to(REPO).as_posix()] = len(missing_docstrings(path.read_text(encoding='utf-8')))
    return counts


class DocstringTest(unittest.TestCase):

    def test_missing_docstrings_only_shrink(self):
        observed = count_missing()
        if UPDATE:
            with open(BASELINE, 'w', encoding='utf-8', newline='\n') as file:
                json.dump(observed, file, indent=1, sort_keys=True)
                file.write('\n')
        with open(BASELINE, encoding='utf-8') as file:
            expected = json.load(file)
        more = {f: f'{expected.get(f, 0)} -> {n}' for f, n in observed.items() if n > expected.get(f, 0)}
        self.assertEqual(more, {}, 'new functions without docstring: document them')
        fewer = {f: f'{n} -> {observed.get(f, 0)}' for f, n in expected.items() if observed.get(f, 0) < n}
        self.assertEqual(fewer, {}, 'fewer missing docstrings: lower the baseline (DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1)')

    def test_the_count_sees_what_it_counts(self):
        """Guards against a count that silently finds nothing."""
        source = 'def a():\n    pass\ndef b():\n    """Doc."""\nclass C:\n    def _d(self):\n        pass\n'
        self.assertEqual(missing_docstrings(source), ['C', 'a'])
        self.assertIn('dbmsbenchmarker/inspector.py', count_missing())


if __name__ == '__main__':
    unittest.main()
