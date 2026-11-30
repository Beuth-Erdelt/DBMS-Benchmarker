"""
The documentation is consistent with itself and with the code (offline, no Sphinx needed).

1. every ``docs/*.md`` page can be reached from the toctree of ``docs/index.rst``,
   directly or through links from reachable pages (an orphan page is found by no reader);
2. every link to a page of the documentation points to an existing page, and every
   ``#anchor`` to an existing heading. The pages link to the built pages, ``Options.html``,
   which are ``docs/Options.md``; Read the Docs links (``https://dbmsbenchmarker.readthedocs.io/
   en/latest/Options.html``) and GitHub links to files of this repository are checked too.
   Anchors are the ids docutils gives a heading; compared with a Sphinx build, they match
   except where a link text on the same page equals a heading (docutils then names the
   section ``id1``);
3. every function or method the docs name in code style, ``name()`` or ``obj.name(args)``,
   is defined in the repository's Python code, unless it is a SQL or library function
   (``FOREIGN``). Stale method names after a rename fail here.

Code blocks are skipped for links and anchors; inline code is skipped for links only.

Run from the repository root: python -m unittest discover tests
"""
import ast
import builtins
import re
import unittest
from collections import deque
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / 'docs'
PAGES = sorted(DOCS.glob('*.md')) + [ROOT / 'README.md']

#: Pages that need not be reachable: docs/README.md is GitHub's landing page of the folder.
UNREACHABLE_ALLOWED = {'README.md'}

#: Prefixes of absolute links that point into this repository or its documentation.
READTHEDOCS = re.compile(r'^https?://dbmsbenchmarker\.readthedocs\.io/en/[\w.\-]+/')
GITHUB_FILE = re.compile(r'^https?://github\.com/Beuth-Erdelt/DBMS-Benchmarker/(?:blob|tree)/(?:master|dev)/')

#: Functions the docs name that are not defined in this repository: SQL functions,
#: library calls and notation. Compared case-insensitively.
FOREIGN = {
    # DB-API cursor and connection, multiprocessing, logging (compared in lower case)
    'execute', 'fetchall', 'close', 'apply_async', 'basicconfig', 'getlogger',
}

_FENCE = re.compile(r'^\s*(```|~~~)')
_LINK = re.compile(r'(?<!!)\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)')
_HEADING = re.compile(r'^(#{1,6})\s+(.*?)\s*#*\s*$')
_CALL = re.compile(r'`([\w.]*?)(\w+)\([^`]*\)`')
_SCHEME = re.compile(r'^[a-zA-Z][a-zA-Z0-9+.-]*:')


def _lines_outside_code_blocks(path):
    """Yield (line number, line) of a Markdown file, leaving out fenced code blocks."""
    fenced = False
    for number, line in enumerate(path.read_text(encoding='utf-8').splitlines(), start=1):
        if _FENCE.match(line):
            fenced = not fenced
            continue
        if not fenced:
            yield number, line


def _make_id(title):
    """The id docutils gives a section title (``docutils.nodes.make_id``), after Markdown."""
    title = re.sub(r'<[^>]+>', '', title)
    title = re.sub(r'\[([^\]]*)\]\([^)]*\)', r'\1', title)
    title = title.replace('`', '').replace('*', '')
    slug = re.sub(r'[^a-z0-9]+', '-', title.lower()).strip('-')
    return re.sub(r'^[^a-z]+', '', slug)


_anchor_cache = {}


def _anchors(path):
    """Heading ids and explicit anchors of a Markdown file."""
    if path not in _anchor_cache:
        found = set()
        for _, line in _lines_outside_code_blocks(path):
            heading = _HEADING.match(line)
            if heading:
                found.add(_make_id(heading.group(2)))
            found.update(re.findall(r'<a\s+(?:name|id)="([^"]+)"', line))
        _anchor_cache[path] = found
    return _anchor_cache[path]


def _links(page):
    """Yield (line number, target) of every link of a page, outside code."""
    for number, line in _lines_outside_code_blocks(page):
        for target in _LINK.findall(re.sub(r'`[^`]*`', '', line)):
            yield number, target


def _resolve(page, target):
    """
    The local file and anchor a link points to, or None for a link out of the repository.

    :param page: Markdown file the link is in
    :param target: the link target as written
    :return: (path, anchor) or None
    """
    if READTHEDOCS.match(target):
        file_part, _, anchor = READTHEDOCS.sub('', target).partition('#')
        return DOCS / (file_part or 'index.html'), anchor
    if GITHUB_FILE.match(target):
        file_part, _, anchor = GITHUB_FILE.sub('', target).partition('#')
        return ROOT / file_part, anchor
    if _SCHEME.match(target) or target.startswith('//'):
        return None
    file_part, _, anchor = target.partition('#')
    return ((page.parent / file_part) if file_part else page), anchor


def _source(path):
    """The source of a built page: docs/Options.html is docs/Options.md, docs/api.html is docs/api.rst."""
    path = path.resolve()
    if path.suffix == '.html' and path.parent == DOCS.resolve():
        rst = path.with_suffix('.rst')
        return rst if rst.exists() else path.with_suffix('.md')
    return path


def _defined_names():
    """Names of every function and class in the repository's Python code."""
    names = set()
    sources = [*ROOT.glob('*.py'), *(ROOT / 'dbmsbenchmarker').rglob('*.py')]
    for path in sources:
        tree = ast.parse(path.read_text(encoding='utf-8'))
        names.update(node.name for node in ast.walk(tree)
                     if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)))
    return names


class DocsConsistencyTest(unittest.TestCase):

    def test_every_page_is_reachable_from_the_toctree(self):
        index = (DOCS / 'index.rst').read_text(encoding='utf-8')
        roots = {(DOCS / name).resolve() for name in re.findall(r'^\s+(\S+\.md)\s*$', index, re.M)}
        reached, queue = set(roots), deque(roots)
        while queue:
            page = queue.popleft()
            for _, target in _links(page):
                resolved = _resolve(page, target)
                if resolved is None:
                    continue
                linked = _source(resolved[0])
                if linked.suffix == '.md' and linked.exists() and linked not in reached:
                    reached.add(linked)
                    queue.append(linked)
        orphans = sorted(page.name for page in DOCS.glob('*.md')
                         if page.resolve() not in reached and page.name not in UNREACHABLE_ALLOWED)
        self.assertEqual(orphans, [], "pages no reader can reach: add them to docs/index.rst or link them")

    def test_links_and_anchors_resolve(self):
        broken = []
        for page in PAGES:
            for number, target in _links(page):
                resolved = _resolve(page, target)
                if resolved is None:
                    continue
                destination, anchor = _source(resolved[0]), resolved[1]
                where = f'{page.relative_to(ROOT).as_posix()}:{number}'
                if not destination.exists():
                    broken.append(f'{where}: no file {target}')
                elif anchor and destination.suffix == '.md' and anchor not in _anchors(destination):
                    broken.append(f'{where}: no heading or anchor {target}')
        self.assertEqual(broken, [])

    def test_named_functions_exist_in_the_code(self):
        known = _defined_names() | set(dir(builtins))
        missing = []
        for page in PAGES:
            for number, line in enumerate(page.read_text(encoding='utf-8').splitlines(), start=1):
                for _, name in _CALL.findall(line):
                    if name not in known and name.lower() not in FOREIGN:
                        missing.append(f'{page.relative_to(ROOT).as_posix()}:{number}: {name}()')
        self.assertEqual(missing, [], "renamed or removed? Otherwise add a foreign name to FOREIGN")

    def test_the_checks_see_what_they_check(self):
        """Guards against a check that silently matches nothing."""
        self.assertEqual(_make_id('Command line options and configuration'),
                         'command-line-options-and-configuration')
        self.assertEqual(_make_id('1. Query: `TPC-H` Q1 (SF 1)'), 'query-tpc-h-q1-sf-1')
        options = DOCS / 'Options.md'
        self.assertEqual(_resolve(DOCS / 'Docs.md', 'Options.html#x'), (DOCS / 'Options.html', 'x'))
        self.assertEqual(_source(DOCS / 'Options.html'), options.resolve())
        self.assertEqual(_source(DOCS / 'api.html'), (DOCS / 'api.rst').resolve())
        self.assertEqual(
            _resolve(ROOT / 'README.md', 'https://dbmsbenchmarker.readthedocs.io/en/latest/Options.html#a'),
            (DOCS / 'Options.html', 'a'))
        self.assertEqual(
            _resolve(ROOT / 'README.md', 'https://github.com/Beuth-Erdelt/DBMS-Benchmarker/blob/master/LICENSE'),
            (ROOT / 'LICENSE', ''))
        self.assertIsNone(_resolve(ROOT / 'README.md', 'https://www.hammerdb.com/'))
        local = sum(1 for page in PAGES for _, target in _links(page) if _resolve(page, target))
        self.assertGreater(local, 40)
        calls = sum(len(_CALL.findall(line)) for page in PAGES
                    for line in page.read_text(encoding='utf-8').splitlines())
        self.assertGreater(calls, 5)


if __name__ == '__main__':
    unittest.main()
