# Configuration file for the Sphinx documentation builder.

# -- Project information

project = 'DBMSBenchmarker'
copyright = '2021, Patrick K. Erdelt'  # noqa: A001
author = 'Patrick K. Erdelt'

import importlib.metadata  # noqa: E402

release = importlib.metadata.version('dbmsbenchmarker')
version = release

#release = '0.13.2'
#version = '0.13.2'
language = 'en'

# -- General configuration

extensions = [
    'sphinx.ext.duration',
    'sphinx.ext.doctest',
    'sphinx.ext.autodoc',
    'sphinx.ext.autosummary',
    'sphinx.ext.intersphinx',
    'sphinx_mdinclude',
    #'myst_parser',
    #'m2r2',
]

intersphinx_mapping = {
    'python': ('https://docs.python.org/3/', None),
    'sphinx': ('https://www.sphinx-doc.org/en/master/', None),
}
intersphinx_disabled_domains = ['std']

templates_path = ['_templates']

# -- Options for HTML output

#html_theme = 'bizstyle'
html_theme = 'sphinx_rtd_theme'
html_theme_options = {
    'style_nav_header_background': '#FFFFFF',
}
html_static_path = ['_static']
html_css_files = ['custom.css']
html_logo = 'logo/dbmsbenchmarker-icon.svg'
html_favicon = 'logo/favicon.ico'

# -- Options for EPUB output
epub_show_urls = 'footnote'

#source_suffix = ['.rst', '.md']

todo_include_todos = True

import os  # noqa: E402
import sys  # noqa: E402
#sys.path.insert(0, os.path.abspath('.'))
sys.path.insert(0, os.path.abspath('../'))


def resolve_in_page_link(app, env, node, contnode):
    """
    Resolves links within a Markdown page, [text](#heading): sphinx_mdinclude makes them references to a label
    that does not exist, so they would be shown as plain text. tests/test_docs_consistency.py checks the headings.
    """
    if node.get('refdomain') != 'std' or node.get('reftype') != 'ref':
        return None
    from docutils import nodes
    return nodes.reference('', '', contnode, refuri='#' + node['reftarget'], internal=True)


def setup(app):
    app.connect('missing-reference', resolve_in_page_link)
