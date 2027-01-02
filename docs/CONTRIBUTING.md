# Contributing to DBMSBenchmarker

You would like to contribute? Great!

Some things that you can help on include:
* **New Workloads**: The `example/` folder includes the TPC-H and TPC-DS (reading) queries in various dialects. We are interested in adding other relevant workloads.
* **Evaluation Tools**: The dashboard contains some important prepared charts. However, adding functionality and keeping up to date with Dash could use some help.
* **Documentation**: If a point in the documentation is unclear, we look forward to receiving tips and suggestions for improvement.
* **Testing**: If the behavior is not as expected and you suspect a bug, please report it to our [issue tracker](https://github.com/Beuth-Erdelt/DBMS-Benchmarker/issues).
* **Use Cases**: If you have had any experiences with peculiarities, mistakes, ambiguities or oddities or particularly beautiful cases etc., we are interested in hearing about them and passing them on to others.

## Non-code contributions

Even if you don't feel ready or able to contribute code, you can still help out. There always things that can be improved on the documentation (even just proof reading, or telling us if a section isn't clear enough).


## Code contributions

We welcome pull requests to fix bugs or add new features.

### Licensing

In your git commit and/or pull request, please explicitly state that you agree to your contributions being licensed under the GNU Affero General Public License v3.0 or later (AGPL-3.0-or-later).

If your contribution includes material from others (code, icons, queries, data), add it to [THIRD_PARTY.md](https://github.com/Beuth-Erdelt/DBMS-Benchmarker/blob/master/THIRD_PARTY.md) with its source and licence.


### Git Usage

Development happens on `dev`; `master` holds the releases.
Start each change on a new branch from `dev` with a short but descriptive name, and open a pull request into `dev`.
For a release, `dev` is merged into `master` by a pull request.
Every pull request must pass the automated tests.

Changes are recorded in the notes of the [GitHub releases](https://github.com/Beuth-Erdelt/DBMS-Benchmarker/releases), which are generated from the pull requests.
So give each pull request a title that says what changes for users.
If a change alters measured or evaluated numbers, the pull request names the affected metrics and gets the label `changes-numbers`.
This includes any change after which the same experiment or the same raw results give different reported values: units (e.g. ms to s), aggregation (e.g. mean to median, warm-up runs excluded), fixed formulas, rounding, what a timer measures.
Renamed metrics or columns are named as well, since they break comparisons with older results.


### Code style

DBMS-Benchmarker follows [PEP 8](https://peps.python.org/pep-0008/) and [PEP 257](https://peps.python.org/pep-0257/), with the same rules as [Bexhoma](https://github.com/Beuth-Erdelt/Benchmark-Experiment-Host-Manager).
These rules apply to the Python code you write or change.
[Ruff](https://docs.astral.sh/ruff/) checks part of them in CI (rules in `pyproject.toml`, version in `.github/workflows/tests.yml`); run it before a pull request:

```bash
pip install ruff==0.17.6
ruff check .
```

Existing findings carry a `# noqa: <rule>` comment so that only new code fails; do not add such comments to new code, fix it instead.
Older code does not follow all of the rules (line length, f-strings, `__all__`, docstrings); do not reformat code you do not otherwise touch, and put clean-ups in their own pull request.
When cleaning up existing code, do not change its logic.
The [API reference](api.html#what-is-public) says what is public: notebooks, other programs and Bexhoma use it, so a change of it needs an issue. Everything else is internal and can be renamed, if all uses in the repository are changed as well.

**Naming**
* `snake_case` for new functions, methods and variables; `PascalCase` for new classes; `UPPER_CASE` for constants. Existing camelCase names are internal; rename them in a pull request of their own. The keys of the config files (`numRun`, ...) are part of their format and stay. The former classes `inspector.inspector` and `benchmarker.benchmarker` stay as they are until they are removed in version 1.0.
* No single-letter names except `i`/`j` in simple index loops and `_` for discards. Never use `l`, `O` or `I`.
* No opaque abbreviations; `df_aggregated` is fine, `x` is not.
* Do not shadow built-ins (`type`, `id`, `list`, `input`).

**Formatting**
* 4-space indentation, lines up to 120 characters (not checked yet).
* Two blank lines between top-level definitions; one blank line between methods.

**Idioms**
* `if x is None` / `if x is not None`, not `== None`, never `if not x is None`; `x not in y`, not `not x in y`.
* `with open(...) as f:`, not bare `open()`/`close()`.
* Never use bare `except:`; catch specific exception types.
* No mutable default arguments (`def f(x=[])`).
* Use f-strings; do not mix them with `%` or `.format()` in new code.
* Remove unused imports and variables; delete commented-out code that is not documentation.
* Prefer early returns over deeply nested `if` blocks.
* Extract unexplained numeric and string literals into named constants.

**Docstrings**

The documentation is generated with Sphinx. Every new public module, class and function gets a docstring with Sphinx-style annotations; private helpers (`_name`) at least a one-line docstring. `tests/test_docstrings.py` checks that the number of public names without docstring per module only shrinks. The [API reference](api.html) (`docs/api.rst`) shows the docstrings of the public interface only; do not add internal modules there.

```python
def my_function(param='default'):
    """
    One-line summary.

    :param param: What this controls.
    :type param: str
    :return: What is returned.
    :rtype: pandas.DataFrame
    """
```

**Comments**
* Comment when the WHY is non-obvious: a hidden constraint, a workaround, a subtle invariant.
* Do not comment self-explanatory code; names should be sufficient.


### AI-assisted contributions

Using a code copilot (GitHub Copilot, Claude, etc.) to write or review code is fine, as long as you review the output and make sure it meets the style and correctness requirements above.


### Testing

The tests in `tests/` run on every pull request with Python 3.10 to 3.13.
Install the requirements and coverage, then run them locally from the repository root:

```bash
pip install -e ".[dashboard]" "coverage[toml]>=7.10"
python -m unittest discover tests
```

One file: `python -m unittest tests.test_docs_consistency`.
The end-to-end tests `tests/test_benchmark_sqlite.py` (a benchmark and the inspector) and `tests/test_pipeline_sqlite.py` (the scripts Bexhoma runs: one benchmark per connection in subfolders, `metrics.evaluation.py`, `merge.py`, `benchmark.py read`, `evaluate.py`, the dashboard), and `tests/test_command_sqlite.py` (the command `dbmsbenchmarker`) need a Java runtime and the [SQLite JDBC driver](https://repo1.maven.org/maven2/org/xerial/sqlite-jdbc/3.47.1.0/sqlite-jdbc-3.47.1.0.jar) in `tests/jars/` (or its path in `DBMSBENCHMARKER_SQLITE_JAR`); without them they are skipped locally, and they always run in CI.

CI also measures test coverage of the package and the scripts, including the subprocesses the end-to-end tests start.
A pull request fails if coverage drops below the floor `fail_under` in `pyproject.toml`; raise the floor when tests are added.
Locally: `python -m coverage run -m unittest discover tests`, then `python -m coverage combine` and `python -m coverage report`.
On a pull request into `dev`, at least 80% of the lines it adds or changes must be covered (`diff-cover` against `dev`, on Python 3.12); the job summary lists the lines that are not.

Every pull request runs the workflow `tests.yml`: the job `lint` (ruff, see [Code style](#code-style)) and the job `unittest` (the tests and coverage).

#### When a test fails

Some tests compare the code with recorded data or with other files. A deliberate change is accepted by updating them in the same pull request:

| Test | Fails when | Deliberate change |
|---|---|---|
| `test_metadata.py` | the version differs between `dbmsbenchmarker/__version__.py`, `CITATION.cff` and `codemeta.json` | `python bump_version.py X.Y.Z` |
| `test_docs_consistency.py` | a page in `docs/` cannot be reached from `docs/index.rst`, a link or `#anchor` points nowhere, or the docs name a function that does not exist | fix the page or the link; a function from a library or SQL goes into `FOREIGN` |
| `test_migration_guide.py` | `docs/Migration.md` does not name a method of the former inspector, a method of `Experiment` or an exception, or a call it shows is not valid | correct the guide |
| `test_docstrings.py` | a module of the package has more public functions without docstring than `tests/snapshots/docstrings_missing.json` records, or fewer | more: add the docstrings; fewer: lower the baseline with `DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_docstrings` |
| `test_cli_options.py` | an option of the command `dbmsbenchmarker` differs from `tests/snapshots/command_options.json`, or one of the former commands and scripts from `tests/snapshots/cli_options.json` | options are the interface Bexhoma and users call: a deliberate change updates the snapshot with `DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_cli_options` and is named in the pull request |
| `test_public_interface.py` | a public class, function or exception, or its arguments, methods or attributes differ from `tests/snapshots/public_interface.json`, or `docs/api.rst` does not show exactly the public names | a deliberate change updates the snapshot with `DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_public_interface` and is named in the pull request; a new public name is exported in `dbmsbenchmarker/__init__.py` and added to `docs/api.rst` |
| `test_command.py` | an option has not the same meaning in all subcommands, `docs/Commands.md` does not show exactly the options of each subcommand, or `docs/Migration.md` does not name a former option | correct the option or the pages |
| `test_dependencies.py` | `requirements.txt`, `requirements-dashboard.txt` or `requirements-notebooks.txt` pin an exact or upper version, list a package twice or one that is obsolete, or importing the benchmarker, the inspector or the command line loads dash or plotly | lower bounds only; dashboard packages go into `requirements-dashboard.txt` (extra `dashboard`), and dashboard code imports them only in `layout.py` and `scripts/dashboardcli.py` |
| `test_config_formats.py` | `queries.config` or `connections.config` is no longer read both as JSON and as a Python literal | keep both formats |
| `test_formats.py` | the format number in `dbmsbenchmarker/formats.py` has no page in `docs/`, or a field of `protocol.json` or `evaluation.json` is not described there | an added field: describe it on the page of the current format, with the version that adds it; a change earlier versions cannot read: increase the number and add a new page, keep the old one |
| `test_benchmark_sqlite.py`, `test_pipeline_sqlite.py` | a benchmark against SQLite, or a script Bexhoma runs on its result folder, fails or gives other results | fix the code; for a deliberate change of the result folder see [Versions and releases](#versions-and-releases) |
| `test_result_validations.py` | the evaluation of the recorded result folder `tests/validations/sqlite_pipeline.zip` (`evaluation.json`, the values of the inspector) differs from `tests/snapshots/sqlite_pipeline.json` | `DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_result_validations`, review the diff of the snapshot and name the affected metrics in the pull request; after a change of the result folder, record it again with `python tests/make_validation_result.py` (needs Java) |

New features or functions will not be accepted without testing.
Likewise for any enhancement or bug fix, we require including an additional test.

#### If the feature or functionality concerns benchmarking

We expect it to be testable with the TPC-H workload.
Otherwise please add references to data and queries you used to test the functionality.
They must be publicly accessible.

#### If the feature or functionality concerns evaluation

Please include a zipped result folder, so we can trace the enhancement of evaluations based on the same results you have used.
(And please be sure to not include secret passwords in the connection information).



## Versions and releases

Versions have the form `MAJOR.MINOR.PATCH` and git tags the form `vMAJOR.MINOR.PATCH`.
From version 1.0 on, DBMS-Benchmarker follows [Semantic Versioning](https://semver.org). The [API reference](api.html#what-is-public) says what is public.
For a benchmark tool, compatible calls are not enough: a release that reports other numbers for the same experiment matters as well, even if it fixes a bug.

| Release | Contains |
|---|---|
| **Major** (`2.0.0`) | incompatible changes of what is public, or a format of the result folder that earlier versions cannot read |
| **Minor** (`1.1.0`) | new features, deprecations, and every change of measured or evaluated numbers, also by a bug fix |
| **Patch** (`1.0.1`) | bug fixes that change no numbers, docs, tests, dependencies |

* A deprecated name or option still works, with a warning, for the rest of the major version. It is removed in the next one.
* A change of how queries are run and timed, or of the connection handling, is a minor release, since it can change measured numbers.
* A new file or field in the result folder is a minor release, if earlier versions can still read the folder.
* Dropping a Python version is a minor release.
* Changed numbers are named in the release notes, with the affected metrics. Their pull requests have the label `changes-numbers`.

Until version 1.0, a minor release may also contain incompatible changes, and a patch release may contain bug fixes that change evaluated numbers. Both are named in their pull requests.

### Release checklist

1. Set the version with `python bump_version.py X.Y.Z`; it writes `dbmsbenchmarker/__version__.py`, `CITATION.cff` and `codemeta.json`, and the tests check that they agree.
2. Merge into `master`, then tag the merge commit and push the tag: `git tag vX.Y.Z origin/master && git push origin vX.Y.Z`.
   The tag runs the tests again and checks that it equals the package version and is on `master`, then uploads the package to PyPI and creates a draft GitHub release with generated notes.
   Do not create the GitHub release by hand: Zenodo archives every published release, also one that fails the checks.
3. Give the draft its title. If numbers have changed (pull requests with the label `changes-numbers`), name the affected metrics in the notes. Then publish it. Zenodo archives the release with its notes and assigns a DOI.

The tests, including the end-to-end runs against SQLite, are the release gate for every release.
[Bexhoma](https://github.com/Beuth-Erdelt/Benchmark-Experiment-Host-Manager) uses DBMS-Benchmarker in its own experiments on Kubernetes and so tests it against many DBMS; a problem found there is reported as an issue here.


## Authorship

DBMS-Benchmarker distinguishes authors from contributors, see [AUTHORS.md](https://github.com/Beuth-Erdelt/DBMS-Benchmarker/blob/master/AUTHORS.md).

* **Authors** made a scientific contribution: the concept or method, the design of benchmarks, measurements or evaluations. They are named in the citation metadata and in the Zenodo record.
* **Contributors** made other contributions, such as implementation, maintenance, bug fixes, documentation or tests. They are acknowledged in `AUTHORS.md`.

For work done within a funded project, authorship and rights are agreed in writing at the start of the project.
