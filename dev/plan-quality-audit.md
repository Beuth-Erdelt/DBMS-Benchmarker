# Plan: recurring software quality audit

Status: first audit 2026-11-30 on `dev` at `b0a9a27` (v0.18.1). A1 is issue #287 (with `[dashboard]` extra), A2 is #288, A3+A4 are #289, A5 is #290; order of work in
section 3. Steps 1-4 done for v0.19.0: A1 #291, A2 #292, A3+A4 #293, A5 #294 and #295. A8 is #301, A6 #302, A7 #303, A9 #304.

Purpose: every few months, audit design, readability, robustness and dependencies of `dbmsbenchmarker/`
and the root scripts, compare with the previous audit, and turn the findings into issues with the label `audit`. Section 1 is
the prompt to use; each audit adds a dated section below it.

## 1. Prompt for the next audit

The prompt that started the first audit was:

> audit the quality of the software dbmsbenchmarker. do not change anything, just report here

Use this instead, so that numbers can be compared:

```text
Audit the software quality of DBMS-Benchmarker. Report only: do not change any file.

Scope: dbmsbenchmarker/ (package and scripts/), the root scripts (*.py), requirements.txt and
pyproject.toml. Not: docs/, dev/, notebooks, build/.

First read dev/plan-quality-audit.md (previous audit, metrics, open findings) and the open GitHub
issues. Do not report again what an issue or this plan already tracks; refer to it instead. Decided and
not to be re-suggested: camelCase public names stay; B006 in public signatures stays.

Assess:
1. Robustness: which errors are swallowed (except Exception / pass / print only), which functions
   return None on some paths, files opened without a context manager, global state that leaks
   between two runs in one process.
2. Security: pickle loads of result folders, dashboard host/debug/auth defaults.
3. Design and readability: complexity, function and module size, commented-out code, logic outside
   the package (root scripts).
4. Dependencies: exact pins, obsolete packages, runtime vs. optional (dashboard) dependencies.
5. Tests: run the suite with coverage (JAVA_HOME + tests/jars for the SQLite e2e tests) and report
   per-module coverage; name uncovered risky code.

Metrics, each next to the value of the previous audit:
- ruff check dbmsbenchmarker --isolated --select C901,PLR0912,PLR0913,PLR0915 --statistics -q
- the 10 functions with the highest C901 complexity
- ruff --isolated --select BLE001,S110,SIM115,PLW0603,RET503 counts
- noqa markers, print( calls, commented-out code lines per module
- unit tests: run / failed, duration; coverage total and per module (local runs measure about
  1.5 points more than CI)

Output: a structured report, most important first. Each finding has file:line, a failure scenario,
a direction for a fix, and a mark: new / unchanged / fixed / tracked in #issue. End with strengths
and a recommended order.
```

## 2. Audit 2026-11-30 (`b0a9a27`, v0.18.1)

Scope: `dbmsbenchmarker/` (12,771 lines; largest: `scripts/dashboardcli.py` 3,381, `benchmarker.py`
3,053, `tools.py` 2,165) and the root scripts (1,904 lines).

### Metrics

| Metric | Value | Note |
|---|---|---|
| Unit tests | 137 run, all pass, 88 s | local, with Java and SQLite JDBC |
| Coverage total | 53 % local | CI about 1.5 points lower; floor 45 |
| Coverage per module | parameter 99, cli 98, tools 77, evaluator 74, inspector 68, benchmarker 65, reporter 55, monitor 54, layout 33, scripts/inspect 16, dashboardcli 9 | |
| Coverage root scripts | metrics.py 0, test-result.py 0, evaluate.py 53, metrics.evaluation.py 82 | |
| ruff (project config) | clean | ruff 0.17.6 |
| ruff `--isolated` C901 / PLR0912 / PLR0913 / PLR0915 | 39 / 38 / 21 / 18 (116) | baseline for the next audit |
| `noqa` markers | 172 | E741 51, F405 49, E731 14, B006 10, A002 7, F401 6 |
| BLE001 / S110 / SIM115 / PLW0603 / RET503 | 16 / 1 / 12 / 9 / 6 | `--isolated` |
| `print(` / modules importing `logging` | 484 / 8 | logging hardly used |
| Commented-out code lines (`#...print(` and similar) | benchmarker 112, tools 104, monitor 29, evaluator 28, inspector 20, scripts/inspect 14 | rough count |

Highest complexity (ruff C901):

| Function | Complexity |
|---|---|
| `evaluator.py:74` `generate` | 96 |
| `benchmarker.py:1253` `runBenchmark` | 64 |
| `benchmarker.py:2428` `run_cli` | 57 |
| `tools.py:1854` `merge_partial_results` | 50 |
| `benchmarker.py:167` `singleRun` | 47 |
| `benchmarker.py:2790` `run_evaluation` | 40 |
| `scripts/dashboardcli.py:885` `render_go_preset` | 40 |
| `scripts/dashboardcli.py:2370` `toggle_info_modal` | 29 |
| `benchmarker.py:1715` `runBenchmarksQuery` | 26 |
| `tools.py:443` `dictToObject` | 26 |

### Findings and steps

| Step | Finding | Priority | State |
|---|---|---|---|
| A1 | Dependencies: `requirements.txt` is the runtime dependency list of the package and contains exact pins (`Flask==3.1.3`, `urllib3==2.8.0`, `charset_normalizer==3.3.2`) that can conflict in Bexhoma or other installs; Python 2 leftovers `future`, `six`, `uuid` (PyPI package can shadow the stdlib `uuid`); `dash-core-components`, `dash-html-components`, `dash-table`, `dash-renderer` (part of `dash` since 2.0); `colour` twice; Snyk transitive pins mixed with direct dependencies. The dashboard stack is always installed; a `[dashboard]` extra would keep CLI/library installs small | high | #287 |
| A2 | Security: `pickle.load` on result-folder files (`benchmarker.py:2103, 2388`, `tools.py:1973`): opening a foreign result folder can run code; at least document it. Dashboard binds `0.0.0.0`, no auth by default, `--debug` enables the Werkzeug debugger (`scripts/dashboardcli.py:3380`); default `127.0.0.1` plus `--host` | high | #288 |
| A3 | Swallowed errors: `except Exception` with `pass` or print only, e.g. `benchmarker.py:241` (pass), 316, 333, 383, 2680; `tools.py:667, 684, 1614, 1658, 1902, 2114`; `reporter.py:188`; `scripts/dashboardcli.py:94, 935, 959, 3171`. Getters print "No result found" and return `None` (`benchmarker.py:2078, 2092`, `tools.py:1783`, `scripts/dashboardcli.py:2763, 2871`). `tools.convertToFloat` (`tools.py:1599`) runs `ast.literal_eval` and returns a type, callers compare `== float` under `noqa: E721` (`evaluate.py:135`, `scripts/inspect.py:122`) | medium | #289 |
| A4 | Files opened without `with` (leak on exception): `benchmarker.py:494, 500, 1621, 2102, 2374, 2387`, `inspector.py:779`, `monitor.py:265`, `reporter.py:122, 282`, `tools.py:1973, 2152` | medium | #289 |
| A5 | Global state: seven `BENCHMARKER_VERBOSE_*`/`BENCHMARKER_STORE_EXPLAIN` flags set via `global` in `run_cli` (`benchmarker.py:2468`), dashboard globals `preview`/`evaluate` (`scripts/dashboardcli.py:3328`): two runs in one process (library use, tests) influence each other, same kind of fault as the former class-level `m_avg` cache. 484 `print` calls: library users cannot silence or redirect output; move to `logging` (multiprocessing logging is commented out at `benchmarker.py:180`) | medium | #290 |
| A6 | Complexity: `generate` 96, `runBenchmark` 64, `run_cli` 57, `merge_partial_results` 50, `singleRun` 47, `run_evaluation` 40, `render_go_preset` 40. Split under the protection of the snapshot tests (`test_result_validations`, `test_cli_options`) | medium | #302 |
| A7 | Dashboard: 3,381 lines at 9 % coverage, largest untested part; callbacks can be tested without a browser. Feature issues #47, #48, #58, #59, #61, #62, #63, #90, #91 | medium | #303 (features tracked) |
| A8 | Logic outside the package: `test-result.py` (879 lines, 0 %), `metrics.py` (0 %), `metrics.evaluation.py` (runs in Bexhoma's dashboard pod on every run), `evaluate.py` are not shims like `benchmark.py`, `dashboard.py`, `merge.py` after D8. About 300 lines of commented-out code (ruff `ERA001`); dead branch `if False and ...` at `benchmarker.py:290`; useless expression `scripts/inspect.py:52` | low | #301 |
| A9 | Lint next: `RET505-508` (48, auto-fix), `B007` (34), `PERF102` (20), `SIM102/108/401`, `SIM115`; select `BLE001` and `PLW0603` with a noqa baseline so no new cases appear; replace `from dbmsbenchmarker import *` in scripts (F405 49, F403 4) with explicit imports | low | #304 |

Strengths to keep: ruff in CI (pinned), coverage floor plus blocking diff coverage, snapshot tests of
evaluation output and CLI options, end-to-end run through JDBC against SQLite on Python 3.10-3.13, every
public function documented with an exact docstring baseline test, docs consistency test, tag==version
publish gate, Dependabot, tests run on pandas 2 and 3.

## 3. Recommended order (proposed 2026-11-30)

1. A1 dependencies (small, helps Bexhoma installs). Done, #291.
2. A2 dashboard host/debug default and pickle note. Done, #292.
3. A3 + A4 swallowed errors and context managers. Done, #293.
4. A5 verbosity flags into the benchmarker instance, `logging`. Done, #294 and #295.
5. A8 root scripts into the package, remove commented-out code (#301).
6. A6 split the most complex functions, protected by the snapshot tests (#302).
7. A7 tests for dashboard callbacks (#303).
8. A9 lint rules, can go along with each step (#304).
