"""
    Command line interface for the Python Package DBMS Benchmarker
    Copyright (C) 2020  Patrick Erdelt

    This program is free software: you can redistribute it and/or modify
    it under the terms of the GNU Affero General Public License as
    published by the Free Software Foundation, either version 3 of the
    License, or (at your option) any later version.

    This program is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU Affero General Public License for more details.

    You should have received a copy of the GNU Affero General Public License
    along with this program.  If not, see <https://www.gnu.org/licenses/>.
"""
import logging
import argparse

from dbmsbenchmarker import benchmarker
from dbmsbenchmarker.exceptions import NoFreeSubfolderError
from dbmsbenchmarker.scripts.errors import exit_with_message


@exit_with_message()
def run_benchmarker():
    """
    Command line interface of the benchmarker: runs, continues or reads benchmarks.

    The former interface: ``benchmark.py`` in the repository calls it, as Bexhoma does in its benchmarker and
    dashboard pods. The command ``dbmsbenchmarker`` is in scripts/command.py.
    """
    # argparse
    parser = argparse.ArgumentParser(description='DBMS-Benchmarker is a Python-based application-level blackbox benchmark tool for Database Management Systems (DBMS). It connects to a given list of DBMS (via JDBC) and runs a given list of parametrized and randomized (SQL) benchmark queries. Evaluations are available via Python interface, in reports and at an interactive multi-dimensional dashboard.')
    parser.add_argument('mode', help='run benchmarks and save results, or just read benchmark results from folder, or continue with missing benchmarks only', choices=['run', 'read', 'continue'])
    parser.add_argument('-d', '--debug', help='dump debug informations', action='store_true')
    parser.add_argument('-b', '--batch', help='batch mode (more protocol-like output), automatically on for debug mode', action='store_true')
    parser.add_argument('-qf', '--query-file', help='name of query config file', default='queries.config')
    parser.add_argument('-cf', '--connection-file', help='name of connection config file', default='connections.config')
    parser.add_argument('-q', '--query', help='number of query to benchmark', default=None)
    parser.add_argument('-c', '--connection', help='name of connection to benchmark', default=None)
    parser.add_argument('-ca', '--connection-alias', help='alias of connection to benchmark', default='')
    parser.add_argument('-f', '--config-folder', help='folder containing query and connection config files. If set, the names connections.config and queries.config are assumed automatically.', default=None)
    parser.add_argument('-r', '--result-folder', help='folder for storing benchmark result files, default is given by timestamp', default=None)
    parser.add_argument('-e', '--generate-evaluation', help='generate new evaluation file: yes = full evaluation, prints a report; basic = without statistics per timer and without report, the inspector and the dashboard show the same', default='no', choices=['no','yes','basic'])
    parser.add_argument('-scm', '--skip-component-metrics', help='skip collecting per-component (loading/streaming/loader/benchmarker/datagenerator) hardware metric aggregates when generating the evaluation cube; only affects the interactive evaluation notebooks, not the core cube', action='store_true', default=False)
    parser.add_argument('-w', '--working', help='working per query or connection', default='connection', choices=['query','connection'])
    parser.add_argument('-p', '--numProcesses', help='Number of parallel client processes. Global setting, can be overwritten by connection. Default is 1.', default=None)
    parser.add_argument('-pp', '--parallel-processes', help='if parallel execution should be organized as independent processes', action='store_true')
    parser.add_argument('-s', '--seed', help='random seed', default=None)
    parser.add_argument('-rcp', '--recreate-parameter', help='recreate parameter for randomized queries', default=0)
    parser.add_argument('-cs', '--copy-subfolder', help='copy subfolder of result folder', action='store_true')
    parser.add_argument('-ms', '--max-subfolders', help='maximum number of subfolders of result folder', default=None)
    parser.add_argument('-sl', '--sleep', help='sleep SLEEP seconds before going to work', default=0)
    parser.add_argument('-st', '--start-time', help='sleep until START-TIME before beginning benchmarking', default=None)
    parser.add_argument('-sf', '--subfolder', help='stores results in a SUBFOLDER of the result folder', default=None)
    parser.add_argument('-sd', '--store-data', help='store result of first execution of each query', default=None, choices=[None, 'csv', 'parquet'])
    parser.add_argument('-dd', '--discard-data', help='result sets of all queries are discarded (not fetched at all)', action='store_true', default=False)
    parser.add_argument('-vq', '--verbose-queries', help='print every query that is sent', action='store_true', default=False)
    parser.add_argument('-vs', '--verbose-statistics', help='print statistics about queries that have been sent', action='store_true', default=False)
    parser.add_argument('-vr', '--verbose-results', help='print result sets of every query that has been sent', action='store_true', default=False)
    parser.add_argument('-vp', '--verbose-process', help='print infos about the workflow steps', action='store_true', default=False)
    parser.add_argument('-vn', '--verbose-none', help='stay completely silent', action='store_true', default=False)
    parser.add_argument('-ve', '--verbose-explain', help='run and print configured EXPLAIN statements after each benchmark query', action='store_true', default=False)
    parser.add_argument('-se', '--store-explain', help='run configured EXPLAIN statements after the first run of each benchmark query and store the result in the protocol', action='store_true', default=False)
    parser.add_argument('-pn', '--num-run', help='Parameter: Number of executions per query', default=0)
    parser.add_argument('-m', '--metrics', help='collect hardware metrics per query', action='store_true', default=False)
    parser.add_argument('-mps', '--metrics-per-stream', help='collect hardware metrics per stream', action='store_true', default=False)
    parser.add_argument('-sid', '--stream-id', help='id of a stream in parallel execution of streams', default=None)
    parser.add_argument('-ssh', '--stream-shuffle', help='shuffle query execution based on id of stream', default=None)
    parser.add_argument('-wli', '--workload-intro', help='meta data: intro text for workload description', default='')
    parser.add_argument('-wln', '--workload-name', help='meta data: name of workload', default='')
    parser.add_argument('-fixdb', '--fix-database', help='replace database template with fixed name', default='')
    parser.add_argument('-fixs', '--fix-schema', help='replace schema template with fixed name', default='')
    parser.add_argument('-rw', '--reconnect-wait', help='seconds to wait for the DBMS when a connection is broken after a failed query (e.g. the DBMS restarted), then reconnect; 0 does not reconnect', type=float, default=300)
    args = parser.parse_args()
    # logging is configured here, not in the library: DEBUG with -d, ERROR with -vn, INFO otherwise
    logging.basicConfig(level=benchmarker.logging_level_of_command_line(args))
    command_args = vars(args)
    try:
        benchmarker.run_cli(command_args)
    except NoFreeSubfolderError as error:
        # a surplus pod ends without a failure
        if not args.verbose_none:
            print(error)
