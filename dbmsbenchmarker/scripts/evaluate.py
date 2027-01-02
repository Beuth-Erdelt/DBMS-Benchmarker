"""
    Debug tool for result folders of the Python Package DBMS Benchmarker.
    Mode resultsets prints the result sets of the connections with warnings, or with -d their differences.
    Copyright (C) 2021  Patrick Erdelt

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
import argparse
import logging
import sys

import pandas as pd

from dbmsbenchmarker import tools
from dbmsbenchmarker.benchmarker import message_flags
from dbmsbenchmarker.scripts.errors import exit_with_message
from dbmsbenchmarker.scripts.inspect import load_experiment, select_connections, show_differences


def _selected_queries(experiment, query):
    """The numbers of the queries to show: all, or the one given by -q."""
    return [number for number in experiment.queries if query is None or int(query) == number]


def _heading(experiment, number):
    """The line above what is shown for a query."""
    return f"===Q{number}: {tools.query(experiment.queries[number]).title}==="


def _show_runs(experiment, args, number, connection):
    """Prints the kept result sets of a connection per run."""
    protocol = experiment.protocol['query'][str(number)]
    kept = protocol['resultSets'].get(connection, [])
    for run in range(1, len(protocol['dataStorage'])+1):
        # the option counts from 0
        if args.num_run is not None and int(args.num_run)+1 != run:
            continue
        if run <= len(kept) and len(kept[run-1]) > 0:
            print(connection, experiment.result_set(number, connection, run))
        else:
            print(connection, f'no result set of run {run} is kept')


def show_resultsets(experiment, args):
    """
    Mode resultsets: the stored result sets, and those of the connections with warnings.
    With -d only the differences, the same as the command dbmsinspect shows.
    """
    connections = select_connections(list(experiment.connections), args.connection)
    for number in _selected_queries(experiment, args.query):
        if args.diff:
            show_differences(experiment, number, connections, num_run=args.num_run, remove_titles=args.remove_titles)
            continue
        df = experiment.reference_result_set(number)
        if df.empty:
            print("no data")
            continue
        warnings = experiment.protocol['query'][str(number)]['warnings']
        print(f"\n{_heading(experiment, number)}")
        print(warnings)
        pd.set_option('display.max_colwidth', None)
        pd.set_option('display.max_rows', None)
        print("Storage:", df)
        for connection in connections:
            if len(warnings.get(connection, '')) > 0:
                _show_runs(experiment, args, number, connection)


def show_messages(experiment, args, kind):
    """Modes errors and warnings: which connection has one at which query, then the messages per query."""
    messages, column = (experiment.errors(), 'ERROR') if kind == 'errors' else (experiment.warnings(), 'WARNINGS')
    if args.connection is not None:
        messages = messages[messages['connection'] == args.connection]
    print(message_flags(experiment, messages).T)
    pd.set_option('display.max_colwidth', None)
    for number in _selected_queries(experiment, args.query):
        df = messages[messages['query'] == number]
        if not df.empty:
            print(_heading(experiment, number))
            print(pd.DataFrame({column: df['message'].to_list()}, index=df['connection'].to_list()).sort_index())


@exit_with_message()
def evaluate(argv=None):
    """
    Debug tool for a result folder: result sets, errors, warnings, or a query as it was sent.

    It reads the evaluation cube, so that must have been created before.
    ``evaluate.py`` in the repository calls it.

    :param argv: command line arguments, None for sys.argv
    """
    parser = argparse.ArgumentParser(description='A debug tool for DBMSBenchmarker. It helps to analyze a result folder. It depends on the evaluation cube, so that cube must have been created before.')
    parser.add_argument('-r', '--result-folder', help='folder for storing benchmark result files, default is given by timestamp', default="./")
    parser.add_argument('-e', '--experiment', help='code of experiment', default="")
    parser.add_argument('-q', '--query', help='number of query to inspect', default=None)
    parser.add_argument('-c', '--connection', help='name of DBMS to inspect', default=None)
    parser.add_argument('-n', '--num-run', help='number of run to inspect', default=None)
    parser.add_argument('-d', '--diff', help='show differences in result sets', action='store_true', default=False)
    parser.add_argument('-rt', '--remove-titles', help='remove titles when comparing result sets', action='store_true', default=False)
    parser.add_argument('mode', help='show debug infos about which part of the outcome', choices=['resultsets', 'errors', 'warnings', 'query'])
    args = parser.parse_args(argv)
    # messages of the library (reading the result folder) are logged
    logging.basicConfig(level=logging.INFO)
    if args.mode == 'query' and args.query is None:
        sys.exit('The mode query needs the number of a query. Hint: add -q')
    experiment = load_experiment(args.result_folder, args.experiment)
    if args.mode == 'resultsets':
        show_resultsets(experiment, args)
    elif args.mode in ('errors', 'warnings'):
        show_messages(experiment, args, args.mode)
    elif args.mode == 'query':
        # the option counts from 0
        print(experiment.query_text(int(args.query), args.connection, int(args.num_run or 0)+1))
