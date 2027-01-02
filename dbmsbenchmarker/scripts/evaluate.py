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

import pandas as pd

from dbmsbenchmarker import inspector, tools
from dbmsbenchmarker.scripts.errors import exit_with_message
from dbmsbenchmarker.scripts.inspect import select_connections, show_differences


def _selected_queries(list_queries, query):
    """The numbers of the queries to show: all, or the one given by -q."""
    return [numQuery for numQuery in list_queries if query is None or int(query) == numQuery]


def _show_runs(evaluate, args, numQuery, connection):
    """Prints the kept result sets of a connection per run."""
    protocol = evaluate.benchmarks.protocol['query'][str(numQuery)]
    kept = protocol['resultSets'].get(connection, [])
    for numRun in range(len(protocol['dataStorage'])):
        if args.num_run is not None and int(args.num_run) != numRun:
            continue
        if numRun < len(kept) and len(kept[numRun]) > 0:
            print(connection, evaluate.get_resultset_df(numQuery, connection, numRun))
        else:
            print(connection, f'no result set of run {numRun+1} is kept')


def show_resultsets(evaluate, args, list_connections, list_queries):
    """
    Mode resultsets: the stored result sets, and those of the connections with warnings.
    With -d only the differences, the same as the command dbmsinspect shows.
    """
    list_connections = select_connections(list_connections, args.connection)
    for numQuery in _selected_queries(list_queries, args.query):
        if args.diff:
            show_differences(evaluate, numQuery, list_connections, num_run=args.num_run,
                             remove_titles=args.remove_titles)
            continue
        query = tools.query(evaluate.benchmarks.queries[numQuery-1])
        list_warnings = evaluate.get_warning(numQuery)
        df = evaluate.get_datastorage_df(numQuery, 0)
        if len(df) == 0:
            print("no data")
            continue
        print(f"\n===Q{numQuery}: {query.title}===")
        print(list_warnings)
        pd.set_option('display.max_colwidth', None)
        pd.set_option('display.max_rows', None)
        print("Storage:", df)
        for c in list_connections:
            if c in list_warnings and len(list_warnings[c]) > 0:
                _show_runs(evaluate, args, numQuery, c)


def show_messages(evaluate, args, list_queries, kind):
    """Modes errors and warnings: the messages per query and connection."""
    print(evaluate.get_total_errors())
    for numQuery in _selected_queries(list_queries, args.query):
        query = tools.query(evaluate.benchmarks.queries[numQuery-1])
        if kind == 'errors':
            messages, index = evaluate.get_error(numQuery), 'ERROR'
        else:
            messages, index = evaluate.get_warning(numQuery), 'WARNINGS'
        messages = {k: v for k, v in messages.items() if len(v) > 0}
        df = pd.DataFrame(messages, index=[index]).T.sort_index()
        pd.set_option('display.max_colwidth', None)
        if not df.empty:
            print(f"===Q{numQuery}: {query.title}===")
            print(df)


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
    evaluate = inspector.inspector(args.result_folder)
    evaluate.get_experiments_preview()
    # default: the last experiment
    code = args.experiment if len(args.experiment) > 0 else evaluate.list_experiments[-1]
    evaluate.load_experiment(code)
    list_connections = evaluate.get_experiment_list_connections()
    list_queries = evaluate.get_experiment_list_queries()
    if args.mode == 'resultsets':
        show_resultsets(evaluate, args, list_connections, list_queries)
    elif args.mode in ('errors', 'warnings'):
        show_messages(evaluate, args, list_queries, args.mode)
    elif args.mode == 'query':
        print(evaluate.get_querystring(int(args.query), args.connection, int(args.num_run)))
