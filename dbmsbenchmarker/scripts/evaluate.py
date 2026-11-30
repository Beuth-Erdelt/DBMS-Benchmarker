"""
    Debug tool for result folders of the Python Package DBMS Benchmarker.
    Mode resultsets prints the first difference in result sets for each query in the latest benchmark in the current folder.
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
from operator import itemgetter

import pandas as pd

from dbmsbenchmarker import inspector, tools


def convertToInt(var):
    """
    Converts variable to int.

    :param var: Some variable
    :return: returns int converted variable, or the variable if it is not convertible
    """
    try:
        return int(var)
    except Exception:
        return var


def _comparable(rows, precision):
    """Rows of a result set with floats rounded to the precision of the query, if it has one."""
    return [[round(float(item), int(precision)) if precision is not None and tools.is_float(item)
             else convertToInt(item) if convertToInt(item) == item else item
             for item in row] for row in rows]


def _sorted_frame(rows, columns):
    """A DataFrame of the rows, sorted by all columns."""
    return pd.DataFrame(sorted(rows, key=itemgetter(*list(range(0, len(rows[0]))))), columns=columns)


def _selected_queries(list_queries, query):
    """The numbers of the queries to show: all, or the one given by -q."""
    return [numQuery for numQuery in list_queries if query is None or int(query) == numQuery]


def _compare_run(args, query, stored, received, connection, df):
    """
    Prints the differences between the stored result set and the one a connection received in a run.

    :param args: command line arguments
    :param query: tools.query of the query
    :param stored: the stored result set of the run, titles first
    :param received: the result set of the connection in the run, titles first
    :param connection: name of the connection
    :param df: the stored result set as a DataFrame, as far as known
    :return: the stored result set as a DataFrame, and the result sets that differ, by connection
    """
    titles_storage = stored[0]
    titles_resultset = received[0]
    # copies: the protocol is compared again for the next connection
    s2 = list(stored)
    r2 = list(received)
    if args.remove_titles:
        titles_storage = list(range(len(stored[0])))
        s2.pop(0)
        titles_resultset = list(range(len(received[0])))
        r2.pop(0)
    s2 = _comparable(s2, query.restrict_precision)
    r2 = _comparable(r2, query.restrict_precision)
    if len(s2) > 0:
        df = _sorted_frame(s2, titles_storage)
    df2 = {}
    if len(r2) > 0 and r2 != s2:
        df2[connection] = _sorted_frame(r2, titles_resultset)
    diff = False
    for c, d in df2.items():
        if not inspector.getDifference12(df, d).empty:
            print(f"Storage has more than {c}:")
            print(inspector.getDifference12(df, d))
            diff = True
        if not inspector.getDifference12(d, df).empty:
            print(f"{c} has more than storage")
            print(inspector.getDifference12(d, df))
            diff = True
    if not diff:
        print("same")
    return df, df2


def _show_runs(evaluate, args, query, numQuery, connection, df):
    """
    Prints the result sets of a connection per run, or with -d their first difference to the stored one.

    :return: the stored result set as a DataFrame, as far as known
    """
    protocol = evaluate.benchmarks.protocol['query'][str(numQuery)]
    s = protocol['dataStorage']
    r = protocol['resultSets']
    for numRun in range(len(s)):
        if args.num_run is not None and int(args.num_run) != numRun:
            continue
        if not args.diff:
            print(connection, evaluate.get_resultset_df(numQuery, connection, numRun))
            continue
        if len(s[numRun]) == 0 or len(r[connection]) == 0:
            continue
        print("numRun: "+str(numRun+1))
        df, df2 = _compare_run(args, query, s[numRun], r[connection][numRun], connection, df)
        if len(df2) > 0:
            break
    return df


def show_resultsets(evaluate, args, list_connections, list_queries):
    """Mode resultsets: the stored result sets, and those of the connections with warnings."""
    for numQuery in _selected_queries(list_queries, args.query):
        query = tools.query(evaluate.benchmarks.queries[numQuery-1])
        list_warnings = evaluate.get_warning(numQuery)
        df = evaluate.get_datastorage_df(numQuery, 0)
        data = df.values
        if len(data) == 0:
            print("no data")
            continue
        print(f"\n===Q{numQuery}: {query.title}===")
        print(list_warnings)
        pd.set_option('display.max_colwidth', None)
        pd.set_option('display.max_rows', None)
        if not args.diff:
            print("Storage:", df)
            df = _sorted_frame(data, df.columns)
        for c in list_connections:
            if c in list_warnings and len(list_warnings[c]) > 0:
                df = _show_runs(evaluate, args, query, numQuery, c, df)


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
    if len(args.experiment) > 0:
        code = args.experiment
    else:
        # pick last experiment
        code = evaluate.list_experiments[-1]
    evaluate.load_experiment(code)
    list_connections = evaluate.get_experiment_list_connections()
    list_queries = evaluate.get_experiment_list_queries()
    if args.mode == 'resultsets':
        show_resultsets(evaluate, args, list_connections, list_queries)
    elif args.mode in ('errors', 'warnings'):
        show_messages(evaluate, args, list_queries, args.mode)
    elif args.mode == 'query':
        print(evaluate.get_querystring(int(args.query), args.connection, int(args.num_run)))
