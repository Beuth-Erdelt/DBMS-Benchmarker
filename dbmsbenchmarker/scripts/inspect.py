"""
    Shows the differences between the result sets of an experiment of the Python Package DBMS Benchmarker.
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
import argparse
import logging
import os
import sys
from types import SimpleNamespace

import pandas as pd

from dbmsbenchmarker import Inspector, resultsets, tools
from dbmsbenchmarker.scripts.errors import exit_with_message

#: name of the result sets the connections are compared with (dataStorage in the protocol)
REFERENCE = 'the reference'


def load_experiment(result_folder, code):
    """
    Loads the experiment a command is about. Ends the command if there is none.

    :param result_folder: Folder with one subfolder per experiment
    :param code: Code of the experiment, '' for the latest one
    :return: Experiment
    """
    folder = Inspector(result_folder)
    if len(code) == 0:
        codes = folder.experiments
        if len(codes) == 0:
            sys.exit(f"There is no experiment in {result_folder}")
        code = codes[0]
    return folder.load(code)


def select_connections(list_connections, connection):
    """
    The connections to show: all, or the one given. Ends the command if the experiment does not have it.

    :param list_connections: Names of the connections of the experiment
    :param connection: Name of a connection, None for all
    :return: List of names
    """
    if connection is None:
        return list_connections
    if connection not in list_connections:
        sys.exit(f"Connection {connection} not found, the experiment has: {', '.join(list_connections)}")
    return [connection]


def compare_runs(reference, received, randomized, precision=None, num_run=None, remove_titles=False):
    """
    Compares the result sets of a connection with those of a reference: run n with run n if the query is randomized,
    otherwise each run with the first of the reference, since all runs have the same result.

    :param reference: Result sets of the reference, one entry per run: rows with the titles first, or empty
    :param received: Result sets of the connection
    :param randomized: Each run has its own parameters
    :param precision: Decimals numbers are rounded to, None for the default
    :param num_run: Number of the only run to compare, starting at 0, None for all
    :param remove_titles: Ignore the titles
    :return: List with one entry per run: run (from 0), missing (None, 'reference' or 'received': who has no result
        set), titles (None if equal, or those of both), only_reference and only_received (rows)
    """
    if num_run is not None:
        runs = [num_run]
    else:
        runs = range(max(len(reference), len(received)) if randomized else len(received))
    compared = []
    for run in runs:
        index = run if randomized else 0
        stored = reference[index] if index < len(reference) else []
        data = received[run] if run < len(received) else []
        result = SimpleNamespace(run=run, missing=None, titles=None, only_reference=[], only_received=[])
        if len(data) == 0 or len(stored) == 0:
            result.missing = 'received' if len(data) == 0 else 'reference'
        else:
            if not remove_titles and list(stored[0]) != list(data[0]):
                result.titles = (stored[0], data[0])
            result.only_reference = resultsets.rows_missing(stored, data, precision)
            result.only_received = resultsets.rows_missing(data, stored, precision)
        compared.append(result)
    return compared


def _rows(number):
    return f"{number} row{'' if number == 1 else 's'}"


def _runs(results):
    """Text for the runs of results, as in the warnings counted from 1."""
    return f"run{'' if len(results) == 1 else 's'} {', '.join(str(result.run+1) for result in results)}"


def describe(compared, name, reference=REFERENCE):
    """
    The outcome of :func:`compare_runs` in a line.

    :param compared: Outcome per run
    :param name: Name of the connection
    :param reference: Name of the reference
    :return: The line, and the first run that differs (None if there is none)
    """
    different = [result for result in compared if result.only_reference or result.only_received]
    titles = [result for result in compared if result.titles is not None]
    missing = [f"no result set of {who} at {_runs(results)}" for who, results in [
        (reference, [result for result in compared if result.missing == 'reference']),
        (name, [result for result in compared if result.missing == 'received'])] if results]
    shown = None
    if different:
        shown = different[0]
        line = (f"different at {_runs(different)}; run {shown.run+1}: {_rows(len(shown.only_reference))} only in "
                f"{reference}, {_rows(len(shown.only_received))} only in {name}")
        if shown.titles is not None:
            line += ', different titles'
    elif titles:
        shown = titles[0]
        line = f"same rows, different titles at {_runs(titles)}"
    elif len(missing) > 0 and all(result.missing for result in compared):
        return f"not comparable: {'; '.join(missing)}", None
    elif len(compared) == 0:
        return f"not comparable: no result set of {name} is stored", None
    else:
        line = 'same'
    if missing:
        line += f"; not comparable: {'; '.join(missing)}"
    return line, shown


def _print_rows(name, titles, rows):
    """Prints all rows that only one side has."""
    if len(rows) == 0:
        return
    print(f"Only in {name}:")
    df = pd.DataFrame(rows)
    if len(titles) == len(df.columns):
        df.columns = titles
    print(df.to_string(index=False))


def _print_differences(result, reference, received, randomized, name, name_reference):
    """Prints titles and rows of a run that differ."""
    if result.titles is not None:
        print(f"Titles of {name_reference}: {list(result.titles[0])}")
        print(f"Titles of {name}: {list(result.titles[1])}")
    _print_rows(name_reference, reference[result.run if randomized else 0][0], result.only_reference)
    _print_rows(name, received[result.run][0], result.only_received)


def read_stored_result_sets(folder, numQuery, connection):
    """
    The result sets a connection received, from the files of the experiment; also if they do not differ.

    A run with subfolders stores all runs of a randomized query, one result set otherwise. Else there is the result
    set of the first run only, if the query asks for it (``store``).

    :param folder: Result folder of the experiment
    :param numQuery: Number of the query
    :param connection: Name of the connection
    :return: Result sets, one entry per run, or None if there is no file
    """
    for filename, runs in [(f'{connection}/query_{numQuery}_resultset_complete_{connection}.parquet', None),
                           (f'query_{numQuery}_resultset_complete_{connection}.parquet', None),
                           (f'{connection}/query_{numQuery}_resultset_{connection}.parquet', 1),
                           (f'query_{numQuery}_resultset_{connection}.parquet', 1)]:
        if os.path.isfile(f'{folder}/{filename}'):
            return resultsets.read_result_sets(f'{folder}/{filename}')[:runs]
    return None


def _without_warning(protocol, connection):
    """The line of a connection without a warning: its result sets are not kept, since they do not differ."""
    if connection not in protocol['warnings']:
        return 'not comparable: no result of this query'
    if len(protocol['errors'].get(connection, '')) > 0:
        return 'not comparable: the query has an error'
    if not any(len(run) > 0 for run in protocol['dataStorage']):
        return 'not comparable: no result sets are stored'
    return 'same (no warning)'


def show_differences(experiment, number, list_connections, compare_with=None, num_run=None, remove_titles=False):
    """
    Prints for a query one line per connection: same, different or not comparable. The titles and rows of the first
    run that differs follow.

    :param experiment: Experiment
    :param number: Number of the query
    :param list_connections: Names of the connections to show
    :param compare_with: Name of the connection to compare with, using the stored files; None for the result sets the
        connections were compared with in the benchmark, which needs the connections with a warning only
    :param num_run: Number of the only run to compare, starting at 0, None for all
    :param remove_titles: Ignore the titles
    """
    query = tools.query(experiment.queries[number])
    protocol = experiment.protocol['query'][str(number)]
    randomized = len(protocol.get('parameter', [])) > 0 or len(protocol.get('runs', [])) > 0
    num_run = None if num_run is None else int(num_run)
    print(f"===Q{number}: {query.title}===")
    if compare_with is None:
        name_reference = REFERENCE
        reference = protocol['dataStorage']
    else:
        name_reference = compare_with
        reference = read_stored_result_sets(experiment.path, number, compare_with)
    for c in list_connections:
        if c == compare_with:
            continue
        warning = protocol['warnings'].get(c, '')
        suffix = f" (warning: {warning})" if len(warning) > 0 else ''
        if compare_with is not None:
            received = read_stored_result_sets(experiment.path, number, c)
            without = [name for name, data in [(compare_with, reference), (c, received)] if data is None]
            if without:
                print(f"{c}: not comparable: no file with the result set of {' and '.join(without)}{suffix}")
                continue
        elif len(warning) == 0:
            print(f"{c}: {_without_warning(protocol, c)}")
            continue
        else:
            received = protocol['resultSets'].get(c, [])
            if len(received) == 0:
                print(f"{c}: not comparable: no result set of {c} is kept{suffix}")
                continue
        compared = compare_runs(reference, received, randomized, query.restrict_precision, num_run, remove_titles)
        line, shown = describe(compared, c, name_reference)
        print(f"{c}: {line}{suffix}")
        if shown is not None:
            _print_differences(shown, reference, received, randomized, c, name_reference)


@exit_with_message()
def result():
    """
    Command line interface that shows, for each query of an experiment, whether the result sets of the connections
    are the same, and the rows that differ.

    The former command ``dbmsinspect``, now ``dbmsbenchmarker inspect result-sets``; ``inspect.resultsets.py`` in the repository calls it.
    """
    parser = argparse.ArgumentParser(description='Shows the differences between the result sets of an experiment. For each query there is one line per connection: same, different or not comparable, followed by the rows that differ. It depends on the evaluation cube, so that cube must have been created before.')
    parser.add_argument('-r', '--result-folder', help='folder for storing benchmark result files, default is given by timestamp', default="./")
    parser.add_argument('-c', '--code', help='code of experiment', default="")
    parser.add_argument('-q', '--query', help='number of query to inspect', default=None)
    parser.add_argument('-n', '--num-run', help='number of run to inspect, 0 is the first', default=None)
    parser.add_argument('-cn', '--connection', help='name of connection to inspect, default is all', default=None)
    parser.add_argument('-cw', '--compare-with', help='name of connection to compare with, also if there is no warning; this needs the stored result sets. Default is the result set the benchmark compared with', default=None)
    parser.add_argument('-rt', '--remove-titles', help='ignore the titles when comparing result sets', action='store_true', default=False)
    args = parser.parse_args()
    # messages of the library (reading the result folder) are logged
    logging.basicConfig(level=logging.INFO)
    experiment = load_experiment(args.result_folder, args.code)
    connections = list(experiment.connections)
    list_connections = select_connections(connections, args.connection)
    if args.compare_with is not None:
        select_connections(connections, args.compare_with)
        if list_connections == [args.compare_with]:
            sys.exit('-cn and -cw name the same connection')
    for number in experiment.queries:
        if args.query is None or int(args.query) == number:
            show_differences(experiment, number, list_connections, args.compare_with, args.num_run,
                             args.remove_titles)
