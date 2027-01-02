"""
    Benchmarking Classes for the Python Package DBMS Benchmarker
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
from timeit import default_timer as timer
from tabulate import tabulate
import pandas as pd
import logging
from os import makedirs, path
import os
from shutil import copyfile
import datetime
import time
import hashlib
import pickle
import sys
import math
from collections import Counter
import multiprocessing as mp
from concurrent.futures import ProcessPoolExecutor
from timeit import default_timer
import random
from dbmsbenchmarker import tools, reporter, parameter, monitor, evaluator, formats, resultsets
from dbmsbenchmarker.exceptions import ArgumentError, ConfigFileNotFoundError, ConfigurationError, NoFreeSubfolderError
import dbmsbenchmarker
import copy
import threading
import warnings
from dataclasses import dataclass
from types import SimpleNamespace

logger = logging.getLogger(__name__)




@dataclass
class OutputOptions:
    """
    What a benchmarker prints and stores besides the measurements (the options ``--verbose-...`` and ``--store-explain``).

    Each benchmarker object has its own (``benchmarker.output``), so two runs in one process do not share them.
    """
    queries: bool = False
    statistics: bool = False
    results: bool = False
    process: bool = False
    none: bool = False
    explain: bool = False
    store_explain: bool = False

    @classmethod
    def _from_args(cls, args):
        """
        Options of the command line (run_cli()).

        :param args: Namespace with verbose_queries, verbose_statistics, verbose_results, verbose_process, verbose_none, verbose_explain, store_explain
        :return: OutputOptions
        """
        return cls(queries=bool(args.verbose_queries), statistics=bool(args.verbose_statistics),
                   results=bool(args.verbose_results), process=bool(args.verbose_process),
                   none=bool(args.verbose_none), explain=bool(args.verbose_explain),
                   store_explain=bool(args.store_explain))


# Former module-level switches, replaced by OutputOptions. Reading them still works for one
# release (always False) and warns; setting them has no effect.
_DEPRECATED_SWITCHES = {'BENCHMARKER_VERBOSE_QUERIES', 'BENCHMARKER_VERBOSE_STATISTICS', 'BENCHMARKER_VERBOSE_RESULTS',
                        'BENCHMARKER_VERBOSE_PROCESS', 'BENCHMARKER_VERBOSE_NONE', 'BENCHMARKER_VERBOSE_EXPLAIN',
                        'BENCHMARKER_STORE_EXPLAIN'}


def __getattr__(name):
    if name in _DEPRECATED_SWITCHES:
        warnings.warn(f"{name} is no longer used; use benchmarker.output (OutputOptions)", DeprecationWarning, stacklevel=2)
        return False
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def write_file_atomic(filename, content):
    """
    Replaces a file in one step: written to a temporary file next to it, then renamed.
    Config files in a result folder are read and written by several processes at
    the same time (e.g. parallel metrics.py runs, benchmarker pods starting); a plain
    open(filename, 'w') would let a reader see an empty or half-written file.
    Lines end with \\n on all systems.

    :param filename: File to replace
    :param content: New content (str)
    """
    tmp = f'{filename}.{os.getpid()}.{threading.get_ident()}.tmp'
    with open(tmp, 'w', newline='\n') as f:
        f.write(content)
    _replace(tmp, filename)


def utc_now():
    """
    Current time in UTC, without time zone, as --start-time is given.

    :return: datetime
    """
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def seconds_until(start_time, now):
    """
    Seconds to wait until a start time given as --start-time.

    Parallel streams start at the same time this way, so a start time that cannot be read stops the run
    instead of starting at once.

    :param start_time: Time in UTC, format ``%Y-%m-%d %H:%M:%S``
    :param now: Current time in UTC, without time zone
    :return: Seconds (float), 0 if the start time has passed
    :raises ValueError: if start_time does not have the format
    """
    try:
        start = datetime.datetime.strptime(start_time, '%Y-%m-%d %H:%M:%S')
    except ValueError as e:
        raise ValueError(f"Invalid --start-time {start_time!r}, expected UTC as 'YYYY-MM-DD HH:MM:SS'") from e
    return max(0.0, (start-now).total_seconds())


def wait_until(start_time, verbose=True):
    """
    Sleeps until a start time given as --start-time, so that parallel benchmarkers start together.

    :param start_time: Time in UTC, format ``%Y-%m-%d %H:%M:%S``
    :param verbose: Print how long it sleeps
    :return: Seconds slept
    :raises ValueError: if start_time does not have the format (see seconds_until())
    """
    now = utc_now()
    wait = seconds_until(start_time, now)
    if wait > 0:
        if verbose:
            print(f"Sleeping until {start_time} before going to work ({wait:.0f} seconds, it is {now.strftime('%Y-%m-%d %H:%M:%S')} now)")
        time.sleep(wait)
    return wait


def copy_config_atomic(source, target):
    """
    Copies a config file (queries.config, connections.config) into the result folder.
    Config files may be given as JSON or as a Python literal; in the result folder
    they are always stored as JSON (tools.config_to_text()).

    :param source: Config file to copy
    :param target: File in the result folder
    :raises ConfigFileNotFoundError: If the config file does not exist
    """
    if not path.isfile(source):
        raise ConfigFileNotFoundError(f"Config file not found: {source}")
    write_file_atomic(target, tools.config_to_text(tools.parse_config(read_file(source))))


def read_file(filename, attempts=50, pause=0.02):
    """
    Reads a config file another process may be replacing (see write_file_atomic()).
    Windows refuses to open a file for a moment while it is being replaced, so that is retried.

    :param filename: File to read
    :return: Content (str)
    """
    for attempt in range(attempts):
        try:
            with open(filename, 'r') as f:
                return f.read()
        except PermissionError:
            if attempt == attempts - 1:
                raise
            time.sleep(pause)


def _replace(tmp, target, attempts=50, pause=0.02):
    """
    Renames tmp to target. POSIX renames over an open file; Windows refuses while
    another process has the target open, so it is retried for about a second and,
    if the file stays locked, written in place as before.
    """
    for _ in range(attempts):
        try:
            os.replace(tmp, target)
            return
        except PermissionError:
            time.sleep(pause)
    copyfile(tmp, target)
    os.remove(tmp)

class singleRunInput:
    """
    Class for collecting info about a benchmark run
    """
    def __init__(self, numRun, queryString, queryConfig):
        self.numRun = numRun
        self.queryString = queryString
        self.queryConfig = queryConfig



def first_not_empty(values):
    """
    The first value that is not empty, e.g. the first error of the runs of a query.

    :param values: List of strings
    :return: The first non-empty string, or "" if there is none
    """
    return next((value for value in values if len(value) > 0), "")


class singleRunOutput:
    """
    Class for collecting info about a benchmark run
    """
    def __init__(self):
        self.durationConnect = 0.0
        self.durationExecute = None#0.0
        self.durationTransfer = None#0.0
        self.error = ''
        self.data = []
        self.columnnames = []
        self.size = 0
        self.explain = ''
        # the run failed and its connection is broken (e.g. the DBMS restarted)
        self.connectionBroken = False
        # the query reached its maxTime: before the run was sent, or during the run
        self.skipped = False
        self.stopped = False


class MaxTimeReached(TimeoutError):
    """The time for all runs of a query (maxTime) is used up."""


def skipped_run():
    """
    Output of a run that is not sent, because the query reached its maxTime.

    :return: singleRunOutput without times
    """
    result = singleRunOutput()
    result.durationConnect = None
    result.skipped = True
    return result


def runs_without_result(protocol, connectionname):
    """
    Runs of a query at a connection that were stopped or not sent, because the query reached its maxTime.

    :param protocol: Protocol of the query
    :param connectionname: Name of the connection
    :return: Set of the numbers of the runs, starting at 0
    """
    reached = protocol.get('maxTime', {}).get(connectionname, {})
    return {numRun - 1 for numRun in reached.get('stopped', []) + reached.get('skipped', [])}


def statement_limit(timeout, deadline):
    """
    Limit for the next statement: the timeout of a run or the rest of maxTime, whichever is smaller.

    :param timeout: Timeout in seconds, None or 0 for no limit
    :param deadline: Time (default_timer()) at which maxTime is reached, None for no limit
    :return: Limit in whole seconds, rounded up, 0 for no limit, and whether it is the rest of maxTime
    :raises MaxTimeReached: If nothing is left of maxTime
    """
    if deadline is None:
        return math.ceil(timeout or 0), False
    remaining = deadline - default_timer()
    if remaining <= 0:
        raise MaxTimeReached('maxTime reached')
    if timeout and timeout <= remaining:
        return math.ceil(timeout), False
    return math.ceil(remaining), True


def wait_for_results(pending, workers, poll=5.0):
    """
    Waits for the result of a pool of processes. A pool waits forever for a process that was killed (e.g. for lack
    of memory), so this is checked meanwhile.

    :param pending: AsyncResult of the pool
    :param workers: Processes of the pool
    :param poll: Seconds between two checks
    :return: The result
    :raises RuntimeError: If a process was killed
    """
    while True:
        try:
            return pending.get(timeout=poll)
        except mp.TimeoutError:
            exit_codes = [worker.exitcode for worker in workers if worker.exitcode]
            if exit_codes and not pending.ready():
                raise RuntimeError(f'a process that sends queries ended with exit code {exit_codes[0]}') from None


def singleRun(connectiondata, inputConfig, numRuns, connectionname, numQuery, path=None, activeConnections = [], BENCHMARKER_VERBOSE_QUERIES=False, BENCHMARKER_VERBOSE_RESULTS=False, BENCHMARKER_VERBOSE_PROCESS=True, BENCHMARKER_VERBOSE_NONE=False, BENCHMARKER_VERBOSE_EXPLAIN=False, BENCHMARKER_STORE_EXPLAIN=False, timeout=None, deadline=None):  # noqa: B006
    """
    Function for running an actual benchmark run

    :param connectiondata: Data about the connection, dict format
    :param inputConfig: Data containing info about the benchmark run
    :param numRun: Number of benchmark run
    :param connectionname: Name of the connection
    :param numQuery: Number of the query, 1...
    :param path: Result path, for optional storing received data
    :param timeout: Limit per statement in seconds, None for no limit
    :param deadline: Time (default_timer()) at which the query reaches its maxTime, None for no limit. The runs that
        have not started by then are skipped. The clock is the same for all processes of a host.
    :return: returns object of class singleRunOutput
    """
    if deadline is not None and default_timer() >= deadline:
        return [skipped_run() for _ in numRuns]
    output = SimpleNamespace(queries=BENCHMARKER_VERBOSE_QUERIES, results=BENCHMARKER_VERBOSE_RESULTS,
                             process=BENCHMARKER_VERBOSE_PROCESS, none=BENCHMARKER_VERBOSE_NONE,
                             explain=BENCHMARKER_VERBOSE_EXPLAIN, store_explain=BENCHMARKER_STORE_EXPLAIN)
    results = []
    # the global connection of this process, if there is one
    # (one per batch would be numRuns[0] // len(numRuns))
    numActiveConnection = 0
    hasGlobalConnection = len(activeConnections) > numActiveConnection
    if hasGlobalConnection:
        if output.process:
            print("Found active connection #"+str(numActiveConnection))
        connection = activeConnections[numActiveConnection]
        durationConnect = 0.0
    else:
        connection, durationConnect = connect_for_runs(connectiondata, inputConfig[numRuns[0]].queryConfig, output)
    if output.process:
        print(f"singleRun batch size {len(numRuns):d}: ")
    if durationConnect > 0 and not output.none:
        print(f"numRun {'/'.join([str(i+1) for i in numRuns])}: connection [ms]: {durationConnect}")
    explainTemplates = explain_templates(connectiondata, output)
    # perform runs for this connection
    for numRun in numRuns:
        workername = f"numRun {numRun+1:d}: "
        queryString = inputConfig[numRun].queryString
        query = tools.query(inputConfig[numRun].queryConfig)
        if deadline is not None and default_timer() + query.delay_run >= deadline:
            results.append(skipped_run())
            continue
        if query.delay_run > 0:
            if output.process:
                print(workername+"Delay Run by "+str(query.delay_run)+" seconds")
            time.sleep(query.delay_run)
        result = run_query(connection, queryString, query, workername, output, timeout, deadline)
        if len(result.error) > 0:
            # a failed run has no connection time, nor have the following runs
            durationConnect = 0
            # only a broken connection makes the benchmarker wait for the DBMS before the next query
            result.connectionBroken = not connection.isAlive()
            if result.connectionBroken:
                # an error of the DBMS, even if maxTime was reached at the same time
                result.stopped = False
        # EXPLAIN plans are constant across immediate repetitions of the same query, so
        # storing (as opposed to printing) only ever runs it once, on the very first run.
        storeExplain = output.store_explain and numRun == 0
        if explainTemplates and (result.error == "" or result.errorIsTimeout) and (output.explain or storeExplain):
            result.explain = explain_query(connection, queryString, explainTemplates, workername, output,
                                           storeExplain, result.errorIsTimeout,
                                           math.ceil(timeout or query.maxTime or 0))
        # connection time is valid only for first run (making the connection)
        if numRun==numRuns[0] and query.withConnect:
            result.durationConnect = durationConnect
        else:
            result.durationConnect = 0.0
        del result.errorIsTimeout
        results.append(result)
    if not hasGlobalConnection:
        connection.disconnect()
    return results


def wait_for_dbms(connectiondata, max_wait):
    """
    Waits until the DBMS accepts a connection, with a probe connection that is closed again. Runs in a process of
    its own, so that the benchmarker process does not start a JVM before it forks the processes of the runs. The
    process is spawned, not forked: a fork of a process that runs a JVM can hang in the JVM (#315).

    :param connectiondata: Data about the connection
    :param max_wait: Seconds to wait at most
    :return: Seconds waited, None if the first attempt connected
    :raises tools.DBMSNotReachable: If the DBMS did not accept a connection in time
    """
    connection = tools.dbms(connectiondata, quiet=True)
    try:
        connection.connect()
        connection.disconnect()
        return None
    except Exception:  # noqa: BLE001
        # the DBMS does not answer (yet); reconnect() waits for it
        pass
    waited = connection.reconnect(max_wait)
    connection.disconnect()
    return waited


def connect_for_runs(connectiondata, queryConfig, output):
    """
    Opens a connection for a batch of runs, after the delay of the connection timer of the query.

    :param connectiondata: Data about the connection
    :param queryConfig: Configuration of the query (of the first run)
    :param output: Output options (queries, results, process, none, explain, store_explain)
    :return: The connection (tools.dbms) and the time it took to connect [ms]
    """
    # look at first run to determine if there should be sleeping
    query = tools.query(queryConfig)
    if query.delay_connect > 0:
        if output.process:
            print("Delay Connection by "+str(query.delay_connect)+" seconds")
        time.sleep(query.delay_connect)
    connection = tools.dbms(connectiondata, quiet=output.none)
    start = default_timer()
    connection.connect()
    end = default_timer()
    return connection, 1000.0*(end - start)


def explain_templates(connectiondata, output):
    """
    The EXPLAIN templates of a connection (JDBC ``explain``), if EXPLAIN is printed (-ve) or stored (-se).

    :param connectiondata: Data about the connection
    :param output: Output options
    :return: List of templates with the placeholder ``{query}``; empty if there are none or they are not needed
    """
    if not (output.explain or output.store_explain) or 'JDBC' not in connectiondata or 'explain' not in connectiondata['JDBC']:
        return []
    templates = connectiondata['JDBC']['explain']
    return [templates] if isinstance(templates, str) else templates


def explain_value_to_text(value):
    """
    Text of a value of an EXPLAIN result. JDBC drivers return some types (e.g. PostgreSQL json) as Java objects;
    their getValue() or toString() gives the text.
    """
    # JDBC drivers often wrap non-primitive column types (e.g. Postgres json/jsonb,
    # returned by EXPLAIN (FORMAT JSON)) as a generic Java object (e.g. PGobject)
    # that jaydebeapi has no default converter for, so plain str() on it just yields
    # JPype's "<java object 'org.postgresql.util.PGobject'>" instead of the JSON text.
    # PGobject.getValue()/toString() return the actual text.
    for method_name in ("getValue", "toString"):
        method = getattr(value, method_name, None)
        if callable(method):
            try:
                return str(method())
            except Exception:  # noqa: BLE001
                # a Java exception from the driver object; try the next method, then str()
                pass
    return str(value)


def run_query(connection, queryString, query, workername, output, timeout=None, deadline=None):
    """
    Runs a query once at a connection: executes it and, if the data transfer is measured, fetches the result set.

    :param connection: Open connection (tools.dbms)
    :param queryString: The query, or a list of queries (the result set is that of the last one)
    :param query: tools.query of the query
    :param workername: Prefix of the output, e.g. ``numRun 3: ``
    :param output: Output options
    :param timeout: Limit per statement in seconds, None for no limit
    :param deadline: Time (default_timer()) at which the query reaches its maxTime, None for no limit
    :return: singleRunOutput, with ``errorIsTimeout``: the failed statement took about as long as its limit, and
        ``stopped``: that limit was the rest of maxTime
    """
    result = singleRunOutput()
    result.durationTransfer = 0
    result.errorIsTimeout = False
    limit, limitIsMaxTime = 0, False
    startStatement = default_timer()
    try:
        if output.queries:
            for queryPart in (queryString if isinstance(queryString, list) else [queryString]):
                print(workername+queryPart)
        connection.openCursor()
        start = default_timer()
        # if query is given as list of strings
        for queryPart in (queryString if isinstance(queryString, list) else [queryString]):
            limit, limitIsMaxTime = statement_limit(timeout, deadline)
            startStatement = default_timer()
            connection.executeQuery(queryPart, limit)
            durationStatement = default_timer() - startStatement
            if 0 < limit < durationStatement:
                # some DBMS stop late or return an incomplete result without an error (#115)
                raise TimeoutError(f'statement took {durationStatement:.1f} s, more than its limit of {limit} s')
        end = default_timer()
        result.durationExecute = 1000.0*(end - start)
        if not output.none:
            print(workername+"execution [ms]: "+str(result.durationExecute))
        if query.withData and len(queryString) != 0:
            fetch_result(connection, query, workername, output, result)
    except Exception as e:  # noqa: BLE001
        print(workername+f'Caught an error: {str(e)}')
        result.error = f'{workername}: {e}'
        # heuristic: classify as a (statement) timeout if a timeout is configured and the
        # failed attempt ran for about as long as that timeout. This is driver-agnostic
        # (JDBC drivers phrase timeout/cancellation errors very differently per DBMS), and
        # avoids relying on setQueryTimeout()'s exact wording.
        elapsedStatement = default_timer() - startStatement
        result.errorIsTimeout = isinstance(e, TimeoutError) or 0 < 0.9 * limit <= elapsedStatement
        result.stopped = isinstance(e, MaxTimeReached) or (result.errorIsTimeout and limitIsMaxTime)
        result.durationExecute = 0
        result.durationTransfer = 0
        result.data = []
        result.columnnames = []
        result.size = 0
    finally:
        connection.closeCursor()
    return result


def fetch_result(connection, query, workername, output, result):
    """
    Fetches the result set of a run and its column names into result; keeps them only if the query stores data.

    :param connection: Connection with the open cursor of the run
    :param query: tools.query of the query
    :param workername: Prefix of the output
    :param output: Output options
    :param result: singleRunOutput of the run, filled
    """
    start = default_timer()
    # a list of queries also receives a result: that of its last query
    data = connection.fetchResult()
    end = default_timer()
    result.durationTransfer = 1000.0*(end - start)
    if not output.none:
        print(workername+"transfer [ms]: "+str(result.durationTransfer))
    result.data = [[str(item).strip() for item in sublist] for sublist in data]
    result.size = sys.getsizeof(result.data)
    if not output.none:
        print(workername+"Size of result list retrieved: "+str(result.size)+" bytes")
    try:
        # read the column names from meta data labels
        # for example: MySQL TPC-DS Q3 needs this
        meta_data = connection.cursor._rs.getMetaData()
        column_count = meta_data.getColumnCount()
        result.columnnames = [[meta_data.getColumnLabel(i).upper() for i in range(1, column_count + 1)]]
    except Exception:  # noqa: BLE001
        # any Java or driver error reading the metadata:
        # take the column names as provided directly
        result.columnnames = [[i[0].upper() for i in connection.cursor.description]]
    if output.results and not output.none:
        s = result.columnnames + [[str(e) for e in row] for row in result.data]
        lens = [max(map(len, col)) for col in zip(*s)]
        fmt = '\t'.join(f'{{:{x}}}' for x in lens)
        print(workername+'Result set:')
        print('\n'.join(fmt.format(*row) for row in s))
    if not query.storeData:
        if not output.none:
            print(workername+"Forget result set")
        result.data = []
        result.columnnames = []


def explain_query(connection, queryString, explainTemplates, workername, output, store, afterTimeout, timeout=0):
    """
    Runs the EXPLAIN templates for the query of a run (for every part of a list of queries); prints the plans (-ve)
    and returns them as text (-se).

    It runs outside the timed section. It is not run after an error other than a timeout: a failed statement
    typically aborts the transaction, but a timeout is the case where the plan is most useful, and the connections
    run in autocommit mode.

    :param connection: Open connection
    :param queryString: The query, or a list of queries
    :param explainTemplates: Templates with the placeholder ``{query}``
    :param workername: Prefix of the output
    :param output: Output options
    :param store: Return the plans as text
    :param afterTimeout: The query ran into the timeout
    :param timeout: Limit per EXPLAIN in whole seconds, 0 for no limit
    :return: Text of the plans and of failed EXPLAINs, if stored
    """
    explainText = ""
    if afterTimeout and store:
        explainText += "(EXPLAIN captured after a query timeout)\n"
    for queryPart in (queryString if isinstance(queryString, list) else [queryString]):
        for explainTemplate in explainTemplates:
            try:
                explainQuery = explainTemplate.format(query=queryPart)
                connection.openCursor()
                connection.executeQuery(explainQuery, timeout)
                explainData = connection.fetchResult()
                if output.explain:
                    print(workername+"EXPLAIN: "+explainQuery)
                    for row in explainData:
                        print(workername+"EXPLAIN result: "+" | ".join(explain_value_to_text(v) for v in row))
                if store:
                    rows = "\n".join(" | ".join(explain_value_to_text(v) for v in row) for row in explainData)
                    explainText += f"EXPLAIN: {explainQuery}\n{rows}\n"
            except Exception as explainException:  # noqa: BLE001
                if output.explain:
                    print(workername+"EXPLAIN failed: "+str(explainException))
                if store:
                    explainText += f"EXPLAIN failed: {explainException}\n"
            finally:
                connection.closeCursor()
    return explainText


class singleResultInput:
    """
    Class for collecting info about a benchmark run
    """
    def __init__(self, numRun, data, columnnames, queryConfig):
        self.numRun = numRun
        self.data = data
        self.columnnames = columnnames
        self.queryConfig = queryConfig



def singleResult(connectiondata, inputConfig, numRuns, connectionname, numQuery, path=None):
    """
    Function for treating result sets

    :param connectiondata: Data about the connection, dict format
    :param inputConfig: Data containing info about the benchmark run
    :param numRun: Number of benchmark run
    :param connectionname: Name of the connection
    :param numQuery: Number of the query, 1...
    :param path: Result path, for optional storing received data
    :return: returns object of class singleRunOutput
    """
    logger.debug(f"Processing result sets of {len(numRuns)} runs for query {numQuery}")
    # init list of results
    results = []
    # info about dbms
    tools.dbms(connectiondata)
    # perform runs for this connection
    for numRun in numRuns:
        workername = f"numRun {numRun+1:d}: "
        query = tools.query(inputConfig[numRun].queryConfig)
        error = ""
        try:
            # transfer
            data = inputConfig[numRun].data
            columnnames = inputConfig[numRun].columnnames
            size = 0
            if query.result:
                data = [[str(item).strip() for item in sublist] for sublist in data]
                precision = query.restrict_precision if query.restrict_precision is not None else 10
                if query.sorted and len(data) > 0:
                    logger.debug(workername+"Begin sorting")
                    data = [[tools.convert_to_rounded_float_2(item, int(precision)) for item in sublist] for sublist in data]
                    data = sorted(data, key=lambda sublist: tools.sort_key_rounded(sublist, precision))
                    logger.debug(workername+"Finished sorting")
                logger.debug(workername+"Size of processed result list retrieved: "+str(sys.getsizeof(data))+" bytes")
            # convert to dataframe
            df = pd.DataFrame.from_records(data=data, coerce_float=True)
            logger.debug(workername+f'Data {data}')
            logger.debug(workername+'DataFrame generated')
            if not df.empty:
                df.columns = columnnames
                size = int(df.memory_usage(index=True, deep=True).sum())
            else:
                size = 0
            logger.debug(workername+f'DataFrame size: {str(size)}')
            # store result set for connection and query
            storeResultSet = query.storeResultSet
            if storeResultSet and numRun==0 and path is not None:
                if 'parquet' in query.storeResultSetFormat:
                    filename = path+"/query_"+str(numQuery)+"_resultset_"+connectionname+".parquet"
                    logger.debug(workername+"Store Parquet of result set to "+filename)
                    titles = columnnames[0] if len(columnnames) > 0 else []
                    resultsets.write_result_sets([[titles] + [list(row) for row in data]], filename)
                if 'csv' in query.storeResultSetFormat:
                    filename = path+"/query_"+str(numQuery)+"_resultset_"+connectionname+".csv"
                    logger.debug(workername+"Store csv of result set to "+filename)
                    with open(filename, "w", newline='\n') as f:
                        f.write(df.to_csv(index_label=False, index=False, lineterminator='\n'))
            # store (compressed) data for comparison
            if query.result == 'hash':
                # replace by hash information
                columnnames = [['hash']]
                data = columnnames + [[hashlib.sha224(pickle.dumps(data)).hexdigest()]]
                logger.debug(workername+"Compressed by hash")
            elif query.result == 'size':
                # replace by size information
                columnnames = [['size']]
                data = columnnames + [[size]]
                logger.debug(workername+"Compressed by size")
            else:
                data = columnnames + data
                logger.debug(workername+"Uncompressed")
            logger.debug(workername+"Size of sorted result list stored: "+str(sys.getsizeof(data))+" bytes")
        except Exception as e:
            logger.exception(workername+f'Caught an error: {str(e)}')
            error = f'{workername}: processing the result set failed ({type(e).__name__}): {e}'
            data = []
            size = 0
        finally:
            pass
        logger.debug(workername+'Done processing result')
        result = singleRunOutput()
        result.error = error
        result.data = data
        result.size = size
        results.append(result)
    return results



class benchmarker():
    """
    Class for running benchmarks
    """
    def __init__(self, result_path=None, working='query', batch=False, fixedQuery=None, fixedConnection=None, rename_connection='', rename_alias='', fixedAlias='', anonymize=False, unanonymize=[], numProcesses=None, seed=None, code=None, subfolder=None, stream_id=None, stream_shuffle=False, numStreams=1, output=None, query_template=None, reconnect_wait=300, default_parameters=None):  # noqa: B006, C901
        """
        Construct a new 'benchmarker' object.
        Allocated the reporters store (always called) and printer (if reports are to be generated).
        A result folder is created if not existing already.

        :param result_path: Path for storing result files. If None is given, a folder is created using time.
        :param working: Process benchmarks query-wise or connection-wise
        :param batch: Script is running in batch mode (more protocol-like output)
        :param fixedQuery: Number of only query to be benchmarked
        :param fixedConnection: Name of only connection to be benchmarked
        :param anonymize: Anonymize all dbms
        :param unanonymize: List of names of connections, which should not be anonymized despite of parameter anonymize
        :param numProcesses: Number of parallel client processes. Global setting, can be overwritten by connection or query
        :param numStreams: Number of parallel (independent) streams, i.e. instances of the benchmarker. Noted just for info here, has no effect
        :param seed: -
        :param code: Optional code for result folder
        :param reconnect_wait: Seconds to wait for the DBMS when a connection is broken after a failed query (e.g.
            the DBMS restarted); 0 does not reconnect
        :param default_parameters: Dict, parameters that hold for the complete workload, they win over those of
            queries.config; None uses the former, process-wide parameter.defaultParameters
        :return: returns nothing
        """
        # broken connections (#311): seconds to wait for the DBMS; connections whose last query failed, so their
        # connection is checked before the next query; connections whose DBMS did not come back in time
        self.reconnect_wait = float(reconnect_wait or 0)
        self.connection_suspect = set()
        self.connection_given_up = set()
        # what is printed and stored besides the measurements
        self.output = output if output is not None else OutputOptions()
        # settings that override those of every query (e.g. -pn, -sd, -dd); merged into queries.config when
        # it is read. tools.query.template is the former, process-wide way and is used if none is given.
        if query_template is None:
            query_template = tools.query.template
        self.query_template = copy.deepcopy(query_template) if query_template else None
        self.logger = logger
        if seed is not None:
            random.seed(int(seed))
        self.seed = seed                                    # stores random seed, used before each query parameter generator
        ## connection management:
        if numProcesses is not None:
            # we cannot handle a single connection if there are multiple processes
            singleConnection = False
            numProcesses = int(numProcesses)
        else:
            # default is 1 connection per stream
            singleConnection = True
        self.connectionmanagement = {'numProcesses': numProcesses, 'runsPerConnection': None, 'timeout': None, 'singleConnection': singleConnection, 'numStreams': numStreams}
        # set number of parallel client processes
        if self.connectionmanagement['numProcesses'] is None:
            self.connectionmanagement['numProcesses'] = 1#math.ceil(mp.cpu_count()/2) #If None, half of all available processes is taken
        if self.query_template is not None and 'numRun' in self.query_template:
            self.connectionmanagement['numRun'] = self.query_template['numRun'] # store global setting about number of runs per query for archive purposes
        # connection should be renamed (because of copy to subfolder and parallel processing)
        # also rename alias
        self.rename_connection = rename_connection
        self.rename_alias = rename_alias    # what alias is supposed to be renamed to
        self.fixedAlias = fixedAlias        # what alias is in connection file
        self.fixed_database = ""
        self.fixed_schema = ""
        # for connections staying active for all benchmarks
        self.activeConnections = []
        # number of stream, in particular for parallel streams
        # None = ignore this
        self.stream_id = stream_id
        self.stream_shuffle = stream_shuffle
        # there is no general pool
        self.pool = None
        # store number of cpu cores
        self.num_cpu = mp.cpu_count()
        # printer is first and fixed reporter
        self.reporter = [reporter.printer(self)]
        # store is fixed reporter and cannot be removed
        self.reporterStore = reporter.storer(self)
        # dict of dbms
        self.dbms = {}
        # list of queries
        self.queries = []
        # should benchmarks be overwritten
        self.overwrite = False
        # clear all possibly present benchmarks
        self.clearBenchmarks()
        # should result folder be created
        self.continuing = False
        # overwrite header of workload file
        self.workload = {}
        # parameters for the complete workload, see default_parameters()
        self.loaded_default_parameters = {}
        self.given_default_parameters = default_parameters
        # True: a query that is run again uses the parameters of the protocol, otherwise new ones if run query-wise
        self.keep_parameters = False
        # False: getConfig() only reads and leaves the config files of the result folder as they are
        self.store_config = True
        self.path = ""
        if result_path is None:
            if code is None:
                self.code = str(round(time.time()))
            else:
                self.code = str(int(code))
            self.path = self.code
            makedirs(self.path)
        else:
            if path.isdir(result_path):
                if path.isfile(result_path+'/queries.config') and path.isfile(result_path+'/connections.config'):
                    # result folder exists and contains results
                    self.code = path.basename(path.normpath(result_path))
                    self.path = result_path
                    if path.isfile(result_path+'/protocol.json'):
                        self.continuing = True
                else:
                    # result path is not a folder for existing results
                    if code is None:
                        self.code = str(round(time.time()))
                    else:
                        self.code = str(int(code))
                    self.path = result_path+"/"+self.code
                    if not path.isdir(self.path):
                        makedirs(self.path)
            else:
                self.logger.exception("Path does not exist: "+result_path)
        self.resultfolder_base = None
        self.resultfolder_subfolder = None
        if subfolder is not None:# and fixedConnection is not None:
            self.resultfolder_base = self.path
            self.resultfolder_subfolder = subfolder
            self.path = self.resultfolder_base+"/"+self.resultfolder_subfolder
            if not path.isdir(self.path):
                makedirs(self.path)
            """
            else:
                # TODO: 'name': 'MemSQL-5' replace by 'MemSQL-5-1' in connections.config? self.rename_connection
                client = 1
                while True:
                    self.resultfolder_base = self.path
                    self.resultfolder_subfolder = subfolder+'-'+str(client)
                    self.path = self.resultfolder_base+"/"+self.resultfolder_subfolder              
                    if not path.isdir(self.path):
                        makedirs(self.path)
                        break
                    else:
                        client = client + 1
            """
            if path.isfile(self.resultfolder_base+'/protocol.json'):
                # with the result set files it names
                resultsets.copy_protocol(self.resultfolder_base, self.path)
                self.continuing = True
        self.logger.debug(f"Results in folder {self.path}")
        # querywise or connectionwise
        self.working = working
        # batch mode, different output
        self.bBatch = batch
        # benchmark only fixed query or connection
        if fixedQuery is not None:
            fixedQuery = int(fixedQuery)
        self.fixedQuery = fixedQuery
        self.fixedConnection = fixedConnection
        # anonymize dbms
        self.anonymize = anonymize# True or False
        self.unanonymize = unanonymize# Name of connection
        # log times
        self.time_start = 0
        self.time_end = 0
    def clearBenchmarks(self):
        """
        Clears all benchmark related protocol data.
        Allocates a timer for execution and a timer for data transfer.

        :return: returns nothing
        """
        self.protocol = {'query':{}, 'connection':{}, 'total':{}, 'ordering':{}}
        self.timerExecution = tools.timer("execution")
        self.timerTransfer = tools.timer("datatransfer")
        self.timerConnect = tools.timer("connection")
        self.timerSession = tools.timer("session")
        self.timerSession.stackable = False
        self.timerSession.perRun = False
        self.timerRun = tools.timer("run")
        self.timerRun.stackable = False
        self.timers = [self.timerSession, self.timerRun, self.timerExecution, self.timerTransfer, self.timerConnect]
    def store_ordering(self, ordering):
        """
        Stores the order in which the queries are run in the protocol, under the stream id if there is one.

        :param ordering: List of query numbers
        """
        if self.stream_id is not None:
            self.protocol['ordering'][self.stream_id] = ordering
        else:
            self.protocol['ordering'] = ordering
    def init_random_seed(self, offset=0):
        """
        Seeds the random generator with the seed of the benchmarker (``-s``) plus an offset; nothing without a seed.

        :param offset: Added to the seed, e.g. the number of a query; None uses the seed alone
        """
        if self.seed is not None:
            if offset is not None:
                random.seed(int(self.seed) + int(offset))
            else:
                random.seed(int(self.seed))
    def getConfig(self,configfolder=None, connectionfile=None, queryfile=None):
        """
        Reads all queries and connections from given config files.
        It's possible to give a name of a folder instead.
        Filenames 'connections.config' and 'query.config' are assumed then.
        Both are stored in the result folder, unless the attribute ``store_config`` is False.

        :param configfolder: Name of the folder containing config files
        :param connectionfile: Name of the file containing connection data
        :param queryfile: Name of the file containing query data
        :return: returns nothing
        :raises ConfigFileNotFoundError: If one of the files does not exist
        """
        if connectionfile is None:
            connectionfile = 'connections.config'
        if queryfile is None:
            queryfile = 'queries.config'
        if configfolder is not None:
            self.getConnectionsFromFile(configfolder+'/'+connectionfile)
            self.getQueriesFromFile(configfolder+'/'+queryfile)
        else:
            self.getConnectionsFromFile(connectionfile)
            self.getQueriesFromFile(queryfile)
    def default_parameters(self):
        """
        Parameters that hold for the complete workload of this experiment, also if another experiment was loaded since.

        :return: Dict
        """
        if self.given_default_parameters is not None or parameter.of_other_experiment(self.path):
            return self.loaded_default_parameters
        return parameter.defaultParameters
    def getQueriesFromFile(self,filename=None):  # noqa: C901
        """
        Reads all queries from a given file in json format and stores them for further usage.
        The file is copied to the result folder if not there already, and stored again with the settings of the program;
        not if the attribute ``store_config`` is False.

        :param filename: Name of the file containing query data
        :return: returns nothing
        :raises ConfigFileNotFoundError: If the file does not exist
        """
        # If result folder exists: Read from there
        if path.isfile(self.path+'/queries.config'):
            filename = self.path+'/queries.config'
        # If nothing is given: Try to read from result folder
        if filename is None:
            filename = self.path+'/queries.config'
        if not path.isfile(filename):
            raise ConfigFileNotFoundError(f"Query file not found: {filename}")
        # If not read from result folder: Copy to result folder
        if not filename == self.path+'/queries.config' and self.store_config:
            copy_config_atomic(filename, self.path+'/queries.config')
        self.queryconfig = tools.parse_config(read_file(filename))
        # global setting in a class variable
        # overwrites parts of query file - header
        if len(self.workload) > 0:
            for k,v in self.workload.items():
                self.queryconfig[k] = v
        # overwrites parts of query file - queries
        if self.query_template is not None:
            for i,q in enumerate(self.queryconfig['queries']):
                self.queryconfig['queries'][i] = tools.joinDicts(q, self.query_template)
        self.queries = self.queryconfig["queries"].copy()
        # default for all queries is being 'active'
        for numQuery in range(len(self.queries)):
            if 'active' not in self.queries[numQuery]:
                self.queries[numQuery]['active'] = True
        if "name" not in self.queryconfig:
            self.queryconfig["name"] = "No name"
        if "intro" not in self.queryconfig:
            self.queryconfig["intro"] = ""
        if "factor" not in self.queryconfig:
            self.queryconfig["factor"] = "mean"
        if "connectionmanagement" in self.queryconfig:
            self.connectionmanagement = tools.joinDicts(self.connectionmanagement, self.queryconfig["connectionmanagement"])
        if "reporting" not in self.queryconfig:
            self.queryconfig["reporting"] = {'resultsetPerQuery': False, 'resultsetPerQueryConnection': False, 'queryparameter': False, 'rowsPerResultset': False}
        stored_parameters = self.queryconfig.get('defaultParameters', {})
        if self.given_default_parameters is None:
            self.loaded_default_parameters = parameter.LoadedParameters.of(self.path, stored_parameters)
            parameter.defaultParameters = self.loaded_default_parameters
        else:
            self.loaded_default_parameters = {**stored_parameters, **self.given_default_parameters}
        if 'defaultParameters' in self.queryconfig or len(self.loaded_default_parameters) > 0:
            self.queryconfig['defaultParameters'] = self.loaded_default_parameters
        self.queryconfig["connectionmanagement"] = self.connectionmanagement
        # store query config again, since it might have been changed
        if self.store_config:
            self.store_querydata()
        for numQuery in range(1, len(self.queries)+1):
            self.protocol['query'][str(numQuery)] = {'errors':{}, 'warnings':{}, 'durations':{}, 'duration':0.0, 'start':'', 'end':'', 'dataStorage': [], 'resultSets': {}, 'parameter': [], 'sizes': {}, 'starts': {}, 'ends': {}, 'runs': [], 'explain': {}}
    def cleanProtocol(self, numQuery):
        """
        Cleans the protocol for an existing query.
        This is helpful for rerunning a benchmark.

        :param numQuery: Number of query to benchmark
        :return: returns nothing
        """
        self.protocol['query'][str(numQuery)]['errors'] = {}
        self.protocol['query'][str(numQuery)]['dataStorage'] = []
        if not self.keep_parameters:
            self.protocol['query'][str(numQuery)]['parameter'] = []
    def getConnectionsFromFile(self,filename=None):
        """
        Reads all connection data from a given file in json format and stores them for further usage.
        The file is copied to the result folder if not there already; not if the attribute ``store_config`` is False.

        :param filename: Name of the file containing connection data
        :return: returns nothing
        :raises ConfigFileNotFoundError: If neither the file nor that of the result folder exists
        """
        # If result folder exists: Read from there
        # CHANGE: Do not force using default connection file if exists
        # If nothing is given: Try to read from result folder
        if filename is None:
            filename = self.path+'/connections.config'
        # set to default if connection file cannot be found
        if not path.isfile(filename):
            if not path.isfile(self.path+'/connections.config'):
                raise ConfigFileNotFoundError(f"Connection file not found: {filename}")
            filename = self.path+'/connections.config'
        # If not read from result folder: Copy to result folder
        if not os.path.abspath(filename) == os.path.abspath(self.path+'/connections.config'):
            if not self.store_config:
                self.logger.debug(f"read connection file {filename}")
            else:
                self.warn_about_replaced_connections(filename)
                copy_config_atomic(filename, self.path+'/connections.config')
                self.logger.debug("copied connection file {} to {}".format(filename, self.path+'/connections.config'))
                # 'name': 'MemSQL-5' replace by 'MemSQL-5-1' in connections.config? self.rename_connection
                if self.fixedConnection is not None and len(self.fixedConnection) > 0 and len(self.rename_connection) > 0:
                    connections = tools.parse_config(read_file(self.path+'/connections.config'))
                    tools.rename_connection(connections, self.fixedConnection, self.rename_connection,
                                            self.fixedAlias, self.rename_alias, self.fixed_database, self.fixed_schema)
                    if self.fixed_database:
                        self.logger.debug(f"Fixed database to {self.fixed_database}")
                    if self.fixed_schema:
                        self.logger.debug(f"Fixed schema to {self.fixed_schema}")
                    write_file_atomic(self.path+'/connections.config', tools.config_to_text(connections))
                    self.logger.debug(f"Renamed connection {self.fixedConnection} to {self.rename_connection}")
                    self.logger.debug(f"Renamed alias {self.fixedAlias} to {self.rename_alias}")
                    self.fixedConnection = self.rename_connection
                    filename = self.path+'/connections.config'
        # read from file
        self.connections = tools.parse_config(read_file(filename))
        # add all dbms
        num_anonymous = 0
        for c in self.connections:
            self.addConnection(c, num_anonymous)
            if self.dbms[c['name']].anonymous and not c.get('alias'):
                num_anonymous = num_anonymous + 1
    def addConnection(self, c, num_anonymous=0):
        """
        Adds a connection, or replaces the one of the same name.

        :param c: Dict, the configuration of the connection
        :param num_anonymous: Number of anonymous connections without alias so far, for the letter of the next one
        """
        anonymous = bool(self.anonymize) and c['name'] not in self.unanonymize
        connection = tools.dbms(c, anonymous, quiet=self.output.none, anonymous_name="DBMS "+chr(65+num_anonymous))
        if anonymous:
            # different DBMS may have the same alias
            used = {d.name for name, d in self.dbms.items() if name != c['name']}
            name, number = connection.name, 1
            while connection.name in used:
                number = number + 1
                connection.name = f'{name} ({number})'
            tools.dbms.anonymizer[c['name']] = connection.name
        self.dbms[c['name']] = connection
    def warn_about_replaced_connections(self, filename):
        """
        Logs a warning if the result folder has results of connections that a connection file, which is about to
        replace its own, does not have or has with another JDBC url. Other differences are ignored: a run adds
        information about the DBMS to the stored connections.

        :param filename: Name of the connection file
        """
        stored_filename = self.path+'/connections.config'
        if not self.continuing or not path.isfile(stored_filename):
            return
        given, stored = [{connection['name']: connection.get('JDBC', {}).get('url')
                          for connection in tools.parse_config(read_file(name))} for name in [filename, stored_filename]]
        replaced = sorted(name for name, url in stored.items() if name not in given or given[name] != url)
        if replaced:
            # the urls are not logged, they may contain passwords
            self.logger.warning(f"{filename} replaces the connections of the result folder {self.path}; "
                                f"missing or with another JDBC url: {', '.join(replaced)}")
    @property
    def anonymizer(self):
        """Dict, name of each connection to the name to show for it: the anonymized one, or the same if not anonymized."""
        return {name: connection.name for name, connection in self.dbms.items()}
    def store_connectiondata(self):
        """Writes the configuration of all connections, as the benchmarker holds it, to connections.config of the result folder."""
        connections_content = []
        for dbms in self.dbms.values():
            connections_content.append(dbms.connectiondata)
        write_file_atomic(self.path+'/connections.config', tools.config_to_text(connections_content))
    def store_querydata(self):
        """Writes the configuration of the workload to queries.config of the result folder."""
        write_file_atomic(self.path+'/queries.config', tools.config_to_text(self.queryconfig))
    def connectDBMSAll(self):
        """
        Connects to all dbms we have collected connection data of.

        :return: returns nothing
        """
        for c in sorted(self.dbms.keys()):
            self.connectDBMS(c)
    def disconnectDBMSAll(self):
        """
        Disconnects to all dbms we have connected to.

        :return: returns nothing
        """
        for c in self.dbms:
            self.disconnectDBMS(c)
    def connectDBMS(self, connectionname):
        """
        Connects to one single dbms.

        :param connectionname: Name of the connection we want to establish.
        :return: returns nothing
        """
        logger.info("Connecting to "+connectionname)
        self.dbms[connectionname].connect()
        logger.info("Connected to "+self.dbms[connectionname].connectiondata['name'])
    def disconnectDBMS(self, connectionname):
        """
        Disconnects from one single dbms.

        :param connectionname: Name of the connection we want to disconnect from.
        :return: returns nothing
        """
        self.logger.debug("Disconnect from "+connectionname)
        self.dbms[connectionname].disconnect()
    def removeInactiveConnectionsFromDataframe(self, dataframe):
        """
        Remove inactive dbms from dataframe.
        Connection names are expected in first column named 0.

        :param dataframe: Dataframe, first column containing names of connections
        :param benchmarker: Benchmarker object for access to config (check for active connections)
        :return: Cleaned dataframe
        """
        newdataframe = dataframe
        for index, row in dataframe.iterrows():
            if not self.dbms[row.iloc[0]].connectiondata['active']:
                newdataframe = newdataframe.drop([index], axis=0)
        newdataframe.reset_index(drop=True, inplace=True)
        return newdataframe
    def benchmarksToDataFrame(self, numQuery, timer):
        """
        Returns benchmarks of a given query and timer as a DataFrame (rows=dbms, cols=benchmark runs).

        :param numQuery: Number of query
        :param timer: Timer object
        :return: DataFrame of benchmark times
        """
        dataframe = timer.toDataFrame(numQuery)
        if dataframe.empty:
            return dataframe
        # remove inactive connections
        dataframe = self.removeInactiveConnectionsFromDataframe(dataframe)
        # drop rows of only 0
        dataframe = dataframe[(dataframe.T[1:] != 0).any()]
        # first column to index
        dataframe = dataframe.set_index(dataframe[0].map(self.anonymizer))
        dataframe.index.name = 'DBMS'
        # drop first column
        dataframe = dataframe.drop(columns=[0])
        return dataframe
    def statsToDataFrame(self, numQuery, timer):
        """
        Returns statistics of a given query and timer as a DataFrame (rows=dbms, cols=statisticd).

        :param numQuery: Number of query
        :param timer: Timer object
        :return: DataFrame of benchmark statistics
        """
        dataframe = timer.statsToDataFrame(numQuery)
        # remove inactive connections
        dataframe = self.removeInactiveConnectionsFromDataframe(dataframe)
        # add factor column
        dataframe = tools.dataframehelper.addFactor(dataframe, self.queryconfig['factor'], self.anonymizer)
        return dataframe
    def generateSortedTotalRanking(self):
        """
        Returns dataframe (rows=dbms, col=ranking) of total rankings (average ranking all queries and timers).

        :return: DataFrame of rankings
        """
        totalRank = {}
        numSuccessfulQueries = 0
        numActiveDBMS = len([d for i,d in self.dbms.items() if d.connectiondata['active']])
        for t in self.timers:
            for numQuery in range(1, len(self.queries)+1):
                if t.checkForSuccessfulBenchmarks(numQuery):
                    queryObject = tools.query(self.queries[numQuery-1])
                    # is timer active for this query?
                    if not queryObject.timer[t.name]['active']:
                        continue
                    if not queryObject.active:
                        continue
                    numSuccessfulQueries = numSuccessfulQueries + 1
                    # convert to DataFrame
                    dataframe = self.statsToDataFrame(numQuery, t)
                    # test if any rows left
                    if (dataframe[(dataframe.T[1:] != 0).any()]).empty:
                        continue
                    rank = {}
                    for c in self.dbms.keys():
                        if self.dbms[c].connectiondata['active']:
                            rank[self.dbms[c].getName()] = numActiveDBMS
                    i = 1
                    for name in dataframe.index:
                        rank[name] = i
                        i = i + 1
                    totalRank = dict(Counter(totalRank)+Counter(rank))
        # generate dict of ranks
        totalRank = {k: (v / numSuccessfulQueries) for k, v in totalRank.items()}
        # generate sorted dict of ranks
        sortedRank = sorted(totalRank.items(), reverse=True, key=lambda kv: kv[1])
        # convert to dataframe
        dataframe = pd.DataFrame.from_records(sortedRank)
        dataframe.columns = ['DBMS', 'Average Position']
        dataframe = dataframe.set_index('DBMS')
        return dataframe, numSuccessfulQueries
    def getQueryString(self, numQuery, connectionname=None, numRun=0):
        """
        Returns query string.
        This might depend on the number of benchmark run and on the connection.

        :param numQuery: Number of query
        :param connectionname: Name of connection
        :param numRun: Number of benchmark run
        :return: String of (SQL) query
        """
        q = self.queries[numQuery-1]
        query = tools.query(q)
        if len(query.queryList) > 0 and len(self.protocol['query'][str(numQuery)]['runs']) > 0:
            queryString = self.getQueryString(query.queryList[numRun % len(query.queryList)], connectionname, self.protocol['query'][str(numQuery)]['runs'][numRun])
            return queryString
        queryString = query.query
        # overwrite default query string with dialect
        if connectionname is not None and len(query.DBMS) > 0 and 'dialect' in self.dbms[connectionname].connectiondata:
            for c, q in query.DBMS.items():
                if self.dbms[connectionname].connectiondata['dialect'] == c:
                    queryString = q
        # overwrite default query string with variant matching the beginning of the name of connection (case-insensitive, bexhoma names are lowercase)
        if connectionname is not None and len(query.DBMS) > 0:
            for c, q in query.DBMS.items():
                if connectionname.lower().startswith(c.lower()):
                    queryString = q
        def parametrize(queryTemplate, numQuery, numRun):
            """
            The query template filled with the parameters of the run.

            The parameters of the run in the protocol get ``numRun``; default_parameters() are added and win
            over parameters of the same name.
            """
            params = self.protocol['query'][str(numQuery)]['parameter'][numRun]
            params['numRun'] = numRun
            params = tools.joinDicts(params, self.default_parameters())
            return queryTemplate.format(**params)
        # if query is given as a list of strings (create view, ..., drop view)
        if isinstance(queryString,list):
            queryPart = []
            for queryTemplate in queryString:
                if len(self.protocol['query'][str(numQuery)]['parameter']) > 0:
                    # parametrized
                    queryPart.append(parametrize(queryTemplate, numQuery, numRun))
                else:
                    # not parametrized
                    queryPart.append(queryTemplate)
            queryString = queryPart
        else:
            if len(self.protocol['query'][str(numQuery)]['parameter']) > 0:
                queryString = parametrize(queryString, numQuery, numRun)
        # it is a query template
        return queryString
    def getRandomRun(self, numQuery):#, connectionname, numRun=None):
        """
        A random number of a run of a query, from 0 to numRun - 1.

        :param numQuery: Number of the query, starting at 1
        :return: Number of the run
        """
        q = self.queries[numQuery-1]
        query = tools.query(q)
        numRun = math.floor(random.uniform(0,query.numRun))
        return numRun
    def configuredConnectionManagement(self, numQuery, connectionname):
        """
        Connection management of a query at a connection as it is configured.

        The settings of the benchmarker are overwritten by ``connectionmanagement`` of queries.config, then of the
        connection, then of the query.

        :param numQuery: Number of the query, starting at 1
        :param connectionname: Name of the connection
        :return: Dict with ``numProcesses``, ``runsPerConnection``, ``timeout``, ``singleConnection``
        """
        keys = ['numProcesses', 'runsPerConnection', 'timeout', 'singleConnection']
        configured = {key: self.connectionmanagement[key] for key in keys}
        for config in [self.queryconfig, self.dbms[connectionname].connectiondata, self.queries[numQuery-1]]:
            connectionmanagement = config.get('connectionmanagement', {})
            configured.update({key: connectionmanagement[key] for key in keys if key in connectionmanagement})
        return configured
    def getConnectionManager(self, numQuery, connectionname):
        """
        Connection management of a query at a connection as it takes effect, see configuredConnectionManagement().

        numProcesses 0 means 1, timeout 0 means no limit, runsPerConnection 0 means all runs of a client in one
        connection (numRun / numProcesses, rounded up). With singleConnection there is one client, and all runs use
        its connection, no matter what is configured (#365).

        :param numQuery: Number of the query, starting at 1
        :param connectionname: Name of the connection
        :return: Dict with ``numProcesses``, ``runsPerConnection``, ``timeout`` (None for no limit), ``singleConnection``
        """
        query = tools.query(self.queries[numQuery-1])
        configured = self.configuredConnectionManagement(numQuery, connectionname)
        numProcesses = configured['numProcesses'] or 1
        batchsize = configured['runsPerConnection']
        if configured['singleConnection']:
            numProcesses = 1
            batchsize = None
        # unless pickling of java objects is possible
        # we cannot have global connections
        return {'numProcesses': numProcesses, 'runsPerConnection': batchsize or math.ceil(query.numRun/numProcesses),
                'timeout': configured['timeout'] or None, 'singleConnection': configured['singleConnection']}
    def runSingleBenchmarkRun(self, numQuery, connectionname, numRun=0):
        """
        Runs a single benchmark run.
        This generates the actual query string and sends it to the connected dbms.

        :param numQuery: Number of query
        :param connectionname: Name of connection
        :param numRun: Number of benchmark run
        :return: String of (SQL) query
        """
        queryString = self.getQueryString(numQuery, connectionname=connectionname, numRun=numRun)
        inputConfig = [singleRunInput(0, queryString, self.queries[numQuery-1])]
        output = singleRun(self.dbms[connectionname].connectiondata, inputConfig, [0], connectionname, numQuery, None, BENCHMARKER_VERBOSE_QUERIES=self.output.queries, BENCHMARKER_VERBOSE_RESULTS=self.output.results, BENCHMARKER_VERBOSE_EXPLAIN=self.output.explain)
        return output[0]
    def runSingleBenchmarkRunMultiple(self, numQuery, connectionname, numRun=0, times=1):
        """
        Runs a single benchmark run multiple times.
        This generates the actual query string and sends it multiple times to the connected dbms.

        :param numQuery: Number of query
        :param connectionname: Name of connection
        :param numRun: Number of benchmark run
        :param times: Number of times the same query is sent
        :return: String of (SQL) query
        """
        output = [self.runSingleBenchmarkRun(numQuery, connectionname, numRun) for i in range(times)]
        l_connect, l_execute, l_transfer, l_error, l_data, l_size = self.flattenResult(output)
        result = singleRunOutput()
        result.durationConnect = l_connect
        result.durationExecute = l_execute
        result.durationTransfer = l_transfer
        result.error = l_error
        result.data = l_data
        result.size = l_size
        return result
    def flattenResult(self, lists):
        """
        Splits the outputs of runs into lists per kind; with ``-vs`` it prints number, min, max and mean of the times.

        :param lists: List of singleRunOutput
        :return: Tuple of lists: connection, execution and transfer times, errors, data, column names, sizes, EXPLAIN texts
        """
        l_connect = [l.durationConnect for l in lists]  # noqa: E741
        l_execute = [l.durationExecute for l in lists]  # noqa: E741
        l_transfer = [l.durationTransfer for l in lists]  # noqa: E741
        l_error = [l.error for l in lists]  # noqa: E741
        l_data = [l.data for l in lists]  # noqa: E741
        l_columnnames = [l.columnnames for l in lists]  # noqa: E741
        l_size = [l.size for l in lists]  # noqa: E741
        l_explain = [l.explain for l in lists]  # noqa: E741
        def output(l):  # noqa: E741
            """Prints number, minimum, maximum and mean of a list of numbers; runs without a value are left out."""
            # runs without a result after maxTime have no times (None)
            l = [x for x in l if x is not None]  # noqa: E741
            if len(l) == 0:
                logger.info('Num: 0')
                return
            logger.info('Num: '+str(len(l)))
            logger.info('Min: '+str(min(l)))
            logger.info('Max: '+str(max(l)))
            logger.info('Avg: '+str(sum(l)/len(l)))
        if self.output.statistics:
            logger.info("Connect:")
            output(l_connect)
            logger.info("Execute:")
            output(l_execute)
            logger.info("Transfer:")
            output(l_transfer)
            logger.info("Size:")
            output(l_size)
        return l_connect, l_execute, l_transfer, l_error, l_data, l_columnnames, l_size, l_explain
    def runBenchmark(self, numQuery, connectionname):  # noqa: C901
        """
        Performs a benchmark run (fixed query and connection) and stores results.
        This only happens if we haven't already benchmarked that pair or it is explicitly wished to rerun the benchmark.

        :param numQuery: Number of query to benchmark
        :param connectionname: Name of connection to benchmark
        :return: True if benchmark has been done, False if skipped
        """
        if not self.isBenchmarkWanted(numQuery, connectionname):
            return False
        self.logger.debug("Starting benchmarks of Q"+str(numQuery)+" at dbms "+connectionname)
        self.startBenchmarkingQuery(numQuery)
        c = connectionname
        protocol = self.protocol['query'][str(numQuery)]
        if not self.output.none:
            logger.info("Connection: "+connectionname)
        query = tools.query(self.queries[numQuery-1])
        settings = self.runSettings(numQuery, c, query)
        self.prepareProtocol(protocol, c)
        if not query.active or not self.dbms[c].connectiondata['active']:
            self.logger.info("Benchmarks of Q"+str(numQuery)+" at dbms "+connectionname+" is not active")
            # this stores empty values as placeholder - query list is a "list"
            self.skipTimers(numQuery, query, connectionname)
            self.stopBenchmarkingQuery(numQuery)
            return False
        # always reset parts of protocol
        protocol['resultSets'][c] = []
        protocol['errors'][c] = ""
        protocol['warnings'][c] = ""
        protocol.get('maxTime', {}).pop(c, None)
        if self.output.process:
            self.logger.info("runsPerConnection: "+str(settings.batchsize))
            self.logger.info("numBatches: "+str(settings.numBatches))
            self.logger.info("numProcesses: "+str(settings.numProcesses))
            self.logger.info("timeout: "+str(settings.timeout))
            self.logger.info("maxTime: "+str(query.maxTime))
            self.logger.info("singleConnection: "+str(settings.singleConnection))
        if settings.singleConnection:
            configured = self.configuredConnectionManagement(numQuery, c)['numProcesses'] or 1
            if configured > 1:
                self.logger.warning(f"numProcesses {configured} has no effect at {connectionname}, the runs are sent one after the other: set singleConnection to False for parallel clients")
            self.openGlobalConnections(connectionname, settings.numProcesses)
        # do we want to keep result sets? (because of mismatch)
        keepResultsets = False
        try:
            # start connecting
            self.timerExecution.startTimer(numQuery, query, connectionname)
            self.timerTransfer.startTimer(numQuery, query, connectionname)
            if settings.singleConnection and len(self.activeConnections):
                # we have a global connection
                self.timerConnect.skipTimer(numQuery, query, connectionname)
            elif not query.withConnect:
                # we do not benchmark connection time; the runs connect in their processes (#315: a connection
                # here would start a JVM in this process before it forks them)
                self.timerConnect.skipTimer(numQuery, query, connectionname)
            else:
                self.timerConnect.startTimer(numQuery, query, connectionname)
            # it is a query template
            bParametrized = len(protocol['parameter']) > 0 or len(protocol['runs']) > 0
            protocol['errors'][c] = []
            # prepare input data for processes: replace parameter in query template
            inputConfig = [singleRunInput(i, self.getQueryString(numQuery, c, i), self.queries[numQuery-1])
                           for i in range(query.numRun)]
            # before the start: a wait for the DBMS is in no time of the query
            self.waitForDBMS(numQuery, c, settings)
            start = default_timer()
            # store start time for query / connection
            protocol['starts'][c] = str(datetime.datetime.now())
            lists = self.sendQueries(numQuery, connectionname, query, inputConfig, settings)
            # store end time for query / connection
            end = default_timer()
            durationBenchmark = 1000.0*(end - start)
            protocol['ends'][c] = str(datetime.datetime.now())
            self.recordMaxTime(protocol, c, query, lists)
            l_connect, l_execute, l_transfer, l_error, l_data, l_columnnames, l_size, l_explain = self.flattenResult(lists)
            error = first_not_empty(l_error)
            if len(error):
                self.logger.info(error)
            protocol['explain'][c] = first_not_empty(l_explain)
            self.timerConnect.time_c = l_connect
            self.timerExecution.time_c = l_execute
            self.timerTransfer.time_c = l_transfer
            protocol['durations'][c] = durationBenchmark
            protocol['errors'][c] = error
            if any(result.connectionBroken for result in lists):
                self.connection_suspect.add(c)
            if not len(error):
                self.connection_given_up.discard(c)
            if query.storeData != False:  # noqa: E712
                l_data, l_size = self.processResultSets(numQuery, connectionname, query, l_data, l_columnnames)
            size = int(sum(l_size))
            if self.output.process:
                self.logger.info("Size of data storage: "+str(size))
            protocol['sizes'][c] = size
            # result set of query / connection
            # only for comparion
            # will be dropped if comparison is successful
            protocol['resultSets'][c] = l_data
            keepResultsets, data = self.compareResultSets(protocol, c, l_data, bParametrized)
            # TODO: why always store complete resultset for subfolders, even if there is none?
            if self.resultfolder_subfolder is not None and len(self.resultfolder_subfolder) > 0:
                filename = self.path+"/query_"+str(numQuery)+"_resultset_complete_"+connectionname+".parquet"
                if self.output.process:
                    self.logger.info("Store Parquet of complete result set to "+filename)
                resultsets.write_result_sets(data, filename)
        except Exception as e:
            self.logger.exception(f'Caught an error: {str(e)}')
            protocol['errors'][c] = f'ERROR ({type(e).__name__}) - {e}'
            self.connection_suspect.add(c)
            if isinstance(e, tools.DBMSNotReachable):
                # the next queries try once, without waiting again
                self.connection_given_up.add(c)
            # store end time for query / connection
            protocol['ends'][c] = str(datetime.datetime.now())
            # it failed before it started (e.g. the DBMS did not come back)
            protocol['starts'].setdefault(c, protocol['ends'][c])
            # benchmark is 0 due to error
            self.timerExecution.abortTimerRun()
            self.timerTransfer.abortTimerRun()
            if query.withConnect:
                # we do benchmark connection time, so we connect every run
                self.timerConnect.abortTimerRun()
            # this means ignore benchmark for this query/connection due to error
            self.timerExecution.cancelTimer()
            self.timerTransfer.cancelTimer()
            if query.withConnect:
                # we do benchmark connection time, so we connect every run
                self.timerConnect.cancelTimer()
        finally:
            self.timerExecution.finishTimer()
            self.timerTransfer.finishTimer()
            if query.withConnect and not (settings.singleConnection and len(self.activeConnections)):
                # we do benchmark connection time, so we connect every run
                self.timerConnect.finishTimer()
        if not keepResultsets:
            protocol['resultSets'][c] = []
        self.stopBenchmarkingQuery(numQuery)
        return True
    def isBenchmarkWanted(self, numQuery, connectionname):
        """
        Whether runBenchmark() runs a query at a connection: not if it has been done (unless it is overwritten and
        it is the fixed query and connection), and not if another query or connection is fixed.

        A benchmark that is not wanted and has not been done gets empty timers.

        :param numQuery: Number of the query, starting at 1
        :param connectionname: Name of the connection
        :return: True if the benchmark is run
        """
        other_is_fixed = (self.fixedQuery is not None and self.fixedQuery != numQuery) or \
                         (self.fixedConnection is not None and self.fixedConnection != connectionname)
        if self.timerExecution.checkForSuccessfulBenchmarks(numQuery, connectionname):
            # benchmark already done
            if not self.overwrite or other_is_fixed:
                self.logger.debug("Benchmarks of Q"+str(numQuery)+" at dbms "+connectionname+" already done")
                return False
            if not self.output.none:
                logger.info("Rerun benchmarks of Q"+str(numQuery)+" at dbms "+connectionname)
        elif other_is_fixed:
            # only run specific benchmark
            self.logger.debug("Benchmarks of Q"+str(numQuery)+" at dbms "+connectionname+" not wanted right now")
            self.skipTimers(numQuery, numQuery, connectionname)
            return False
        return True
    def skipTimers(self, numQuery, query, connectionname):
        """
        Stores empty values of the timers execution, transfer and connection as placeholders.

        :param numQuery: Number of the query, starting at 1
        :param query: tools.query of the query (or its number)
        :param connectionname: Name of the connection
        """
        self.timerExecution.skipTimer(numQuery, query, connectionname)
        self.timerTransfer.skipTimer(numQuery, query, connectionname)
        self.timerConnect.skipTimer(numQuery, query, connectionname)
    def runSettings(self, numQuery, c, query):
        """
        Connection management of a query at a connection for a run; sets the parameter STREAM.

        :param numQuery: Number of the query, starting at 1
        :param c: Name of the connection
        :param query: tools.query of the query
        :return: Namespace with numProcesses, batchsize (runs per connection), timeout, singleConnection, numBatches
        """
        connectionmanagement = self.getConnectionManager(numQuery, c)
        settings = SimpleNamespace(numProcesses=connectionmanagement['numProcesses'],
                                   batchsize=connectionmanagement['runsPerConnection'],
                                   timeout=connectionmanagement['timeout'],
                                   singleConnection=connectionmanagement['singleConnection'])
        if self.stream_id is not None:
            self.default_parameters()['STREAM'] = self.stream_id
        settings.numBatches = math.ceil(query.numRun/settings.batchsize)
        return settings
    @staticmethod
    def prepareProtocol(protocol, c):
        """
        Adds the entries of a connection to the protocol of a query, if they are missing.

        :param protocol: Protocol of the query
        :param c: Name of the connection
        """
        for part, empty in [('resultSets', []), ('errors', ""), ('warnings', ""), ('durations', 0.0), ('sizes', 0.0),
                            ('explain', "")]:
            if c not in protocol[part]:
                protocol[part][c] = copy.copy(empty)
    def waitForDBMS(self, numQuery, connectionname, settings):
        """
        Before a query, if the previous query at the connection had an error: if the connection is broken (e.g. the
        DBMS was restarted), connects again and waits for the DBMS up to reconnect_wait seconds (#311).

        Runs before the query starts, so the wait is in no time of the query, only in the time span of the stream.
        Each reconnect is recorded in the protocol (total, reconnects of the connection). Without singleConnection
        the runs open their own connections, and a probe connection in a process of its own waits for the DBMS.

        :param numQuery: Number of the query, starting at 1
        :param connectionname: Name of the connection
        :param settings: Settings of the run (runSettings())
        :raises tools.DBMSNotReachable: If the DBMS did not accept a connection in time
        """
        if self.reconnect_wait <= 0 or connectionname not in self.connection_suspect:
            return
        self.connection_suspect.discard(connectionname)
        # after the DBMS did not come back in time: one attempt only
        max_wait = 0 if connectionname in self.connection_given_up else self.reconnect_wait
        start = default_timer()
        try:
            if settings.singleConnection and len(self.activeConnections):
                broken = [connection for connection in self.activeConnections if not connection.isAlive()]
                waited = max([connection.reconnect(max_wait) for connection in broken], default=None)
            else:
                # spawned: a fork of this process can hang if it runs a JVM (#315)
                with mp.get_context('spawn').Pool(processes=1, initializer=init_worker_logging,
                                                  initargs=(worker_logging_level(),)) as pool:
                    try:
                        waited = pool.apply(wait_for_dbms, (self.dbms[connectionname].connectiondata, max_wait))
                    finally:
                        # the process ends by itself; terminate() at the end of 'with' does not end a JVM
                        pool.close()
                        pool.join()
        except tools.DBMSNotReachable as e:
            self.recordReconnect(numQuery, connectionname, default_timer() - start, str(e))
            raise
        if waited is not None:
            self.logger.info(f"Reconnected to {connectionname} before Q{numQuery} after {waited:.1f} s")
            self.recordReconnect(numQuery, connectionname, waited)
    def recordReconnect(self, numQuery, connectionname, waited, error=''):
        """
        Records a reconnect in the protocol: total, reconnects of the connection.

        :param numQuery: Number of the query before which it reconnected
        :param connectionname: Name of the connection
        :param waited: Seconds waited for the DBMS
        :param error: Why it failed, empty if it reconnected
        """
        total = self.protocol.setdefault('total', {}).setdefault(connectionname, {})
        total.setdefault('reconnects', []).append({'query': numQuery, 'time': str(datetime.datetime.now()),
                                                   'waited_s': round(waited, 3), 'error': error})
    def openGlobalConnections(self, connectionname, numProcesses):
        """
        Opens global connections (singleConnection) until there are numProcesses of them.

        :param connectionname: Name of the connection
        :param numProcesses: Number of global connections needed
        """
        if len(self.activeConnections) >= numProcesses:
            return
        self.logger.info(f"More active connections from {len(self.activeConnections)} to {numProcesses}")
        for i in range(len(self.activeConnections), numProcesses):
            self.activeConnections.append(tools.dbms(self.dbms[connectionname].connectiondata, quiet=self.output.none))
            self.logger.info("Establish global connection #"+str(i))
            self.activeConnections[i].connect()
    def sendQueries(self, numQuery, connectionname, query, inputConfig, settings):
        """
        Sends the runs of a query to a connection: by a pool of processes, or with singleConnection in this process
        over the global connections. After maxTime (counted from here, over all runs) no run is sent any more.

        :param numQuery: Number of the query, starting at 1
        :param connectionname: Name of the connection
        :param query: tools.query of the query
        :param inputConfig: List of singleRunInput, one per run
        :param settings: Settings of the run (runSettings())
        :return: List of singleRunOutput, one per run
        """
        connectiondata = self.dbms[connectionname].connectiondata
        runs = list(range(0, query.numRun))
        batchsize = settings.batchsize
        output = (self.output.queries, self.output.results, self.output.process, self.output.none, self.output.explain,
                  self.output.store_explain)
        deadline = None if query.maxTime is None else default_timer() + query.maxTime

        def args(i, activeConnections):
            """Arguments of singleRun() for the i-th batch of runs."""
            return (connectiondata, inputConfig, runs[i*batchsize:(i+1)*batchsize], connectionname, numQuery, self.path,
                    activeConnections, *output, settings.timeout, deadline)

        if not settings.singleConnection:
            if self.pool is not None:
                self.logger.info("POOL of query senders (global pool)")
                multiple_results = [self.pool.apply_async(singleRun, args(i, [])) for i in range(settings.numBatches)]
                workers = mp.active_children()
                lists = [wait_for_results(res, workers) for res in multiple_results]
                return [i for j in lists for i in j]
            with mp.Pool(processes=settings.numProcesses, initializer=init_worker_logging, initargs=(worker_logging_level(),)) as pool:
                self.logger.info(f"POOL of query senders (local pool starmap {settings.numProcesses} workers)")
                workers = mp.active_children()
                multiple_results = pool.starmap_async(singleRun, [args(i, []) for i in range(settings.numBatches)])
                lists = wait_for_results(multiple_results, workers)
                lists = [i for j in lists for i in j]
                pool.close()
                pool.join()
            return lists
        # no parallel processes because JVM does not parallize
        if self.output.process:
            self.logger.info(f"We have {len(self.activeConnections)} active connections")
        lists = []
        for i in range(settings.numBatches):
            lists.extend(singleRun(*args(i, self.activeConnections)))
        # we do not close connections per query but per workload
        return lists

    def recordMaxTime(self, protocol, c, query, lists):
        """
        Records in the protocol of a query that it reached its maxTime at a connection: the numbers of the runs that
        were stopped or skipped, and the error of the first stopped run.

        These runs are missing, not failed: they have no times and no error. If no run that is measured (i.e. without
        warmup and cooldown) finished, the query failed: it has an error and all its times are 0.

        :param protocol: Protocol of the query, changed
        :param c: Name of the connection
        :param query: tools.query of the query
        :param lists: List of singleRunOutput, one per run, changed
        """
        missing = [run for run in lists if run.stopped or run.skipped]
        if not missing:
            return
        stopped = [numRun for numRun, run in enumerate(lists, start=1) if run.stopped]
        skipped = [numRun for numRun, run in enumerate(lists, start=1) if run.skipped]
        error = first_not_empty([run.error for run in lists if run.stopped])
        protocol.setdefault('maxTime', {})[c] = {'maxTime': query.maxTime, 'stopped': stopped, 'skipped': skipped,
                                                 'error': error}
        self.logger.info(f"Reached maxTime={query.maxTime:g}s: {len(stopped)} runs stopped, {len(skipped)} runs skipped")
        for run in missing:
            run.error = ''
            run.durationConnect = run.durationExecute = run.durationTransfer = None
        if any(run not in missing and run.error == '' for run in lists[query.numRunBegin:query.numRunEnd]):
            return
        missing[0].error = f'maxTime of {query.maxTime:g} s reached before a measured run finished'
        if error:
            missing[0].error += f' ({error})'
        for run in lists:
            run.durationConnect = run.durationExecute = run.durationTransfer = 0

    def processResultSets(self, numQuery, connectionname, query, l_data, l_columnnames):
        """
        Processes the result sets of the runs (sorting, rounding, storing; singleResult()) one by one, and reports a
        run whose result set could not be processed like an error of the query, unless the query itself failed.

        :param numQuery: Number of the query, starting at 1
        :param connectionname: Name of the connection
        :param query: tools.query of the query
        :param l_data: Result sets of the runs
        :param l_columnnames: Column names of the runs
        :return: Processed result sets and their sizes
        """
        inputConfig = [singleResultInput(i, l_data[i], l_columnnames[i], self.queries[numQuery-1])
                       for i in range(query.numRun)]
        runs = list(range(0, query.numRun))
        batchsize_data = 1
        numBatches_data = math.ceil(query.numRun/batchsize_data)
        numProcesses_data = min(self.num_cpu, numBatches_data)
        connectiondata = self.dbms[connectionname].connectiondata
        protocol = self.protocol['query'][str(numQuery)]
        # the result set of the first run is stored in a file, unless there is none because of maxTime
        path_data = None if 0 in runs_without_result(protocol, connectionname) else self.path
        if numProcesses_data == 1:
            # single result set
            if self.output.process:
                self.logger.info(f"Process {query.numRun} runs in {numBatches_data} batches of size {batchsize_data} within this processes")
            lists = singleResult(connectiondata, inputConfig, runs[0:batchsize_data], connectionname, numQuery, path_data)
        else:
            # several result sets, processed sequentially
            if self.output.process:
                self.logger.info(f"Process {query.numRun} runs in {numBatches_data} batches of size {batchsize_data} within this processes sequentially")
            lists = []
            for i in range(numBatches_data):
                lists.extend(singleResult(connectiondata, inputConfig, runs[i*batchsize_data:(i+1)*batchsize_data], connectionname, numQuery, path_data))
        errors = protocol['errors']
        if len(errors[connectionname]) == 0:
            for result in lists:
                if len(result.error) > 0:
                    errors[connectionname] = result.error
                    self.logger.info(result.error)
                    break
        return [result.data for result in lists], [result.size for result in lists]
    def compareResultSets(self, protocol, c, l_data, bParametrized):
        """
        Compares the result sets of a connection: between its runs (if the query has no parameters) and with the
        stored result sets of the query; stores them if there are none yet. A difference is a warning. Runs without a
        result because of maxTime are left out.

        :param protocol: Protocol of the query
        :param c: Name of the connection
        :param l_data: Result sets of the runs
        :param bParametrized: The query has parameters, so each run has its own result set
        :return: Whether the result sets of the connection are kept (they differ), and the result sets to store
        """
        keepResultsets = False
        missing = runs_without_result(protocol, c)
        finished = [i for i in range(len(l_data)) if i not in missing]
        first = finished[0] if finished else 0
        if len(protocol['errors'][c]) == 0 and not bParametrized:
            # shall be constant for all runs
            for i in finished:
                if not l_data[i] == l_data[first]:
                    protocol['warnings'][c] = 'NumRun '+str(i+1)+': Received inconsistent result set'
                    self.logger.debug('Received differing result set')
                    keepResultsets = True
                    break
        if bParametrized:
            # own data store for each run
            dataIndex = len(l_data)
            data = l_data
        else:
            # all runs have same data store
            dataIndex = 1
            data = [l_data[first]]
        # store result set for query only
        # shall be the same for all connections
        if len(protocol['dataStorage']) < dataIndex:
            protocol['dataStorage'].extend(data)
            return keepResultsets, data
        if self.output.statistics:
            self.logger.info("NumRuns in Storage: "+str(len(protocol['dataStorage'])))
            self.logger.info("NumRuns received: "+str(len(l_data)))
        if len(protocol['errors'][c]) == 0:
            if self.output.statistics:
                logger.info("NumRuns to compare: "+str(dataIndex))
            missing_before = set().union(*(runs_without_result(protocol, other) for other in protocol.get('maxTime', {})
                                           if other != c))
            for i in range(dataIndex):
                if bParametrized and i in missing:
                    continue
                if len(protocol['dataStorage'][i]) == 0 and i in missing_before:
                    # the connection that stored the result sets has none of this run
                    protocol['dataStorage'][i] = data[i]
                    continue
                if not data[i] == protocol['dataStorage'][i]:
                    protocol['warnings'][c] = 'NumRun '+str(i+1)+': Received differing result set'
                    self.logger.debug('Received differing result set')
                    keepResultsets = True
                    break
        return keepResultsets, data
    def generateAllParameters(self, overwrite=False):
        """
        Draws the random parameters of every parametrized query, one set per run (parameter.generateParameters()).

        The random generator is seeded per query (init_random_seed()), so with a seed (``-s``) the parameters repeat.

        :param overwrite: Draw again even if the protocol holds parameters already
        """
        for numQuery in range(1, len(self.queries)+1):
            q = self.queries[numQuery-1]
            query = tools.query(q)
            self.logger.debug("generateAllParameters query={}, parameter={}, protocol={}".format(numQuery, query.parameter, self.protocol['query'][str(numQuery)]['parameter']))
            if len(query.parameter) > 0 and (overwrite or len(self.protocol['query'][str(numQuery)]['parameter']) == 0):
                self.init_random_seed(numQuery)
                params = parameter.generateParameters(query.parameter, query.numRun)
                self.protocol['query'][str(numQuery)]['parameter'] = params
    def startBenchmarkingQuery(self, numQuery):
        """
        Starts protocol for that specific query.
        Generates parameters.

        :param numQuery: Number of query to benchmark
        :return: returns nothing
        """
        if self.protocol['query'][str(numQuery)]['start'] == "":
            self.protocol['query'][str(numQuery)]['start'] = str(datetime.datetime.now())
        self.start_query = timer()
        q = self.queries[numQuery-1]
        query = tools.query(q)
        if len(query.parameter) > 0 and len(self.protocol['query'][str(numQuery)]['parameter']) == 0:
            self.logger.debug("generateParameters query={}, parameter={}, protocol={}".format(numQuery, query.parameter, self.protocol['query'][str(numQuery)]))
            self.init_random_seed(numQuery)
            params = parameter.generateParameters(query.parameter, query.numRun)
            self.protocol['query'][str(numQuery)]['parameter'] = params
        if len(query.queryList) > 0:
            numRunList = []
            for queryElement in range(query.numRun): # query.queryList:
                numRun = self.getRandomRun(query.queryList[queryElement % len(query.queryList)])#, connectionname)
                numRunList.append(numRun)
            self.protocol['query'][str(numQuery)]['runs'] = numRunList
        if not self.output.none:
            logger.info("Benchmarking Q"+str(numQuery)+': '+query.title)
    def stopBenchmarkingQuery(self, numQuery):
        """
        Writes collected data to protocol for that specific query.

        :param numQuery: Number of query to benchmark
        :return: returns nothing
        """
        end_query = timer()
        duration_query = end_query - self.start_query
        # add to protocol
        self.protocol['query'][str(numQuery)]['duration'] += 1000.0*duration_query
        self.protocol['query'][str(numQuery)]['end'] = str(datetime.datetime.now())
    def runBenchmarksQuery(self):  # noqa: C901
        """
        Performs querywise benchmark runs.
        Stores results and generates reports immediately after completion of a query (all connections, all runs).

        :return: returns nothing
        """
        # generate ordering
        ordered_list_of_queries = list(range(1, len(self.queries)+1))
        if self.stream_shuffle is not None and int(self.stream_shuffle) > 0:
            if not self.output.none:
                logger.info("User wants shuffling")
            if 'stream_ordering' in self.queryconfig and len(self.queryconfig['stream_ordering']) > 0 and self.stream_id is not None and int(self.stream_id) > 0:
                if not self.output.none:
                    logger.info("Query file provides shuffling")
                    logger.info(f"We are on stream {int(self.stream_id)}")
                ordered_list_of_queries = tools.stream_ordering(self.queryconfig['stream_ordering'], self.stream_id)
                if not self.output.none:
                    logger.info(f"Ordering: {ordered_list_of_queries}")
            else:
                if not self.output.none:
                    logger.info("We shuffle randomly")
                self.init_random_seed(self.stream_id)
                random.shuffle(ordered_list_of_queries)
                if not self.output.none:
                    logger.info(f"Ordering: {ordered_list_of_queries}")
        self.store_ordering(ordered_list_of_queries)
        # a dict of connections, each carrying a list of connections to the dbms
        connectionpool = dict()
        for numQuery in ordered_list_of_queries:
            if self.overwrite and not (self.fixedQuery is not None and self.fixedQuery != numQuery):# or (self.fixedConnection is not None and self.fixedConnection != connectionname):
                # rerun this query
                self.cleanProtocol(numQuery)
            for connectionname in sorted(self.dbms.keys()):
                # check if we need a global connection
                singleConnection = self.connectionmanagement['singleConnection'] # Default is (probably) True
                if 'connectionmanagement' in self.queryconfig:
                    connectionmanagement = self.queryconfig['connectionmanagement']
                    if('singleConnection' in connectionmanagement):# and connectionmanagement['timeout'] != 0):
                        singleConnection = connectionmanagement['singleConnection']
                if singleConnection:
                    if connectionname not in connectionpool:
                        connectionpool[connectionname] = []
                    # we assume all queries should share a connection
                    numProcesses = 1
                    i = len(connectionpool[connectionname])
                    if i == 0:
                        if (self.fixedQuery is not None and self.fixedQuery != numQuery) or (self.fixedConnection is not None and self.fixedConnection != connectionname):
                            continue
                        if not self.output.none:
                            logger.info(f"More active connections from {len(connectionpool[connectionname])} to {numProcesses} for {connectionname}")
                        connectionpool[connectionname].append(tools.dbms(self.dbms[connectionname].connectiondata, quiet=self.output.none))
                        if not self.output.none:
                            logger.info("Establish global connection #"+str(i))
                        connectionpool[connectionname][i].connect()
                    self.activeConnections = connectionpool[connectionname]
                # run benchmark, current query and connection
                bBenchmarkDoneForThisQuery = self.runBenchmark(numQuery, connectionname)
                # close global connection
                if singleConnection:
                    self.activeConnections = []
                # if benchmark has been done: store and generate reports
                if bBenchmarkDoneForThisQuery:
                    # store results
                    self.reporterStore.generate(numQuery, [self.timerExecution, self.timerTransfer, self.timerConnect])
                    if not self.bBatch:
                        # generate reports
                        for r in self.reporter:
                            r.init()
                            r.generate(numQuery, [self.timerExecution, self.timerTransfer, self.timerConnect])
        if len(connectionpool):
            # close all connections in pool
            for connectionname in connectionpool.keys():
                for i in range(len(connectionpool[connectionname])):
                    connectionpool[connectionname][i].disconnect()
    def runBenchmarksConnection(self):  # noqa: C901
        """
        Performs connectionwise benchmark runs.
        Stores results and generates reports immediately after completion of a query (all runs).

        :return: returns nothing
        """
        # generate ordering
        ordered_list_of_queries = list(range(1, len(self.queries)+1))
        if self.stream_shuffle is not None and int(self.stream_shuffle) > 0:
            if not self.output.none:
                logger.info("User wants shuffling")
            if 'stream_ordering' in self.queryconfig and len(self.queryconfig['stream_ordering']) > 0 and self.stream_id is not None and int(self.stream_id) > 0:
                if not self.output.none:
                    logger.info("Query file provides shuffling")
                    logger.info(f"We are on stream {int(self.stream_id)}")
                ordered_list_of_queries = tools.stream_ordering(self.queryconfig['stream_ordering'], self.stream_id)
                if not self.output.none:
                    logger.info(f"Ordering: {ordered_list_of_queries}")
            else:
                if not self.output.none:
                    logger.info("We shuffle randomly")
                self.init_random_seed(self.stream_id)
                random.shuffle(ordered_list_of_queries)
                if not self.output.none:
                    logger.info(f"Ordering: {ordered_list_of_queries}")
        self.store_ordering(ordered_list_of_queries)
        # work per connection
        for connectionname in sorted(self.dbms.keys()):
            # check if we need a global connection
            singleConnection = self.connectionmanagement['singleConnection'] # Default is (probably) True
            if 'connectionmanagement' in self.queryconfig:
                connectionmanagement = self.queryconfig['connectionmanagement']
                if('singleConnection' in connectionmanagement):# and connectionmanagement['timeout'] != 0):
                    singleConnection = connectionmanagement['singleConnection']
            if singleConnection:
                # we assume all queries should share a connection
                numProcesses = 1
                i = 0
                if (self.fixedConnection is not None and self.fixedConnection != connectionname):
                    continue
                if not self.output.none:
                    logger.info(f"More active connections from {len(self.activeConnections)} to {numProcesses} for {connectionname}")
                self.activeConnections.append(tools.dbms(self.dbms[connectionname].connectiondata, quiet=self.output.none))
                if not self.output.none:
                    logger.info("Establish global connection #"+str(i))
                self.activeConnections[i].connect()
            # work queries
            for numQuery in ordered_list_of_queries:
                bBenchmarkDone = self.runBenchmark(numQuery, connectionname)
                # if benchmark has been done: store and generate reports
                if bBenchmarkDone:
                    # store results
                    self.reporterStore.generate(numQuery, [self.timerExecution, self.timerTransfer, self.timerConnect])
                    if not self.bBatch:
                        # generate reports
                        for r in self.reporter:
                            r.init()
                            r.generate(numQuery, [self.timerExecution, self.timerTransfer, self.timerConnect])
            # close global connection
            if singleConnection:
                if not self.output.none:
                    logger.info(f"Closed connection for {connectionname}")
                self.activeConnections[i].disconnect()
                self.activeConnections = []
    def runBenchmarks(self):
        """
        Runs benchmarks or possibly reruns specific benchmarks.
        Generates reports.

        :return: returns nothing
        """
        # log time of starting benchmark
        time_now = str(datetime.datetime.now())
        time_now_int = int(datetime.datetime.timestamp(datetime.datetime.strptime(time_now,'%Y-%m-%d %H:%M:%S.%f')))
        self.time_start = time_now_int
        self.logger.debug("### Time start: "+str(self.time_start))
        if 'total' not in self.protocol:
            self.protocol['total'] = {}
        for connectionname in sorted(self.dbms.keys()):
            if connectionname not in self.protocol['total']:
                self.protocol['total'][connectionname] = {}
            self.protocol['total'][connectionname]['time_start'] = self.time_start
            # version that measured this connection; kept per connection when partial results are merged
            self.protocol['total'][connectionname]['dbmsbenchmarker_version'] = dbmsbenchmarker.__version__
        # clean evaluation dict
        evaluator.evaluator.evaluation = {}
        if self.working == 'query':
            self.runBenchmarksQuery()
        else:
            self.runBenchmarksConnection()
        # log time of ending benchmark
        time_now = str(datetime.datetime.now())
        time_now_int = int(datetime.datetime.timestamp(datetime.datetime.strptime(time_now,'%Y-%m-%d %H:%M:%S.%f')))
        self.time_end = time_now_int
        self.logger.debug("### Time end: "+str(self.time_end))
        for connectionname in sorted(self.dbms.keys()):
            self.protocol['total'][connectionname]['time_end'] = self.time_end
        if self.fixedConnection is None:
            if self.stream_id is None:
                print(f"DBMSBenchmarker duration: {self.time_end-self.time_start} [s]")
            else:
                print(f"DBMSBenchmarker duration stream {self.stream_id}: {self.time_end-self.time_start} [s]")
        else:
            if self.stream_id is None:
                print(f"DBMSBenchmarker duration of {self.fixedConnection}: {self.time_end-self.time_start} [s]")
            else:
                print(f"DBMSBenchmarker duration stream {self.stream_id} of {self.fixedConnection}: {self.time_end-self.time_start} [s]")
        # write protocol again
        self.reporterStore.writeProtocol()
        # store connection data again, it may have changed
        self.store_connectiondata()
        if self.bBatch:
            # generate reports at the end only
            self.generateReportsAll()
    def readResultfolder(self, silent=False, times=None):
        """
        Reads data of previous benchmark from folder.

        :param silent: No output of status
        :param times: Times of evaluationfiles.read_times() to use; None reads the CSV files
        :return: returns nothing
        """
        if not silent:
            logger.info("Read results")
        self.clearBenchmarks()
        # read from stored results
        self.logger.debug("Read from "+self.path)
        self.reporterStore.readProtocol(silent)
        for numQuery,q in enumerate(self.queries):
            query = tools.query(q)
            timers = [self.timerExecution, self.timerTransfer, self.timerConnect]
            if times is not None:
                for t in timers:
                    t.appendTimes(times.get((t.name, numQuery+1), {}), query)
                continue
            loaded = self.reporterStore.load(query, numQuery+1, timers)
            if not loaded:
                break
        # show finished benchmarks
        """
        for numQuery,q in enumerate(self.timerExecution.times):
            self.logger.debug("Q"+str(numQuery+1))
            numConnection = 1
            for c, v in q.items():
                self.logger.debug("C"+str(numConnection)+" "+c+"="+str(len(v))+" runs")
                numConnection = numConnection + 1
        """
    def readBenchmarks(self):
        """
        Reads data of previous benchmark from folder.
        Generates all reports.

        :return: returns nothing
        """
        self.readResultfolder()
        # generate reports
        self.generateReportsAll()
    def computeTimerRun(self):
        """
        Adds a timer for total time per run.

        :return: returns nothing
        """
        self.timerRun = tools.timer("run")
        self.timerRun.stackable = False
        for q,t in enumerate(self.timerExecution.times):
            query = tools.query(self.queries[q])
            self.timerRun.times.append({})
            self.timerRun.stats.append({})
            for c in t:
                l = self.timerExecution.times[q][c]  # noqa: E741
                def addition_no_null(x,y):
                    """x + y, None if one of them is None."""
                    return x+y if x is not None and y is not None else None
                if c in self.timerTransfer.times[q]:
                    l = list(map(addition_no_null, l, self.timerTransfer.times[q][c]))  # noqa: E741
                if c in self.timerConnect.times[q]:
                    l = list(map(addition_no_null, l, self.timerConnect.times[q][c]))  # noqa: E741
                self.timerRun.times[q][c] = l
                self.timerRun.stats[q][c] = self.timerRun.getStats(l[query.numRunBegin:query.numRunEnd])
        self.timers = [self.timerSession, self.timerRun, self.timerExecution, self.timerTransfer, self.timerConnect]
    def computeTimerSession(self):
        """
        Adds a timer for total time per run.

        :return: returns nothing
        """
        self.timerSession = tools.timer("session")
        self.timerSession.stackable = False
        self.timerSession.perRun = False
        for q,t in enumerate(self.timerExecution.times):
            query = tools.query(self.queries[q])
            self.timerSession.times.append({})
            self.timerSession.stats.append({})
            for c in t:
                def addition_no_null(x,y):
                    """x + y, None if one of them is None."""
                    return x+y if x is not None and y is not None else None
                l = self.timerExecution.times[q][c]  # noqa: E741
                if c in self.timerTransfer.times[q]:
                    l = list(map(addition_no_null, l, self.timerTransfer.times[q][c]))  # noqa: E741
                if c in self.timerConnect.times[q]:
                    l = list(map(addition_no_null, l, self.timerConnect.times[q][c]))  # noqa: E741
                connectionmanagement = self.getConnectionManager(q+1, c)
                batchsize = connectionmanagement['runsPerConnection']#self.runsPerConnection
                numBatches = math.ceil(query.numRun/batchsize)
                singleConnection = connectionmanagement['singleConnection']
                if singleConnection:
                    batchsize = len(l)
                    numBatches = 1
                # aggregation changes number of results (warmup!)
                l_agg = [sum(filter(None,l[i*batchsize:(i+1)*batchsize])) for i in range(numBatches)]
                self.timerSession.times[q][c] = l_agg
                self.timerSession.stats[q][c] = self.timerSession.getStats(l_agg)
        self.timers = [self.timerSession, self.timerRun, self.timerExecution, self.timerTransfer, self.timerConnect]
    def generateReportsAll(self):
        """
        Generates all reports.

        :return: returns nothing
        """
        self.computeTimerRun()
        self.computeTimerSession()
        # forget and recompute hardware metrics
        monitor.metrics.m_avg = None
        for r in self.reporter:
            if not self.output.none:
                logger.info("Report "+type(r).__name__)
            r.generateAll(self.timers)#[self.timerExecution, self.timerTransfer, self.timerConnect])
    def check_selection(self):
        """
        Checks the only query and the only connection to run.

        :raises ArgumentError: If one of them is given and does not exist
        """
        for what, value, allowed in [('query', self.fixedQuery, range(1, len(self.queries)+1)),
                                     ('connection', self.fixedConnection, self.dbms)]:
            if value is not None and value not in allowed:
                raise ArgumentError(f"Unknown {what} {value!r}, there are: {', '.join(str(a) for a in allowed) or 'none'}")
    def forget_parameters(self):
        """
        Removes the random parameters of the queries to run from the protocol, so that new ones are drawn, and the
        result sets the connections are compared with, since they belong to these parameters.
        """
        for number in range(1, len(self.queries)+1) if self.fixedQuery is None else [self.fixedQuery]:
            query = self.protocol['query'].get(str(number), {})
            if query.get('parameter'):
                query.update(parameter=[], dataStorage=[])
    def continueBenchmarks(self, overwrite=False, recreate_parameter=None):
        """
        Reads data of previous benchmark from folder.
        Continues performing missing benchmarks, if not all queries were treated completely.

        :param overwrite: True if existing benchmarks should be overwritten
        :return: returns nothing
        """
        logger.info("Continue Benchmarks")
        self.overwrite = overwrite
        self.readResultfolder()
        # (Re)create all parameters?
        if recreate_parameter is not None and int(recreate_parameter) == 1:
            logger.info("(Re)create all parameters")
            self.generateAllParameters(overwrite)
        self.runBenchmarks()
    def getResultSetCSV(self, query, connection):
        """
        Result set of the first run of a query at a connection, stored as CSV (``store`` includes ``csv``).

        :param query: Number of the query, starting at 1
        :param connection: Name of the connection
        :return: DataFrame; None (and a logged warning) if there is no file
        """
        filename=self.path+"/query_"+str(query)+"_resultset_"+connection+".csv"
        if not os.path.isfile(filename):
            logger.warning(f"No result found: {filename}")
            return None
        return pd.read_csv(filename)
    def getResultSetDF(self, query, connection):
        """
        Result set of the first run of a query at a connection, stored as Parquet (``store`` includes ``parquet``).

        :param query: Number of the query, starting at 1
        :param connection: Name of the connection
        :return: DataFrame, the titles as column names; None (and a logged warning) if there is no file
        """
        filename=self.path+"/query_"+str(query)+"_resultset_"+connection+".parquet"
        if not os.path.isfile(filename):
            logger.warning(f"No result found: {filename}")
            return None
        return resultsets.result_set_as_frame(filename)
    def getBenchmarks(self, query):
        """
        Execution times of a query, see getBenchmarksCSV().

        :param query: Number of the query, starting at 1
        :return: DataFrame in ms, one row per connection, one column per run
        """
        return self.getBenchmarksCSV(query, timer="execution")
    def getBenchmarksCSV(self, query, timer="execution"):
        """
        Times of a timer of a query from its CSV file in the result folder.

        :param query: Number of the query, starting at 1
        :param timer: Name of the timer, e.g. ``execution``
        :return: DataFrame in ms, one row per connection, one column per run
        """
        filename=self.path+"/query_"+str(query)+"_"+timer+".csv"
        df = pd.read_csv(filename)
        df_t = df.transpose()
        return df_t
    def getStatistics(self, query):
        """
        Statistics of the execution times of a query, see getBenchmarks() and evaluator.addStatistics()
        (a run in which a connection has no time is left out).

        :param query: Number of the query, starting at 1
        :return: DataFrame, one row per connection, one column per statistic
        """
        return evaluator.addStatistics(self.getBenchmarks(query), drop_measures=True)
    def listQueriesSuccess(self):
        """Numbers of the queries that all connections ran successfully (timer execution), starting at 1."""
        # find position of execution timer
        e = [i for i,t in enumerate(self.timers) if t.name=="execution"]
        # list of active queries for timer e[0] = execution
        qs = tools.findSuccessfulQueriesAllDBMS(self, None, self.timers)[e[0]]
        # index +1 for public addressing
        qs = [q+1 for q in qs]
        return qs
    def listQueries(self):
        """Numbers of the active queries, starting at 1."""
        qs = [i for i,q in enumerate(self.queries) if 'active' in q and q['active']]
        # index +1 for public addressing
        qs = [q+1 for q in qs]
        return qs
    def listConnections(self):
        """Names of the active connections."""
        # list of active dbms
        cs = [i for i,q in self.dbms.items() if q.connectiondata['active']]
        return cs
    def getSumPerTimer(self):
        """
        Arithmetic mean over the successful queries of the mean time per timer and connection.

        :return: DataFrame (one row per connection, one column per timer) and its title
        """
        dataframe, title = tools.dataframehelper.sumPerTimer(self, numQuery=None, timer=self.timers)
        return dataframe, title
    def getProdPerTimer(self):
        """
        Geometric mean over the successful queries of the factors per timer and connection.

        :return: DataFrame (one row per connection, one column per timer) and its title
        """
        dataframe, title = tools.dataframehelper.multiplyPerTimer(self, numQuery=None, timer=self.timers)
        return dataframe, title
    def getTotalTime(self):
        """
        Total time of each query and connection, with a row ``Total`` of the sums.

        :return: DataFrame in ms and its title
        """
        dataframe, title = tools.dataframehelper.totalTimes(self)
        dataframe.loc['Total']= dataframe.sum()
        return dataframe, title
    def getError(self, query, connection=None):
        """
        Error messages of a query.

        :param query: Number of the query, starting at 1
        :param connection: Name of a connection; None for all
        :return: Message of the connection, or dict, connection name to message ('' if none)
        """
        if connection is None:
            return self.protocol['query'][str(query)]['errors']
        return self.protocol['query'][str(query)]['errors'][connection]
    def getWarning(self, query, connection=None):
        """
        Warnings of a query, e.g. a result set that differs from that of the other connections.

        :param query: Number of the query, starting at 1
        :param connection: Name of a connection; None for all
        :return: Warning of the connection, or dict, connection name to warning ('' if none)
        """
        if connection is None:
            return self.protocol['query'][str(query)]['warnings']
        return self.protocol['query'][str(query)]['warnings'][connection]
    def getExplain(self, query, connection=None):
        """
        Query plans (EXPLAIN) of a query; only collected with ``-se``.

        :param query: Number of the query, starting at 1
        :param connection: Name of a connection; None for all
        :return: Plan of the connection, or dict, connection name to plan ('' if none)
        """
        if connection is None:
            return self.protocol['query'][str(query)]['explain']
        return self.protocol['query'][str(query)]['explain'][connection]
    def printErrors(self):
        """Prints the error messages of every active query."""
        for numQuery in range(1, len(self.queries)+1):
            queryObject = tools.query(self.queries[numQuery-1])
            if not queryObject.active:
                continue
            print("Q"+str(numQuery))
            print(self.getError(numQuery))
    def printWarnings(self):
        """Prints the warnings of every active query."""
        for numQuery in range(1, len(self.queries)+1):
            queryObject = tools.query(self.queries[numQuery-1])
            if not queryObject.active:
                continue
            print("Q"+str(numQuery))
            print(self.getWarning(numQuery))
    def printDataStorageSizes(self):
        """Prints the size in memory of the stored result sets of every active query."""
        for numQuery in range(1, len(self.queries)+1):
            queryObject = tools.query(self.queries[numQuery-1])
            if not queryObject.active:
                continue
            print("Q"+str(numQuery))
            print(str(sys.getsizeof(self.protocol['query'][str(numQuery)]['dataStorage']))+" bytes")
    def readDataStorage(self, query, numRun=0):
        """
        Stored result set of a query and run, the reference the received result sets are compared with.

        :param query: Number of the query, starting at 1
        :param numRun: Number of the run, starting at 0
        :return: DataFrame, the first stored row as column names; empty if there is none
        """
        if str(query) in self.protocol['query'] and len(self.protocol['query'][str(query)]['dataStorage']) > numRun:
            df = pd.DataFrame(self.protocol['query'][str(query)]['dataStorage'][numRun])
            if not df.empty:
                # set column names
                df.columns = df.iloc[0]
                # remove first row
                df = df[1:]
        else:
            df = pd.DataFrame()
        return df
    def readResultSet(self, query, connection, numRun=0):
        """
        Result set a connection received for a query and run; kept only if it differs between runs or from the stored one.

        :param query: Number of the query, starting at 1
        :param connection: Name of the connection
        :param numRun: Number of the run, starting at 0
        :return: DataFrame, the first row as column names
        """
        df = pd.DataFrame(self.protocol['query'][str(query)]['resultSets'][connection][numRun])
        # set column names
        df.columns = df.iloc[0]
        # remove first row
        df = df[1:]
        return df
    def readResultSetDict(self, query):
        """
        Kept result sets of a query, see readResultSet().

        :param query: Number of the query, starting at 1
        :return: Dict, connection name to list of result sets per run
        """
        return self.protocol['query'][str(query)]['resultSets']
    def getQueryObject(self, query):
        """
        The query as a tools.query object, with defaults for missing settings.

        :param query: Number of the query, starting at 1
        :return: tools.query
        """
        return tools.query(self.queries[query-1])
    def runIsolatedQueryMultiple(self, connectionname, queryString, times=1):
        """
        Runs a query text several times at a connection, outside the workload (see runIsolatedQuery()).

        :param connectionname: Name of the connection
        :param queryString: Query text
        :param times: Number of runs
        :return: singleRunOutput whose attributes are lists with one entry per run: durationConnect,
            durationExecute, durationTransfer, error, data (rows of values as text), columnnames, size, explain
        """
        output = [self.runIsolatedQuery(connectionname, queryString) for i in range(times)]
        l_connect, l_execute, l_transfer, l_error, l_data, l_columnnames, l_size, l_explain = self.flattenResult(output)
        result = singleRunOutput()
        result.durationConnect = l_connect
        result.durationExecute = l_execute
        result.durationTransfer = l_transfer
        result.error = l_error
        result.data = l_data
        result.columnnames = l_columnnames
        result.size = l_size
        result.explain = l_explain
        return result
    def runIsolatedQuery(self, connectionname, queryString):
        """
        Runs a query text once at a connection, outside the workload; times connection, execution and transfer and fetches
        the result.

        :param connectionname: Name of the connection
        :param queryString: Query text
        :return: singleRunOutput
        """
        query = {
            'numRun': 1,
            'withData': True,
            'query': queryString,
            'timer':
            {
                'datatransfer':
                {
                    'active': True,
                    'sorted': True,
                    'compare': 'result',
                    'store': 'parquet',
                    'precision': 4,
                },
                'connection':
                {
                    'active': True,
                }
            }
        }
        input = singleRunInput(numRun=0, queryString=queryString, queryConfig=query)  # noqa: A001
        output = singleRun(connectiondata=self.dbms[connectionname].connectiondata,
            inputConfig=[input],
            numRuns=[0],
            connectionname=connectionname,
            numQuery=0,
            path=None,
            BENCHMARKER_VERBOSE_QUERIES=self.output.queries,
            BENCHMARKER_VERBOSE_RESULTS=self.output.results,
            BENCHMARKER_VERBOSE_PROCESS=self.output.process,
            BENCHMARKER_VERBOSE_NONE=self.output.none,
            BENCHMARKER_VERBOSE_EXPLAIN=self.output.explain)
        output = output[0]
        return output
    def runAndStoreIsolatedQuery(self, connectionname, queryString, queryName=None):
        """
        Runs a query text once (runIsolatedQuery()), prints its result and, with a name, stores it as
        ``query_resultset_<connection>_<name>.parquet`` in the result folder.

        :param connectionname: Name of the connection
        :param queryString: Query text
        :param queryName: Name for the file; None stores nothing
        :return: DataFrame of the result
        """
        print(connectionname)
        output = self.runIsolatedQuery(connectionname, queryString)
        df = tools.dataframehelper.resultsetToDataFrame(output.data)
        print(df)
        if queryName is not None:
            filename = self.path+"/query_resultset_"+connectionname+"_"+queryName+".parquet"
            logger.info("Store Parquet of result set to "+filename)
            resultsets.write_result_sets([output.data], filename)
        return df
    def getIsolatedResultset(self, connectionname, queryName):
        """
        Result of a query stored by runAndStoreIsolatedQuery().

        :param connectionname: Name of the connection
        :param queryName: Name given when storing
        :return: DataFrame
        """
        filename = self.path+"/query_resultset_"+connectionname+"_"+queryName+".parquet"
        return tools.dataframehelper.resultsetToDataFrame(resultsets.read_result_sets(filename)[0])
    def getParameterDF(self, numQuery):
        """
        Parameters a randomized query used in each run.

        :param numQuery: Number of the query, starting at 1
        :return: DataFrame, one row per run (starting at 1): one column per parameter, and ``numRun``
        """
        listParameter = self.protocol['query'][str(numQuery)]['parameter']
        dataframeParameter = pd.DataFrame.from_records(listParameter)
        dataframeParameter.index=range(1,len(listParameter)+1)
        return dataframeParameter




class inspector(benchmarker):
    """
    Class for inspecting done benchmarks. It writes nothing to the result folder.

    :param read: Read the results; False leaves this to a later call of readResultfolder()
    :param options: Further arguments of the benchmarker: unanonymize, default_parameters
    :raises ConfigFileNotFoundError: If the result folder does not have its config files
    """
    def __init__(self, result_path, code, anonymize=False, silent=False, read=True, **options):
        path = (result_path+"/"+str(code)).replace("//", "/")
        for name in ['connections.config', 'queries.config']:
            # otherwise the benchmarker would create a new result folder
            if not os.path.isfile(path+'/'+name):
                raise ConfigFileNotFoundError(f"No experiment to inspect, file not found: {path}/{name}")
        # an inspector reads a result folder as it is: no query template, and no config files of the working directory
        benchmarker.__init__(self,result_path=path, anonymize=anonymize, query_template={}, **options)
        self.store_config = False
        self.getConfig(self.path)
        if read:
            self.readResultfolder(silent=silent)
        if not silent:
            logger.info("Connections:")
            for c in self.connections:
                logger.info(c['name'])
            logger.info("Queries:")
            for i,q in enumerate(self.queries):
                if 'active' in q and q['active']:
                    logger.info(str(i)+": Q"+str(i+1)+" = "+q['title'])





def logging_level_of_command_line(args):
    """
    Log level of a command line run: DEBUG with -d (--debug), ERROR with -vn (--verbose-none), INFO otherwise.

    :param args: Parsed options, with ``debug`` and ``verbose_none``
    :return: Level of the logging module
    """
    if getattr(args, 'debug', False):
        return logging.DEBUG
    if getattr(args, 'verbose_none', False):
        return logging.ERROR
    return logging.INFO


def worker_logging_level():
    """
    Level for the logging of worker processes: that of the root logger, if this process configured logging.

    A process started by spawn (Windows, macOS, Python 3.14 on Linux) does not inherit the configuration.

    :return: Level of the root logger, or None if it has no handlers
    """
    root = logging.getLogger()
    return root.level if root.handlers else None


def init_worker_logging(level):
    """
    Initializer of worker processes: configures logging as in the parent process (see worker_logging_level()).
    A forked process keeps the configuration of the parent; then nothing changes.

    :param level: Level of the root logger of the parent, or None if the parent did not configure logging
    """
    if level is not None and not logging.getLogger().handlers:
        logging.basicConfig(level=level)


def query_template_from_args(args):
    """
    Settings of the command line that override those of every query: -pn (numRun), -sd (store result sets),
    -dd (discard result sets).

    :param args: Namespace with num_run, store_data, discard_data
    :return: Dict for benchmarker(query_template=...), None if no option is set
    :raises ConfigurationError: If -sd and -dd are both set
    """
    if args.discard_data and args.store_data is not None:
        raise ConfigurationError("--discard-data and --store-data cannot be used together")
    query_template = {}
    if int(args.num_run) > 0:
        query_template['numRun'] = int(args.num_run)
    if args.store_data is not None:
        query_template['timer'] = {'datatransfer': {'store': args.store_data}}
    if args.discard_data:
        # store: otherwise compare, sorted or precision of the query file still ask for storing result sets
        query_template['timer'] = {'datatransfer': {'active': False, 'store': False}}
    return query_template or None


def check_subfolder_options(args):
    """
    Checks the options of a run in a new subfolder (-cs), before anything is created.

    :param args: Command line options
    :raises ConfigurationError: If -cs is set without -sf, without -c (the connection is renamed for the subfolder) or
        without -r
    """
    if not args.copy_subfolder:
        return
    if not args.subfolder:
        raise ConfigurationError("--copy-subfolder needs the name of the subfolder. Hint: add --subfolder, or remove "
                                 "--copy-subfolder")
    if args.connection is None:
        raise ConfigurationError("--copy-subfolder needs a fixed connection, as the connection is renamed for the "
                                 "subfolder. Hint: add -c, or remove --copy-subfolder")
    if args.result_folder is None:
        raise ConfigurationError("--copy-subfolder needs an existing result folder or --parallel-processes")


def run_cli(parameter):
    """
    Runs, continues or reads an experiment as the command line asks for (scripts/cli.py parses the options).

    With -pp and -p N, the connections are run one after the other, each by N independent processes (streams)
    in subfolders of a new result folder, which is merged then (run_parallel_processes()).

    :param parameter: Dict of the command line options
    :return: The benchmarker of the experiment, or None after -pp without evaluation
    :raises ConfigurationError: If options contradict each other, or a config file does not exist
        (ConfigFileNotFoundError)
    :raises NoFreeSubfolderError: If all subfolders up to -ms are taken (-cs)
    :raises ResultFormatError: If the result folder has a format this version cannot read
    """
    args = SimpleNamespace(**parameter)
    # stops if the options contradict each other, before anything is created
    query_template = query_template_from_args(args)
    # logging is configured by the entry point (scripts/cli.py, see logging_level_of_command_line()), not here:
    # run_cli() may be called by a program that configured logging itself
    bBatch = True if args.debug else args.batch
    # what is printed and stored besides the measurements, for the benchmarker objects of this call only
    output = OutputOptions._from_args(args)
    if args.mode != 'read' and args.parallel_processes and args.numProcesses is not None:
        return run_parallel_processes(args, bBatch, output)
    subfolder = None
    rename_connection = ''
    rename_alias = ''
    if args.mode != 'read':
        check_subfolder_options(args)
        # sleep before going to work
        if int(args.sleep) > 0:
            logger.debug(f"Sleeping {int(args.sleep)} seconds before going to work")
            time.sleep(int(args.sleep))
        # make a copy of result folder
        if args.result_folder is not None and not path.isdir(args.result_folder):
            makedirs(args.result_folder)
            copy_config_atomic(args.config_folder+'/connections.config', args.result_folder+'/connections.config')
            copy_config_atomic(args.config_folder+'/queries.config', args.result_folder+'/queries.config')
        subfolder = args.subfolder
        if args.copy_subfolder and len(subfolder) > 0:
            subfolder, rename_connection, rename_alias = claim_subfolder(args)
        # sleep before going to work
        if args.start_time is not None:
            wait_until(args.start_time, verbose=not args.verbose_none)
    experiments = benchmarker(
        result_path=args.result_folder,
        working=args.working,
        batch=bBatch,
        subfolder=subfolder,
        fixedQuery=args.query,
        fixedConnection=args.connection,
        fixedAlias=args.connection_alias,
        rename_connection=rename_connection,
        rename_alias=rename_alias,
        numProcesses=args.numProcesses,
        numStreams=getattr(args, 'numStreams', 1),
        stream_id=args.stream_id,
        stream_shuffle=args.stream_shuffle,
        seed=args.seed,
        output=output,
        # settings that override those of every query, for the benchmarker of this call only
        query_template=query_template,
        reconnect_wait=getattr(args, 'reconnect_wait', 300))
    # overwrite parameters of workload header
    if len(args.workload_intro):
        experiments.workload['intro'] = args.workload_intro
    if len(args.workload_name):
        experiments.workload['name'] = args.workload_name
    # replace templates in url with fixed names?
    if args.fix_database:
        experiments.fixed_database = args.fix_database
        print(f"Replace database by {experiments.fixed_database}")
    if args.fix_schema:
        experiments.fixed_schema = args.fix_schema
        print(f"Replace schema by {experiments.fixed_schema}")
    read_config(experiments, args)
    run_mode(experiments, args)
    if args.metrics:
        # collect hardware metrics
        experiments.reporter.append(reporter.metricer(experiments))
        experiments.generateReportsAll()
    if args.metrics_per_stream:
        # collect hardware metrics
        experiments.reporter.append(reporter.metricer(experiments, per_stream=True))
        experiments.generateReportsAll()
    if args.generate_evaluation == 'yes':
        # generate evaluation cube
        experiments.overwrite = True
        skip_component_metrics = getattr(args, 'skip_component_metrics', False)
        # run_evaluation() builds the cube itself (evaluator.evaluator(..., force=True));
        # building it here too would just repeat the same generate()/load() cycle with
        # nothing in between consuming the first result.
        run_evaluation(experiments, True, skip_component_metrics=skip_component_metrics)
    elif args.generate_evaluation == 'basic':
        run_basic_evaluation(experiments, skip_component_metrics=getattr(args, 'skip_component_metrics', False))
    return experiments


def read_config(experiments, args):
    """
    Reads the config files the command line names (-f, -cf, -qf). An existing result folder uses its own config files
    unless others are given, not those of the working directory; a new subfolder uses those of its result folder.
    The mode read leaves the config files of the result folder as they are.

    :param experiments: Benchmarker of the experiment
    :param args: Command line options
    :raises ResultFormatError: If the benchmarks of a result folder with an unknown format are to be continued
    """
    connection_file, query_file = args.connection_file, args.query_file
    if args.mode == 'read':
        experiments.store_config = False
    elif experiments.continuing:
        # before the config files of the result folder are written
        formats.check_protocol_file(experiments.path)
    if args.config_folder is None:
        if connection_file == 'connections.config':
            connection_file = config_file_of_result_folder(experiments, connection_file)
        if query_file == 'queries.config':
            query_file = config_file_of_result_folder(experiments, query_file)
    experiments.getConfig(args.config_folder, connection_file, query_file)


def config_file_of_result_folder(experiments, name):
    """
    Finds a config file in the result folder of an experiment: in the subfolder if there is one, then in the folder.

    :param experiments: Benchmarker of the experiment
    :param name: Name of the config file
    :return: Path of the file, or the name alone (a file of the working directory) if a new result folder has none;
        an experiment that is only read never uses the working directory
    """
    for folder in [experiments.path, experiments.resultfolder_base]:
        if folder is not None and path.isfile(f'{folder}/{name}'):
            return f'{folder}/{name}'
    return name if experiments.store_config else f'{experiments.path}/{name}'


def run_mode(experiments, args):
    """
    Reads, runs or continues the benchmarks of an experiment (-mode); a run of an existing result folder continues
    it and overwrites its benchmarks.

    :param experiments: Benchmarker of the experiment, with its configuration
    :param args: Command line options
    """
    # None: benchmark.py, where the option has no effect
    recreate_parameters = getattr(args, 'recreate_parameters', None)
    if recreate_parameters is not None and args.mode != 'read':
        experiments.check_selection()
        experiments.keep_parameters = True
    if args.mode == 'read':
        experiments.readBenchmarks()
    elif args.mode == 'run':
        if experiments.continuing and recreate_parameters:
            experiments.overwrite = True
            experiments.readResultfolder()
            experiments.forget_parameters()
            experiments.runBenchmarks()
        elif experiments.continuing:
            experiments.continueBenchmarks(overwrite = True)
        else:
            experiments.runBenchmarks()
        stream = '' if args.stream_id is None else f' stream {args.stream_id}'
        connection = '' if args.connection is None else f' for {args.connection}'
        print(f'Experiment {experiments.code}{stream}{connection} has been finished')
    elif args.mode == 'continue':
        if experiments.continuing:
            experiments.continueBenchmarks(overwrite = False)
        else:
            print("Continue needs result folder")


def claim_subfolder(args):
    """
    Claims the first free subfolder <subfolder>-<client> of the result folder (-cs, -sf), starting at the stream id;
    several benchmarker pods may look for one at the same time, so they wait a random time between attempts.

    :param args: Command line options, checked by check_subfolder_options()
    :return: The subfolder, and the connection and its alias renamed with the number of the client
    :raises NoFreeSubfolderError: If there is no free subfolder up to -ms
    """
    client = int(args.stream_id) if args.stream_id is not None else 1
    while True:
        if args.max_subfolders is not None and client > int(args.max_subfolders):
            raise NoFreeSubfolderError(f"No free subfolder {args.subfolder}-<number> in {args.result_folder} up to "
                                       f"the maximum {args.max_subfolders}, nothing to do")
        resultpath = args.result_folder+'/'+args.subfolder+'-'+str(client)
        if not args.verbose_none:
            print(f"Checking if {resultpath} is suitable folder for free job number")
        if not path.isdir(resultpath):
            break
        client = client + 1
        waiting = random.randint(1, 10)
        if not args.verbose_none:
            print(f"Sleeping {waiting} seconds before checking for next free job number")
        time.sleep(waiting)
    if not args.verbose_none:
        print(f"{resultpath} is a suitable folder for free job number")
    makedirs(resultpath)
    rename_connection = args.connection+'-'+str(client)
    if not args.verbose_none:
        print(f"Rename connection {args.connection} to {rename_connection}")
    rename_alias = args.connection_alias+'-'+str(client)
    if not args.verbose_none:
        print(f"Rename alias {args.connection_alias} to {rename_alias}")
    return args.subfolder+'-'+str(client), rename_connection, rename_alias


def run_stream(options):
    """
    Runs one of several streams in a process of its own.

    :param options: Dict of the command line options
    """
    run_cli(options)


def run_parallel_processes(args, bBatch, output):
    """
    Runs every connection by -p independent processes (streams) at the same time, in subfolders of a new result
    folder, then merges the subfolders and evaluates the experiment if -e yes or basic.

    :param args: Command line options
    :param bBatch: Batch mode
    :param output: Output options
    :return: The benchmarker of the merged experiment if it is evaluated, otherwise None
    :raises ConfigurationError: If -ms allows fewer subfolders than there are processes
    """
    numProcesses = int(args.numProcesses)
    if args.max_subfolders is not None and int(args.max_subfolders) < numProcesses:
        raise ConfigurationError(f"--parallel-processes needs a subfolder for each of the {numProcesses} processes, "
                                 f"but --max-subfolders allows {args.max_subfolders} only")
    if not args.verbose_none:
        print(f"Start {numProcesses} independent processes")
    if getattr(args, 'experiment', None) is not None:
        # the command dbmsbenchmarker has created the experiment with its config files
        result_folder, code = path.split(args.result_folder)
    else:
        code = str(round(time.time()))
        # make a copy of result folder
        result_folder = './' if args.result_folder is None else args.result_folder
        makedirs(result_folder+"/"+code)
        copy_config_atomic(args.config_folder+'/connections.config', result_folder+"/"+code+'/connections.config')
        copy_config_atomic(args.config_folder+'/queries.config', result_folder+"/"+code+'/queries.config')
    if args.connection is not None:
        connections = [args.connection]
    else:
        with open(result_folder+"/"+code+'/connections.config') as connections_file:
            connections = [c['name'] for c in tools.parse_config(connections_file.read())]
        if not args.verbose_none:
            print(connections)
    command_args = vars(args).copy()
    for connection in connections:
        # each process is a run of one stream of this connection in its own subfolder, merged afterwards
        command_args.update(parallel_processes=False, numProcesses=None, numStreams=numProcesses,
                            result_folder=result_folder+"/"+code, copy_subfolder=True, subfolder=connection,
                            connection=connection, generate_evaluation='no')
        # the streams start together, a few seconds from now
        start_time = utc_now() + datetime.timedelta(seconds=max(5, numProcesses))
        command_args['start_time'] = start_time.strftime('%Y-%m-%d %H:%M:%S')
        stream_args = [dict(command_args, stream_id=i+1) for i in range(numProcesses)]
        # not mp.Pool: its processes are daemonic, so a stream could not start the processes that run its queries
        # without a single connection
        with ProcessPoolExecutor(max_workers=numProcesses, initializer=init_worker_logging,
                                 initargs=(worker_logging_level(),)) as pool:
            # list() raises the exception of a stream, if there is one
            list(pool.map(run_stream, stream_args))
    problems = tools.merge_partial_results(result_folder+"/", code, quiet=output.none)
    if problems:
        logger.error(f"{len(problems)} problem(s) when merging the result folder {code}")
    if args.generate_evaluation not in ('yes', 'basic'):
        return None
    experiments = benchmarker(
        result_path=result_folder,
        code=code,
        batch=bBatch,
        fixedQuery=args.query,
        fixedConnection=args.connection,
        fixedAlias=args.connection_alias,
        output=output,
    )
    # the merged connections, not those of a file in the working directory
    experiments.getConfig(experiments.path)
    experiments.readBenchmarks()
    if args.generate_evaluation == 'basic':
        run_basic_evaluation(experiments, skip_component_metrics=getattr(args, 'skip_component_metrics', False))
    else:
        run_evaluation(experiments, show_query_statistics=True)
    return experiments


def run_basic_evaluation(experiments, skip_component_metrics=False):
    """
    Computes the reduced evaluation of an experiment (evaluation.json without statistics) and prints no summary.

    :param experiments: Benchmarker of the experiment
    :param skip_component_metrics: Do not collect the monitoring metrics of the components, see evaluator
    """
    experiments.overwrite = True
    evaluator.evaluator(experiments, load=False, force=True, skip_component_metrics=skip_component_metrics, basic=True)
    print(f"Experiment {experiments.code} has been evaluated")


def run_evaluation(experiments, show_query_statistics=False, skip_component_metrics=False):
    """
    Computes the evaluation of an experiment (evaluation.json) and prints a summary.

    The summary names the workload, the number of successful queries, runs, clients and streams and the order of the
    queries, and shows errors, warnings, connection and run times and queries per hour of the successful queries.

    :param experiments: Benchmarker of the experiment
    :param show_query_statistics: Also print the statistics of each query
    :param skip_component_metrics: Do not collect the monitoring metrics of the components, see evaluator
    :return: Experiment
    """
    # imported here, as it imports this module
    from dbmsbenchmarker.experiment import Experiment
    # generate evaluation cube
    experiments.overwrite = True
    evaluator.evaluator(experiments, load=False, force=True, skip_component_metrics=skip_component_metrics)
    folder, name = path.split(path.abspath(experiments.path))
    experiment = Experiment(folder.replace('\\', '/'), name)
    print("Show Evaluation")
    print("===============")
    titles = {f'Q{number}': config.get('title', str(number)) for number, config in experiment.queries.items()}
    if show_query_statistics:
        # aggregated statistics per query
        for query in experiment.queries:
            df = statistics_of_original_connections(experiment, query)
            if not df.empty:
                print(f"Q{query}: {titles[f'Q{query}']}")
                print(tabulate(df, headers=df.columns, tablefmt="grid", floatfmt=".2f"))
    print(experiment.workload['name'], ":", experiment.workload['intro'])
    connections = connections_of_first_successful_query(experiment)
    num_queries = len(experiment.successful_queries(connections=connections))
    num_run = experiments.connectionmanagement.get('numRun', 1)
    clients = parallel_clients(experiments)
    num_processes = max([clients[c] for c in connections or [] if c in clients], default=1)
    num_streams = experiments.connectionmanagement.get('numStreams', 1)
    if connections is not None:
        print("Limited to:", connections)
    print("Number of successful queries:", num_queries)
    print("Number of runs per query:", num_run)
    print("Number of max. parallel clients per stream:", int(num_processes))
    print("Number of parallel independent streams:", int(num_streams))
    if 'ordering' in experiment.protocol:
        print("Ordering of queries:")
        if isinstance(experiment.protocol['ordering'], list):
            print(experiment.protocol['ordering'])
        else:
            for k, v in experiment.protocol['ordering'].items():
                print(f"Stream {k}: {v}")
    pd.set_option("display.max_rows", None)
    pd.set_option('display.max_colwidth', None)
    pd.set_option('display.max_rows', 500)
    pd.set_option('display.max_columns', 500)
    pd.set_option('display.width', 1000)
    print_messages(message_flags(experiment, experiment.errors(), connections), "\n### Errors (failed queries)",
                   "No errors", titles)
    print_messages(message_flags(experiment, experiment.warnings(), connections), "\n### Warnings (result mismatch)",
                   "No warnings", titles)
    print_reconnects(experiment.protocol, connections)
    for name, statistic, heading, column in [
            ('connection', 'Median', "Geometric Mean of Medians of Connection Times", 'average connection time [s]'),
            ('connection', 'Max', "Max of Connection Times", 'max connection time [s]'),
            ('run', 'Median', "Geometric Mean of Medians of Run Times", 'average run time [s]')]:
        df = experiment.experiment_statistics(statistic, 'Geo' if statistic == 'Median' else 'Max', name=name,
                                              connections=connections)
        print_seconds((df/1000.0).sort_index(), f"\n### {heading} (only successful) [s]", column)
    df = experiment.experiment_statistics('Max', 'Sum', connections=connections)/1000.
    print_seconds(df, "### Sum of Maximum Run Times per Query (only successful) [s]", 'sum of max run times [s]')
    # each connection with its own number of clients
    df = (float(num_queries)*3600./df).mul(pd.Series({c: clients.get(c, 1) for c in df.index}, dtype='float'), axis=0)
    factor = num_processes if all(clients.get(c, 1) == num_processes for c in df.index) else 'parallel clients'
    print_seconds(df, f"### Queries per Hour (only successful) [QpH] - {factor}*{num_queries}*3600/(sum of max run times)",
                  'queries per hour [Qph]')
    print_queries_per_hour(experiment, df.copy(), num_run, num_queries)
    print(f"Experiment {experiments.code} has been finished")
    return experiment


def parallel_clients(experiments):
    """
    Number of parallel clients per connection: the maximum over the active queries, as it takes effect
    (getConnectionManager()), no matter if it is set by -p or in a config file (#365).

    :param experiments: Benchmarker of the experiment
    :return: Dict, name of the connection to number of clients
    """
    active = [i for i, query in enumerate(experiments.queries, start=1) if tools.query(query).active]
    return {c: max([experiments.getConnectionManager(i, c)['numProcesses'] for i in active], default=1)
            for c in experiments.dbms}


def statistics_of_original_connections(experiment, query):
    """
    Statistics of the run times of a query, with the connections of the same origin merged: a connection that Bexhoma
    ran in several pods (named ``<orig_name>-<n>``) becomes one row for the runs of all its pods.

    :param experiment: Experiment
    :param query: Number of the query
    :return: DataFrame as of Experiment.statistics(), one row per original connection; empty without a result
    """
    measures = experiment.measures(query)
    if measures.empty:
        return measures
    origins = {name: config.get('orig_name', name) for name, config in experiment.connection_config().items()}
    rows = []
    for origin, df in measures.groupby(measures.index.map(origins)):
        # the first run of all pods, then the second, ...
        rows.append(evaluator.addStatistics(pd.DataFrame([df.to_numpy().flatten('F')], index=[origin]), drop_measures=True))
    df = pd.concat(rows)
    return df if df.empty else evaluator.addFactor(df, 'Mean')


def connections_of_first_successful_query(experiment):
    """
    The connections that have execution times for the first query that has some; prints its number.

    :param experiment: Experiment
    :return: List of connection names; None (no restriction) if no query has execution times
    """
    for query in experiment.queries:
        connections = list(experiment.measures(query, name='execution').index)
        if len(connections) > 0:
            print(f"First successful query: Q{query}")
            return connections
    return None


def message_flags(experiment, messages, connections=None):
    """
    Which connection has a message at which query.

    :param experiment: Experiment
    :param messages: DataFrame of its errors or warnings, one row per message
    :param connections: Names of the connections to show; None for all
    :return: DataFrame of booleans, one row per query (``Q1``, ...), one column per connection
    """
    present = set(zip(messages['query'], messages['connection']))
    names = sorted(experiment.connections if connections is None else connections)
    return pd.DataFrame({name: [(query, name) in present for query in experiment.queries] for name in names},
                        index=[f'Q{query}' for query in experiment.queries])


def print_messages(df, heading, none, titles):
    """
    Prints a table of errors or warnings (see message_flags()), only queries that have one.

    :param df: DataFrame, one row per query label (Q1, ...), one column per connection
    :param heading: Heading, followed by the number of messages
    :param none: Text if there are none
    :param titles: Dict, label of each query to its title
    """
    num_messages = df.sum().sum()
    print(f"{heading}: {num_messages}")
    if num_messages > 0:
        print(df[df.any(axis=1)].rename(index=titles))
    else:
        print(none)


def print_reconnects(protocol, connections):
    """
    Prints the reconnects after broken connections (#311), if there are any: connection, the query before which it
    reconnected, seconds waited for the DBMS, and why it failed. The waits are in no time of a query, but in the
    time span of the stream.

    :param protocol: Protocol of the experiment
    :param connections: Names of the connections to show; None for all
    """
    rows = [[c, f"Q{r['query']}", r['waited_s'], r.get('error', '')]
            for c, total in sorted(protocol.get('total', {}).items())
            for r in total.get('reconnects', [])
            if connections is None or c in connections]
    if not rows:
        return
    print(f"\n### Reconnects (broken connections): {len(rows)}")
    print(pd.DataFrame(rows, columns=['connection', 'before', 'waited [s]', 'error']).to_string(index=False))


def print_seconds(df, heading, column):
    """
    Prints a column of values per connection, in natural order of the connections, rounded to 2 digits.

    :param df: DataFrame, one row per connection, one column; nothing is printed if it is empty
    :param heading: Heading
    :param column: Name of the column
    """
    if df.empty:
        return
    print(heading)
    df.columns = [column]
    df = df.reindex(index=tools.natural_sort(df.index)).rename_axis(index='DBMS')
    print(df.round(2))


def print_queries_per_hour(experiment, df_tpx, num_run, num_queries):
    """
    Prints the queries per hour of the successful queries per DBMS: the sum over its connections (streams), and
    over the time span from the first start to the last end.

    :param experiment: Experiment
    :param df_tpx: Queries per hour per connection (column 'queries per hour [Qph]')
    :param num_run: Number of runs per query
    :param num_queries: Number of successful queries
    """
    times_start = dict()
    times_end = dict()
    times_numbers = dict()
    tpx_sum = dict()
    for c in experiment.connection_config().values():
        orig_name = c.get('orig_name', c['name'])
        if len(orig_name) > 0:
            tpx_sum.setdefault(orig_name, 0)
            if orig_name not in times_start:
                times_start[orig_name] = []
                times_end[orig_name] = []
                times_numbers[orig_name] = 0
            if c['name'] in df_tpx.index:
                tpx_sum[orig_name] = tpx_sum[orig_name] + df_tpx.loc[c['name']]['queries per hour [Qph]']
                times_numbers[orig_name] = times_numbers[orig_name] + 1
            for times in experiment.protocol['query'].values():
                if "ends" in times and c['name'] in times["ends"]:
                    times_start[orig_name].append(int(datetime.datetime.timestamp(datetime.datetime.strptime(times["starts"][c['name']], '%Y-%m-%d %H:%M:%S.%f'))))
                    times_end[orig_name].append(int(datetime.datetime.timestamp(datetime.datetime.strptime(times["ends"][c['name']], '%Y-%m-%d %H:%M:%S.%f'))))
        if tpx_sum[orig_name] == 0:
            del tpx_sum[orig_name]
    if len(tpx_sum) > 0:
        print("### Queries per Hour (only successful) [QpH] - Sum per DBMS")
        df = pd.DataFrame.from_dict(tpx_sum, orient='index', columns=['queries per hour [Qph]'])
        df.index.name = 'DBMS'
        df = df.reindex(index=tools.natural_sort(df.index))
        print(df.round(2))
    tpx_total = dict()
    for c in times_start:
        if len(times_start[c]) > 0:
            time_span = max(times_end[c])-min(times_start[c])
            if time_span == 0:
                # if it is very fast (by error?), we still need a positive number
                time_span = 1
            num_results = times_numbers[c]
            tpx = round(num_run*num_results*float(num_queries)*3600./(time_span), 2)
            tpx_total[c] = {'queries per hour [Qph]': tpx, 'formula': f"{num_run}*{num_results}*{int(num_queries)}*3600/{time_span}"}
    if len(tpx_total) > 0:
        print("### Queries per Hour (only successful) [QpH] - (max end - min start)")
        df = pd.DataFrame.from_dict(tpx_total, orient='index')
        df.index.name = 'DBMS'
        df = df.reindex(index=tools.natural_sort(df.index))
        print(df)



