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
from tqdm import tqdm
import logging
from os import makedirs, path
import os
from shutil import copyfile
import datetime
import time
import hashlib
import pickle
import sys
import json
import math
from collections import Counter
import multiprocessing as mp
from timeit import default_timer
import random
from dbmsbenchmarker import tools, reporter, parameter, monitor, evaluator, inspector
import dbmsbenchmarker
import pprint
import copy
import threading
import warnings
from dataclasses import dataclass
# for query timeout
import jaydebeapi
from types import SimpleNamespace

logger = logging.getLogger(__name__)




@dataclass
class OutputOptions:
    """
    What a benchmarker prints and stores besides the measurements (options -vq, -vs, -vr, -vp, -vn, -ve, -se).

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
    def from_args(cls, args):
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

    :param filename: File to replace
    :param content: New content (str)
    """
    tmp = f'{filename}.{os.getpid()}.{threading.get_ident()}.tmp'
    with open(tmp, 'w') as f:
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


def copy_file_atomic(source, target):
    """
    Copies a file so that readers of the target never see it half-written (see write_file_atomic()).

    :param source: File to copy
    :param target: File to replace
    """
    tmp = f'{target}.{os.getpid()}.{threading.get_ident()}.tmp'
    copyfile(source, tmp)
    _replace(tmp, target)


def copy_config_atomic(source, target):
    """
    Copies a config file (queries.config, connections.config) into the result folder.
    Config files may be given as JSON or as a Python literal; in the result folder
    they are always stored as a Python literal, so tools that read result folders
    and the text replacements on connections.config keep working. A Python literal
    file is copied unchanged.

    :param source: Config file to copy
    :param target: File in the result folder
    """
    content = read_file(source)
    try:
        config = json.loads(content)
    except ValueError:
        copy_file_atomic(source, target)
        return
    write_file_atomic(target, pprint.pformat(config, sort_dicts=False))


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
        pass



def singleRun(connectiondata, inputConfig, numRuns, connectionname, numQuery, path=None, activeConnections = [], BENCHMARKER_VERBOSE_QUERIES=False, BENCHMARKER_VERBOSE_RESULTS=False, BENCHMARKER_VERBOSE_PROCESS=True, BENCHMARKER_VERBOSE_NONE=False, BENCHMARKER_VERBOSE_EXPLAIN=False, BENCHMARKER_STORE_EXPLAIN=False):  # noqa: B006
    """
    Function for running an actual benchmark run

    :param connectiondata: Data about the connection, dict format
    :param inputConfig: Data containing info about the benchmark run
    :param numRun: Number of benchmark run
    :param connectionname: Name of the connection
    :param numQuery: Number of the query, 1...
    :param path: Result path, for optional storing received data
    :return: returns object of class singleRunOutput
    """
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
    if durationConnect > 0:
        if not output.none:
            print(f"numRun {'/'.join([str(i+1) for i in numRuns])}: connection [ms]: {durationConnect}")
    explainTemplates = explain_templates(connectiondata, output)
    # perform runs for this connection
    for numRun in numRuns:
        workername = f"numRun {numRun+1:d}: "
        queryString = inputConfig[numRun].queryString
        query = tools.query(inputConfig[numRun].queryConfig)
        if query.delay_run > 0:
            if output.process:
                print(workername+"Delay Run by "+str(query.delay_run)+" seconds")
            time.sleep(query.delay_run)
        result = run_query(connection, queryString, query, workername, output)
        if len(result.error) > 0:
            # a failed run has no connection time, nor have the following runs
            durationConnect = 0
        # EXPLAIN plans are constant across immediate repetitions of the same query, so
        # storing (as opposed to printing) only ever runs it once, on the very first run.
        storeExplain = output.store_explain and numRun == 0
        if explainTemplates and (result.error == "" or result.errorIsTimeout) and (output.explain or storeExplain):
            result.explain = explain_query(connection, queryString, explainTemplates, workername, output,
                                           storeExplain, result.errorIsTimeout)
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
            except Exception:
                # a Java exception from the driver object; try the next method, then str()
                pass
    return str(value)


def run_query(connection, queryString, query, workername, output):
    """
    Runs a query once at a connection: executes it and, if the data transfer is measured, fetches the result set.

    :param connection: Open connection (tools.dbms)
    :param queryString: The query, or a list of queries (the result set is that of the last one)
    :param query: tools.query of the query
    :param workername: Prefix of the output, e.g. ``numRun 3: ``
    :param output: Output options
    :return: singleRunOutput, with ``errorIsTimeout``: the failed run took about as long as the query timeout
    """
    result = singleRunOutput()
    result.durationTransfer = 0
    result.errorIsTimeout = False
    startAttempt = default_timer()
    try:
        if output.queries:
            for queryPart in (queryString if isinstance(queryString, list) else [queryString]):
                print(workername+queryPart)
        connection.openCursor()
        start = default_timer()
        # if query is given as list of strings
        for queryPart in (queryString if isinstance(queryString, list) else [queryString]):
            connection.executeQuery(queryPart)
        end = default_timer()
        result.durationExecute = 1000.0*(end - start)
        if not output.none:
            print(workername+"execution [ms]: "+str(result.durationExecute))
        if query.withData and len(queryString) != 0:
            fetch_result(connection, query, workername, output, result)
    except Exception as e:
        print(workername+f'Caught an error: {str(e)}')
        result.error = f'{workername}: {e}'
        # heuristic: classify as a (statement) timeout if a timeout is configured and the
        # failed attempt ran for about as long as that timeout. This is driver-agnostic
        # (JDBC drivers phrase timeout/cancellation errors very differently per DBMS), and
        # avoids relying on setQueryTimeout()'s exact wording.
        elapsedAttempt = default_timer() - startAttempt
        if jaydebeapi.QUERY_TIMEOUT:
            result.errorIsTimeout = elapsedAttempt >= 0.9 * jaydebeapi.QUERY_TIMEOUT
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
    except Exception:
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


def explain_query(connection, queryString, explainTemplates, workername, output, store, afterTimeout):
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
                connection.executeQuery(explainQuery)
                explainData = connection.fetchResult()
                if output.explain:
                    print(workername+"EXPLAIN: "+explainQuery)
                    for row in explainData:
                        print(workername+"EXPLAIN result: "+" | ".join(explain_value_to_text(v) for v in row))
                if store:
                    rows = "\n".join(" | ".join(explain_value_to_text(v) for v in row) for row in explainData)
                    explainText += f"EXPLAIN: {explainQuery}\n{rows}\n"
            except Exception as explainException:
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
                if query.restrict_precision is not None:
                    precision = query.restrict_precision
                else:
                    precision = 10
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
            if storeResultSet and numRun==0:
                if path is not None:
                    if 'dataframe' in query.storeResultSetFormat:
                        filename = path+"/query_"+str(numQuery)+"_resultset_"+connectionname+".pickle"
                        logger.debug(workername+"Store pickle of result set to "+filename)
                        with open(filename, "wb") as f:
                            pickle.dump(df, f)
                    if 'csv' in query.storeResultSetFormat:
                        filename = path+"/query_"+str(numQuery)+"_resultset_"+connectionname+".csv"
                        logger.debug(workername+"Store csv of result set to "+filename)
                        with open(filename, "w") as f:
                            f.write(df.to_csv(index_label=False,index=False))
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
    def __init__(self, result_path=None, working='query', batch=False, fixedQuery=None, fixedConnection=None, rename_connection='', rename_alias='', fixedAlias='', anonymize=False, unanonymize=[], numProcesses=None, seed=None, code=None, subfolder=None, stream_id=None, stream_shuffle=False, numStreams=1, output=None, query_template=None):  # noqa: B006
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
        :return: returns nothing
        """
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
                copyfile(self.resultfolder_base+'/protocol.json', self.path+'/protocol.json')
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

        :param configfolder: Name of the folder containing config files
        :param connectionfile: Name of the file containing connection data
        :param queryfile: Name of the file containing query data
        :return: returns nothing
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
    def getQueriesFromFile(self,filename=None):
        """
        Reads all queries from a given file in json format and stores them for further usage.
        The file is copied to the result folder if not there already.

        :param filename: Name of the file containing query data
        :return: returns nothing
        """
        # If result folder exists: Read from there
        if path.isfile(self.path+'/queries.config'):
            filename = self.path+'/queries.config'
        # If nothing is given: Try to read from result folder
        if filename is None:
            filename = self.path+'/queries.config'
        # If not read from result folder: Copy to result folder
        if not filename == self.path+'/queries.config':
            if path.isfile(filename):
                copy_config_atomic(filename, self.path+'/queries.config')
            else:
                self.logger.exception('Caught an error: Query file not found')
                exit(1)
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
                write_file_atomic(self.path+'/queries.config', pprint.pformat(self.queryconfig))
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
        if len(parameter.defaultParameters) > 0:
            if 'defaultParameters' in self.queryconfig:
                self.queryconfig['defaultParameters'] = {**self.queryconfig['defaultParameters'], **parameter.defaultParameters}
            else:
                self.queryconfig['defaultParameters'] = parameter.defaultParameters.copy()
        if 'defaultParameters' in self.queryconfig:
            parameter.defaultParameters = self.queryconfig['defaultParameters']
        self.queryconfig["connectionmanagement"] = self.connectionmanagement
        # store query config again, since it might have been changed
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
        self.protocol['query'][str(numQuery)]['parameter'] = []
    def getConnectionsFromFile(self,filename=None):
        """
        Reads all connection data from a given file in json format and stores them for further usage.
        The file is copied to the result folder if not there already.

        :param filename: Name of the file containing connection data
        :return: returns nothing
        """
        # If result folder exists: Read from there
        # CHANGE: Do not force using default connection file if exists
        # If nothing is given: Try to read from result folder
        if filename is None:
            filename = self.path+'/connections.config'
        # set to default if connection file cannot be found
        if not path.isfile(filename):
            filename = self.path+'/connections.config'
        # If not read from result folder: Copy to result folder
        if not os.path.abspath(filename) == os.path.abspath(self.path+'/connections.config'):
            if path.isfile(filename):
                copy_config_atomic(filename, self.path+'/connections.config')
                self.logger.debug("copied connection file {} to {}".format(filename, self.path+'/connections.config'))
                # 'name': 'MemSQL-5' replace by 'MemSQL-5-1' in connections.config? self.rename_connection
                if self.fixedConnection is not None and len(self.fixedConnection) > 0 and len(self.rename_connection) > 0:
                    with open(self.path+'/connections.config', "r") as connections_file:
                        connections_content = connections_file.read()
                    connections_content = connections_content.replace(f"'name': '{self.fixedConnection}'", f"'name': '{self.rename_connection}', 'orig_name': '{self.fixedConnection}'")
                    connections_content = connections_content.replace(f"'alias': '{self.fixedAlias}'", f"'alias': '{self.rename_alias}', 'orig_alias': '{self.fixedAlias}'")
                    if self.fixed_database:
                        connections_content = connections_content.replace("DBMSBENCHMARKER_DATABASE", self.fixed_database)
                        self.logger.debug(f"Fixed database to {self.fixed_database}")
                    if self.fixed_schema:
                        connections_content = connections_content.replace("DBMSBENCHMARKER_SCHEMA", self.fixed_schema)
                        self.logger.debug(f"Fixed schema to {self.fixed_schema}")
                    write_file_atomic(self.path+'/connections.config', connections_content)
                    self.logger.debug(f"Renamed connection {self.fixedConnection} to {self.rename_connection}")
                    self.logger.debug(f"Renamed alias {self.fixedAlias} to {self.rename_alias}")
                    self.fixedConnection = self.rename_connection
                    filename = self.path+'/connections.config'
            else:
                self.logger.exception('Caught an error: Connection file not found')
                exit(1)
        # read from file
        self.connections = tools.parse_config(read_file(filename))
        # add all dbms
        for c in self.connections:
            if self.anonymize and c['name'] not in self.unanonymize:
                # this dbms shoud be anonymized
                anonymous = True
            else:
                anonymous = False
            self.dbms[c['name']] = tools.dbms(c, anonymous, quiet=self.output.none)
    def store_connectiondata(self):
        """Writes the configuration of all connections, as the benchmarker holds it, to connections.config of the result folder."""
        connections_content = []
        for key, dbms in self.dbms.items():
            connections_content.append(dbms.connectiondata)
        write_file_atomic(self.path+'/connections.config', str(connections_content))
    def store_querydata(self):
        """Writes the configuration of the workload to queries.config of the result folder."""
        write_file_atomic(self.path+'/queries.config', str(self.queryconfig))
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
        dataframe = dataframe.set_index(dataframe[0].map(tools.dbms.anonymizer))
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
        dataframe = tools.dataframehelper.addFactor(dataframe, self.queryconfig['factor'])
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

            The parameters of the run in the protocol get ``numRun``; parameter.defaultParameters are added and win
            over parameters of the same name.
            """
            params = self.protocol['query'][str(numQuery)]['parameter'][numRun]
            params['numRun'] = numRun
            params = tools.joinDicts(params, parameter.defaultParameters)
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
    def getConnectionManager(self, numQuery, connectionname):
        """
        Connection management of a query at a connection.

        The settings of the benchmarker are overwritten by ``connectionmanagement`` of queries.config, then of the
        connection, then of the query. numProcesses 0 means 1, timeout 0 means no limit, runsPerConnection 0 means all
        runs of a client in one connection (numRun / numProcesses, rounded up).

        :param numQuery: Number of the query, starting at 1
        :param connectionname: Name of the connection
        :return: Dict with ``numProcesses``, ``runsPerConnection``, ``timeout`` (None for no limit), ``singleConnection``
        """
        # connection management for parallel connections
        q = self.queries[numQuery-1]
        # prepare query object
        query = tools.query(q)
        numProcesses = self.connectionmanagement['numProcesses']#self.numProcesses
        batchsize = self.connectionmanagement['runsPerConnection']#self.runsPerConnection
        timeout = self.connectionmanagement['timeout']#self.timeout
        singleConnection = self.connectionmanagement['singleConnection']#self.timeout
        # overwrite by benchmark (query file)
        if 'connectionmanagement' in self.queryconfig:
            connectionmanagement = self.queryconfig['connectionmanagement']
            if('numProcesses' in connectionmanagement):# and connectionmanagement['numProcesses'] != 0):
                numProcesses = connectionmanagement['numProcesses']
            if('runsPerConnection' in connectionmanagement):# and connectionmanagement['runsPerConnection'] != 0):
                # 0=unlimited
                batchsize = connectionmanagement['runsPerConnection']
            if('timeout' in connectionmanagement):# and connectionmanagement['timeout'] != 0):
                # 0=unlimited
                timeout = connectionmanagement['timeout']
            if('singleConnection' in connectionmanagement):# and connectionmanagement['timeout'] != 0):
                singleConnection = connectionmanagement['singleConnection']
        # overwrite by connection
        if 'connectionmanagement' in self.dbms[connectionname].connectiondata:
            connectionmanagement = self.dbms[connectionname].connectiondata['connectionmanagement']
            if('numProcesses' in connectionmanagement):# and connectionmanagement['numProcesses'] != 0):
                numProcesses = connectionmanagement['numProcesses']
            if('runsPerConnection' in connectionmanagement):# and connectionmanagement['runsPerConnection'] != 0):
                # 0=unlimited
                batchsize = connectionmanagement['runsPerConnection']
            if('timeout' in connectionmanagement):# and connectionmanagement['timeout'] != 0):
                # 0=unlimited
                timeout = connectionmanagement['timeout']
            if('singleConnection' in connectionmanagement):# and connectionmanagement['timeout'] != 0):
                singleConnection = connectionmanagement['singleConnection']
        # overwrite by query
        if 'connectionmanagement' in q:
            connectionmanagement = q['connectionmanagement']
            if('numProcesses' in connectionmanagement):# and connectionmanagement['numProcesses'] != 0):
                numProcesses = connectionmanagement['numProcesses']
            if('runsPerConnection' in connectionmanagement):# and connectionmanagement['runsPerConnection'] != 0):
                # 0=unlimited
                batchsize = connectionmanagement['runsPerConnection']
            if('timeout' in connectionmanagement):# and connectionmanagement['timeout'] != 0):
                # 0=unlimited
                timeout = connectionmanagement['timeout']
            if('singleConnection' in connectionmanagement):# and connectionmanagement['timeout'] != 0):
                singleConnection = connectionmanagement['singleConnection']
        if numProcesses == 0 or numProcesses is None:
            numProcesses = 1
        if timeout == 0:
            timeout = None
        if batchsize == 0 or batchsize is None:
            batchsize = math.ceil(query.numRun/numProcesses)
        # unless pickling of java objects is possible
        # we cannot have global connections
        return {'numProcesses': numProcesses, 'runsPerConnection': batchsize, 'timeout': timeout, 'singleConnection': singleConnection}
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
            # runs filled in after maxTime have no times (None)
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
    def runBenchmark(self, numQuery, connectionname):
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
        if self.output.process:
            self.logger.info("runsPerConnection: "+str(settings.batchsize))
            self.logger.info("numBatches: "+str(settings.numBatches))
            self.logger.info("numProcesses: "+str(settings.numProcesses))
            self.logger.info("timeout: "+str(settings.timeout))
            self.logger.info("singleConnection: "+str(settings.singleConnection))
        # Patch: if singleConnection only with single process
        if settings.singleConnection:
            settings.numProcesses = 1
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
                # we do not benchmark connection time, so we connect directly and once
                self.timerConnect.skipTimer(numQuery, query, connectionname)
                self.connectDBMS(c)
            else:
                self.timerConnect.startTimer(numQuery, query, connectionname)
            # it is a query template
            bParametrized = len(protocol['parameter']) > 0 or len(protocol['runs']) > 0
            protocol['errors'][c] = []
            # tqdm does not allow break
            if self.bBatch:
                range_runs = range(0, query.numRun)  # noqa: F841
            else:
                # shows a progress bar
                range_runs = tqdm(range(0, query.numRun))  # noqa: F841
            # prepare input data for processes: replace parameter in query template
            inputConfig = [singleRunInput(i, self.getQueryString(numQuery, c, i), self.queries[numQuery-1])
                           for i in range(query.numRun)]
            start = default_timer()
            # store start time for query / connection
            protocol['starts'][c] = str(datetime.datetime.now())
            lists = self.sendQueries(numQuery, connectionname, query, inputConfig, settings)
            # store end time for query / connection
            end = default_timer()
            durationBenchmark = 1000.0*(end - start)
            protocol['ends'][c] = str(datetime.datetime.now())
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
                filename = self.path+"/query_"+str(numQuery)+"_resultset_complete_"+connectionname+".pickle"
                if self.output.process:
                    self.logger.info("Store pickle of complete result set to "+filename)
                with open(filename, "wb") as f:
                    pickle.dump(data, f)
        except Exception as e:
            self.logger.exception(f'Caught an error: {str(e)}')
            protocol['errors'][c] = f'ERROR ({type(e).__name__}) - {e}'
            # store end time for query / connection
            protocol['ends'][c] = str(datetime.datetime.now())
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
        Connection management of a query at a connection for a run; sets the query timeout of the JDBC driver and the
        parameter STREAM.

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
        if settings.timeout is not None:
            jaydebeapi.QUERY_TIMEOUT = settings.timeout
        if self.stream_id is not None:
            parameter.defaultParameters['STREAM'] = self.stream_id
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
        over the global connections, then it stops early if maxTime is reached and fills the missing runs.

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
        def args(i, activeConnections):
            """Arguments of singleRun() for the i-th batch of runs."""
            return (connectiondata, inputConfig, runs[i*batchsize:(i+1)*batchsize], connectionname, numQuery, self.path,
                    activeConnections, *output)
        if not settings.singleConnection:
            if self.pool is not None:
                self.logger.info("POOL of query senders (global pool)")
                multiple_results = [self.pool.apply_async(singleRun, args(i, [])) for i in range(settings.numBatches)]
                lists = [res.get(timeout=settings.timeout) for res in multiple_results]
                return [i for j in lists for i in j]
            with mp.Pool(processes=settings.numProcesses, initializer=init_worker_logging, initargs=(worker_logging_level(),)) as pool:
                self.logger.info(f"POOL of query senders (local pool starmap {settings.numProcesses} workers)")
                multiple_results = pool.starmap_async(singleRun, [args(i, []) for i in range(settings.numBatches)])
                lists = multiple_results.get(timeout=settings.timeout)
                lists = [i for j in lists for i in j]
                pool.close()
                pool.join()
            return lists
        # no parallel processes because JVM does not parallize
        # time the queries and stop early if maxTime is reached
        if self.output.process:
            self.logger.info(f"We have {len(self.activeConnections)} active connections")
        start_time_queries = default_timer()
        lists = []
        for i in range(settings.numBatches):
            lists.extend(singleRun(*args(i, self.activeConnections)))
            duration_queries = default_timer() - start_time_queries
            if query.maxTime is not None and query.maxTime < duration_queries:
                # fill with zero? affects statistics
                self.logger.info(f"Reached maxTime={query.maxTime}s after {duration_queries}s")
                self.logger.info(f"We have received {len(lists)} query results, so {query.numRun-len(lists)} are missing and will be filled up")
                lists.extend([singleRunOutput() for i in range(query.numRun-len(lists))])
                break
        # we do not close connections per query but per workload
        return lists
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
        if numProcesses_data == 1:
            # single result set
            if self.output.process:
                self.logger.info(f"Process {query.numRun} runs in {numBatches_data} batches of size {batchsize_data} within this processes")
            lists = singleResult(connectiondata, inputConfig, runs[0:batchsize_data], connectionname, numQuery, self.path)
        else:
            # several result sets, processed sequentially
            if self.output.process:
                self.logger.info(f"Process {query.numRun} runs in {numBatches_data} batches of size {batchsize_data} within this processes sequentially")
            lists = []
            for i in range(numBatches_data):
                lists.extend(singleResult(connectiondata, inputConfig, runs[i*batchsize_data:(i+1)*batchsize_data], connectionname, numQuery, self.path))
        errors = self.protocol['query'][str(numQuery)]['errors']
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
        stored result sets of the query; stores them if there are none yet. A difference is a warning.

        :param protocol: Protocol of the query
        :param c: Name of the connection
        :param l_data: Result sets of the runs
        :param bParametrized: The query has parameters, so each run has its own result set
        :return: Whether the result sets of the connection are kept (they differ), and the result sets to store
        """
        keepResultsets = False
        if len(protocol['errors'][c]) == 0 and not bParametrized:
            # shall be constant for all runs
            for i in range(len(l_data)):
                if not l_data[i] == l_data[0]:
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
            data = [l_data[0]]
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
            for i in range(dataIndex):
                if not l_data[i] == protocol['dataStorage'][i]:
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
    def runBenchmarksQuery(self):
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
                num_total_streams = len(self.queryconfig['stream_ordering'])
                # stream ids start at 1 and are limited by the number of streams in the ordering list
                num_current_stream = (int(self.stream_id)-1)%num_total_streams+1
                ordered_list_of_queries = self.queryconfig['stream_ordering'][num_current_stream]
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
                        else:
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
    def runBenchmarksConnection(self):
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
                num_total_streams = len(self.queryconfig['stream_ordering'])
                # stream ids start at 1 and are limited by the number of streams in the ordering list
                num_current_stream = (int(self.stream_id)-1)%num_total_streams+1
                ordered_list_of_queries = self.queryconfig['stream_ordering'][num_current_stream]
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
                else:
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
    def readResultfolder(self, silent=False):
        """
        Reads data of previous benchmark from folder.

        :param silent: No output of status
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
            loaded = self.reporterStore.load(query, numQuery+1, [self.timerExecution, self.timerTransfer, self.timerConnect])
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
            for c,times in t.items():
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
            for c,times in t.items():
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
        Result set of the first run of a query at a connection, stored as pickle (``store`` includes ``dataframe``).

        :param query: Number of the query, starting at 1
        :param connection: Name of the connection
        :return: DataFrame; None (and a logged warning) if there is no file
        """
        filename=self.path+"/query_"+str(query)+"_resultset_"+connection+".pickle"
        if not os.path.isfile(filename):
            logger.warning(f"No result found: {filename}")
            return None
        with open(filename, "rb") as f:
            return pickle.load(f)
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
        else:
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
        else:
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
        else:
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
                    'store': 'dataframe',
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
        ``query_resultset_<connection>_<name>.pickle`` in the result folder.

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
            filename = self.path+"/query_resultset_"+connectionname+"_"+queryName+".pickle"
            logger.info("Store pickle of result set to "+filename)
            with open(filename, "wb") as f:
                pickle.dump(df, f)
        return df
    def getIsolatedResultset(self, connectionname, queryName):
        """
        Result of a query stored by runAndStoreIsolatedQuery().

        :param connectionname: Name of the connection
        :param queryName: Name given when storing
        :return: DataFrame
        """
        filename = self.path+"/query_resultset_"+connectionname+"_"+queryName+".pickle"
        with open(filename, "rb") as f:
            return pickle.load(f)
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




class inspector(benchmarker):  # noqa: F811
    """
    Class for inspecting done benchmarks
    """
    def __init__(self, result_path, code, anonymize=False, silent=False):
        path = (result_path+"/"+str(code)).replace("//", "/")
        # an inspector reads a result folder as it is: no query template, so queries.config is not rewritten
        benchmarker.__init__(self,result_path=path, anonymize=anonymize, query_template={})
        self.getConfig()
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
    """
    query_template = {}
    if int(args.num_run) > 0:
        query_template['numRun'] = int(args.num_run)
    if args.store_data is not None:
        query_template['timer'] = {'datatransfer': {'store': args.store_data}}
    if args.discard_data:
        query_template['timer'] = {'datatransfer': {'active': 'False'}}
    return query_template or None


def run_cli(parameter):
    # argparse
    """
    parser = argparse.ArgumentParser(description='A benchmark tool for RDBMS. It connects to a given list of RDBMS via JDBC and runs a given list benchmark queries. Optionally some reports are generated.')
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
    parser.add_argument('-e', '--generate-evaluation', help='generate new evaluation file', default='no', choices=['no','yes'])
    parser.add_argument('-w', '--working', help='working per query or connection', default='connection', choices=['query','connection'])
    #parser.add_argument('-a', '--anonymize', help='anonymize all dbms', action='store_true', default=False)
    #parser.add_argument('-u', '--unanonymize', help='unanonymize some dbms, only sensible in combination with anonymize', nargs='*', default=[])
    parser.add_argument('-p', '--numProcesses', help='Number of parallel client processes. Global setting, can be overwritten by connection. Default is 1.', default=None)
    parser.add_argument('-s', '--seed', help='random seed', default=None)
    parser.add_argument('-cs', '--copy-subfolder', help='copy subfolder of result folder', action='store_true')
    parser.add_argument('-ms', '--max-subfolders', help='maximum number of subfolders of result folder', default=None)
    parser.add_argument('-sl', '--sleep', help='sleep SLEEP seconds before going to work', default=0)
    parser.add_argument('-st', '--start-time', help='sleep until START-TIME before beginning benchmarking', default=None)
    parser.add_argument('-sf', '--subfolder', help='stores results in a SUBFOLDER of the result folder', default=None)
    parser.add_argument('-sd', '--store-data', help='store result of first execution of each query', default=None, choices=[None, 'csv', 'pandas'])
    parser.add_argument('-vq', '--verbose-queries', help='print every query that is sent', action='store_true', default=False)
    parser.add_argument('-vs', '--verbose-statistics', help='print statistics about queries that have been sent', action='store_true', default=False)
    parser.add_argument('-vr', '--verbose-results', help='print result sets of every query that has been sent', action='store_true', default=False)
    parser.add_argument('-vp', '--verbose-process', help='print result sets of every query that has been sent', action='store_true', default=False)
    parser.add_argument('-pn', '--num-run', help='Parameter: Number of executions per query', default=0)
    parser.add_argument('-m', '--metrics', help='collect hardware metrics per query', action='store_true', default=False)
    parser.add_argument('-mps', '--metrics-per-stream', help='collect hardware metrics per stream', action='store_true', default=False)
    parser.add_argument('-sid', '--stream-id', help='id of a stream in parallel execution of streams', default=None)
    parser.add_argument('-ssh', '--stream-shuffle', help='shuffle query execution based on id of stream', default=None)
    parser.add_argument('-wli', '--workload-intro', help='meta data: intro text for workload description', default='')
    parser.add_argument('-wln', '--workload-name', help='meta data: name of workload', default='')
    #parser.add_argument('-pt', '--timeout', help='Parameter: Timeout in seconds', default=0)
    args = parser.parse_args()
    """
    args = SimpleNamespace(**parameter)
    # logging is configured by the entry point (scripts/cli.py, see logging_level_of_command_line()), not here:
    # run_cli() may be called by a program that configured logging itself
    bBatch = True if args.debug else args.batch
    # what is printed and stored besides the measurements, for the benchmarker objects of this call only
    output = OutputOptions.from_args(args)
    subfolder = None
    rename_connection = ''
    rename_alias = ''
    if args.mode != 'read' and args.parallel_processes and args.numProcesses is not None:
        numProcesses = int(args.numProcesses)
        if not args.verbose_none:
            print(f"Start {numProcesses} independent processes")
        code = str(round(time.time()))
        # make a copy of result folder
        if args.result_folder is None:
            result_folder = './'
        else:
            result_folder = args.result_folder
        command_args = vars(args).copy()
        makedirs(result_folder+"/"+code)
        copy_config_atomic(args.config_folder+'/connections.config', result_folder+"/"+code+'/connections.config')#args.connection_file)
        copy_config_atomic(args.config_folder+'/queries.config', result_folder+"/"+code+'/queries.config')#args.query_file)
        if args.connection is not None:
            connections = [args.connection]
        else:
            with open(result_folder+"/"+code+'/connections.config', "r") as connections_file:
                connections_content = tools.parse_config(connections_file.read())
            connections = [c['name'] for c in connections_content]
            if not args.verbose_none:
                print(connections)
        for connection in connections:
            # only neccessary after merge
            command_args['parallel_processes'] = False
            command_args['numProcesses'] = None
            command_args['numStreams'] = numProcesses
            command_args['result_folder'] = result_folder+"/"+code
            command_args['copy_subfolder'] = True
            command_args['subfolder'] = connection
            command_args['connection'] = connection
            command_args['generate_evaluation'] = 'no'
            # Get the current UTC time
            current_time = utc_now()
            # Add 5 seconds to the current time
            seconds = 5 if 5 > numProcesses else numProcesses
            start_time = current_time + datetime.timedelta(seconds=seconds)
            command_args['start_time'] = start_time.strftime('%Y-%m-%d %H:%M:%S')
            pool_args = []#(dict(command_args),)]*numProcesses
            for i in range(numProcesses):
                command_args['stream_id'] = i+1
                pool_args.append((dict(command_args),))
            # Create a pool of subprocesses
            with mp.Pool(processes=int(numProcesses), initializer=init_worker_logging, initargs=(worker_logging_level(),)) as pool:
                # Map the arguments to the subprocess function
                multiple_results = pool.starmap_async(run_cli, pool_args)
                #multiple_results = pool.starmap_async(benchmarker.run_cli, [(k:v) for k,d in command_args.items()])
                multiple_results.get()#timeout=timeout)
                pool.close()
                pool.join()
        problems = tools.merge_partial_results(result_folder+"/", code, quiet=output.none)
        if problems:
            logger.error(f"{len(problems)} problem(s) when merging the result folder {code}")
        if args.generate_evaluation == 'yes':
            experiments = benchmarker(
                result_path=result_folder,#args.result_folder,
                code=code,
                batch=bBatch,
                fixedQuery=args.query,
                fixedConnection=args.connection,
                fixedAlias=args.connection_alias,
                output=output,
            )
            experiments.getConfig()
            experiments.readBenchmarks()
            run_evaluation(experiments, show_query_statistics=True)
            """
            benchmarker_times = evaluate.get_experiment_connection_properties(list_connections[0])['times']['total']
            # compute min of start and max of end for timespan
            times_start=[]
            times_end=[]
            for t in benchmarker_times:
                times_start.append(benchmarker_times[t]['time_start'])
                times_end.append(benchmarker_times[t]['time_end'])
            time_start = min(times_start)
            time_end = max(times_end)
            print(time_start, time_end, time_end-time_start)
            """
            return experiments
        return None
    else:
        if args.mode != 'read':
            # sleep before going to work
            if int(args.sleep) > 0:
                logger.debug(f"Sleeping {int(args.sleep)} seconds before going to work")
                time.sleep(int(args.sleep))
            # make a copy of result folder
            if args.result_folder is not None and not path.isdir(args.result_folder):
                makedirs(args.result_folder)
                copyfile(args.config_folder+'/connections.config', args.result_folder+'/connections.config')#args.connection_file)
                copyfile(args.config_folder+'/queries.config', args.result_folder+'/queries.config')#args.query_file)
            subfolder = args.subfolder
            if args.copy_subfolder and len(subfolder) > 0:
                if args.result_folder is None:
                    print("Subfolder logic only makes sense for existing result folders or for parallel processes. Sorry!")
                    print("Hint: 1) add -pp, or 2) add -r, or 3) remove -cs and -sf")
                    exit()
                if args.stream_id is not None:
                    client = int(args.stream_id)
                else:
                    client = 1
                while True:
                    if args.max_subfolders is not None and client > int(args.max_subfolders):
                        exit()
                    resultpath = args.result_folder+'/'+subfolder+'-'+str(client)
                    if not args.verbose_none:
                        print(f"Checking if {resultpath} is suitable folder for free job number")
                    if path.isdir(resultpath):
                        client = client + 1
                        waiting = random.randint(1, 10)
                        if not args.verbose_none:
                            print(f"Sleeping {waiting} seconds before checking for next free job number")
                        time.sleep(waiting)
                    else:
                        if not args.verbose_none:
                            print(f"{resultpath} is a suitable folder for free job number")
                        makedirs(resultpath)
                        break
                subfolder = subfolder+'-'+str(client)
                rename_connection = args.connection+'-'+str(client)
                if not args.verbose_none:
                    print(f"Rename connection {args.connection} to {rename_connection}")
                rename_alias = args.connection_alias+'-'+str(client)
                if not args.verbose_none:
                    print(f"Rename alias {args.connection_alias} to {rename_alias}")
            # sleep before going to work
            if args.start_time is not None:
                wait_until(args.start_time, verbose=not args.verbose_none)
        # handle parallel streams
        stream_id = args.stream_id
        stream_shuffle = args.stream_shuffle
        # overwrite parameters of workload queries
        # settings that override those of every query, for the benchmarker of this call only
        query_template = query_template_from_args(args)
        if hasattr(args, 'numStreams'):
            numStreams = args.numStreams
        else:
            numStreams = 1
        # dbmsbenchmarker with reporter
        experiments = benchmarker(
            result_path=args.result_folder,
            working=args.working,
            batch=bBatch,
            subfolder=subfolder,#args.subfolder,
            fixedQuery=args.query,
            fixedConnection=args.connection,
            fixedAlias=args.connection_alias,
            rename_connection=rename_connection,
            rename_alias=rename_alias,
            numProcesses=args.numProcesses,
            numStreams=numStreams,
            stream_id=stream_id,
            stream_shuffle=stream_shuffle,
            seed=args.seed,
            output=output,
            query_template=query_template)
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
        # why?
        experiments.getConfig(args.config_folder, args.connection_file, args.query_file)
        # switch for args.mode
        if args.mode == 'read':
            experiments.readBenchmarks()
        elif args.mode == 'run':
            if experiments.continuing:
                experiments.continueBenchmarks(overwrite = True)
            else:
                experiments.runBenchmarks()
            if args.connection is None:
                if stream_id is None:
                    print(f'Experiment {experiments.code} has been finished')
                else:
                    print(f'Experiment {experiments.code} stream {stream_id} has been finished')
            else:
                if stream_id is None:
                    print(f'Experiment {experiments.code} for {args.connection} has been finished')
                else:
                    print(f'Experiment {experiments.code} stream {stream_id} for {args.connection} has been finished')
        elif args.mode == 'continue':
            if experiments.continuing:
                experiments.continueBenchmarks(overwrite = False)
            else:
                print("Continue needs result folder")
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
        return experiments

def run_evaluation(experiments, show_query_statistics=False, skip_component_metrics=False):
        """
        Computes the evaluation of an experiment (evaluation.json) and prints a summary.

        The summary names the workload, the number of successful queries, runs, clients and streams and the order of the
        queries, and shows errors, warnings, connection and run times and queries per hour of the successful queries.

        :param experiments: Benchmarker of the experiment
        :param show_query_statistics: Also print the statistics of each query
        :param skip_component_metrics: Do not collect the monitoring metrics of the components, see evaluator
        """
        # generate evaluation cube
        experiments.overwrite = True
        # show some evaluations
        evaluator.evaluator(experiments, load=False, force=True, skip_component_metrics=skip_component_metrics)
        result_folder = experiments.path #args.result_folder if not args.result_folder is None else "./"
        evaluate = dbmsbenchmarker.inspector.inspector(result_folder)
        evaluate.load_experiment("")#experiments.code)
        print("Show Evaluation")
        print("===============")
        # show aggregated statistics per query
        list_queries = evaluate.get_experiment_list_queries()
        query_properties = evaluate.get_experiment_query_properties()
        def map_index_to_queryname_simple(numQuery):
            """Title of a query by its number (as a string), or the number if it has none."""
            if numQuery in query_properties and 'config' in query_properties[numQuery] and 'title' in query_properties[numQuery]['config']:
                return query_properties[numQuery]['config']['title']
            else:
                return numQuery
        if show_query_statistics:
            for numQuery in list_queries:
                df1, df2 = evaluate.get_measures_and_statistics_merged(numQuery)
                header = df2.columns
                if not df2.empty:
                    print(f"Q{numQuery}: {map_index_to_queryname_simple(str(numQuery))}")
                    print(tabulate(df2,headers=header, tablefmt="grid", floatfmt=".2f"))
        workload_properties = evaluate.get_experiment_workload_properties()
        def map_index_to_queryname(numQuery):
            """Title of a query by its label ``Q<number>``, or the label if it has none."""
            if numQuery[1:] in query_properties and 'config' in query_properties[numQuery[1:]] and 'title' in query_properties[numQuery[1:]]['config']:
                return query_properties[numQuery[1:]]['config']['title']
            else:
                return numQuery
        print(workload_properties['name'], ":", workload_properties['intro'])
        # get queries and dbms
        list_queries_all = evaluate.get_experiment_list_queries()
        dbms_filter = []
        for q in list_queries_all:
            df = evaluate.get_timer(q, "execution")
            if len(list(df.index)) > 0:
                dbms_filter = list(df.index)
                print(f"First successful query: Q{q}")
                break
        list_queries = evaluate.get_survey_successful(timername='run', dbms_filter=dbms_filter)
        if 'numRun' in experiments.connectionmanagement:
            num_run = experiments.connectionmanagement['numRun']
        else:
            num_run = 1
        if 'numProcesses' in experiments.connectionmanagement:
            num_processes = experiments.connectionmanagement['numProcesses']
        else:
            num_processes = 1
        if 'numStreams' in experiments.connectionmanagement:
            num_streams = experiments.connectionmanagement['numStreams']
        else:
            num_streams = 1
        #####################
        if len(dbms_filter) > 0:
            print("Limited to:", dbms_filter)
        print("Number of successful queries:", len(list_queries))
        print("Number of runs per query:", num_run)
        print("Number of max. parallel clients per stream:", int(num_processes))
        print("Number of parallel independent streams:", int(num_streams))
        if 'ordering' in evaluate.benchmarks.protocol:
            print("Ordering of queries:")
            if isinstance(evaluate.benchmarks.protocol['ordering'], list):
                print(evaluate.benchmarks.protocol['ordering'])
            else:
                for k,v in evaluate.benchmarks.protocol['ordering'].items():
                    print(f"Stream {k}: {v}")
        #####################
        df = evaluate.get_total_errors(dbms_filter=dbms_filter).T
        pd.set_option("display.max_rows", None)
        pd.set_option('display.max_colwidth', None)
        pd.set_option('display.max_rows', 500)
        pd.set_option('display.max_columns', 500)
        pd.set_option('display.width', 1000)
        num_errors = df.sum().sum()
        print(f"\n### Errors (failed queries): {num_errors}")
        if num_errors > 0:
            df.index = df.index.map(map_index_to_queryname)
            all_false_rows = df.apply(lambda row: all(row == False), axis=1)  # noqa: E712
            df_filtered = df[~all_false_rows]
            print(df_filtered)
        else:
            print("No errors")
        #####################
        df = evaluate.get_total_warnings(dbms_filter=dbms_filter).T
        num_warnings = df.sum().sum()
        print(f"\n### Warnings (result mismatch): {num_warnings}")
        if num_warnings > 0:
            df.index = df.index.map(map_index_to_queryname)
            all_false_rows = df.apply(lambda row: all(row == False), axis=1)  # noqa: E712
            df_filtered = df[~all_false_rows]
            print(df_filtered)
        else:
            print("No warnings")
        #####################
        df = evaluate.get_aggregated_experiment_statistics(type='timer', name='connection', query_aggregate='Median', total_aggregate='Geo', dbms_filter=dbms_filter)
        df = (df/1000.0).sort_index()
        if not df.empty:
            print("\n### Geometric Mean of Medians of Connection Times (only successful) [s]")
            df.columns = ['average connection time [s]']
            df = df.reindex(index=tools.natural_sort(df.index))
            print(df.round(2))
        #####################
        df = evaluate.get_aggregated_experiment_statistics(type='timer', name='connection', query_aggregate='Max', total_aggregate='Max', dbms_filter=dbms_filter)
        df = (df/1000.0).sort_index()
        if not df.empty:
            print("\n### Max of Connection Times (only successful) [s]")
            df.columns = ['max connection time [s]']
            df = df.reindex(index=tools.natural_sort(df.index))
            print(df.round(2))
        #####################
        df = evaluate.get_aggregated_experiment_statistics(type='timer', name='run', query_aggregate='Median', total_aggregate='Geo', dbms_filter=dbms_filter)
        df = (df/1000.0).sort_index()
        if not df.empty:
            print("\n### Geometric Mean of Medians of Run Times (only successful) [s]")
            df.columns = ['average run time [s]']
            df = df.reindex(index=tools.natural_sort(df.index))
            print(df.round(2))
        #####################
        df = evaluate.get_aggregated_experiment_statistics(type='timer', name='run', query_aggregate='Max', total_aggregate='Sum', dbms_filter=dbms_filter).astype('float')/1000.
        if not df.empty:
            print("### Sum of Maximum Run Times per Query (only successful) [s]")
            df.columns = ['sum of max run times [s]']
            df = df.reindex(index=tools.natural_sort(df.index))
            print(df.round(2))
        #####################
        df = num_processes*float(len(list_queries))*3600./df
        if not df.empty:
            print(f"### Queries per Hour (only successful) [QpH] - {int(num_processes)}*{int(len(list_queries))}*3600/(sum of max run times)")
            df.columns = ['queries per hour [Qph]']
            df = df.reindex(index=tools.natural_sort(df.index))
            print(df.round(2))
        df_tpx = df.copy()
        #####################
        times_start = dict()
        times_end = dict()
        times_numbers = dict()
        tpx_sum = dict()
        for connection_nr, connection in evaluate.benchmarks.dbms.items():
            c = connection.connectiondata
            if 'orig_name' in c:
                orig_name = c['orig_name']
            else:
                orig_name = c['name']
            benchmarker_times_dict = evaluate.get_experiment_connection_properties(c['name'])
            if len(benchmarker_times_dict) > 0:
                # raises KeyError if the connection has no times
                benchmarker_times_dict['times']['total']
            if len(orig_name) > 0: #'orig_name' in c:
                if orig_name not in tpx_sum:
                    tpx_sum[orig_name] = 0
                if orig_name not in times_start:
                    times_start[orig_name] = []
                    times_end[orig_name] = []
                    times_numbers[orig_name] = 0
                if c['name'] in df_tpx.index:
                    tpx_sum[orig_name] = tpx_sum[orig_name] + df_tpx.loc[c['name']]['queries per hour [Qph]']
                    times_numbers[orig_name] = times_numbers[orig_name] + 1
                for q in experiments.protocol['query']:
                    times = experiments.protocol['query'][q]
                    if "ends" in times and c['name'] in times["ends"]:
                        time_start = int(datetime.datetime.timestamp(datetime.datetime.strptime(times["starts"][c['name']],'%Y-%m-%d %H:%M:%S.%f')))
                        time_end = int(datetime.datetime.timestamp(datetime.datetime.strptime(times["ends"][c['name']],'%Y-%m-%d %H:%M:%S.%f')))
                        times_start[orig_name].append(time_start)
                        times_end[orig_name].append(time_end)
            if tpx_sum[orig_name] == 0:
                del tpx_sum[orig_name]
        if len(tpx_sum) > 0:
            print("### Queries per Hour (only successful) [QpH] - Sum per DBMS")
            df = pd.DataFrame.from_dict(tpx_sum, orient='index', columns=['queries per hour [Qph]'])
            df.index.name = 'DBMS'
            df = df.reindex(index=tools.natural_sort(df.index))
            print(df.round(2))
        tpx_total = dict()
        if len(times_start) > 0:
            for c in times_start:
                if len(times_start[c]) > 0:
                    time_start = min(times_start[c])
                    time_end = max(times_end[c])
                    time_span = time_end-time_start
                    if time_span == 0:
                        # if it is very fast (by error?), we still need a positive number
                        time_span = 1
                    num_results = times_numbers[c]
                    tpx = round(num_run*num_results*float(len(list_queries))*3600./(time_span), 2)
                    tpx_total[c] = {'queries per hour [Qph]': tpx, 'formula': f"{num_run}*{num_results}*{int(len(list_queries))}*3600/{time_span}"}
            if len(tpx_total) > 0:
                print("### Queries per Hour (only successful) [QpH] - (max end - min start)")
                df = pd.DataFrame.from_dict(tpx_total, orient='index')#, columns=['queries per hour [Qph]'])
                df.index.name = 'DBMS'
                df = df.reindex(index=tools.natural_sort(df.index))
                print(df)
        print(f"Experiment {experiments.code} has been finished")
        return evaluate



