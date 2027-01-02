"""
    Helper classes and functions for benchmarking, timing, usage of JDBC, result DataFrame for the Python Package DBMS Benchmarker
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
from statistics import mean, median, stdev
import numpy as np
import jaydebeapi
from timeit import default_timer #as timer
import time
import pandas as pd
import logging
import math
import re
import ast
from os import path
from types import SimpleNamespace
import warnings

from dbmsbenchmarker import benchmarker, monitor, resultsets

logger = logging.getLogger(__name__)

#: colours of the DBMS, in the order they are added: the ten colours of matplotlib's default cycle (tab10)
DBMS_COLORS = ['#1f77b4', '#ff7f0e', '#2ca02c', '#d62728', '#9467bd',
               '#8c564b', '#e377c2', '#7f7f7f', '#bcbd22', '#17becf']

def _set_stmt_parms(self, prep_stmt, parameters):
        # also sets the timeout of the cursor, see dbms.executeQuery()
        for i in range(len(parameters)):
            prep_stmt.setObject(i + 1, parameters[i])
        prep_stmt.setQueryTimeout(getattr(self, 'query_timeout', 0))

jaydebeapi.Cursor._set_stmt_parms = _set_stmt_parms

def _to_decimal_or_integer(rs, col):
        # jaydebeapi's converter for DECIMAL/NUMERIC expects java.math.BigDecimal; some drivers
        # return java.math.BigInteger there (ClickHouse UInt64, e.g. count()), which float() rejects
        java_val = rs.getObject(col)
        if java_val is None:
            return
        if hasattr(java_val, 'scale'):
            if java_val.scale() == 0:
                return java_val.longValue()
            return java_val.doubleValue()
        if hasattr(java_val, 'bitLength'):
            # BigInteger: the text keeps values beyond the range of a Java long
            return int(str(java_val))
        return float(java_val)

# read when jaydebeapi connects the first time
jaydebeapi._DEFAULT_CONVERTERS['DECIMAL'] = _to_decimal_or_integer
jaydebeapi._DEFAULT_CONVERTERS['NUMERIC'] = _to_decimal_or_integer

def _shim_jpype_thread_attach():
    """
    jaydebeapi.connect() calls jpype.isThreadAttachedToJVM() and jpype.attachThreadToJVM().
    JPype deprecates both in favour of java.lang.Thread.isAttached() and java.lang.Thread.attach(),
    and jaydebeapi is no longer maintained. Replace both module functions by wrappers that use
    the new API (the JVM is running when jaydebeapi calls them) and fall back to the old
    functions on JPype releases without it.
    """
    try:
        import jpype
    except ImportError:
        return
    original_is_attached = getattr(jpype, 'isThreadAttachedToJVM', None)
    original_attach = getattr(jpype, 'attachThreadToJVM', None)
    if getattr(original_is_attached, '_dbmsbenchmarker_shim', False):
        return
    def _thread_class():
        """java.lang.Thread if it has isAttached() and attach(), else None. Needs a running JVM."""
        thread = jpype.JClass('java.lang.Thread')
        if hasattr(thread, 'isAttached') and hasattr(thread, 'attach'):
            return thread
        return None
    def isThreadAttachedToJVM():
        """True if the current thread is attached to the JVM."""
        thread = _thread_class()
        if thread is not None:
            return bool(thread.isAttached())
        return original_is_attached()
    def attachThreadToJVM():
        """Attach the current thread to the JVM."""
        thread = _thread_class()
        if thread is not None:
            thread.attach()
            return
        original_attach()
    isThreadAttachedToJVM._dbmsbenchmarker_shim = True
    attachThreadToJVM._dbmsbenchmarker_shim = True
    jpype.isThreadAttachedToJVM = isThreadAttachedToJVM
    jpype.attachThreadToJVM = attachThreadToJVM

_shim_jpype_thread_attach()


class timer():
    """
    Container for storing benchmarks (times).
    This is a list (queries) of lists (connections) of lists (runs).
    Use this by
    - loop over queries q
    -- loop over connections c
    --- startTimer()
    --- making n benchmarks for q and c
    ---- startTimerRun() and abortTimerRun() / finishTimerRun()
    --- abortTimer() or finishTimer()
    """
    header_stats = ["DBMS [ms]", "n", "mean", "stdev", "cv %", "qcod %", "iqr", "median", "min", "max"]
    def __init__(self, name):
        """
        Stores name of benchmark container (e.g. execution or data transfer)

        :param name: Name of benchmark times container
        :return: returns nothing
        """
        self.name = name
        self.start = 0
        self.end = 0
        self.currentQuery = 0
        self.stackable = True # this timer will be considered in stacked bar charts (sums up parts of benchmarks times)
        self.perRun = True # this timer measures per run (respects warmup/cooldown)
        self.clearBenchmarks()
    def clearBenchmarks(self):
        """
        Clears all benchmark related data

        :return: returns nothing
        """
        self.times = []
        self.stats = []
    @staticmethod
    def getStats(data):
        """
        Computes statistics to list of data.
        This is: mean, median, stdev, cv (coefficient of variation), qcod (Quartile coefficient of dispersion), iqr (Interquartile range), min and max.

        :param data: List of numbers
        :return: returns 6 statistical numbers as a list
        """
        # remove missing values for all statistics: None, or NaN as read from the CSV files (runs filled in after maxTime)
        data = [x for x in data if x is not None and x == x]
        # remove zeros for some statistics
        data_no_zeros = list(filter((0.0).__ne__, data))
        if len(data_no_zeros) == 0:
            # we do not want to have an empty list
            data_no_zeros = data
        result = []
        numRun = len(data)
        if numRun == 0:
            return [0, 0, 0, 0, 0, 0, 0, 0, 0]
        t_mean = mean(data)
        t_stdev = stdev(data) if numRun > 1 else 0
        t_cv = t_stdev / t_mean * 100.0 if t_mean > 0 and t_stdev > 0 else 0
        t_median = median(data_no_zeros)
        t_min = min(data_no_zeros)
        t_max = max(data_no_zeros)
        Q1 = np.percentile(data_no_zeros,25)
        Q3 = np.percentile(data_no_zeros,75)
        t_qcod = 100.0 * (Q3 - Q1) / (Q3 + Q1) if Q3 + Q1 > 0 else 0
        t_iqr = Q3 - Q1 if Q3 - Q1 > 0 else 0
        result = [numRun, t_mean, t_stdev, t_cv, t_qcod, t_iqr, t_median, t_min, t_max]
        return result
    def startTimer(self, numQuery, query, nameConnection):
        """
        Stores number of warmup runs and benchmark runs.
        Also clears data of current query.
        This is a dict (connections) of lists (benchmark runs)
        Starts benchmark of one single connection with fixed query.
        Clears list of numbers of runs of current connection.

        :param query: Query object
        :param numRun: Number of benchmarking runs
        :return: returns nothing
        """
        self.nameConnection = nameConnection
        self.startTimerQuery(numQuery, query)#numWarmup, numRun)
        self.startTimerConnection()
        while len(self.times) <= self.currentQuery:
            self.times.append({})
            self.stats.append({})
        if len(self.times) >= self.currentQuery and self.nameConnection in self.times[self.currentQuery]:
            logger.debug("Benchmark "+self.name+" has already been done")
    def abortTimer(self):
        """
        Augments list of benchmarks of current connection by filling missing values with 0.

        :return: returns nothing
        """
        self.abortTimerConnection()
    def cancelTimer(self):
        """
        All benchmarks are set to 0. Timer will be ignored

        :return: returns nothing
        """
        self.cancelTimerConnection()
    def finishTimer(self):
        """
        Appends completed benchmarks to storage.
        This is a list of benchmarks (runs).
        Appends completed benchmarks of one single query to storage.
        This is a dict (connections) of lists (benchmark runs).

        :return: returns nothing
        """
        self.finishTimerConnection()
        self.finishTimerQuery()
        self.times[self.currentQuery][self.nameConnection] = self.time_c
        self.stats[self.currentQuery][self.nameConnection] = self.stat_c
    def skipTimer(self, numQuery, query, nameConnection):
        """
        Skips the timer, that is and empty list of measures is appended.

        :param numQuery: Number of query
        :param query: Query object of the query
        :param nameConnection: Name of the connection
        :return: returns nothing
        """
        self.nameConnection = nameConnection
        self.startTimerQuery(numQuery, query)#numWarmup, numRun)
        while len(self.times) <= self.currentQuery:
            self.times.append({})
            self.stats.append({})
        self.finishTimerQuery()
    def startTimerQuery(self, numQuery, query):# numWarmup, numRun):
        """
        Starts new (current) query and stores the query object of it.

        :param numQuery: Number of query
        :param query: Query object of the query
        :return: returns nothing
        """
        self.currentQuery = numQuery-1
        self.query = query
    def finishTimerQuery(self):
        """
        Purpose is to stop recording timer of a query.
        Does nothing currently.

        :return: returns nothing
        """
        pass
    def startTimerConnection(self):
        """
        Starts recording measures of one single connection with fixed query.
        Clears list of numbers of runs of current connection.

        :return: returns nothing
        """
        self.time_c = []
        self.stat_c = []
    def abortTimerConnection(self):
        """
        Augments list of benchmarks of current connection by filling missing values with 0.

        :return: returns nothing
        """
        # fill missing runs with 0
        self.time_c.extend([0]*(self.query.numRun-len(self.time_c)))
    def cancelTimerConnection(self):
        """
        Augments list of benchmarks of current connection by filling missing values with 0.

        :return: returns nothing
        """
        # fill missing runs with 0
        self.time_c = [0]*(self.query.numRun)
    def finishTimerConnection(self):
        """
        Appends completed benchmarks to storage.
        This is a list of benchmarks (runs).

        :return: returns nothing
        """
        # compute statistics, ignore warmup
        if self.perRun:
            self.stat_c = timer.getStats(self.time_c[self.query.numRunBegin:self.query.numRunEnd])
        else:
            self.stat_c = timer.getStats(self.time_c)
    def startTimerRun(self):
        """
        Starts benchmark of one single run.
        This starts a timer.

        :return: returns nothing
        """
        self.start = default_timer()
    def finishTimerRun(self):
        """
        Ends benchmark of one single run.
        Computes duration in ms.
        Benchmark is stored in list (fixed query, one connection)

        :return: returns duration of current benchmark
        """
        self.end = default_timer()
        duration = self.end - self.start
        self.time_c.append(1000.0*duration)
        return self.end - self.start
    def abortTimerRun(self):
        """
        Ends benchmark of one single run.
        Same as finishTimerRun(), but time is set to 0 due to error.

        :return: returns 0
        """
        # same as finishTimerRun(), but time is 0
        self.end = self.start
        duration = self.end - self.start
        self.time_c.append(1000.0*duration)
        return self.end - self.start
    def appendTimes(self, times, query):# numWarmup):
        """
        Appends results of one single query.
        This is a list (connections) of benchmarks (runs).
        It also computes statistics and thereby ignores warmup runs.

        :param numWarmup: Number of warmup runs
        :return: returns nothing
        """
        if len(times)>0:
            if self.perRun:
                stats = {k: timer.getStats(v[query.numRunBegin:query.numRunEnd]) for k,v in times.items()}
            else:
                stats = {k: timer.getStats(v) for k,v in times.items()}
        else:
            stats = {}
        self.times.append(times)
        self.stats.append(stats)
    def checkForBenchmarks(self, numQuery, nameConnection = None):
        """
        Checks if there is a list of benchmark runs for a given query and connection.

        :param numQuery: Number of query
        :param nameConnection: Name of connection
        :return: True if benchmark results are present
        """
        if nameConnection is None:
            return (len(self.times) >= numQuery)
        return (len(self.times) >= numQuery and nameConnection in self.times[numQuery-1])
    def checkForSuccessfulBenchmarks(self, numQuery, nameConnection = None):
        """
        Checks if there is a list of benchmark runs for a given query and connection and not all times are zero.

        :param numQuery: Number of query
        :param nameConnection: Name of connection
        :return: True if benchmark results are present
        """
        existing = self.checkForBenchmarks(numQuery, nameConnection)
        if nameConnection is not None:
            return(existing and not all(v == 0 for v in self.times[numQuery-1][nameConnection]))
        return(existing and not all(v == 0 for k,c in self.times[numQuery-1].items() for v in c))
    def tolist(self, numQuery):
        """
        Returns benchmarks of a given query as a list of lists.

        :param numQuery: Number of query
        :return: List of lists of benchmark times
        """
        l = [v for k,v in self.times[numQuery-1].items()]  # noqa: E741
        return l
    def toDataFrame(self, numQuery):
        """
        Returns benchmarks of a given query as a DataFrame (rows=dbms, cols=benchmarks).

        :param numQuery: Number of query
        :return: DataFrame of benchmark times
        """
        data =list(zip([[k] for k,v in self.times[numQuery-1].items()],[v for k,v in self.times[numQuery-1].items()]))
        # correct nesting 
        data2 = [[item for item in sublist] for sublist in data]
        l = [[item for sublist2 in sublist for item in sublist2] for sublist in data2]  # noqa: E741
        # convert times to DataFrame
        df = pd.DataFrame.from_records(l)
        return df
    def factors(self, numQuery, factor='mean'):
        """
        Factor of each connection at a query: its mean (or median) divided by the smallest one, rounded to 2 digits.

        A failed run counts as 0 in the mean, and warmup and cooldown runs are left out, see getStats(). These are the
        factors of dataframehelper.addFactor(), without building the table of statistics.

        :param numQuery: Number of query
        :param factor: Column of header_stats to take as basis: ``mean`` or ``median``
        :return: Dict, connection name to factor; without the connections that have no time other than 0
        """
        column = timer.header_stats.index(factor) - 1
        values = {c: stats[column] for c, stats in self.stats[numQuery-1].items() if any(v != 0 for v in stats[1:])}
        minimum = min(values.values(), default=0)
        return {c: round(float(v/minimum if minimum > 0 else v), 2) for c, v in values.items()}
    def statsToDataFrame(self, numQuery):
        """
        Returns statistics of a given query as a DataFrame (rows=dbms, cols=statisticd).

        :param numQuery: Number of query
        :return: DataFrame of benchmark statistics
        """
        data =list(zip([[k] for k,v in self.stats[numQuery-1].items()],[v for k,v in self.stats[numQuery-1].items()]))
        # correct nesting 
        data2 = [[item for item in sublist] for sublist in data]
        l = [[item for sublist2 in sublist for item in sublist2] for sublist in data2]  # noqa: E741
        # convert times to DataFrame
        df = pd.DataFrame.from_records(l)
        if df.empty:
            logger.debug("no values")
            return df
        # format times for output
        header = timer.header_stats.copy()
        df.columns = header
        return df




def store_formats(store):
    """
    Formats of the stored result set of the first run, from ``store`` of the timer ``datatransfer``.

    ``dataframe`` and ``pandas`` (a pickle in earlier versions) are read as ``parquet``, with a warning.

    :param store: A format or a list of formats: ``parquet``, ``csv``
    :return: List of formats
    """
    formats = [store] if isinstance(store, str) else list(store)
    for old in ('dataframe', 'pandas'):
        if old in formats:
            logger.warning(f"store: '{old}' is no longer written, the result set is stored as 'parquet'")
            formats = ['parquet' if f == old else f for f in formats]
    return formats


class query():
    """
    A query of the workload: its configuration from queries.config, with defaults for missing values.

    :param querydict: Configuration of the query: query, numRun, numWarmup, numCooldown, timer, parameter, ...
    """
    # Deprecated: settings that override those of every query, process-wide. A benchmarker merges them into
    # queries.config if it is not given its own (benchmarker(query_template=...)); query objects no longer apply them.
    template = None
    def __init__(self, querydict):
        """
        Creates object and stores data given in dict into object.

        :param query: Dict containing query infos - query, numRun, numParallel, withData, warmup, cooldown, title
        :return: returns nothing
        """
        self.maxTime = None
        self.numRunStd = 1
        self.numRun = 0
        self.numParallel = 1
        self.warmup = 0
        self.cooldown = 0
        self.active = True
        self.title = ''
        self.DBMS = {}
        self.parameter = {}
        self.withData = False
        self.storeData = False
        self.result = ""
        self.restrict_precision = None
        self.sorted = False
        self.storeResultSet = False
        self.storeResultSetFormat = []
        self.queryList = []
        self.query = ""
        self.withConnect = False
        self.timer = {}
        self.timer['connection'] = {}
        self.timer['connection']['active'] = False
        self.timer['datatransfer'] = {}
        self.timer['datatransfer']['active'] = False
        self.delay_connect = 0
        self.delay_run = 0
        # legacy naming
        self.dictToObject(querydict)
        if self.numRun == 0:
            self.numRun = self.numRunStd
        self.numRunBegin = self.warmup
        self.numRunEnd = self.numRun-self.cooldown
        self.timer['run'] = {'active': True}
        self.timer['session'] = {'active': True}
    def dictToObject(self, query):  # noqa: C901
        """
        Converts dict into object.
        Sets missing values to defaults.

        :param query: Dict containing query infos - query, numRun, numParallel, withData, warmup, cooldown, title
        :return: returns nothing
        """
        if 'query' in query:
            self.query = query['query']
        if 'maxTime' in query:
            # 0=unlimited, as for timeout
            self.maxTime = float(query['maxTime']) if query['maxTime'] else None
        if 'numRun' in query:
            self.numRun = int(query['numRun'])
        if 'numParallel' in query:
            self.numParallel = int(query['numParallel'])
        if 'active' in query:
            self.active = query['active']
        if 'numWarmup' in query:
            self.warmup = int(query['numWarmup'])
        if 'numCooldown' in query:
            self.cooldown = int(query['numCooldown'])
        if 'delay' in query:
            self.delay_run = float(query['delay'])
        if 'title' in query:
            self.title = query['title']
        if 'DBMS' in query:
            self.DBMS = query['DBMS']
        if 'parameter' in query:
            self.parameter = query['parameter']
        # timerExecution
        if 'timer' in query:
            self.timer = joinDicts(self.timer, query['timer'])
            self.timer['execution'] = {}
            self.timer['execution']['active'] = True
        # timerTransfer
        if 'datatransfer' in self.timer:
            if self.timer['datatransfer']['active']:
                self.withData = True
            if 'compare' in self.timer['datatransfer'] and self.timer['datatransfer']['compare']:
                self.result = self.timer['datatransfer']['compare']
                self.storeData = True
                self.storeResultSet = True
                self.storeResultSetFormat = ['parquet']
            if 'precision' in self.timer['datatransfer']:
                self.restrict_precision = self.timer['datatransfer']['precision']
                self.storeData = True
                self.storeResultSet = True
                self.storeResultSetFormat = ['parquet']
            if 'sorted' in self.timer['datatransfer']:
                self.sorted = self.timer['datatransfer']['sorted']
                self.storeData = True
                self.storeResultSet = True
                self.storeResultSetFormat = ['parquet']
            if 'store' in self.timer['datatransfer']:
                if self.timer['datatransfer']['store'] == False:  # noqa: E712
                    self.storeResultSet = False
                    self.storeData = False
                    self.storeResultSetFormat = []
                else:
                    self.storeResultSet = True
                    self.storeData = True
                    if not self.timer['datatransfer']['store'] == True:  # noqa: E712
                        self.storeResultSetFormat = store_formats(self.timer['datatransfer']['store'])
        # timerConnect
        if 'connection' in self.timer:
            if self.timer['connection']['active']:
                self.withConnect = True
            if 'delay' in self.timer['connection']:
                self.delay_connect = float(self.timer['connection']['delay'])
        # we do not have a query string, but a list of (other) queries
        if 'queryList' in query:
            self.queryList = query['queryList']



def formatDuration(ms):
    """
    Formats duration given in ms to HH:ii:ss and using "," for 1000s

    :param ms: Time given in ms
    :return: returns formatted string
    """
    # rounded up
    seconds = int(math.ceil(ms/1000)%60)
    minutes = int(math.ceil((ms-1000*seconds)/(1000*60))%60)
    hours = int(math.ceil((ms-1000*seconds-1000*60*minutes)/(1000*60*60)))#%24)
    s = f"{ms:,.2f}ms = {hours:0>2d}:{minutes:0>2d}:{seconds:0>2d}"
    return s


class DBMSNotReachable(ConnectionError):
    """The DBMS did not accept a connection within the time to wait for it (e.g. it is restarting)."""


class dbms():
    """
    Container for storing queries.
    This converts a dict read from json to an object.
    It also checks values and sets defaults.
    """
    jars = []
    currentAnonymChar = 65
    anonymizer = {}
    deanonymizer = {}
    dbmscolors = {}
    def __init__(self, connectiondata, anonymous = False, quiet = False, anonymous_name = None):
        """
        Converts dict into object.
        Anonymizes dbms if activated.

        :param connectiondata: Dict containing connection infos
        :param anonymous: Anonymize the name of the connection
        :param quiet: Print nothing when connecting (option -vn)
        :param anonymous_name: Name of an anonymous connection without alias; None takes the next letter of a
            counter shared by the whole process
        :return: returns nothing
        """
        self.quiet = quiet
        self.connectiondata = connectiondata
        self.connection = None
        self.cursor = None
        self.product = "unknown"
        self.version = "unknown"
        self.driver = "unknown"
        self.driverversion = "unknown"
        if 'JDBC' in connectiondata and connectiondata['JDBC']['jar'] not in dbms.jars:
            if isinstance(connectiondata['JDBC']['jar'], list):
                # accept list of jars
                dbms.jars.extend(connectiondata['JDBC']['jar'])
            else:
                # append single jar
                dbms.jars.append(connectiondata['JDBC']['jar'])
        if 'version' not in self.connectiondata:
            self.connectiondata['version'] = "-"
        if 'info' not in self.connectiondata:
            self.connectiondata['info'] = ""
        if 'active' not in self.connectiondata:
            self.connectiondata['active'] = True
        self.anonymous = anonymous
        # anonymous dbms get ascending char as name
        if self.anonymous:
            if 'alias' in self.connectiondata and len(self.connectiondata['alias']) > 0:
                # rename using docker alias names
                # the name of a connection may be written in lower case
                docker, docker_alias = connectiondata.get('docker', ''), connectiondata.get('docker_alias', '')
                self.name = connectiondata['name']
                if docker and docker_alias:
                    self.name = re.sub(re.escape(docker), lambda _: docker_alias, self.name, flags=re.IGNORECASE)
                if self.name == connectiondata['name']:
                    self.name = connectiondata['alias']
                logger.info("Alias for "+self.connectiondata['name']+" is "+self.name)
                """
                if self.connectiondata['alias'] in dbms.anonymizer.values():
                    # rename first occurance of alias
                    old_origin = dbms.deanonymizer[self.connectiondata['alias']]
                    old_alias = self.connectiondata['alias']+" "+chr(dbms.currentAnonymChar)
                    dbms.currentAnonymChar = dbms.currentAnonymChar + 1
                    dbms.anonymizer[old_origin] = old_alias
                    dbms.deanonymizer[old_alias] = old_origin
                    logger.info("Alias for "+old_origin+" became "+old_alias)
                if self.connectiondata['alias'] in dbms.anonymizer.values() or self.connectiondata['alias']+" A" in dbms.anonymizer.values():
                    # rename this occurance
                    self.name = self.connectiondata['alias']+" "+chr(dbms.currentAnonymChar)
                    dbms.currentAnonymChar = dbms.currentAnonymChar + 1
                else:
                    self.name = self.connectiondata['alias']
                """
            elif anonymous_name is not None:
                self.name = anonymous_name
            else:
                self.name = "DBMS "+chr(dbms.currentAnonymChar)
                dbms.currentAnonymChar = dbms.currentAnonymChar + 1
            logger.info("Alias for "+self.connectiondata['name']+" is "+self.name)
        else:
            self.name = self.connectiondata['name']
        dbms.anonymizer[self.connectiondata['name']] = self.name
        dbms.deanonymizer[self.name] = self.connectiondata['name']
        # is there a limit for parallel processes?
        # =1 means: not parallel
        # =0 means: take global setting
        if 'numProcesses' not in self.connectiondata:
            self.connectiondata['numProcesses'] = 0
        # color of dbms
        if self.connectiondata['active']:
            dbms.dbmscolors[self.name] = DBMS_COLORS[len(dbms.dbmscolors) % len(DBMS_COLORS)]
    def connect(self):
        """
        Connects to one single dbms.
        Currently only JDBC is supported.

        :return: returns nothing
        """
        if 'JDBC' in self.connectiondata:
            # Set JVM options
            """
            jvm_options = [
                "-Xms128m",  # Initial heap size
                "-Xmx256m",  # Maximum heap size
                "-XX:+PrintGCDetails",  # Print GC details
                "-XX:+PrintGCTimeStamps",  # Print GC timestamps
                "-verbose:gc"  # Enable GC verbose output
            ]
            """
            if 'options' in self.connectiondata['JDBC']:
                jvm_options = self.connectiondata['JDBC']['options']
                if not self.quiet:
                    logger.info(f"JVM options: {jvm_options}")
            else:
                jvm_options = []
            self.connection = jaydebeapi.connect(
                self.connectiondata['JDBC']['driver'],
                self.connectiondata['JDBC']['url'],
                self.connectiondata['JDBC']['auth'],
                dbms.jars, jvm_options)#["-Xms1g", "-Xmx1g", "-XX:+PrintFlagsFinal"])
            try:
                self.metadata = self.connection.jconn.getMetaData()
                self.product = self.metadata.getDatabaseProductName()
                self.version = self.metadata.getDatabaseProductVersion()
                self.driver = self.metadata.getDriverName()
                self.driverversion = self.metadata.getDriverVersion()
                self.connectiondata['product'] = self.product
                self.connectiondata['version'] = self.version
                self.connectiondata['driver'] = self.driver
                self.connectiondata['driverversion'] = self.driverversion
                if not self.quiet:
                    logger.info(f"Connected to {self.product} version {self.version} using {self.driver} version {self.driverversion}")
            except Exception:  # noqa: BLE001
                logger.info("Product and version not implemented in JDBC driver {}".format(self.connectiondata['JDBC']['jar']))
            else:
                pass
            if 'init_SQL' in self.connectiondata:
                try:
                    query_init = self.connectiondata['init_SQL']
                    if not self.quiet:
                        logger.info(f"init_SQL: {query_init}")
                    self.openCursor()
                    if isinstance(query_init, list):
                        for command in query_init:
                            self.executeQuery(command)
                    else:
                        self.executeQuery(query_init)
                    self.closeCursor()
                except Exception as e:
                    # The connection would run with other session settings than configured;
                    # raising makes it an error of the connection in the protocol.
                    raise RuntimeError(f"init_SQL failed: {query_init}: {e}") from e
        else:
            raise ValueError('No connection data for '+self.getName())
    def openCursor(self):
        """
        Opens cursor for current connection.

        :return: returns nothing
        """
        if self.connection is not None:
            self.cursor = self.connection.cursor()
    def closeCursor(self):
        """
        Closes cursor for current connection.

        :return: returns nothing
        """
        if self.cursor is not None:
            self.cursor.close()
            self.cursor = None
    def executeQuery(self, queryString, timeout=0):
        """
        Executes a query for current connection and cursor.

        :param queryString: SQL query to be executed
        :param timeout: Limit in whole seconds (JDBC setQueryTimeout()), 0 means no limit
        :return: returns nothing
        """
        if self.cursor is not None:
            self.cursor.query_timeout = timeout
            self.cursor.execute(queryString)
    def fetchResult(self):
        """
        Fetches result from current cursor.

        :return: returns result set
        """
        if self.cursor is not None:
            return self.cursor.fetchall()
        return []
    def disconnect(self):
        """
        Disconnects from one single dbms.

        :return: returns nothing
        """
        if self.connection is not None:
            self.connection.close()
            self.connection = None
    def isAlive(self, timeout=5):
        """
        Whether the connection can still be used: JDBC isValid(), or not isClosed() if the driver has no isValid().
        A connection of a driver that has neither counts as alive.

        :param timeout: Seconds isValid() may take
        :return: False if there is no connection or it is broken
        """
        if self.connection is None:
            return False
        jconn = self.connection.jconn
        try:
            return bool(jconn.isValid(timeout))
        except Exception:  # noqa: BLE001
            # a Java error of a driver without isValid()
            pass
        try:
            return not jconn.isClosed()
        except Exception:  # noqa: BLE001
            return True
    def reconnect(self, max_wait, sleep=time.sleep, clock=default_timer):
        """
        Closes the connection and connects again, retrying with growing pauses (1 s, doubled up to 30 s) until it
        works or max_wait seconds have passed. There is at least one attempt.

        :param max_wait: Seconds to wait at most for the DBMS
        :param sleep: Function that sleeps (tests replace it)
        :param clock: Function that gives seconds (tests replace it)
        :return: Seconds waited until connected
        :raises DBMSNotReachable: If the DBMS did not accept a connection in time
        """
        try:
            self.disconnect()
        except Exception:  # noqa: BLE001
            # closing a broken connection may fail; it is dropped anyway
            self.connection = None
        self.cursor = None
        start = clock()
        pause = 1.0
        while True:
            try:
                self.connect()
                return clock() - start
            except Exception as e:  # noqa: BLE001
                waited = clock() - start
                if waited + pause > max_wait:
                    raise DBMSNotReachable(f'{self.getName()}: no connection after {waited:.0f} s: {e}') from e
                logger.info(f"{self.getName()}: no connection after {waited:.0f} s, next attempt in {pause:.0f} s: {e}")
                sleep(pause)
                pause = min(2 * pause, 30.0)
    def getName(self):
        """
        Returns name of dbms, or alias if anonymous.

        :return: returns (anonymized) name
        """
        return self.name
    def hasHardwareMetrics(self):
        """
        Returns if monitoring service parameter are present in connection information.

        :return: returns nothing
        """
        # should hardware metrics be fetched from grafana
        if 'monitoring' in self.connectiondata and 'grafanatoken' in self.connectiondata['monitoring'] and 'grafanaurl' in self.connectiondata['monitoring'] and self.connectiondata['monitoring']['grafanatoken'] and self.connectiondata['monitoring']['grafanaurl']:
            return True
        # should hardware metrics be fetched from prometheus
        if 'monitoring' in self.connectiondata and 'prometheus_url' in self.connectiondata['monitoring'] and len(self.connectiondata['monitoring']['prometheus_url']):
            return True
        return False
    def isActive(self):
        """True if the connection to the DBMS and its cursor are open."""
        return self.connection is not None and self.cursor is not None


def shown_names(anonymizer=None):
    """
    The names to show for connections.

    :param anonymizer: Dict, connection name to shown name, of one experiment; None if not known
    :return: The dict, or ``dbms.anonymizer``, which is shared by all experiments of the process
    """
    return dbms.anonymizer if anonymizer is None else anonymizer

class dataframehelper():
    """
    Class for some handy DataFrame manipulations
    """
    @staticmethod
    def addFactor(dataframe, factor, anonymizer=None):
        """
        Adds factor column to DataFrame of benchmark statistics.
        This is a normalized version of the mean or median column.
        Also moves first column (dbms) to index.

        :param dataframe: Report data given as a pandas DataFrame
        :param factor: Column to take as basis for factor
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: returns converted dataframe
        """
        anonymizer = shown_names(anonymizer)
        if dataframe.empty:
            return dataframe
        # select column 0 = connections
        connections = dataframe.iloc[0:,0].values.tolist()
        # only consider not 0, starting after dbms and n
        dataframe_non_zero = dataframe[(dataframe.T[3:] != 0).any()]
        # select column for factor and find minimum in cleaned dataframe
        factorlist = dataframe[factor]
        minimum = dataframe_non_zero[factor].min()
        # norm list to mean = 1
        if minimum > 0:
            mean_list_normed = [round(float(item/minimum),2) for item in factorlist]
        else:
            mean_list_normed = [round(float(item),2) for item in factorlist]
        # transpose for conversion to dict
        dft = dataframe.transpose()
        # set column names
        dft.columns = dft.iloc[0]
        # remove first row
        df_transposed = dft[1:]
        # transform to dict
        d = df_transposed.to_dict(orient="list")
        # correct nesting, (format numbers?)
        stats_output = {k: [sublist for sublist in [stat_q]] for k,stat_q in d.items()}
        # convert times to DataFrame
        data = []
        for c in connections:
            if c in stats_output:
                l = list([c])  # noqa: E741
                l.extend(*stats_output[c])
                data.append(l)
        dataframe = pd.DataFrame.from_records(data)
        header = timer.header_stats.copy()
        dataframe.columns = header
        # insert factor column
        dataframe.insert(loc=1, column='factor', value=mean_list_normed)
        # sort by factor
        dataframe = dataframe.sort_values(dataframe.columns[1], ascending = True)
        # replace float by string
        dataframe = dataframe.replace(0.00, "0.00")
        # drop rows of only 0 (starting after factor and n)
        dataframe = dataframe[(dataframe.T[3:] != "0.00").any()]
        # replace string by float, except for first column (dbms names)
        dataframe = dataframe.astype({col: float for col in dataframe.columns[1:]})
        # anonymize dbms
        dataframe.iloc[0:,0] = dataframe.iloc[0:,0].map(anonymizer)
        dataframe = dataframe.set_index(dataframe.columns[0])
        return dataframe
    @staticmethod
    def sumPerTimer(benchmarker, numQuery, timer):
        """
        Generates a dataframe (for bar charts) of the time series of a benchmarker.
        Rows=dbms, cols=timer, values=sum of times
        Anonymizes dbms if activated.

        :param benchmarker: Benchmarker object that contains all information about the benchmark, connections and queries
        :param numQuery: Number of query to generate dataframe of (None means all)
        :param timer: Timer containing benchmark results
        :return: returns dataframe and title
        """
        sums = list(range(0,len(timer)))
        timerNames = [t.name for t in timer]
        bValuesFound = False
        numQueriesEvaluated = 0
        numBenchmarks = 0
        validQueries = findSuccessfulQueriesAllDBMS(benchmarker, numQuery, timer)
        for numTimer,t in enumerate(timer):
            numFactors = 0
            logger.debug("sumPerTimer: Check timer "+t.name)
            sums[numTimer] = {}
            if not t.stackable:
                logger.debug(t.name+" is not stackable")
                continue
            # are there benchmarks for this query?
            for i,q in enumerate(t.times):
                # does this timer contribute?
                if i not in validQueries[numTimer]:
                    continue
                logger.debug("timer "+str(numTimer)+" is valid for query Q"+str(i+1))
                df = benchmarker.statsToDataFrame(i+1, t)
                queryObject = query(benchmarker.queries[i])
                # no active dbms missing for this timer and query
                numQueriesEvaluated = numQueriesEvaluated + 1
                if numQuery is None:
                    logger.debug(str(numQueriesEvaluated)+"=Q"+str(i+1)+" in total bar chart of timer "+t.name+" - all active dbms contribute")
                bValuesFound = True
                numFactors = numFactors + 1
                for c,values in q.items():
                    if benchmarker.dbms[c].connectiondata['active']:
                        dbmsname = benchmarker.dbms[c].getName()
                        if dbmsname in df.index:
                            value_to_add = float(df.loc[dbmsname].loc[benchmarker.queryconfig['factor']])
                            numBenchmarks += len(values[queryObject.numRunBegin:queryObject.numRunEnd])
                            logger.debug("Added "+dbmsname+": "+str(value_to_add))
                            if dbmsname in sums[numTimer]:
                                sums[numTimer][dbmsname] = sums[numTimer][dbmsname] + value_to_add
                            else:
                                sums[numTimer][dbmsname] = value_to_add
            sums[numTimer] = {c: x/numFactors for c,x in sums[numTimer].items()}
        if not bValuesFound:
            return None, ''
        df = pd.DataFrame(sums, index=timerNames)
        df=df.fillna(0.0)
        # remove zero rows (timer missing)
        df = df[(df.T[0:] != 0).any()]
        d = df.transpose()
        # anonymize dbms
        # add column total timer
        d['total']=d.sum(axis=1)
        # remove zero rows (dbms missing)
        d = d[(d.T[0:] != 0).any()]
        # remove zero columns (timer missing)
        d = d.loc[:, (d != 0).any(axis=0)]
        if d.empty:
            logger.debug("no values")
            return None, ''
        # sort by total
        d = d.sort_values('total', ascending = True)
        # drop total
        d = d.drop('total',axis=1)
        # add unit to columns
        d.columns = d.columns.map(lambda s: s+' [ms]')
        # label chart
        if benchmarker.queryconfig['factor'] == 'mean':
            chartlabel = 'Arithmetic mean of mean times'
        elif benchmarker.queryconfig['factor'] == 'median':
            chartlabel = 'Arithmetic mean of median times'
        if numQuery is None:
            title = chartlabel+" in "+str(numQueriesEvaluated)+" benchmarks ("+str(numBenchmarks)+" measurements) [ms]"
        else:
            title = "Q"+str(numQuery)+": "+chartlabel+" [ms] in "+str(queryObject.numRun-queryObject.warmup-queryObject.cooldown)+" benchmark test runs"
        return d, title
    @staticmethod
    def multiplyPerTimer(benchmarker, numQuery, timer):  # noqa: C901
        """
        Generates a dataframe (for bar charts) of the time series of a benchmarker.
        Rows=dbms, cols=timer, values=product of factors of times
        Anonymizes dbms if activated.

        :param benchmarker: Benchmarker object that contains all information about the benchmark, connections and queries
        :param numQuery: Number of query to generate dataframe of (None means all)
        :param timer: Timer containing benchmark results
        :return: returns dataframe and title
        """
        sums = list(range(0,len(timer)))
        timerNames = [t.name for t in timer]
        bValuesFound = False
        numQueriesEvaluated = 0
        numBenchmarks = 0
        validQueries = findSuccessfulQueriesAllDBMS(benchmarker, numQuery, timer)
        for numTimer,t in enumerate(timer):
            # factors per dbms
            numFactors = {}
            logger.debug("multiplyPerTimer: Check timer "+t.name)
            sums[numTimer] = {}
            # we want to keep not stackable for table chart
            # are there benchmarks for this query?
            for i,q in enumerate(t.times):
                # does this timer contribute?
                if i not in validQueries[numTimer]:
                    continue
                logger.debug("timer "+str(numTimer)+" is valid for query Q"+str(i+1))
                df = benchmarker.statsToDataFrame(i+1, t)
                queryObject = query(benchmarker.queries[i])
                # at least one DBMS does not contribute (because of zero value)
                bMissingFound = False
                # mean value (i.e. sum of all values)
                for c in q:
                    if benchmarker.dbms[c].connectiondata['active']:
                        dbmsname = benchmarker.dbms[c].getName()
                        if dbmsname in df.index:
                            value_to_multiply = float(df.loc[dbmsname].loc['factor'])
                            if value_to_multiply == 0:
                                # we have some values, but none counting because of warmup
                                bMissingFound = True
                                break
                if bMissingFound or df.empty:
                    continue
                # no active dbms missing for this timer and query
                numQueriesEvaluated = numQueriesEvaluated + 1
                if numQuery is None:
                    logger.debug(str(numQueriesEvaluated)+"=Q"+str(i+1)+" in total bar chart of timer "+t.name+" - all active dbms contribute")
                bValuesFound = True
                for c,values in q.items():
                    if benchmarker.dbms[c].connectiondata['active']:
                        dbmsname = benchmarker.dbms[c].getName()
                        if dbmsname in df.index:
                            value_to_multiply = float(df.loc[dbmsname].loc['factor'])
                            if value_to_multiply == 0:
                                # we have some values, but none counting because of warmup
                                # this should not happen here
                                continue
                            if t.perRun:
                                numBenchmarks += len(values[queryObject.numRunBegin:queryObject.numRunEnd])
                            if dbmsname not in numFactors:
                                numFactors[dbmsname] = 0
                            numFactors[dbmsname] = numFactors[dbmsname] + 1
                            logger.debug("Multiplied "+dbmsname+": "+str(value_to_multiply))
                            if dbmsname in sums[numTimer]:
                                sums[numTimer][dbmsname] = sums[numTimer][dbmsname] * value_to_multiply
                            else:
                                sums[numTimer][dbmsname] = value_to_multiply
            sums[numTimer] = {c: x ** (1/numFactors[c]) for c,x in sums[numTimer].items()}
        if not bValuesFound:
            return None, ''
        df = pd.DataFrame(sums, index=timerNames)
        df=df.fillna(0.0)
        # remove zero rows (timer missing)
        df = df[(df.T[0:] != 0).any()]
        d = df.transpose()
        # anonymize dbms
        # add column total timer
        d['total']=d.sum(axis=1)
        # remove zero rows (dbms missing)
        d = d[(d.T[0:] != 0).any()]
        # remove zero columns (timer missing)
        d = d.loc[:, (d != 0).any(axis=0)]
        if d.empty:
            logger.debug("no values")
            return None, ''
        # sort by total
        d = d.sort_values('total', ascending = True)
        # drop total
        d = d.drop('total',axis=1)
        # label chart
        if benchmarker.queryconfig['factor'] == 'mean':
            chartlabel = 'Geometric mean of factors of mean times'
        elif benchmarker.queryconfig['factor'] == 'median':
            chartlabel = 'Geometric mean of factors of median times'
        if numQuery is None:
            title = chartlabel+" in "+str(numQueriesEvaluated)+" benchmarks"# ("+str(numBenchmarks)+" runs)"
        else:
            title = "Q"+str(numQuery)+": "+chartlabel+" in "+str(queryObject.numRun-queryObject.warmup-queryObject.cooldown)+" benchmark test runs"
        return d, title
    @staticmethod
    def totalTimes(benchmarker, dbms_filter=None, anonymizer=None):
        """
        Generates a dataframe (for bar charts) of the time series of a benchmarker.
        Rows=queries, cols=dbms, values=sum of times
        Anonymizes dbms if activated.

        :param benchmarker: Benchmarker object that contains all information about the benchmark, connections and queries
        :param dbms_filter: List of connections to keep; None or empty keeps all
        :param anonymizer: Dict, connection name to shown name; None takes the names of the benchmarker
        :return: returns nothing
        """
        # find position of execution timer
        e = [i for i,t in enumerate(benchmarker.timers) if t.name=="execution"]
        # list of active queries for timer e[0] = execution
        qs = findSuccessfulQueriesAllDBMS(benchmarker, None, benchmarker.timers, dbms_filter)[e[0]]
        if len(qs) == 0:
            return None, ""
        # list of active dbms
        cs = [i for i,q in benchmarker.dbms.items() if q.connectiondata['active']]
        times1 = dict.fromkeys(cs, list())
        times = {c:[] for c,l in times1.items()}  # noqa: E741
        for i in range(len(qs)):
            for c in cs:
                if c in benchmarker.protocol['query'][str(qs[i]+1)]['durations']:
                    times[c].append(benchmarker.protocol['query'][str(qs[i]+1)]['durations'][c])
                else:
                    times[c].append(0.0)
        # times maps each connection to a list; from_records() no longer accepts a dict in pandas 4
        dataframe = pd.DataFrame(times)
        dataframe.index = qs
        dataframe.index = dataframe.index.map(lambda r: "Q"+str(r+1))
        dataframe.columns = dataframe.columns.map(benchmarker.anonymizer if anonymizer is None else anonymizer)
        title = 'Total times of '+str(len(times[c]))+" queries"
        return dataframe, title
    @staticmethod
    def DEPRECATED_timesToStatsDataFrame(times):
        """
        Statistics of a list of times as a DataFrame with one row. Deprecated.

        :param times: List of times
        :return: DataFrame, one column per statistic of timer.header_stats
        """
        l = timer.getStats(times)  # noqa: E741
        # convert statistics to DataFrame
        df = pd.DataFrame.from_records([l])
        header = timer.header_stats.copy()
        df.columns = header[1:]
        return df
    @staticmethod
    def resultsetToDataFrame(data):
        """
        Generates a dataframe from a result set.

        :param data: Result set as a list
        :return: dataframe of result set
        """
        df = pd.DataFrame.from_records(data)
        # set column names
        df.columns = df.iloc[0]
        # remove first row
        df = df[1:]
        return df
    @staticmethod
    def evaluateHardwareToDataFrame(evaluation, anonymizer=None):
        """
        Generates a dataframe from system parameters.

        :param evaluation: Evaluation object
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: dataframe of system (hardware) parameters
        """
        anonymizer = shown_names(anonymizer)
        df1=pd.DataFrame.from_dict({c:d['hardwaremetrics'] for c,d in evaluation['dbms'].items()}).transpose()
        df2=pd.DataFrame.from_dict({c:d['hostsystem'] for c,d in evaluation['dbms'].items()}).transpose()
        if 'CUDA' in df2.columns:
            df2 = df2.drop(['CUDA'],axis=1)
        if 'GPUIDs' in df2.columns:
            df2 = df2.drop(['GPUIDs'],axis=1)
        if 'node' in df2.columns:
            df2 = df2.drop(['node'],axis=1)
        if 'instance' in df2.columns:
            df2 = df2.drop(['instance'],axis=1)
        df = df1.merge(df2,left_index=True,right_index=True).drop(['host','CPU','GPU','RAM','Cores'],axis=1)
        df = df.astype(float)
        df.index = df.index.map(anonymizer)
        df = dataframehelper.addStatistics(df)
        df = df.map(lambda x: x if not np.isnan(x) else 0.0)
        return df
    @staticmethod
    def addStatistics(df):
        """
        Appends statistics of each column as rows: n, Mean, Std Dev, cv [%], Median, iqr,
        qcod [%], Min, Max. Rows with missing values are left out.

        Used by the surveys of hardware, monitoring and host data: one row per connection,
        one column per metric.

        :param df: Dataframe, one row per connection
        :return: Dataframe with the statistics rows appended
        """
        if df.isnull().any().any():
            df = df.dropna()
        stat_mean = df.mean()
        stat_std = df.std()
        stat_q1 = df.quantile(0.25)
        stat_q2 = df.quantile(0.5)
        stat_q3 = df.quantile(0.75)
        stat_min = df.min()
        stat_max = df.max()
        stat_n = len(df.index)
        df.loc['n']=stat_n
        df.loc['Mean']= stat_mean
        df.loc['Std Dev']= stat_std
        df.loc['Std Dev'] = stat_std.map(lambda x: x if not np.isnan(x) else 0.0)
        df.loc['cv [%]']= df.loc['Std Dev']/df.loc['Mean']*100.0
        df.loc['Median']= stat_q2
        df.loc['iqr']=stat_q3-stat_q1
        df.loc['qcod [%]']=(stat_q3-stat_q1)/(stat_q3+stat_q1)*100.0
        df.loc['Min']=stat_min
        df.loc['Max']=stat_max
        return df
    # name of addStatistics() from 0.11.22 to 0.16.1, kept for callers outside the package
    DEPRECATED_addStatistics = addStatistics
    @staticmethod
    def evaluateMonitoringToDataFrame(evaluation, anonymizer=None):
        """
        Mean of each monitoring metric per connection, from ``dbms.<connection>.hardwaremetrics`` of an evaluation,
        with statistics across the connections (addStatistics()). Missing values are 0.

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame, one row per connection and the statistics rows, one column per metric; empty without
            monitoring
        """
        anonymizer = shown_names(anonymizer)
        df = pd.DataFrame.from_dict({c:d['hardwaremetrics'] for c,d in evaluation['dbms'].items() if 'hardwaremetrics' in d}).transpose()
        # without monitoring there is nothing to compute statistics of
        if df.empty:
            return df
        df.index = df.index.map(anonymizer)
        df = df.astype(float)
        df = dataframehelper.addStatistics(df)
        df = df.map(lambda x: x if not np.isnan(x) else 0.0)
        return df
    def evaluateHostToDataFrame(evaluation, anonymizer=None):
        """
        Host system, price and times of each connection, with statistics across the connections (addStatistics()).

        RAM is divided by 1024 * 1024, disk and datadisk by 1024; host name, CPU and GPU names, node, instance and the
        resource requests and limits are left out.

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame, one row per connection and the statistics rows; empty without host system or prices
        """
        anonymizer = shown_names(anonymizer)
        df1 = pd.DataFrame.from_dict({c:d['hostsystem'] for c,d in evaluation['dbms'].items() if 'hostsystem' in d}).transpose()
        if df1.empty:
            return df1
        df2 = pd.DataFrame.from_dict({c:{'benchmark_usd':d['prices']['benchmark_usd'],'benchmark_time_s':d['times']['benchmark_ms']/1000.0,'total_time_s':(d['times']['load_ms']+d['times']['benchmark_ms'])/1000.0} for c,d in evaluation['dbms'].items() if 'prices' in d and 'benchmark_usd' in d['prices']}).transpose()
        if df2.empty:
            return df2
        df = df1.merge(df2,left_index=True,right_index=True)
        df.index = df.index.map(anonymizer)
        if 'CUDA' in df.columns:
            df = df.drop(['CUDA'],axis=1)
        if 'node' in df.columns:
            df = df.drop(['node'],axis=1)
        if 'instance' in df.columns:
            df = df.drop(['instance'],axis=1)
        if 'GPUIDs' in df.columns:
            df = df.drop(['GPUIDs'],axis=1)
        if 'requests_cpu' in df.columns:
            df = df.drop(['requests_cpu'],axis=1)
        if 'requests_memory' in df.columns:
            df = df.drop(['requests_memory'],axis=1)
        if 'limits_cpu' in df.columns:
            df = df.drop(['limits_cpu'],axis=1)
        if 'limits_memory' in df.columns:
            df = df.drop(['limits_memory'],axis=1)
        df = df.drop(['host','CPU','GPU'],axis=1)#,'RAM','Cores'
        df = df.astype(float)
        if 'RAM' in df:
            df['RAM'] = df['RAM']/1024/1024
        if 'disk' in df:
            df['disk'] = df['disk']/1024
        if 'datadisk' in df:
            df['datadisk'] = df['datadisk']/1024
        df = dataframehelper.addStatistics(df)
        df = df.map(lambda x: x if not np.isnan(x) else 0.0)
        return df
    @staticmethod
    def evaluateTimerfactorsToDataFrame(evaluation, timer, anonymizer=None, factor='mean'):
        """
        Factor of each connection per query for a timer: its mean divided by the smallest mean, see timer.factors().

        :param evaluation: Dict of an evaluation
        :param timer: Timer of the same experiment, holding its times
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :param factor: Statistic to take as basis: ``mean`` or ``median``
        :return: DataFrame, one row per active query (``Q1``, ...), one column per connection (anonymized, sorted); None where a query has no result
        """
        anonymizer = shown_names(anonymizer)
        factors = {c: [] for c in evaluation['dbms']}
        rows = []
        for i,q in evaluation['query'].items():
            if q['config']['active']:
                rows.append('Q'+str(i))
                # a query without results has no factors
                found = timer.factors(int(i), factor) if 'benchmarks' in q else {}
                for c in factors:
                    factors[c].append(found.get(c))
        df = pd.DataFrame(factors)
        df.columns = df.columns.map(anonymizer)
        df = df.reindex(sorted(df.columns), axis=1)
        df.index = rows
        return df
    @staticmethod
    def evaluateTPSToDataFrame(evaluation, anonymizer=None):
        """
        Mean throughput of the runs of each query (``throughput_run_mean_ps``).

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame in runs per second, one row per active query (``Q1``, ...), one column per connection (anonymized, sorted)
        """
        anonymizer = shown_names(anonymizer)
        factors = {}
        rows = []
        for i,q in evaluation['query'].items():
            if q['config']['active']:
                rows.append('Q'+str(i))
                for c,d in q['dbms'].items():
                    if c in evaluation['dbms']:
                        # dbms is active
                        if c not in factors:
                            factors[c] = []
                        if 'metrics' in d and 'throughput_run_mean_ps' in d['metrics']:
                            factors[c].append(d['metrics']['throughput_run_mean_ps'])
                        else:
                            factors[c].append(None)
        df = pd.DataFrame(factors)
        df.columns = df.columns.map(anonymizer)
        df = df.reindex(sorted(df.columns), axis=1)
        df.index = rows
        return df
    @staticmethod
    def evaluateLatToDataFrame(evaluation, anonymizer=None):
        """
        Mean latency of the runs of each query (``latency_run_mean_ms`` / 1000).

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame in seconds, one row per active query (``Q1``, ...), one column per connection (anonymized, sorted)
        """
        anonymizer = shown_names(anonymizer)
        factors = {}
        rows = []
        for i,q in evaluation['query'].items():
            if q['config']['active']:
                rows.append('Q'+str(i))
                for c,d in q['dbms'].items():
                    if c in evaluation['dbms']:
                        if 'metrics' in d and 'latency_run_mean_ms' in d['metrics']:
                            if c not in factors:
                                factors[c] = []
                            factors[c].append(d['metrics']['latency_run_mean_ms']/1000.0)
                        else:
                            if c not in factors:
                                factors[c] = []
                            factors[c].append(None)
        df = pd.DataFrame(factors)
        df.columns = df.columns.map(anonymizer)
        df = df.reindex(sorted(df.columns), axis=1)
        df.index = rows
        return df
    @staticmethod
    def evaluateQueuesizeToDataFrame(evaluation, anonymizer=None):
        """
        Mean queue size of each query (``queuesize_run``) as a share of the parallel clients (``numProcesses``).

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame in percent, one row per active query (``Q1``, ...), one column per connection (anonymized, sorted)
        """
        anonymizer = shown_names(anonymizer)
        factors = {}
        rows = []
        for i,q in evaluation['query'].items():
            if q['config']['active']:
                rows.append('Q'+str(i))
                for c,d in q['dbms'].items():
                    if c in evaluation['dbms']:
                        if 'metrics' in d and 'queuesize_run' in d['metrics']:
                            if c not in factors:
                                factors[c] = []
                            factors[c].append(d['metrics']['queuesize_run']/d['connectionmanagement']['numProcesses']*100.0)
                        else:
                            if c not in factors:
                                factors[c] = []
                            factors[c].append(None)
        df = pd.DataFrame(factors)
        df.columns = df.columns.map(anonymizer)
        df = df.reindex(sorted(df.columns), axis=1)
        df.index = rows
        return df
    @staticmethod
    def evaluateResultsizeToDataFrame(evaluation, anonymizer=None):
        """
        Size of the received result sets of each query (``received_size_byte``, 0 if unknown).

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame in bytes, one row per active query (``Q1``, ...), one column per connection (anonymized, sorted)
        """
        anonymizer = shown_names(anonymizer)
        # heatmap of resultsize
        l = {i: {c: d.get('received_size_byte', 0) for c,d in q['dbms'].items() if c in evaluation['dbms']} for i,q in evaluation['query'].items() if q['active']}  # noqa: E741
        df = pd.DataFrame(l)
        df = df.T
        df.index = ['Q'+j for i,j in enumerate(df.index)]
        # find first active query
        df.columns = list(l[list(l.keys())[0]].keys())
        df.columns = df.columns.map(anonymizer)
        df = df.reindex(sorted(df.columns), axis=1)
        return df
    @staticmethod
    def evaluateNormalizedResultsizeToDataFrame(evaluation, anonymizer=None):
        """
        Size of the received result sets divided by the smallest size > 0 per query.

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame, one row per active query (``Q1``, ...), one column per connection (anonymized, sorted); 1.0 is the smallest, NaN for size 0
        """
        anonymizer = shown_names(anonymizer)
        # heatmap of (normalized) resultsize
        l = {i: {c: d.get('received_size_byte', 0) for c,d in q['dbms'].items() if c in evaluation['dbms']} for i,q in evaluation['query'].items() if q['active']}  # noqa: E741
        df = pd.DataFrame(l)
        d = df.replace(0, np.nan).min()
        # normalization
        df = df.div(d).replace(0,np.nan)
        df = df.T
        df.index = ['Q'+j for i,j in enumerate(df.index)]
        # find first active query
        df.columns = list(l[list(l.keys())[0]].keys())
        df.columns = df.columns.map(anonymizer)
        df = df.reindex(sorted(df.columns), axis=1)
        return df
    def evaluateErrorsToDataFrame(evaluation, anonymizer=None):
        """
        Which connection had an error at which query.

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame of booleans, one row per active query (``Q1``, ...), one column per connection (anonymized, sorted)
        """
        anonymizer = shown_names(anonymizer)
        # heatmap of errors
        l = {i: {c: True if 'error' in d else False for c,d in q['dbms'].items() if c in evaluation['dbms']} for i,q in evaluation['query'].items() if q['active']}  # noqa: E741
        df = pd.DataFrame(l)
        df = df.T
        df.index = ['Q'+j for i,j in enumerate(df.index)]
        # find first active query
        df.columns = list(l[list(l.keys())[0]].keys())
        df.columns = df.columns.map(anonymizer)
        df = df.reindex(sorted(df.columns), axis=1)
        return df
    def evaluateWarningsToDataFrame(evaluation, anonymizer=None):
        """
        Which connection had a warning at which query, e.g. a different result set.

        :param evaluation: Dict of an evaluation
        :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
        :return: DataFrame of booleans, one row per active query (``Q1``, ...), one column per connection (anonymized, sorted)
        """
        anonymizer = shown_names(anonymizer)
        # heatmap of errors
        l = {i: {c: True if 'warning' in d else False for c,d in q['dbms'].items() if c in evaluation['dbms']} for i,q in evaluation['query'].items() if q['active']}  # noqa: E741
        df = pd.DataFrame(l)
        df = df.T
        df.index = ['Q'+j for i,j in enumerate(df.index)]
        # find first active query
        df.columns = list(l[list(l.keys())[0]].keys())
        df.columns = df.columns.map(anonymizer)
        df = df.reindex(sorted(df.columns), axis=1)
        return df
    @staticmethod
    def merge(*args):
        """
        Joins DataFrames by their index; only rows present in all of them are kept.

        :param args: DataFrames
        :return: DataFrame with the columns of all of them
        """
        df = args[0]
        for i, df2 in enumerate(args):
            if i > 0:
                df = df.merge(df2,left_index=True,right_index=True)
        return df#df1.merge(df2,left_index=True,right_index=True)
    @staticmethod
    def collect(dataframe, column, alias, dataframe_collect=None):
        """
        Adds a column of a DataFrame, renamed, to the DataFrame collected so far (joined by index).

        :param dataframe: DataFrame holding the column
        :param column: Name of the column; if it does not exist, nothing is added
        :param alias: New name of the column
        :param dataframe_collect: DataFrame collected so far, or None
        :return: DataFrame; empty if there is nothing to collect
        """
        if column not in dataframe.columns:
            # nothing to add
            if dataframe_collect is not None:
                return dataframe_collect
            return pd.DataFrame()
        df = pd.DataFrame(dataframe[column]).rename(columns = {column:alias})
        if dataframe_collect is not None:
            return dataframehelper.merge(dataframe_collect, df)
        return df
    @staticmethod
    def getWorkflow(benchmarker):
        """
        Workflow of the experiment as Bexhoma records it in ``experiments.config`` of the result folder.

        :param benchmarker: Benchmarker of the experiment
        :return: DataFrame, one row per step: step, instance, volume, dbms, script, connection, delay, clients, rpc
            (runs per connection); None if there is no such file
        """
        filename = benchmarker.path+'/experiments.config'
        if path.isfile(filename):
            logger.debug("config found")
            with open(filename, 'r') as f:
                d = parse_config(f.read())
            workflow = {}
            instance = ''
            volume = ''
            docker = ''
            script = ''
            clients = ''
            rpc = ''
            for i,step in enumerate(d):
                connection = step.get('connection', '')
                delay = step.get('delay', '')
                if 'instance' in step:
                    instance = step['instance']
                if 'docker' in step:
                    dbms = [k for k,d in step['docker'].items()]
                    docker = dbms[0]
                if 'initscript' in step:
                    scripts = [k for k,s in step['initscript'].items()]
                    script = scripts[0]
                if 'volume' in step:
                    volume = step['volume']
                if 'connectionmanagement' in step:
                    if 'numProcesses' in step['connectionmanagement']:
                        clients = step['connectionmanagement']['numProcesses']
                    if 'runsPerConnection' in step['connectionmanagement']:
                        rpc = step['connectionmanagement']['runsPerConnection']
                workflow[i] = [step['step'], instance, volume, docker, script, connection, delay, clients, rpc]
            df = pd.DataFrame.from_dict(workflow, orient='index', columns=['step', 'instance', 'volume', 'dbms', 'script', 'connection', 'delay', 'clients', 'rpc'])
            return df
        return None


def findSuccessfulQueriesAllDBMS(benchmarker, numQuery, timer, dbms_filter=None):
    """
    Find all queries where all dbms retrieved results successfully for a given list of timers.
    These may be taken into account for comparisons and a total bar chart.
    Anonymizes dbms if activated.

    :param numQuery: Number of query to inspect (optional)
    :param timer: Timer containing benchmark results
    :param dbms_filter: Names of connections to keep; None or empty keeps all
    :return: returns list of successful queries per timer
    """
    dbms_filter = [] if dbms_filter is None else dbms_filter
    validQueries = list(range(0,len(timer)))
    for numTimer,t in enumerate(timer):
        logger.debug("Bar chart: Check timer "+t.name)
        validQueries[numTimer] = []
        # are there benchmarks for this query?
        if numQuery is not None and not t.checkForBenchmarks(numQuery):
            continue
        for i,q in enumerate(t.times):
            # does this timer contribute?
            if not t.checkForBenchmarks(i+1):
                continue
            queryObject = query(benchmarker.queries[i])
            # is timer active for this query?
            if t.name not in queryObject.timer or not queryObject.timer[t.name]['active']:
                continue
            bIgnoreQuery = False
            if numQuery is None or (numQuery > 0 and numQuery-1 == i):
                # use all queries (total) or this query is requested
                if numQuery is None:
                    for connectionname, c in benchmarker.dbms.items():
                        # for total: ignore dbms not in dbms_filter
                        if len(dbms_filter) > 0 and connectionname not in dbms_filter:
                            logger.debug("Total bar: Ignore connection "+str(connectionname)+" - filter")
                            continue
                        # ignore queries not active
                        if not queryObject.active:
                            logger.debug("Total bar: Ignore query "+str(i+1)+" - query inactive")
                            bIgnoreQuery = True
                        # for total: only consider queries completed by all active dbms
                        elif connectionname not in q and c.connectiondata['active']:
                            logger.debug("Total bar: Ignore query "+str(i+1)+" - missing dbms "+connectionname)
                            bIgnoreQuery = True
                        # for total: only consider active dbms without error
                        elif c.connectiondata['active'] and all(v == 0 for v in q[connectionname]):
                            logger.debug("Total bar: Ignore query "+str(i+1)+" - data 0")
                            bIgnoreQuery = True
                        if bIgnoreQuery:
                            break
                if not bIgnoreQuery:
                    # no active dbms missing for this timer and query
                    validQueries[numTimer].append(i)
                    logger.debug(f"Query is successful: {i}")
    return validQueries



def convertToFloat(var):
    """
    Converts variable to float.

    :param var: Some variable
    :return: returns float converted variable
    """
    try:
        if isinstance(var, float):
            return float
        return type(ast.literal_eval(var))
    except Exception:  # noqa: BLE001
        return str

def is_float(value):
    """
    True if a value of a result set is a float or the text of a float literal (e.g. ``'1.5'``, not ``'1'``).

    :param value: A value of a result set
    :return: bool
    """
    return convertToFloat(value) is float


# Custom key function to handle conversion for sorting
def convert_to_rounded_float(var, decimals=2):
    """
    Sort key of a value: numbers before texts, numbers rounded.

    :param var: A value of a result set
    :param decimals: Number of decimal places
    :return: ``(0, rounded float)`` if var is a number, else ``(1, str(var))``
    """
    try:
        # Try to convert to float and return a tuple (0, float_value)
        return (0, round(float(var), decimals))
    except ValueError:
        # If conversion fails, return a tuple (1, string_value)
        return (1, str(var))

# Create a key function for sorting based on all elements
def sort_key_rounded(sublist, decimal=2):
    """
    Sort key of a row of a result set: convert_to_rounded_float() of each value.

    :param sublist: Row
    :param decimal: Number of decimal places
    :return: List of keys
    """
    return [convert_to_rounded_float(item, decimal) for item in sublist]

def convertToInt(var):
    """
    Converts variable to float.

    :param var: Some variable
    :return: returns float converted variable
    """
    try:
        return int(var)
    except Exception:  # noqa: BLE001
        return var


def convert_to_rounded_float_2(var, decimals=2):
    """
    Converts a variable to a rounded float if possible, otherwise returns the original value.

    :param var: The variable to be converted.
    :param decimals: The number of decimal places to round to.
    :return: The rounded float or the original value if conversion is not possible.
    """
    def safe_literal_eval(var):
        """ast.literal_eval(), but a SyntaxWarning (e.g. an invalid escape in a string) raises ValueError."""
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always", SyntaxWarning)  # Catch all SyntaxWarnings
            try:
                result = ast.literal_eval(var)
                # Check if a SyntaxWarning was issued
                if len(w) > 0 and issubclass(w[-1].category, SyntaxWarning):
                    raise ValueError("SyntaxWarning encountered")
                return result
            except (ValueError, SyntaxError):
                raise
    try:
        # If var is already a float, just round and return it
        if isinstance(var, float):
            return round(var, decimals)
        # If var is "None"", just return it
        if var == "None":
            return var
        # Try to sanitize and convert the variable to a float
        if isinstance(var, str):
            var = var.replace("_", "")  # Remove any underscores
        evaluated_var = safe_literal_eval(var)
        # only a single number is converted (bool too: True and 1 compare equal);
        # other literals stay text, e.g. a description "False," is the tuple (False,)
        if isinstance(evaluated_var, (int, float)):
            return round(float(evaluated_var), decimals)
        return var
    except (ValueError, SyntaxError):
        # Return the original value if conversion is not possible
        return var


def sizeof_fmt(num, suffix='B'):
    """
    Formats data size into human readable format.
    https://stackoverflow.com/questions/1094841/reusable-library-to-get-human-readable-version-of-file-size

    :param num: Data size
    :param suffix: 'B'
    :return: returns human readable data size
    """
    for unit in ['','Ki','Mi','Gi','Ti','Pi','Ei','Zi']:
        if abs(num) < 1024.0:
            return f"{num:3.1f} {unit}{suffix}"
        num /= 1024.0
    return f"{num:.1f} Yi{suffix}"



def tex_escape(text):
    """
    Escapes string so it's latex compatible.
    https://stackoverflow.com/questions/16259923/how-can-i-escape-latex-special-characters-inside-django-templates

    :param text: a plain text message
    :return: the message escaped to appear correctly in LaTeX
    """
    conv = {
        '&': r'\&',
        '%': r'\%',
        '$': r'\$',
        '#': r'\#',
        '_': r'\_',
        '{': r'\{',
        '}': r'\}',
        '~': r'\textasciitilde{}',
        '^': r'\^{}',
        '\\': r'\textbackslash{}',
        '<': r'\textless{}',
        '>': r'\textgreater{}',
    }
    regex = re.compile('|'.join(re.escape(str(key)) for key in sorted(conv.keys(), key = lambda item: - len(item))))
    return regex.sub(lambda match: conv[match.group()], text)


def parse_config(text):
    """
    Parses the content of a config file, such as queries.config or connections.config.
    The content is either JSON or a Python literal (dict or list), the original format.

    :param text: Content of the config file
    :return: The parsed content
    """
    try:
        return json.loads(text)
    except ValueError:
        return ast.literal_eval(text)


def stream_ordering(ordering, stream_id):
    """
    Order of queries of a stream, as given by ``stream_ordering`` of a query file.
    Stream ids start at 1 and wrap around the number of orderings given.
    Keys are numbers of streams: int in a Python literal, str once the config has been stored as JSON.

    :param ordering: Dict of number of stream -> list of numbers of queries
    :param stream_id: Id of the stream, starting at 1
    :return: List of numbers of queries
    """
    orderings = {int(key): value for key, value in ordering.items()}
    num_current_stream = (int(stream_id)-1)%len(orderings)+1
    return orderings[num_current_stream]


def _json_value(value):
    """A value json.dumps() cannot write: a NumPy scalar or array as its Python value, anything else as text."""
    if isinstance(value, (np.generic, np.ndarray)):
        return value.tolist()
    if isinstance(value, (set, frozenset)):
        return sorted(value, key=str)
    return str(value)


def config_to_text(config):
    """
    Content of a config file, such as queries.config or connections.config, as written into a result folder: JSON.

    Tuples become lists; a value JSON cannot hold (e.g. a NumPy number) becomes its Python value or text.

    :param config: The config (dict or list)
    :return: JSON text
    """
    return json.dumps(config, indent=2, default=_json_value)


def rename_connection(connections, name, new_name, alias=None, new_alias=None, database=None, schema=None):
    """
    Renames a connection of a config, as a client in a subfolder does (benchmark.py -csf): the old name and alias
    are kept as ``orig_name`` and ``orig_alias``, the placeholders DBMSBENCHMARKER_DATABASE and DBMSBENCHMARKER_SCHEMA
    are replaced in every text of the config.

    :param connections: Connections (list of dict); changed and returned
    :param name: Name of the connection
    :param new_name: New name
    :param alias: Alias of the connection, renamed in every connection that has it
    :param new_alias: New alias
    :param database: Name of the database, None keeps the placeholder
    :param schema: Name of the schema, None keeps the placeholder
    :return: The connections
    """
    def renamed(c, key, old, new):
        """The connection with key renamed from old to new, the old value as orig_<key> right after it."""
        if old is None or c.get(key) != old:
            return c
        result = {}
        for k, v in c.items():
            if k == 'orig_' + key:
                continue
            if k == key:
                result[key] = new
                result['orig_' + key] = old
            else:
                result[k] = v
        return result
    def replaced(value):
        """The value with the placeholders replaced in every text it holds."""
        if isinstance(value, str):
            if database:
                value = value.replace('DBMSBENCHMARKER_DATABASE', database)
            if schema:
                value = value.replace('DBMSBENCHMARKER_SCHEMA', schema)
            return value
        if isinstance(value, dict):
            return {k: replaced(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [replaced(v) for v in value]
        return value
    for i, c in enumerate(connections):
        c = renamed(c, 'name', name, new_name)
        c = renamed(c, 'alias', alias, new_alias)
        connections[i] = replaced(c)
    return connections

def joinDicts(d1, d2):
    """
    Merges two dicts, recursively for values that are dicts; for other values d2 wins. d1 is not changed.

    :param d1: Dict
    :param d2: Dict
    :return: Merged dict
    """
    result = d1.copy()
    for k in d2:
        if (k in d1 and isinstance(d1[k], dict)):
            result[k] = joinDicts(d1[k], d2[k])
        else:
            result[k] = d2[k]
    return result

def anonymize_dbms(dbms_names, anonymizer=None):
    """
    Names of connections replaced by their anonymized names.

    :param dbms_names: List, dict (keys), DataFrame (index or columns, changed in place) or a single name
    :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
    :return: List, dict or name; a DataFrame is anonymized in place and returned; other values unchanged
    """
    if type(dbms_names) == list:  # noqa: E721
        return anonymize_list(dbms_names, anonymizer)
    if type(dbms_names) == dict:  # noqa: E721
        return anonymize_dict(dbms_names, anonymizer)
    if type(dbms_names) == pd.core.frame.DataFrame:  # noqa: E721
        anonymize_dataframe(dbms_names, anonymizer)
        return dbms_names
    if type(dbms_names) == str:  # noqa: E721
        return shown_names(anonymizer)[dbms_names]
    return dbms_names
 
def anonymize_list(list_dbms, anonymizer=None):
    """
    Anonymized names of a list of connections; names without an anonymized one stay.

    :param list_dbms: Names of connections
    :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
    :return: List of names
    """
    list_mapped = [shown_names(anonymizer).get(l, l) for l in list_dbms]  # noqa: E741
    return list_mapped

def anonymize_dict(dict_dbms, anonymizer=None):
    """
    Dict with its keys, names of connections, anonymized; a name without an anonymized one raises KeyError.

    :param dict_dbms: Dict, connection name to value
    :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
    :return: Dict
    """
    list_mapped = {shown_names(anonymizer)[k]:v for k,v in dict_dbms.items()}
    return list_mapped

def anonymize_dataframe(dataframe_dbms, anonymizer=None):
    """
    Anonymizes a DataFrame in place: its index if the first entry is a connection, else its columns.

    :param dataframe_dbms: DataFrame
    :param anonymizer: Dict, connection name to shown name; None takes ``dbms.anonymizer``, shared by all experiments
    """
    if not dataframe_dbms.empty:
        if dataframe_dbms.index[0] in shown_names(anonymizer):
            dataframe_dbms.index = dataframe_dbms.index.map(shown_names(anonymizer))
        elif dataframe_dbms.columns[0] in shown_names(anonymizer):
            dataframe_dbms.columns = dataframe_dbms.columns.map(shown_names(anonymizer))

def natural_sort(l):  # noqa: E741
    """
    Sorts strings by their numbers, not character by character: ``pod-2`` before ``pod-10``.

    :param l: Strings
    :return: Sorted list
    """
    convert = lambda text: int(text) if text.isdigit() else text.lower()  # noqa: E731
    alphanum_key = lambda key: [convert(c) for c in re.split('([0-9]+)', key)]  # noqa: E731
    return sorted(l, key=alphanum_key)


import json  # noqa: E402
from os.path import isdir, isfile, join  # noqa: E402
from os import listdir  # noqa: E402
from shutil import copyfile  # noqa: E402


def join_dicts(d1, d2):
    """
    Merges two dicts, recursively for values that are dicts; for other values d2 wins.

    :param d1: Dict
    :param d2: Dict
    :return: New dict
    """
    result = d1.copy()
    for k, v in d2.items():
        if k in d1 and isinstance(d1[k], dict):
            result[k] = join_dicts(d1[k], v)
        else:
            result[k] = v
    return result


def merge_partial_results(result_path, code, quiet=False):
    """
    Merges the subfolders of a result folder, one per connection (as Bexhoma's benchmarker pods write them).

    Writes into the result folder: ``connections.config`` (each connection once, without :func:`unused_originals`),
    ``queries.config`` (only if missing),
    ``protocol.json`` (the protocols of the subfolders, in natural order of their names; for plain values the last
    subfolder wins), the timer files and the monitoring metrics. The result sets of the connections are compared
    with those of the first one; a difference becomes a warning of the query, and the differing result sets are kept.

    :param result_path: Folder of the result folders, ending with ``/``
    :param code: Code of the experiment, the name of its result folder
    :param quiet: Print nothing (option -vn)
    :return: List of problems (str): subfolders or result sets that could not be merged; empty if all merged
    :raises ResultFormatError: If this version cannot read the protocol of a subfolder; then nothing is written.
        Protocols of earlier formats are merged, the result has the current one
    """
    problems = []
    # result folder
    folder = result_path+code
    # connection subfolders, in a fixed order: listdir() has none on Linux, and the
    # merged connections and protocol depend on the order
    list_connections = natural_sort([f for f in listdir(folder) if isdir(join(folder, f))])
    protocols = []
    for connection in list_connections:
        protocols.append(resultsets.read_protocol(f'{folder}/{connection}'))
    connection_config = merge_connection_configs(folder, list_connections, problems)
    unused = unused_originals(connection_config, protocols)
    connection_config = [c for c in connection_config if c['name'] not in unused]
    if not quiet:
        for connection in connection_config:
            logger.info(f"Merged connection: {connection['name']}")
    benchmarker.write_file_atomic(folder+'/connections.config', config_to_text(connection_config))
    if not quiet:
        logger.info("Merge protocols")
    protocol = merge_protocols(list_connections, protocols)
    protocol['total'] = {name: total for name, total in protocol['total'].items() if name not in unused}
    files = resultsets.ProtocolFiles()
    resultsets.write_protocol(protocol, folder, files)
    if not quiet:
        logger.info("Merge result sets")
    precisions = precisions_of_queries(folder)
    for numQuery, query in protocol['query'].items():
        compare_result_sets_of_query(folder, list_connections, numQuery, query, problems, precisions.get(numQuery))
    resultsets.write_protocol(protocol, folder, files)
    if not quiet:
        logger.info("Merge timers")
    merge_timers(folder, list_connections, protocols[0]['query'])
    # copy partial metrics and the gaps in them
    gaps = monitor.read_gaps(folder)
    for connection in list_connections:
        folder_connection = folder+'/'+connection
        files_metrics = [f for f in listdir(folder_connection) if isfile(join(folder_connection, f)) and 'metric' in f]
        if not quiet:
            logger.info(f"Copy Metrics {folder_connection}")
        for file in files_metrics:
            copyfile(folder_connection+'/'+file, folder+'/'+file)
        for key, gap in monitor.read_gaps(folder_connection).items():
            # a metric that was fetched into the result folder since the last merge stays complete
            if gaps.get(key, gap)['status'] != 'complete':
                monitor.record_gap(folder, gap)
    return problems


def merge_connection_configs(folder, list_connections, problems):
    """
    The connections of the subfolders, each name once; copies queries.config of a subfolder if the result folder
    has none.

    :param folder: Result folder
    :param list_connections: Names of the subfolders
    :param problems: List the problems are appended to
    :return: List of connection data
    """
    connections = []
    for connection in list_connections:
        filename = f'{folder}/{connection}/connections.config'
        try:
            if isfile(filename):
                with open(filename) as inf:
                    connections.append(parse_config(inf.read()))
            # queries.config is the same experiment-level config shared by every
            # connection subfolder; only fall back to a subfolder's copy when the
            # top-level one is missing. Unconditionally re-copying it on every merge
            # clobbers the canonical, continuously-updated top-level file (e.g. bexhoma's
            # monitoring_components, appended to as each phase's metrics are registered)
            # with a per-connection snapshot frozen at whatever point that pod started.
            if not isfile(folder+'/queries.config'):
                filename = f'{folder}/{connection}/queries.config'
                benchmarker.copy_config_atomic(filename, folder+'/queries.config')
        except Exception as e:  # noqa: BLE001
            problems.append(f"Connection {connection}: cannot merge {filename}: {e}")
            logger.error(problems[-1])
    # no connection name must be doubled
    connection_config = []
    connection_names = []
    for connection in connections:
        for c in connection:
            if c['name'] not in connection_names:
                connection_config.append(c)
                connection_names.append(c['name'])
    return connection_config


def unused_originals(connection_config, protocols):
    """
    Connections that were renamed in the subfolders (``orig_name``) and have no results under their original name.
    They are only there because a client with a fixed connection keeps the other connections as they are.

    :param connection_config: Connection data of all subfolders
    :param protocols: Protocols of the subfolders
    :return: Set of names
    """
    renamed = {c['orig_name'] for c in connection_config if c.get('orig_name', c['name']) != c['name']}
    with_results = {name for protocol in protocols for query in protocol['query'].values() for name in query['errors']}
    return renamed-with_results


def merge_protocols(list_connections, protocols):
    """
    One protocol of the protocols of the subfolders: queries and total times joined, the orderings per subfolder.

    :param list_connections: Names of the subfolders
    :param protocols: Their protocols, in the same order
    :return: Dict with query, connection, total, ordering
    """
    protocol = {'query': {}, 'connection': {}, 'total': {}, 'ordering': {}}
    for k, v in protocols[0]['query'].items():
        if isinstance(v, dict):
            protocol['query'][k] = {}
            for p in protocols:
                protocol['query'][k] = join_dicts(protocol['query'][k], p['query'][k])
    for p in protocols:
        protocol['total'] = join_dicts(protocol['total'], p['total'])
    for connection, p in zip(list_connections, protocols):
        if 'ordering' in p:
            ordering = p['ordering']
            if isinstance(ordering, list):
                # a run without stream id (-sid) stores its ordering as a plain list
                ordering = {connection: ordering}
            protocol['ordering'] = join_dicts(protocol['ordering'], ordering)
    return protocol


def precisions_of_queries(folder):
    """
    Decimals the result sets of the queries are compared with: ``precision`` of each query in queries.config.

    :param folder: Result folder
    :return: Dict, number of the query (str) to ``precision``, None for a query without; empty without queries.config
    """
    filename = folder+'/queries.config'
    if not isfile(filename):
        return {}
    with open(filename) as inf:
        queries = parse_config(inf.read())['queries']
    return {str(i): query(q).restrict_precision for i, q in enumerate(queries, start=1)}


def compare_result_sets_of_query(folder, list_connections, numQuery, query, problems, precision=None):
    """
    Compares the result sets of the connections at a query with those of the first connection that has some.

    A subfolder has either the complete result sets of all runs (query_<n>_resultset_complete_<connection>.parquet) or
    the first run only (query_<n>_resultset_<connection>.parquet). The first stays as dataStorage of the query; a
    connection that differs gets a warning, and its result sets and those of the first are kept in resultSets.
    A result set that cannot be compared gives the warning 'Missing' and a problem.
    The order of the rows does not matter, but how often each occurs does, see resultsets.same_result_set().

    :param folder: Result folder
    :param list_connections: Names of the subfolders
    :param numQuery: Number of the query (str)
    :param query: Protocol of the query, changed
    :param problems: List the problems are appended to
    :param precision: Decimals numbers are rounded to, ``precision`` of the query; None for the default
    """
    first = SimpleNamespace(data=None, run=None, connection=None)
    for connection in list_connections:
        try:
            filename = f'{folder}/{connection}/query_{numQuery}_resultset_complete_{connection}.parquet'
            logger.debug(f"Looking for {filename}")
            if isfile(filename):
                # result set of all runs
                data = resultsets.read_result_sets(filename)
                if first.data is None:
                    query['dataStorage'] = data.copy()
                    query['warnings'][connection] = ''
                    first.data = data.copy()
                    first.connection = connection
                elif not _compare_complete_result_sets(numQuery, query, connection, data, first, precision):
                    query['resultSets'][connection] = []
                    query['warnings'][connection] = ""
                continue
            # result set of first run only
            filename = f'{folder}/{connection}/query_{numQuery}_resultset_{connection}.parquet'
            if not isfile(filename):
                continue
            data = resultsets.read_result_sets(filename)[:1]
            run = data[0] if len(data) > 0 else []
            if first.run is None:
                first.run = run
                query['dataStorage'] = data
                query['warnings'][connection] = ""
            elif not resultsets.same_result_set(first.run, run, precision):
                query['warnings'][connection] = 'Different'
                query['resultSets'][connection] = data
            else:
                query['resultSets'][connection] = []
                query['warnings'][connection] = ""
        except Exception as e:
            # result sets of any shape and type are compared, so any error is possible here;
            # the query gets the warning 'Missing' and the merge goes on
            problems.append(f"Connection {connection}, query {numQuery}: cannot compare result sets: {e}")
            logger.exception(problems[-1])
            query['warnings'][connection] = 'Missing'


def _compare_complete_result_sets(numQuery, query, connection, data, first, precision):
    """
    Compares the complete result sets of a connection run by run with those of the first connection.

    :return: True if they differ or cannot be sorted (then the warning is set and the result sets are kept)
    """
    # runs without a result because the query reached its maxTime at the first connection
    missing_first = benchmarker.runs_without_result(query, first.connection)
    for numRun in range(len(data)):
        if len(data[numRun]) == 0 or numRun in missing_first:
            continue
        run, run_first = data[numRun], first.data[numRun]
        if len(set(run[0])) < len(run[0]) or len(set(run_first[0])) < len(run_first[0]):
            logger.debug(f"Duplicate column names found in Q{numQuery} (cannot compare results uniquely)")
            warning = 'Not sortable at run #'+str(numRun+1)
        elif not resultsets.same_result_set(run_first, run, precision):
            logger.debug("different")
            warning = 'Different at run #'+str(numRun+1)
        else:
            continue
        query['warnings'][connection] = warning
        query['resultSets'][connection] = data
        query['resultSets'][first.connection] = first.data
        return True
    return False


def merge_timers(folder, list_connections, queries):
    """
    Joins the timer files (connection, execution, datatransfer) of the subfolders into the result folder.

    :param folder: Result folder
    :param list_connections: Names of the subfolders
    :param queries: Protocol of the queries, by number
    """
    for numQuery in queries:
        for t in ['connection', 'execution', 'datatransfer']:
            d = {}
            for connection in list_connections:
                filename = f'{folder}/{connection}/query_{numQuery}_{t}.csv'
                if isfile(filename):
                    d = join_dicts(d, pd.read_csv(filename).to_dict(orient="list"))
            if len(d) > 0:
                csv = pd.DataFrame(d).to_csv(index_label=False, index=False, lineterminator='\n')
                filename = f'{folder}/query_{numQuery}_{t}.csv'
                benchmarker.write_file_atomic(filename, csv)
                logger.debug(f"Merged timer {filename}")
