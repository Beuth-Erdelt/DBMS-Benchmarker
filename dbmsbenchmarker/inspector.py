"""
    Classes for inspecting benchmarking results of the Python Package DBMS Benchmarker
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
import pandas as pd
from os import listdir, stat
from os.path import isdir, isfile, join
import sys
from numpy import nan
from datetime import datetime
import copy
import re

from dbmsbenchmarker import benchmarker, evaluationfiles, tools, evaluator, monitor  # noqa: F401
import logging

logger = logging.getLogger(__name__)

color_ranges = [
    ["#ff0000", "#ffcccc"],
    ["#006600", "#ccffcc"],
    ["#000066", "#ccccff"],
    ["#666600", "#ffffcc"],
    ["#660066", "#ffccff"],
    ["#006666", "#ccffff"],
    ["#000000", "#ffffff"],
    ["#666666", "#cccccc"],
    ["#2288aa", "#aaccff"],
    ["#ff0000", "#ffcccc"],
    ["#006600", "#ccffcc"],
    ["#000066", "#ccccff"],
    ["#666600", "#ffffcc"],
    ["#660066", "#ffccff"],
    ["#006666", "#ccffff"],
    ["#000000", "#ffffff"],
    ["#666666", "#cccccc"],
    ["#2288aa", "#aaccff"],
]

def _rgb_to_hsl(r, g, b):
    """
    RGB to HSL, all values between 0 and 1. Adapted from colour
    (https://github.com/vaab/colour), Copyright (c) 2012-2017, Valentin Lab, licence in
    THIRD_PARTY.md. colorsys rounds the hue slightly differently and gives other colours.
    """
    vmin, vmax = min(r, g, b), max(r, g, b)
    diff, vsum = vmax - vmin, vmin + vmax
    lum = vsum / 2
    if diff < 0.0000005:
        return (0.0, 0.0, lum)
    s = diff / vsum if lum < 0.5 else diff / (2.0 - vsum)
    dr, dg, db = ((((vmax - v) / 6) + (diff / 2)) / diff for v in (r, g, b))
    if r == vmax:
        h = db - dg
    elif g == vmax:
        h = (1.0 / 3) + dr - db
    else:
        h = (2.0 / 3) + dg - dr
    if h < 0:
        h += 1
    if h > 1:
        h -= 1
    return (h, s, lum)

def _hsl_to_rgb(h, s, lum):
    """
    HSL to RGB, all values between 0 and 1; the inverse of _rgb_to_hsl().
    """
    if s == 0:
        return (lum, lum, lum)
    v2 = lum * (1.0 + s) if lum < 0.5 else (lum + s) - (s * lum)
    v1 = 2.0 * lum - v2
    def hue_to_rgb(vh):
        """One RGB channel for a hue, shifted by a third for red and blue."""
        while vh < 0:
            vh += 1
        while vh > 1:
            vh -= 1
        if 6 * vh < 1:
            return v1 + (v2 - v1) * 6 * vh
        if 2 * vh < 1:
            return v2
        if 3 * vh < 2:
            return v1 + (v2 - v1) * ((2.0 / 3) - vh) * 6
        return v1
    return (hue_to_rgb(h + (1.0 / 3)), hue_to_rgb(h), hue_to_rgb(h - (1.0 / 3)))

def color_range(begin, end, steps):
    """
    Colours between two colours, evenly spaced in HSL (hue, saturation, lightness), both ends included.

    :param begin: First colour ``#rrggbb``
    :param end: Last colour ``#rrggbb``
    :param steps: Number of colours, at least 1
    :return: List of ``steps`` colours ``#rrggbb``
    """
    begin_hsl = _rgb_to_hsl(*(int(begin[i:i+2], 16) / 255 for i in (1, 3, 5)))
    end_hsl = _rgb_to_hsl(*(int(end[i:i+2], 16) / 255 for i in (1, 3, 5)))
    nb = steps - 1
    step = tuple((end_hsl[i] - begin_hsl[i]) / nb for i in range(3)) if nb > 0 else (0, 0, 0)
    colors = []
    for r in range(steps):
        rgb = _hsl_to_rgb(*(begin_hsl[i] + step[i] * r for i in range(3)))
        colors.append('#' + ''.join(f'{int(255*v):02x}' for v in rgb))
    return colors

def getIntersection(df1, df2):
    """
    Intersection of two dataframes.

    :param df1: First dataframe
    :param df2: Second dataframe
    :return: Intersection
    """
    return pd.merge(df1, df2, how='inner')
def getUnion(df1, df2):
    """
    Union of two dataframes.

    :param df1: First dataframe
    :param df2: Second dataframe
    :return: Union
    """
    return pd.concat([df1, df2])
def getDifference12(df1, df2):
    """
    Difference of two dataframes. It ignores how often a row occurs, and a row that is repeated in one of them only
    can be missing; to compare result sets, use resultsets.rows_missing().

    :param df1: First dataframe
    :param df2: Second dataframe
    :return: Difference
    """
    return pd.concat([df1, df2, df2]).drop_duplicates(keep=False)
def completeSort(df):
    """
    Sort dataframe by all columns.

    :param df: Dataframe
    :return: Sorted dataframe
    """
    return df.sort_values(by=list(df.columns), ascending=True)
def list_intersection(lst1, lst2): 
    """
    Intersection of two lists.

    :param lst1: First list
    :param lst2: Second list
    :return: Intersection
    """
    lst3 = [value for value in lst1 if value in lst2] 
    return lst3 
def natural_sort(l):  # noqa: E741
    """
    Sorts strings by their numbers, not character by character: ``pod-2`` before ``pod-10``.

    :param l: Strings
    :return: Sorted list
    """
    convert = lambda text: int(text) if text.isdigit() else text.lower()  # noqa: E731
    alphanum_key = lambda key: [convert(c) for c in re.split('([0-9]+)', key)]  # noqa: E731
    return sorted(l, key=alphanum_key)



class inspector():
    """
    Inspects the results of benchmarks: the experiments of a result folder, their measures,
    statistics, result sets, errors and monitoring metrics.

    Typical use: ``evaluate = inspector(result_path)``, ``evaluate.load_experiment(code)``, then the
    ``get_*`` methods. Tables have one row per connection.

    :param result_path: Folder holding one subfolder per experiment, named by its code
    :param anonymize: Show anonymized names of the connections
    """
    #: statistics of all timers of the loaded experiment, see _statistics_of_query()
    _timer_statistics = None
    def __init__(self, result_path, anonymize=False):
        self.result_path = result_path
        self.anonymize = anonymize
        self.list_experiments = list(reversed(sorted([f for f in listdir(self.result_path) if isdir(join(self.result_path, f)) and f.isdigit()])))
        self.queries_successful = []
    def get_experiments_preview(self):
        """
        Overview of the experiments in the result folder; incomplete result folders are left out.

        :return: DataFrame, one row per experiment code: name, info, intro, number of active queries and
            connections, time of the last change of its protocol
        """
        workload_preview = {}
        for code in self.list_experiments:
            filename_query = self.result_path+'/'+code+'/queries.config'
            filename_connections = self.result_path+'/'+code+'/connections.config'
            filename_protocol = self.result_path+'/'+code+'/protocol.json'
            # skip incomplete result folders
            if isfile(filename_query) and isfile(filename_connections) and isfile(filename_protocol):
                try:
                    with open(filename_query,'r') as inp:
                        workload_properties = tools.parse_config(inp.read())
                    with open(filename_connections,'r') as inp:
                        connection_properties = tools.parse_config(inp.read())
                    workload_preview[code] = {}
                    workload_preview[code]['name'] = workload_properties['name']
                    workload_preview[code]['info'] = workload_properties.get('info', '')
                    workload_preview[code]['intro'] = workload_properties.get('intro', '')
                    l = [q for q in workload_properties['queries'] if ('active' in q and q['active'] == True) or 'active' not in q]  # noqa: E712, E741
                    workload_preview[code]['queries'] = len(l)
                    l = [c for c in connection_properties if c['active'] == True]  # noqa: E712, E741
                    workload_preview[code]['connections'] = len(l)
                    statbuf = stat(filename_protocol)
                    modified = datetime.fromtimestamp(statbuf.st_mtime).isoformat(sep=' ', timespec='seconds')#, tz=timezone.utc)
                    workload_preview[code]['time'] = modified
                except Exception as e:
                    raise e
                finally:
                    pass
        return pd.DataFrame(workload_preview).T
    def load_experiment(self, code, anonymize=None, load=True, silent=True, store=False):
        """
        Loads an experiment; the other methods refer to it.

        Computes the timers ``run`` and ``session`` and reads (or, with ``load=False``, computes) the evaluation. The
        measured times are read from the Parquet file of the evaluation, or if it has none, from the CSV files.
        Nothing is written to the result folder, unless ``store`` asks for it.

        :param code: Code of the experiment, the name of its result folder
        :param anonymize: Show anonymized names of the connections; None keeps the setting of the constructor
        :param load: Read evaluation.json instead of computing the evaluation
        :param silent: Print no progress
        :param store: With ``load=False``, also write the evaluation to the result folder (evaluation.json and the
            Parquet files), instead of only keeping it in memory
        """
        if anonymize is not None:
            self.anonymize = anonymize
        # TODO: force clean dbms aliases
        self.queries_successful = []
        self.benchmarks = benchmarker.inspector(self.result_path, code, anonymize=self.anonymize, silent=silent, read=not load)
        if load:
            self.e = evaluator.evaluator(self.benchmarks, load=True, force=True, silent=silent)
            times = evaluationfiles.read_times(self.benchmarks.path, self.e.evaluation)
            self.benchmarks.readResultfolder(silent=silent, times=times)
        self.benchmarks.computeTimerRun()
        self.benchmarks.computeTimerSession()
        if not load:
            self.e = evaluator.evaluator(self.benchmarks, load=False, force=True, silent=silent, store=store)
        self.workload = copy.deepcopy(self.e.evaluation['general'])
        # remove metrics
        if 'loadingmetrics' in self.workload:
            del(self.workload['loadingmetrics'])
        if 'streamingmetrics' in self.workload:
            del(self.workload['streamingmetrics'])
        if 'reporting' in self.workload:
            del(self.workload['reporting'])
        self.workload.pop('files', None)
    def get_experiment_list_queries(self):
        """
        Numbers of the queries of the experiment.

        :return: List of query numbers, starting at 1
        """
        # list of successful queries
        return self.benchmarks.listQueries()
    def get_experiment_list_connections(self):
        """
        Names of the connections of the experiment.

        :return: Sorted list of connection names
        """
        # list of connections
        return sorted(self.benchmarks.listConnections())
    def anonymize_dbms(self, dbms_names):
        """
        Names of connections of the experiment replaced by the names to show, see tools.anonymize_dbms().

        :param dbms_names: List, dict (keys), DataFrame (index or columns, changed in place) or a single name
        :return: The same with the names replaced
        """
        return tools.anonymize_dbms(dbms_names, self.benchmarks.anonymizer)
    def _shown_names(self, anonymize):
        """Dict, connection name to the name to show for it, or to itself if the real names are wanted."""
        names = self.benchmarks.anonymizer
        return names if anonymize else {name: name for name in names}
    def get_experiment_list_dbms(self):
        """
        Names of the DBMS of the experiment (the docker entry of a connection, or its alias when anonymized).

        :return: List of DBMS names
        """
        # list all different dbms
        return list(self.get_experiment_list_connections_by_dbms().keys())
    def get_experiment_list_connections_by_dbms(self):
        """
        Connections grouped by DBMS (the docker entry, or its alias when anonymized).

        :return: Dict, DBMS name to list of connection names
        """
        # dict of lists of dbms
        dbms_list = {}
        for c,d in self.e.evaluation['dbms'].items():
            dbms_name = d['docker_alias'] if self.benchmarks.anonymize and 'docker_alias' in d else d['docker']
            if dbms_name not in dbms_list:
                dbms_list[dbms_name] = []
            dbms_list[dbms_name].append(c)
        return dbms_list
    def get_experiment_list_connections_by_script(self):
        """
        Connections grouped by the script that prepared their database.

        :return: Dict, script name ('' if none) to list of connection names
        """
        # dict of lists of scripts
        dbms_list = {}
        for c,d in self.e.evaluation['dbms'].items():
            dbms_name = d.get('script', '')
            if dbms_name not in dbms_list:
                dbms_list[dbms_name] = []
            dbms_list[dbms_name].append(c)
        return dbms_list
    def get_experiment_list_nodes(self):
        """
        Names of the nodes the connections ran on (host system entry ``node``).

        :return: List of node names
        """
        # list all different nodes
        return list(self.get_experiment_list_connections_by_node().keys())
    def get_experiment_list_connections_by_node(self):
        """
        Connections grouped by node (host system entry ``node``).

        :return: Dict, node name to list of connection names; ``{'': all connections}`` if no node is known
        """
        # dict of lists of node
        return self.get_experiment_list_connections_by_hostsystem('node')
    def get_experiment_list_connections_by_connectionmanagement(self, property):  # noqa: A002
        """
        Connections grouped by a setting of their connection management.

        :param property: Name of the setting, e.g. ``numProcesses``, ``runsPerConnection``, ``timeout``
        :return: Dict, value to list of connection names; ``{'': all connections}`` if no connection has it
        """
        # dict of lists of node
        dbms_list = {}
        for c,d in self.e.evaluation['dbms'].items():
            if d['connectionmanagement'][property] not in dbms_list:
                dbms_list[d['connectionmanagement'][property]] = []
            dbms_list[d['connectionmanagement'][property]].append(str(c))
        if len(dbms_list) == 0:
            dbms_list = {'': self.get_experiment_list_connections()}
        return dbms_list
    def get_experiment_list_connections_by_parameter(self, property):  # noqa: A002
        """
        Connections grouped by a parameter of the connection.

        :param property: Name of the parameter
        :return: Dict, value to list of connection names; ``{'': all connections}`` if no connection has it
        """
        # dict of lists of node
        dbms_list = {}
        for c,d in self.e.evaluation['dbms'].items():
            if 'parameter' in d and property in d['parameter']:
                if d['parameter'][property] not in dbms_list:
                    dbms_list[d['parameter'][property]] = []
                dbms_list[d['parameter'][property]].append(str(c))
        if len(dbms_list) == 0:
            dbms_list = {'': self.get_experiment_list_connections()}
        return dbms_list
    def get_experiment_list_connections_by_hostsystem(self, property):  # noqa: A002
        """
        Connections grouped by an entry of their host system, e.g. ``node``, ``CPU``, ``RAM``.

        :param property: Name of the entry
        :return: Dict, value to list of connection names; ``{'': all connections}`` if no connection has it
        """
        # dict of lists of node
        dbms_list = {}
        for c,d in self.e.evaluation['dbms'].items():
            if 'hostsystem' in d and property in d['hostsystem']:
                if d['hostsystem'][property] not in dbms_list:
                    dbms_list[d['hostsystem'][property]] = []
                dbms_list[d['hostsystem'][property]].append(str(c))
        if len(dbms_list) == 0:
            dbms_list = {'': self.get_experiment_list_connections()}
        return dbms_list
    def get_experiment_list_connections_by_hostsystem_resource_requests(self, property):  # noqa: A002
        """
        Connections grouped by a resource request of their host system, e.g. ``cpu``, ``memory``.

        :param property: Name of the resource
        :return: Dict, value to list of connection names; ``{'': all connections}`` if no connection has it
        """
        # dict of lists of node
        dbms_list = {}
        for c,d in self.e.evaluation['dbms'].items():
            if 'hostsystem' in d and 'resources' in d['hostsystem'] and 'requests' in d['hostsystem']['resources'] and property in d['hostsystem']['resources']['requests']:
                if d['hostsystem']['resources']['requests'][property] not in dbms_list:
                    dbms_list[d['hostsystem']['resources']['requests'][property]] = []
                dbms_list[d['hostsystem']['resources']['requests'][property]].append(str(c))
        if len(dbms_list) == 0:
            dbms_list = {'': self.get_experiment_list_connections()}
        return dbms_list
    def get_experiment_list_connections_by_hostsystem_resource_limits(self, property):  # noqa: A002
        """
        Connections grouped by a resource limit of their host system, e.g. ``cpu``, ``memory``.

        :param property: Name of the resource
        :return: Dict, value to list of connection names; ``{'': all connections}`` if no connection has it
        """
        # dict of lists of node
        dbms_list = {}
        for c,d in self.e.evaluation['dbms'].items():
            if 'hostsystem' in d and 'resources' in d['hostsystem'] and 'limits' in d['hostsystem']['resources'] and property in d['hostsystem']['resources']['limits']:
                if d['hostsystem']['resources']['limits'][property] not in dbms_list:
                    dbms_list[d['hostsystem']['resources']['limits'][property]] = []
                dbms_list[d['hostsystem']['resources']['limits'][property]].append(str(c))
        if len(dbms_list) == 0:
            dbms_list = {'': self.get_experiment_list_connections()}
        return dbms_list
    def get_experiment_list_connection_colors(self, list_connections):
        """
        Colours for plots: each group gets its own range of colours, its connections shades of it.

        :param list_connections: Dict, group name to list of connection names, e.g. from
            get_experiment_list_connections_by_dbms()
        :return: Dict, connection name to colour ``#rrggbb``
        """
        dbms_colors={}
        for num_colorset, j in enumerate(list_connections.values()):
            colors = color_range(color_ranges[num_colorset][0], color_ranges[num_colorset][1], len(j))
            for k,c in enumerate(j):
                dbms_colors[c] = colors[k]
        return dbms_colors
    def get_experiment_connection_properties(self, connection=None):
        """
        Properties of connections as in the evaluation: name, docker, script, host system, times, metrics.

        :param connection: Name of a connection; None for all
        :return: Dict of properties of the connection (empty if unknown), or dict, connection name to its properties
        """
        # dict of dict of dbms info
        if connection is not None:
            if connection in self.e.evaluation['dbms']:
                return self.e.evaluation['dbms'][connection]
            return dict()
        return self.e.evaluation['dbms']
    def get_experiment_query_properties(self, numQuery=None):
        """
        Properties of queries as in the evaluation. Only the full evaluation (``-e yes``) holds the statistics per timer
        (``benchmarks.<timer>.statistics``) and hardware metrics (``hardwaremetrics``); get_measures_and_statistics()
        and get_hardware_metrics() return them with both modes.

        :param numQuery: Number of a query, starting at 1; None for all
        :return: Dict, the configuration of the query, or dict, query number (str) to its evaluation
        """
        # dict of query properties
        if numQuery is not None:
            return self.e.evaluation['query'][str(numQuery)]['config']
        return self.e.evaluation['query']
    def get_experiment_workload_properties(self):
        """
        Properties of the workload: name, intro, info, code, connection management.

        :return: Dict of the general part of the evaluation, without the monitoring metrics
        """
        # dict of workload properties
        return self.workload
    def get_timer(self, numQuery, timer, warmup=0, cooldown=0):
        """
        Measured times of a query, one value per run.

        :param numQuery: Number of the query, starting at 1
        :param timer: Name of the timer: ``connection``, ``execution``, ``datatransfer``, ``run`` (sum of the three per run) or ``session``
        :param warmup: Number of first runs to leave out
        :param cooldown: Number of last runs to leave out
        :return: DataFrame in ms, one row per connection, one column per run
        """
        # dataframe of dbms x measures
        return evaluator.dfMeasuresQ(numQuery, timer, warmup, cooldown, evaluation=self.e.evaluation)
    def get_lat(self, numQuery, name='run', warmup=0, cooldown=0):
        """
        Latencies of a query, one value per run: the times of a timer.

        :param numQuery: Number of the query, starting at 1
        :param name: Name of the timer, see get_timer()
        :param warmup: Number of first runs to leave out
        :param cooldown: Number of last runs to leave out
        :return: DataFrame in ms, one row per connection, one column per run
        """
        # dataframe of dbms x latencies
        return self.get_timer(numQuery, name, warmup, cooldown)
    def get_tp(self, numQuery, name='run', warmup=0, cooldown=0):
        """
        Throughputs of a query, one value per run: parallel clients (``numProcesses``) * 1000 / latency.

        :param numQuery: Number of the query, starting at 1
        :param name: Name of the timer, see get_timer()
        :param warmup: Number of first runs to leave out
        :param cooldown: Number of last runs to leave out
        :return: DataFrame in runs per second, one row per connection, one column per run
        """
        # dataframe of dbms x throughput
        df = self.get_lat(numQuery, name, warmup, cooldown)
        for c in df.index:
            numClients = self.e.evaluation['query'][str(numQuery)]['dbms'][c]['connectionmanagement']['numProcesses']
            df.loc[c] = numClients*1000.0/df.loc[c]
        return df
    def _statistics_of_query(self, numQuery, name, dbms_filter):
        """Statistics of a timer without warmup and cooldown; those of all queries are computed at the first call."""
        if self._timer_statistics is None or self._timer_statistics.evaluation is not self.e.evaluation:
            self._timer_statistics = evaluator.TimerStatistics(self.e.evaluation)
        return self._timer_statistics.of_query(numQuery, name, dbms_filter)
    def get_measures_and_statistics(self, numQuery, type='timer', name='run', dbms_filter=None, warmup=0, cooldown=0, factor_base='Mean'):  # noqa: A002
        """
        Measures of a query and their statistics.

        :param numQuery: Number of the query, starting at 1
        :param type: ``timer`` (get_timer()), ``latency`` (get_lat()), ``throughput`` (get_tp()) or ``monitoring``
            (get_hardware_metrics(), without the extension interval of the monitoring)
        :param name: Name of the timer, or of the metric for ``monitoring``
        :param dbms_filter: Names of connections to keep; None or empty keeps all
        :param warmup: Number of first runs to leave out
        :param cooldown: Number of last runs to leave out
        :param factor_base: Statistic the column ``factor`` divides by the smallest of the connections; '' adds no factor
        :return: Two DataFrames, one row per connection: the measures (one column per run) and their statistics (factor, n, Mean,
            Std Dev, cv [%], Median, iqr, qcod [%], Min, Max, Range, Geo, 1st, Last, Sum, P25, P75, P90, P95), sorted by
            factor.
            (None, None) for an unknown type
        """
        if type in ('timer', 'latency'):
            # the latencies are the times of a timer, see get_lat()
            df = self.get_timer(numQuery, name, warmup=warmup, cooldown=cooldown)
            df = evaluator.dfSubRows(df, dbms_filter)
            if warmup == 0 and cooldown == 0:
                df_stat = self._statistics_of_query(numQuery, name, dbms_filter)
            else:
                df_stat = evaluator.addStatistics(df, drop_nan=False, drop_measures=True)
        elif type == 'monitoring':
            df = self.get_hardware_metrics(numQuery, name, warmup=warmup, cooldown=cooldown)
            df = evaluator.dfSubRows(df, dbms_filter)
            df = self.dfCleanMonitoring(df) # remove extension interval
            df_stat = evaluator.addStatistics(df, drop_nan=False, drop_measures=True)
        elif type == 'throughput':
            df = self.get_tp(numQuery, name, warmup=warmup, cooldown=cooldown)
            df = evaluator.dfSubRows(df, dbms_filter)
            df_stat = evaluator.addStatistics(df, drop_nan=False, drop_measures=True)
        else:
            logger.warning("Unknown type")
            return None, None
        if df_stat.empty:
            return df, df_stat
        if len(factor_base) > 0:
            df_stat = evaluator.addFactor(df_stat, factor_base)
        return df, df_stat
    def get_measures_and_statistics_merged(self, numQuery, type='timer', name='run', dbms_filter=None, warmup=0, cooldown=0, factor_base='Mean'):  # noqa: A002
        """
        Measures of a query and their statistics, with the connections of the same origin merged.

        A connection that Bexhoma ran in several pods (named ``<orig_name>-<n>``) becomes one row, holding the measures of
        all its pods.

        :param numQuery: Number of the query, starting at 1
        :param type: See get_measures_and_statistics()
        :param name: See get_measures_and_statistics()
        :param dbms_filter: Not used
        :param warmup: Not used
        :param cooldown: Not used
        :param factor_base: Statistic the column ``factor`` divides by the smallest; '' adds no factor
        :return: Two DataFrames, one row per original connection: all measures, and their statistics
        """
        dbms_list = {}
        for connection in self.benchmarks.dbms.values():
            c = connection.connectiondata
            orig_name = c['orig_name'] if 'orig_name' in c else c['name']
            if orig_name not in dbms_list:
                dbms_list[orig_name] = [c['name']]
            else:
                dbms_list[orig_name].append(c['name'])
        # get measures per stream
        df1, df2 = self.get_measures_and_statistics(numQuery, type=type, name=name)
        # mapping from derived name to orig_name
        reverse_mapping = {sub_db: main_db for main_db, sub_dbs in dbms_list.items() for sub_db in sub_dbs}
        df1['DBMS'] = df1.index.map(reverse_mapping)
        # concat values into single column per DBMS
        df_melted = pd.melt(df1, id_vars=['DBMS'], value_vars=df1.columns).sort_values('DBMS')
        df_melted = pd.DataFrame(df_melted[['DBMS', 'value']])
        # compute stats per DBMS, i.e. per orig_name
        df_results = pd.DataFrame()
        df_results_stats = pd.DataFrame()
        df_groups = df_melted.groupby('DBMS')
        for group in df_groups:
            df_dbms = pd.DataFrame(group[1]['value']).T
            df_dbms.index = [group[0]]
            df_dbms = df_dbms.T.reset_index(drop=True).T
            df_results = pd.concat([df_results, df_dbms], ignore_index=False)
            df_dbms = evaluator.addStatistics(df_dbms, drop_measures=True)
            df_results_stats = pd.concat([df_results_stats, df_dbms], ignore_index=False)
        df_results.index.name = 'DBMS'
        if df_results_stats.empty:
            return df_results, df_results_stats
        if len(factor_base) > 0:
            df_results_stats = evaluator.addFactor(df_results_stats, factor_base)
        return df_results, df_results_stats
    def get_aggregated_query_statistics(self, type='timer', name='run', dbms_filter=None, warmup=0, cooldown=0, factor_base='Mean', query_aggregate='Mean'):  # noqa: A002
        """
        One statistic per query and connection, for the queries that all connections ran successfully.

        :param type: See get_measures_and_statistics()
        :param name: See get_measures_and_statistics()
        :param dbms_filter: Names of connections to keep; None or empty keeps all
        :param warmup: Number of first runs to leave out
        :param cooldown: Number of last runs to leave out
        :param factor_base: See get_measures_and_statistics()
        :param query_aggregate: The statistic per query, e.g. ``Mean``, ``Median``, ``factor``
        :return: DataFrame, one row per connection, one column per query (``Q1``, ...); empty if a query has no measures
        """
        # only successful queries (and all dbms)
        l = self.get_experiment_queries_successful(dbms_filter=dbms_filter)  # noqa: E741
        epos = [i for i,t in enumerate(self.benchmarks.timers) if t.name=='run']
        queries = l[epos[0]]
        # all queries (but only successful dbms)
        column = query_aggregate
        columns = []
        # the factor decides the order of the rows only at the first query, and is needed if it is the statistic itself
        stored = type in ('timer', 'latency') and warmup == 0 and cooldown == 0 and column != 'factor'
        for q in queries:
            column_new = f'Q{q+1}'
            if stored and len(columns) > 0:
                df_statistics = self._statistics_of_query(q+1, name, dbms_filter)
            else:
                _, df_statistics = self.get_measures_and_statistics(q+1, type, name, dbms_filter, warmup, cooldown, factor_base)
            if df_statistics.empty:
                return pd.DataFrame()
            columns.append(df_statistics[column].rename(column_new))
        if len(columns) == 0:
            return None
        # only connections present at every query, in the order of the first one
        return pd.concat(columns, axis=1, join='inner')
    def get_aggregated_experiment_statistics(self, type='timer', name='run', dbms_filter=None, warmup=0, cooldown=0, factor_base='Mean', query_aggregate='Mean', total_aggregate='Mean'):  # noqa: A002
        """
        One value per connection for the whole experiment.

        With ``query_aggregate``, a statistic over the queries of get_aggregated_query_statistics(). Without, a
        statistic over the queries for each run.

        :param type: See get_measures_and_statistics()
        :param name: See get_measures_and_statistics()
        :param dbms_filter: Names of connections to keep; None or empty keeps all
        :param warmup: Number of first runs to leave out
        :param cooldown: Number of last runs to leave out
        :param factor_base: See get_measures_and_statistics()
        :param query_aggregate: The statistic per query, e.g. ``Mean``, or None for per run
        :param total_aggregate: The statistic over the queries, e.g. ``Mean``, ``Geo``, ``Sum``
        :return: DataFrame, one row per connection, one column ``total_<type>_<name>`` (or one column per run)
        """
        if query_aggregate is not None:
            df = self.get_aggregated_query_statistics(type, name, dbms_filter, warmup, cooldown, factor_base, query_aggregate)
            if df is None:
                return pd.DataFrame()
            if df.empty:
                return df
            df_stat = evaluator.addStatistics(df, drop_nan=False, drop_measures=True)
            return pd.DataFrame(df_stat[total_aggregate]).rename(columns = {total_aggregate: "total_"+type+"_"+name})
        df_measures = {}
        for numQuery in self.get_experiment_queries_successful()[0]:
            df1,df2=self.get_measures_and_statistics(numQuery+1, type=type, name=name, dbms_filter=dbms_filter, warmup=warmup, cooldown=cooldown, factor_base=factor_base)
            df_measures[numQuery+1] = (df1.copy())
        n = len(df1.columns)
        df_result = pd.DataFrame()
        for i in range(0,n):
            df_tmp = pd.DataFrame()
            for q, df in df_measures.items():
                df_tmp.insert(loc=len(df_tmp.columns), column=q, value=df[i])
            df_tmp = evaluator.dfSubRows(df_tmp, dbms_filter)
            df_stat = evaluator.addStatistics(df_tmp, drop_nan=False, drop_measures=True)
            df_result.insert(loc=len(df_result.columns), column=i, value=df_stat[total_aggregate])
        newframe = df_result.copy()
        return newframe
    def get_aggregated_by_connection(self, dataframe, list_connections=None, connection_aggregate='Mean'):
        """
        Aggregates the rows of connections, for all connections or per group of connections.

        :param dataframe: DataFrame, one row per connection
        :param list_connections: Dict, group name to list of connection names; None or empty aggregates all connections
        :param connection_aggregate: The statistic, e.g. ``Mean``
        :return: DataFrame, one row per group (or one row named after the statistic), the columns of the dataframe;
            NaN where all values are missing (addStatistics() counts 0 as missing)
        """
        def statistic(df):
            """The column of the statistic; NaN if addStatistics() found no value and returned an empty frame."""
            if connection_aggregate in df.columns:
                return df[connection_aggregate]
            return pd.Series(nan, index=dataframe.columns, dtype=float)
        df_stats = pd.DataFrame()
        if list_connections:
            for i, l2 in list_connections.items():
                df = pd.DataFrame()
                for c in l2:
                    df.insert(len(df.columns), column=c, value=dataframe.loc[c])
                df = evaluator.addStatistics(df)
                df_stats.insert(len(df_stats.columns), column=i, value=statistic(df))
        else:
            df_stats = evaluator.addStatistics(dataframe.T, drop_measures=True)
            df_stats = pd.DataFrame({connection_aggregate: statistic(df_stats)})
        newframe = df_stats.copy().T
        return newframe
    def get_error(self, numQuery, connection=None):
        """
        Error messages of a query.

        :param numQuery: Number of the query, starting at 1
        :param connection: Name of a connection; None for all
        :return: Error message of the connection, or dict, connection name to error message ('' if none)
        """
        # error message of connection at query
        return self.benchmarks.getError(numQuery, connection)
    def get_warning(self, numQuery, connection=None):
        """
        Warnings of a query, e.g. a result set that differs from that of the other connections.

        :param numQuery: Number of the query, starting at 1
        :param connection: Name of a connection; None for all
        :return: Warning of the connection, or dict, connection name to warning ('' if none)
        """
        # warning message of connection at query
        return self.benchmarks.getWarning(numQuery, connection)
    def get_explain(self, numQuery, connection=None):
        """
        Query plans (EXPLAIN) of a query; only collected with ``-se`` (``--store-explain``).

        :param numQuery: Number of the query, starting at 1
        :param connection: Name of a connection; None for all
        :return: Plan of the connection, or dict, connection name to plan ('' if none)
        """
        # EXPLAIN string of connection at query, empty unless collected via -se/--store-explain
        return self.benchmarks.getExplain(numQuery, connection)
    def get_datastorage_list(self, numQuery):
        """
        Result sets stored for a query, the reference the received result sets are compared with, one per run.

        :param numQuery: Number of the query, starting at 1
        :return: List, per run a list of rows; the first row holds the column names
        """
        # list of data storage for query
        return self.benchmarks.protocol['query'][str(numQuery)]['dataStorage']
    def get_datastorage_df(self, numQuery, numRun=0):
        """
        Stored result set of a query and run.

        :param numQuery: Number of the query, starting at 1
        :param numRun: Number of the run, starting at 0
        :return: DataFrame of the result set
        """
        # dataframe of data storage for query and run
        return self.benchmarks.readDataStorage(numQuery, numRun)
    def get_resultset_dict(self, numQuery):
        """
        Result sets the connections received for a query. They are kept only if they differ between runs or from the
        stored result set; otherwise the list of a connection is empty.

        :param numQuery: Number of the query, starting at 1
        :return: Dict, connection name to list of result sets per run
        """
        return self.benchmarks.readResultSetDict(str(numQuery))
    def get_resultset_df(self, numQuery, connection, numRun=0):
        """
        Result set a connection received for a query and run; kept only if it differs, see get_resultset_dict().

        :param numQuery: Number of the query, starting at 1
        :param connection: Name of the connection
        :param numRun: Number of the run, starting at 0
        :return: DataFrame of the result set
        """
        # dataframe of received result set for query, connection and run
        return self.benchmarks.readResultSet(numQuery, connection=connection, numRun=numRun)
    def get_parameter_df(self, numQuery):
        """
        Parameters a randomized query used in each run.

        :param numQuery: Number of the query, starting at 1
        :return: DataFrame, one row per run: one column per parameter, and ``numRun``
        """
        # dataframe of run x parameter
        return self.benchmarks.getParameterDF(numQuery)
    def get_datastorage_size(self, numQuery):
        """
        Size of the stored result sets of a query in memory.

        :param numQuery: Number of the query, starting at 1
        :return: Size in bytes of the list of values (``sys.getsizeof()``)
        """
        # size of data storage for query in bytes
        l = self.get_datastorage_list(numQuery)  # noqa: E741
        if len(l) > 0 and len(l[0]) > 0 and len(l[0][0]) > 0:
            # flatten
            l = [x for l1 in l for l2 in l1 for x in l2]  # noqa: E741
        return sys.getsizeof(l)
    def get_received_sizes(self, numQuery):
        """
        Size of the result set each connection received for a query.

        :param numQuery: Number of the query, starting at 1
        :return: Dict, connection name to size in bytes
        """
        # size of received data for connection and query in bytes
        return self.benchmarks.protocol['query'][str(numQuery)]['sizes']
    def get_experiment_workflow(self):
        """
        Workflow of the experiment as Bexhoma records it in ``experiments.config``: the steps per connection.

        :return: DataFrame of the workflow, empty if there is no such file
        """
        # dataframe of experiment workflow
        df_workflow = tools.dataframehelper.getWorkflow(self.benchmarks)
        if df_workflow is None:
            df_workflow = pd.DataFrame()
        return df_workflow
    def get_experiment_initscript(self, connection):
        """
        Log of the scripts that prepared the database of a connection (``<connection>_init_<i>.log``).

        :param connection: Name of the connection
        :return: Text of all its init logs, '' if there are none
        """
        # string of init script for connection
        def initfilename(c, i):
            """Path of the i-th init log of connection c."""
            return self.benchmarks.path+'/'+c+'_init_'+str(i)+'.log'
        def hasInitScript(c):
            """True if connection c has an init log."""
            return isfile(initfilename(c,0))
        script = ''
        if hasInitScript(connection):
            i = 0
            while True:
                filename=initfilename(connection, i)
                if isfile(filename):
                    with open(filename) as f:
                        script += f.read()
                    i = i + 1
                else:
                    break
        return script
    def get_monitoring_metric(self, metric, component="loading"):
        """
        Monitoring metric of a component, as metrics.evaluation.py combines it.

        :param metric: Name of the metric, e.g. ``total_cpu_util``
        :param component: Component: ``loading``, ``benchmarking`` (or ``stream``), ``loader``, ``benchmarker``,
            ``datagenerator``, or another one of get_monitoring_components()
        :return: DataFrame, one column per connection (its ``orig_name`` if it has one), one row per second; empty if
            there is no file
        """
        filename = f'/query_{component}_metric_{metric}.csv'
        if isfile(self.benchmarks.path+"/"+filename):
            # an empty line is a second without a value
            df = pd.read_csv(self.benchmarks.path+"/"+filename, skip_blank_lines=False).T
            df = df.reindex(index=natural_sort(df.index))
            return df.T
        return pd.DataFrame()
    def get_monitoring_components(self):
        """
        Components (phases) with monitoring metrics over time, see get_monitoring_metric().

        :return: Dict, component to dict, name of a metric to its definition in the connections (title, type, ...)
        """
        definitions = {}
        for connection in self.benchmarks.dbms.values():
            for key, section in connection.connectiondata.get('monitoring', {}).items():
                if key.startswith('metrics') and isinstance(section, dict):
                    for name, metric in section.items():
                        definitions.setdefault(name, metric)
        components = {}
        for filename in sorted(listdir(self.benchmarks.path)):
            match = re.fullmatch(r'query_(.+?)_metric_(.+)\.csv', filename)
            # neither the metrics of a query nor the files per connection
            if match and not match[1].isdigit() and match[2] in definitions:
                components.setdefault(match[1], {})[match[2]] = definitions[match[2]]
        return components
    def has_monitoring_values(self, metric, component):
        """
        Whether there is a value at all in a monitoring metric of a component, see get_monitoring_metric().

        :param metric: Name of the metric
        :param component: Name of the component
        :return: False if there is no file or all seconds are empty
        """
        filename = f'{self.benchmarks.path}/query_{component}_metric_{metric}.csv'
        if not isfile(filename):
            return False
        with open(filename) as f:
            next(f, None)
            return any(line.strip('",\r\n ') for line in f)
    def get_loading_metrics(self, metric):
        """
        Monitoring metric of the loading phase, from the evaluation.

        :param metric: Name of the metric, e.g. ``total_cpu_util``
        :return: DataFrame, one row per connection; empty without monitoring
        """
        return evaluator.dfLoadingMetric(self.e.evaluation, metric)
    def get_streaming_metrics(self, metric):
        """
        Monitoring metric of the benchmarking phase (the streams), from the evaluation.

        :param metric: Name of the metric, e.g. ``total_cpu_util``
        :return: DataFrame, one row per connection; empty without monitoring
        """
        return evaluator.dfStreamingMetric(self.e.evaluation, metric)
    def get_loader_metrics(self, metric):
        """
        Monitoring metric of the loader components, from the evaluation.

        :param metric: Name of the metric, e.g. ``total_cpu_util``
        :return: DataFrame, one row per connection; empty without monitoring
        """
        return evaluator.dfLoaderMetric(self.e.evaluation, metric)
    def get_benchmarker_metrics(self, metric):
        """
        Monitoring metric of the benchmarker components, from the evaluation.

        :param metric: Name of the metric, e.g. ``total_cpu_util``
        :return: DataFrame, one row per connection; empty without monitoring
        """
        return evaluator.dfBenchmarkerMetric(self.e.evaluation, metric)
    def get_datagenerator_metrics(self, metric):
        """
        Monitoring metric of the data generator components, from the evaluation.

        :param metric: Name of the metric, e.g. ``total_cpu_util``
        :return: DataFrame, one row per connection; empty without monitoring
        """
        return evaluator.dfDatageneratorMetric(self.e.evaluation, metric)
    def get_total_resultsize_normalized(self, anonymize=True):
        """
        Received result set sizes relative to the smallest per query.

        :param anonymize: Names to show for the connections (if False, their real names)
        :return: DataFrame, one row per connection, one column per active query (``Q1``, ...); 1.0 is the smallest
        """
        return tools.dataframehelper.evaluateNormalizedResultsizeToDataFrame(self.e.evaluation, anonymizer=self._shown_names(anonymize)).T
    def get_total_resultsize(self):
        """
        Received result set sizes.

        :return: DataFrame in bytes, one row per connection, one column per active query (``Q1``, ...)
        """
        return tools.dataframehelper.evaluateResultsizeToDataFrame(self.e.evaluation, anonymizer=self.benchmarks.anonymizer).T
    def get_total_errors(self, dbms_filter=None, query_filter=None, anonymize=True):
        """
        Which connection had an error at which query.

        :param dbms_filter: Names of connections to keep; None or empty keeps all
        :param query_filter: Not used
        :param anonymize: Names to show for the connections (if False, their real names)
        :return: DataFrame of booleans, one row per connection, one column per active query (``Q1``, ...)
        """
        names = self._shown_names(anonymize)
        df = tools.dataframehelper.evaluateErrorsToDataFrame(self.e.evaluation, anonymizer=names).T
        if df is None:
            return pd.DataFrame()
        if dbms_filter is not None and len(dbms_filter) > 0:
            df = df[df.index.isin([names.get(c, c) for c in dbms_filter])]
        # currently ignored: print(query_filter)
        return df
    def get_total_warnings(self, dbms_filter=None, query_filter=None, anonymize=True):
        """
        Which connection had a warning at which query, e.g. a different result set.

        :param dbms_filter: Names of connections to keep; None or empty keeps all
        :param query_filter: Not used
        :param anonymize: Names to show for the connections (if False, their real names)
        :return: DataFrame of booleans, one row per connection, one column per active query (``Q1``, ...)
        """
        names = self._shown_names(anonymize)
        df = tools.dataframehelper.evaluateWarningsToDataFrame(self.e.evaluation, anonymizer=names).T
        if df is None:
            return pd.DataFrame()
        if dbms_filter is not None and len(dbms_filter) > 0:
            df = df[df.index.isin([names.get(c, c) for c in dbms_filter])]
        return df
    def get_total_times(self, dbms_filter=None, anonymize=True):
        """
        Total time of each query: all runs of a connection, as measured by the benchmarker.

        :param dbms_filter: Names of connections to keep; None or empty keeps all
        :param anonymize: Names to show for the connections (if False, their real names)
        :return: DataFrame in ms, one row per connection, one column per query (``Q1``, ...)
        """
        names = self._shown_names(anonymize)
        df, title = tools.dataframehelper.totalTimes(self.benchmarks, dbms_filter, names)
        if df is None:
            return pd.DataFrame()
        df = df.T
        if dbms_filter is not None and len(dbms_filter) > 0:
            df = df[df.index.isin([names.get(c, c) for c in dbms_filter])]
        return df
    def get_total_times_normalized(self):
        """
        Total times as shares of the sum of all connections per query.

        :return: DataFrame in percent, one row per connection, one column per query; each column adds up to 100
        """
        df = self.get_total_times().T
        # adds to 100% per query
        return df.div(df.sum(axis=1)/100.0, axis=0).T
    def get_total_times_relative(self):
        """
        Total times relative to the mean of all connections per query.

        :return: DataFrame in percent, one row per connection, one column per query; 100 is the mean
        """
        df = self.get_total_times().T
        # is relative to mean per query
        return df.div(df.mean(axis=1)/100.0, axis=0).T
    def get_total_queuesize(self):
        """
        Mean queue size of each query: throughput times mean latency (Little's law), as a share of the parallel clients.

        :return: DataFrame in percent, one row per connection, one column per active query (``Q1``, ...)
        """
        return tools.dataframehelper.evaluateQueuesizeToDataFrame(self.e.evaluation, anonymizer=self.benchmarks.anonymizer).T
    def get_total_lat(self):
        """
        Mean latency of the runs of each query (timer ``run``).

        :return: DataFrame in seconds, one row per connection, one column per active query (``Q1``, ...)
        """
        return tools.dataframehelper.evaluateLatToDataFrame(self.e.evaluation, anonymizer=self.benchmarks.anonymizer).T
    def get_total_throughput(self):
        """
        Mean throughput of each query (timer ``run``).

        :return: DataFrame in runs per second, one row per connection, one column per active query (``Q1``, ...)
        """
        return tools.dataframehelper.evaluateTPSToDataFrame(self.e.evaluation, anonymizer=self.benchmarks.anonymizer).T
    def get_total_timer_factors(self, timername):
        """
        Factors of a timer per query: mean of a connection divided by the smallest mean (or median, if the query
        config says ``'factor': 'median'``).

        :param timername: Name of the timer: ``connection``, ``execution``, ``datatransfer``, ``run`` (sum of the three per run) or ``session``
        :return: DataFrame, one row per connection, one column per active query (``Q1``, ...); 1.0 is the fastest
        """
        epos = [i for i,t in enumerate(self.benchmarks.timers) if t.name==timername]
        timer = self.benchmarks.timers[epos[0]]
        return tools.dataframehelper.evaluateTimerfactorsToDataFrame(self.e.evaluation, timer, anonymizer=self.benchmarks.anonymizer,
                                                                    factor=self.benchmarks.queryconfig['factor']).T
    def get_survey_monitoring(self):
        """
        Mean of each monitoring metric over the benchmark, with statistics across the connections.

        :return: DataFrame, one row per connection and the rows n, Mean, Std Dev, cv [%], Median, iqr, qcod [%], Min,
            Max; one column per metric. Empty without monitoring
        """
        return tools.dataframehelper.evaluateMonitoringToDataFrame(self.e.evaluation, anonymizer=self.benchmarks.anonymizer)
    def get_survey_hostdata(self):
        """
        Host system of each connection, with its price and times, and statistics across the connections.

        :return: DataFrame, one row per connection and the statistics rows of get_survey_monitoring(); columns e.g.
            Cores, RAM (GB), disk, benchmark_usd, benchmark_time_s, total_time_s. Empty without prices
        """
        return tools.dataframehelper.evaluateHostToDataFrame(self.e.evaluation, anonymizer=self.benchmarks.anonymizer)
    def get_survey_arithmetic(self):
        """
        Arithmetic mean over the queries of the mean time per timer.

        :return: DataFrame in ms, one row per connection, one column per timer (e.g. ``execution [ms]``)
        """
        dfts, title = self.benchmarks.getSumPerTimer()
        return dfts
    def get_survey_geometrics(self):
        """
        Geometric mean over the queries of the factors per timer.

        :return: DataFrame, one row per connection, one column per timer; 1.0 is the fastest
        """
        dftp, title = self.benchmarks.getProdPerTimer() # session and run missing
        return dftp
    def get_survey_ranking(self):
        """
        Average position of each connection when sorting by time, over all queries and timers.

        :return: DataFrame, one row per connection, column ``Average Position``; 1.0 is always the fastest
        """
        dftr, title = self.benchmarks.generateSortedTotalRanking()
        return dftr
    def get_experiment_queries_successful(self, dbms_filter=None):
        """
        Queries that all connections ran successfully, per timer.

        :param dbms_filter: Names of connections to keep; None or empty keeps all
        :return: List, per timer (session, run, execution, datatransfer, connection) a list of query indexes,
            starting at 0
        """
        # list of active queries for timer e[0] = execution
        self.queries_successful = tools.findSuccessfulQueriesAllDBMS(self.benchmarks, None, self.benchmarks.timers, dbms_filter)
        return self.queries_successful
    def get_survey_successful(self, timername=None, dbms_filter=None):
        """
        Queries that all connections ran successfully.

        :param timername: Name of a timer; None for all
        :param dbms_filter: Names of connections to keep; None or empty keeps all
        :return: List of query indexes, starting at 0, or a list of them per timer, see get_experiment_queries_successful()
        """
        # list of active queries for timer e[0] = execution
        if timername is not None:
            epos = [i for i,t in enumerate(self.benchmarks.timers) if t.name==timername]
            l = self.get_experiment_queries_successful(dbms_filter=dbms_filter)[epos[0]]  # noqa: E741
            return l
        return self.get_experiment_queries_successful(dbms_filter=dbms_filter)
    def get_hardware_metrics(self, numQuery, metric, warmup=0, cooldown=0):
        """
        Monitoring metric of a query, one value per second of the query.

        :param numQuery: Number of the query, starting at 1
        :param metric: Name of the metric, e.g. ``total_cpu_util``
        :param warmup: Number of first runs to leave out
        :param cooldown: Number of last runs to leave out
        :return: DataFrame, one row per connection, one column per point in time; empty without monitoring
        """
        values = evaluationfiles.read_hardware(self.benchmarks.path, self.e.evaluation, numQuery, metric)
        if values:
            return evaluator.dfOfValues(values, warmup, cooldown)
        return evaluator.dfMonitoringQ(numQuery, metric, warmup, cooldown, evaluation=self.e.evaluation)
    def dfCleanMonitoring(self, dataframe):
        """
        Leaves out the extension interval of the monitoring (``extend`` of a connection) before and after a query.

        Each connection uses its own ``extend``: its first ``extend`` values and the ``extend`` values up to its last
        value are set to NaN. The end is the last value, because the monitoring of connections can have different
        lengths. Columns that are then NaN for all connections are left out at both ends; a gap in the middle stays.
        Without ``extend``, nothing is left out.

        :param dataframe: DataFrame of get_hardware_metrics(); it is not changed
        :return: DataFrame without the extension interval
        """
        dataframe = dataframe.copy()
        masked = False
        for c, connection in self.benchmarks.dbms.items():
            add_interval = int(connection.connectiondata.get('monitoring', {}).get('extend', 0))
            if add_interval <= 0 or c not in dataframe.index:
                continue
            row = dataframe.index.get_loc(c)
            valid = dataframe.iloc[row].notna().to_numpy().nonzero()[0]
            if len(valid) == 0:
                continue
            # in one step each: a row taken out of the dataframe is a copy with pandas 3 (copy-on-write)
            dataframe.iloc[row, 0:add_interval] = nan
            dataframe.iloc[row, max(0, valid[-1]-add_interval+1):valid[-1]+1] = nan
            masked = True
        if not masked:
            return dataframe
        columns = dataframe.notna().any(axis=0).to_numpy().nonzero()[0]
        if len(columns) == 0:
            return dataframe.iloc[:, 0:0]
        return dataframe.iloc[:, columns[0]:columns[-1]+1]
    def get_querystring(self, numQuery, connectionname, numRun):
        """
        Query text a connection sent in a run, with the parameters of the run.

        :param numQuery: Number of the query, starting at 1
        :param connectionname: Name of the connection
        :param numRun: Number of the run, starting at 0
        :return: Query text
        """
        return self.benchmarks.getQueryString(numQuery, connectionname, numRun)
    def measures_reset_zero(self, dataframe):
        """
        Shifts each row so that its minimum is 0.

        :param dataframe: DataFrame of measures, one row per connection
        :return: DataFrame
        """
        return dataframe.sub(dataframe.min(axis=1), axis=0)
    def get_number_of_measures(self, dataframe):
        """
        Number of columns plus the number of missing values, per row.

        :param dataframe: DataFrame of measures, one row per connection
        :return: Series, one value per row
        """
        return dataframe.isnull().sum(axis=1)+len(dataframe.columns)
    def measures_rolling_difference(self, dataframe, periods=1):
        """
        Difference to the value ``periods`` columns before, divided by ``periods``; the first ``periods`` columns become 0.

        :param dataframe: DataFrame of measures, e.g. a counter per second, one row per connection
        :param periods: Distance in columns
        :return: DataFrame
        """
        dataframe = dataframe.diff(periods=periods, axis=1)/periods
        dataframe.iloc[:, 0:periods] = 0.0
        return dataframe
    def measures_smoothing(self, dataframe, window=1, number=1):
        """
        Rolling mean over ``window`` columns, applied ``number`` times.

        :param dataframe: DataFrame of measures, one row per connection
        :param window: Number of columns; 0 leaves the dataframe as it is
        :param number: How often the rolling mean is applied
        :return: DataFrame
        """
        if window > 0:
            for _ in range(number):
                dataframe = dataframe.rolling(window=window, axis=1).mean()
        return dataframe
    def plot_measures(self, dataframe, connection_colors):
        """
        Prints statistics of measures and shows them as a line plot (plotly), one line per connection.

        :param dataframe: DataFrame of measures, one row per connection, one column per second
        :param connection_colors: Dict, connection name to colour, see get_experiment_list_connection_colors()
        """
        print(evaluator.addStatistics(dataframe)['Mean'])            # little affected by window
        print(evaluator.addStatistics(dataframe)['Median'])          # much affected by window
        print(evaluator.addStatistics(dataframe,drop_measures=True)) # variation and max drops
        # plotly comes with the extra "dashboard"; only this notebook helper of the inspector draws with it
        try:
            import plotly.graph_objects as go
        except ImportError as e:
            raise ImportError('This plot needs plotly: pip install "dbmsbenchmarker[dashboard]"') from e
        df_nums = self.get_number_of_measures(dataframe)
        # total CPU in unit CPU-seconds
        print(dataframe.mean(axis=1)*df_nums)
        fig = go.Figure()
        for i in range(len(dataframe.index)):
            fig.add_trace(go.Scatter(x=dataframe.T.index, y=dataframe.iloc[i], name=dataframe.index[i], line=dict(color=connection_colors[dataframe.index[i]], width=1)))
        fig.update_layout(yaxis=dict(range=[0,dataframe.max().max()]))
        fig.show()

