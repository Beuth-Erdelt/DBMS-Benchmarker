"""
    Python interface to the results of benchmarks, for the Python Package DBMS Benchmarker
    Copyright (C) 2027  Patrick Erdelt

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

:class:`Inspector` lists the experiments of a result folder and loads them, :class:`Experiment` is a loaded one:

>>> from dbmsbenchmarker import Inspector
>>> experiment = Inspector(result_path).load(code)
>>> experiment.statistics(1, connections=['PostgreSQL-1'])

Queries and runs are counted from 1. An argument the experiment does not know raises an
:class:`~dbmsbenchmarker.exceptions.ArgumentError`; if there is no data, the table is empty. Reading writes nothing.
"""
import copy
import os
import re
from datetime import datetime

import numpy as np
import pandas as pd

from dbmsbenchmarker import benchmarker, evaluationfiles, evaluator, tools
from dbmsbenchmarker.exceptions import ArgumentError, EvaluationNotFoundError
from dbmsbenchmarker.inspector import color_range, color_ranges, natural_sort

#: kinds of measures, see Experiment.measures()
KINDS = ['time', 'throughput', 'monitoring']
#: the timers that are measured; run and session are computed from them
MEASURED_TIMERS = ['execution', 'datatransfer', 'connection']
#: names of all timers
TIMERS = [*MEASURED_TIMERS, 'run', 'session']
#: names of the statistics, see evaluator.addStatistics()
STATISTICS = ['n', 'Mean', 'Std Dev', 'cv [%]', 'Median', 'iqr', 'qcod [%]', 'Min', 'Max', 'Range', 'Geo', '1st', 'Last',
              'Sum', 'P25', 'P75', 'P90', 'P95']
#: what values can be relative to
RELATIVE_TO = ['sum', 'mean', 'min']
#: components every experiment can have, others belong to a certain DBMS
COMPONENTS = ['loading', 'benchmarking', 'stream', 'loader', 'benchmarker', 'datagenerator']
#: groupings of connections to where their value is in the properties of a connection, and whether they need a key
GROUPINGS = {
    'dbms': (['docker'], False),
    'script': (['script'], False),
    'node': (['hostsystem', 'node'], False),
    'connectionmanagement': (['connectionmanagement'], True),
    'parameter': (['parameter'], True),
    'hostsystem': (['hostsystem'], True),
    'resource_requests': (['hostsystem', 'resources', 'requests'], True),
    'resource_limits': (['hostsystem', 'resources', 'limits'], True),
}
#: parts of evaluation['general'] that do not describe the workload; path is where the evaluation was computed
NOT_WORKLOAD = {*evaluator.COMPONENT_METRICS, 'reporting', 'files', 'results', 'path'}
#: factors for numbers of the host system, so that RAM, disk and datadisk have the unit of host_data()
HOST_UNITS = {'RAM': 1/1024/1024, 'disk': 1/1024, 'datadisk': 1/1024}


def _check(what, value, allowed):
    """Raises an ArgumentError if the value is not one of the allowed ones."""
    if value not in allowed:
        raise ArgumentError(f"Unknown {what} {value!r}, there are: {', '.join(str(a) for a in allowed) or 'none'}")


def _relative(dataframe, relative_to):
    """Each column divided by its sum, mean or smallest value other than 0; None leaves the values as they are."""
    if relative_to is None:
        return dataframe
    _check('relative_to', relative_to, RELATIVE_TO)
    if relative_to == 'min':
        return dataframe.div(dataframe.replace(0, np.nan).min())
    return dataframe.div(dataframe.agg(relative_to))


def _result_set(rows):
    """DataFrame of a result set, a list of rows with the column names first; empty if there are no rows."""
    if len(rows) == 0:
        return pd.DataFrame()
    return pd.DataFrame([list(row) for row in rows[1:]], columns=list(rows[0]))


class Inspector:
    """
    The experiments of a result folder.

    :param result_path: Folder with one subfolder per experiment, named by its code; ``~`` is the home directory
    :param anonymize: Show anonymized names of the connections (see Experiment)
    """

    def __init__(self, result_path, anonymize=False):
        self.result_path = os.path.expanduser(result_path)
        self.anonymize = anonymize

    @property
    def experiments(self):
        """Codes of all experiments in the result folder, the latest first."""
        return sorted((name for name in os.listdir(self.result_path)
                       if name.isdigit() and os.path.isdir(f'{self.result_path}/{name}')), reverse=True)

    def overview(self):
        """
        Table of all experiments; result folders without config files or protocol are left out.

        :return: DataFrame, one row per code: name, info, intro, number of active queries and connections, time of the
            last change of the protocol
        """
        rows = {}
        for code in self.experiments:
            files = [f'{self.result_path}/{code}/{name}' for name in ['queries.config', 'connections.config', 'protocol.json']]
            if not all(os.path.isfile(filename) for filename in files):
                continue
            configs = []
            for filename in files[:2]:
                with open(filename) as file:
                    configs.append(tools.parse_config(file.read()))
            workload, connections = configs
            rows[code] = {
                'name': workload.get('name', ''), 'info': workload.get('info', ''), 'intro': workload.get('intro', ''),
                'queries': sum(1 for query in workload['queries'] if query.get('active', True)),
                'connections': sum(1 for connection in connections if connection.get('active', True)),
                'time': datetime.fromtimestamp(os.stat(files[2]).st_mtime).isoformat(sep=' ', timespec='seconds'),
            }
        return pd.DataFrame.from_dict(rows, orient='index',
                                      columns=['name', 'info', 'intro', 'queries', 'connections', 'time'])

    def load(self, code, recompute=False, store=False):
        """
        Loads an experiment. Several can be used side by side.

        :param code: Code of the experiment, the name of its folder
        :param recompute: Compute the evaluation again instead of reading evaluation.json
        :param store: With ``recompute``, write the evaluation to the result folder
        :return: Experiment
        :raises ConfigFileNotFoundError: If there is no such experiment, or it has no config files
        :raises EvaluationNotFoundError: If the experiment has not been evaluated and ``recompute`` is not set
        :raises ArgumentError: If ``store`` is set without ``recompute``
        """
        return Experiment(self.result_path, code, anonymize=self.anonymize, recompute=recompute, store=store)


class Experiment:
    """
    The results of an experiment. :meth:`Inspector.load` and ``Benchmarker.run()`` return one.

    Tables have one row per connection, unless the method says otherwise. If the experiment is anonymized, all names of
    connections are the anonymized ones: in the attribute ``connections``, in tables and as arguments. What the
    experiment recorded stays as it is, it can tell the DBMS: the properties and configurations of connections, messages,
    texts of queries, logs, the workflow and the protocol.

    :ivar code: Code of the experiment
    :ivar path: Result folder of the experiment
    :ivar anonymized: True if the names of the connections are anonymized
    :ivar workload: Dict: name, intro, info, default parameters, connection management, ...
    :ivar connections: Dict, name of each active connection to its properties: docker, version, host system, times, ...
    :ivar queries: Dict, number of each active query (from 1) to its configuration
    :ivar protocol: Dict, the protocol of the experiment as in protocol.json, with the real names of the connections
    """

    def __init__(self, result_path, code, anonymize=False, unanonymize=(), recompute=False, store=False):
        if store and not recompute:
            raise ArgumentError('store writes a computed evaluation, so it needs recompute')
        self._benchmarks = benchmarker.inspector(str(result_path), code, anonymize=anonymize, silent=True, read=False,
                                                unanonymize=unanonymize, default_parameters={})
        self.code = str(code)
        self.path = self._benchmarks.path
        self.anonymized = anonymize
        # name of each connection, also inactive ones, to the name to show
        self._names = self._benchmarks.anonymizer
        # the evaluation and all that is read from it has the real names, they are replaced in what is returned
        for name, connection in self._benchmarks.dbms.items():
            connection.name = name
        self._evaluation = self._load_evaluation(recompute, store)
        self._timer_statistics = None
        self.protocol = self._benchmarks.protocol
        self.workload = {key: copy.deepcopy(value) for key, value in self._evaluation['general'].items()
                         if key not in NOT_WORKLOAD}
        self.connections = {self._names[name]: {**properties, 'name': self._names[name]}
                            for name, properties in self._evaluation['dbms'].items()}
        self.queries = {int(number): section['config'] for number, section in self._evaluation['query'].items()
                        if section['active']}

    def _load_evaluation(self, recompute, store):
        """Reads the results, and reads or computes the evaluation."""
        times = None
        if not recompute:
            if not os.path.isfile(self.path+'/evaluation.json'):
                raise EvaluationNotFoundError(f"{self.path} has no evaluation.json; recompute=True computes the evaluation")
            evaluation = evaluator.evaluator(self._benchmarks, load=True, force=True, silent=True).evaluation
            times = evaluationfiles.read_times(self.path, evaluation)
        self._benchmarks.readResultfolder(silent=True, times=times)
        self._benchmarks.computeTimerRun()
        self._benchmarks.computeTimerSession()
        if recompute:
            evaluation = evaluator.evaluator(self._benchmarks, load=False, force=True, silent=True, store=store).evaluation
        return evaluation

    def __repr__(self):
        return f"<Experiment {self.code}: {self.workload.get('name', '')}>"

    # ---- arguments and names

    def _real_name(self, connection):
        """Real name of an active connection."""
        _check('connection', connection, self.connections)
        return next(name for name, shown in self._names.items() if shown == connection)

    def _real_names(self, connections):
        """Real names of active connections, in the order of the experiment; None are all."""
        if connections is None:
            connections = self.connections
        elif isinstance(connections, str):
            raise ArgumentError(f"connections is a list of names, not {connections!r}")
        selected = {self._real_name(connection) for connection in connections}
        return [name for name in self._evaluation['dbms'] if name in selected]

    def _check_run(self, query, run):
        """Raises an ArgumentError if the query does not exist or has fewer runs."""
        _check('query', query, self.queries)
        num_run = tools.query(self.queries[query]).numRun
        if run not in range(1, num_run+1):
            raise ArgumentError(f"Unknown run {run!r}, query {query} has the runs 1 to {num_run}")

    def _shown(self, dataframe):
        """The table with the names to show for its rows."""
        return dataframe.rename(index=self._names).rename_axis(index='connection')

    def _protocol_of(self, query):
        """The part of a query in the protocol."""
        return self.protocol['query'][str(query)]

    # ---- connections and preparation

    def connection_config(self, connection=None):
        """
        Configuration of connections as in ``connections.config``, also of inactive ones.

        :param connection: Name of a connection; None for all
        :return: Dict, the configuration of the connection, or name of each connection to its configuration
        """
        configs = {self._names[name]: dbms.connectiondata for name, dbms in self._benchmarks.dbms.items()}
        if connection is None:
            return configs
        _check('connection', connection, configs)
        return configs[connection]

    def group_connections(self, by, key=None):
        """
        Groups the connections by one of their properties.

        :param by: ``dbms`` (the docker entry, or its alias if anonymized), ``script`` (that prepared the database),
            ``node``, or with a key ``connectionmanagement``, ``parameter``, ``hostsystem``, ``resource_requests`` or
            ``resource_limits`` (of the host system)
        :param key: Name of the setting, e.g. ``numProcesses``, ``CPU`` or ``memory``
        :return: Dict, value to list of names of connections; connections without the property are in the group ``''``
        """
        _check('grouping', by, GROUPINGS)
        path, needs_key = GROUPINGS[by]
        if needs_key != (key is not None):
            raise ArgumentError(f"Grouping by {by} needs {'a' if needs_key else 'no'} key")
        groups = {}
        for name, properties in self.connections.items():
            value = properties
            for part in [*path, key] if needs_key else path:
                value = value.get(part, '') if isinstance(value, dict) else ''
            if by == 'dbms' and self._benchmarks.anonymize:
                value = properties.get('docker_alias', value)
            # a list or dict cannot be a key
            groups.setdefault(str(value) if isinstance(value, (list, dict)) else value, []).append(name)
        return groups

    def connection_colors(self, groups):
        """
        Colours for plots: each group gets its own range of colours, its connections shades of it.

        :param groups: Dict, name of each group to list of names of connections, e.g. of :meth:`group_connections`
        :return: Dict, name of each connection to its colour ``#rrggbb``
        """
        colors = {}
        for i, connections in enumerate(groups.values()):
            begin, end = color_ranges[i % len(color_ranges)]
            colors.update(zip(connections, color_range(begin, end, len(connections))))
        return colors

    def workflow(self):
        """
        Workflow of the experiment as Bexhoma records it in ``experiments.config``.

        :return: DataFrame, one row per step; empty if there is no such file
        """
        workflow = tools.dataframehelper.getWorkflow(self._benchmarks)
        return pd.DataFrame() if workflow is None else workflow

    def init_script(self, connection):
        """
        Logs of the scripts that prepared the database of a connection (``<connection>_init_<i>.log``).

        :param connection: Name of the connection
        :return: Text of all its logs, '' if there are none
        """
        name = self._real_name(connection)
        texts = []
        while os.path.isfile(filename := f'{self.path}/{name}_init_{len(texts)}.log'):
            with open(filename) as file:
                texts.append(file.read())
        return ''.join(texts)

    # ---- times and statistics

    def times(self, timer=None, query=None, connections=None):
        """
        The measured times in one table, as in ``evaluation_times.parquet``.

        :param timer: Name of a timer: ``execution``, ``datatransfer`` or ``connection``, or ``run`` (their sum per run)
            or ``session`` (the sum of the runs per session), which are computed; None for the three measured ones
        :param query: Number of a query; None for all
        :param connections: Names of the connections to keep; None for all
        :return: DataFrame, one row per value: timer, query, connection, run (or the number of the session), ms. A run
            without a result has the time 0 or NaN. Queries without any time are left out
        """
        if timer is not None:
            _check('timer', timer, TIMERS)
        if query is not None:
            _check('query', query, self.queries)
        names = self._real_names(connections)
        timers = {t.name: t for t in self._benchmarks.timers}
        series = []
        for name in MEASURED_TIMERS if timer is None else [timer]:
            for number in self.queries if query is None else [query]:
                if not timers[name].checkForSuccessfulBenchmarks(number):
                    continue
                times = timers[name].times[number-1]
                num_runs = max(len(runs) for runs in times.values())
                series.extend((name, number, c, [*times[c], *[None]*(num_runs-len(times[c]))]) for c in names if c in times)
        lengths = [len(runs) for _, _, _, runs in series]
        return pd.DataFrame({
            'timer': np.repeat(np.array([s[0] for s in series], dtype=object), lengths),
            'query': np.repeat(np.array([s[1] for s in series], dtype=int), lengths),
            'connection': np.repeat(np.array([self._names[s[2]] for s in series], dtype=object), lengths),
            'run': np.array([run for length in lengths for run in range(1, length+1)], dtype=int),
            'ms': np.array([value for s in series for value in s[3]], dtype=float),
        })

    def _check_measures(self, kind, name):
        """Raises an ArgumentError if there is no such kind of measures, timer or metric."""
        _check('kind', kind, KINDS)
        if kind == 'monitoring':
            _check('metric', name, self._metrics())
        else:
            _check('timer', name, TIMERS)

    def _measures(self, query, kind, name, connections, warmup, cooldown):
        """measures() with the real names of the connections, without checks of the arguments."""
        section = self._evaluation['query'][str(query)]
        if kind == 'monitoring':
            df = self._hardware_metrics(query, name)
        else:
            df = evaluator.dfMeasuresQ(query, name, evaluation=self._evaluation)
            # runs are counted from 1
            df.columns = range(1, len(df.columns)+1)
        if kind == 'throughput' and not df.empty:
            clients = pd.Series({c: section['dbms'][c]['connectionmanagement']['numProcesses'] for c in df.index})
            df = df.rdiv(clients*1000.0, axis=0)
        df = df.iloc[:, warmup:max(warmup, len(df.columns)-cooldown)]
        df = df[df.index.isin(connections)]
        return self._without_extension(df) if kind == 'monitoring' else df

    def _hardware_metrics(self, query, metric):
        """Values of a metric during a query, one row per connection, one column per second."""
        values = evaluationfiles.read_hardware(self.path, self._evaluation, query, metric)
        if not values:
            section = self._evaluation['query'][str(query)].get('hardwaremetrics', {}).get(metric, {})
            values = {c: list(seconds.values()) for c, seconds in section.items()}
        return evaluator.dfOfValues(values)

    def _without_extension(self, dataframe):
        """
        Removes the extension of the monitoring (``extend`` of a connection) before and after a query: the first and
        last values of each connection, which can have monitoring of different lengths.
        """
        dataframe = dataframe.copy()
        for row, name in enumerate(dataframe.index):
            extend = int(self._benchmarks.dbms[name].connectiondata.get('monitoring', {}).get('extend', 0))
            present = dataframe.iloc[row].notna().to_numpy().nonzero()[0]
            if extend <= 0 or len(present) == 0:
                continue
            dataframe.iloc[row, 0:extend] = np.nan
            dataframe.iloc[row, max(0, present[-1]-extend+1):present[-1]+1] = np.nan
        columns = dataframe.notna().any(axis=0).to_numpy().nonzero()[0]
        return dataframe.iloc[:, columns[0]:columns[-1]+1] if len(columns) > 0 else dataframe.iloc[:, 0:0]

    def measures(self, query, kind='time', name='run', connections=None, warmup=0, cooldown=0):
        """
        Measures of a query, one value per run.

        :param query: Number of the query
        :param kind: ``time`` (in ms), ``throughput`` (runs per second: parallel clients * 1000 / time) or ``monitoring``
            (without the extension of the monitoring interval)
        :param name: Name of the timer: ``execution``, ``datatransfer``, ``connection``, ``run`` (their sum per run) or
            ``session`` (the sum of the runs per session). For ``monitoring``, name of the metric, e.g.
            ``total_cpu_util``
        :param connections: Names of the connections to keep; None for all
        :param warmup: Number of first runs (or seconds) to leave out
        :param cooldown: Number of last runs (or seconds) to leave out
        :return: DataFrame, one row per connection with a result, one column per run (from 1), or per second (from 0)
            for ``monitoring``
        """
        _check('query', query, self.queries)
        self._check_measures(kind, name)
        return self._shown(self._measures(query, kind, name, self._real_names(connections), warmup, cooldown))

    def _statistics(self, query, kind, name, connections, warmup, cooldown):
        """statistics() with the real names of the connections, without the factor and checks of the arguments."""
        if len(connections) == 0:
            return pd.DataFrame()
        if kind == 'time' and warmup == 0 and cooldown == 0:
            # those of all queries are computed at once, at the first call
            if self._timer_statistics is None:
                self._timer_statistics = evaluator.TimerStatistics(self._evaluation)
            return self._timer_statistics.of_query(query, name, connections)
        df = self._measures(query, kind, name, connections, warmup, cooldown)
        return evaluator.addStatistics(df, drop_nan=False, drop_measures=True)

    def statistics(self, query, kind='time', name='run', connections=None, warmup=0, cooldown=0, factor_base='Mean'):
        """
        Statistics of the measures of a query. A value 0 counts as missing.

        :param query: See :meth:`measures`, also for the next arguments
        :param kind: ``time``, ``throughput`` or ``monitoring``
        :param name: Name of the timer or metric
        :param connections: Names of the connections to keep; None for all
        :param warmup: Number of first runs (or seconds) to leave out
        :param cooldown: Number of last runs (or seconds) to leave out
        :param factor_base: The statistic the column ``factor`` divides by the smallest of the connections; None adds no
            factor
        :return: DataFrame, one row per connection with a result, sorted by factor: factor, n, Mean, Std Dev, cv [%],
            Median, iqr, qcod [%], Min, Max, Range, Geo, 1st, Last, Sum, P25, P75, P90, P95
        """
        _check('query', query, self.queries)
        self._check_measures(kind, name)
        if factor_base is not None:
            _check('statistic', factor_base, STATISTICS)
        df = self._statistics(query, kind, name, self._real_names(connections), warmup, cooldown)
        return self._shown(df if factor_base is None else evaluator.addFactor(df, factor_base))

    def query_statistics(self, statistic='Mean', kind='time', name='run', connections=None, warmup=0, cooldown=0,
                         factor_base='Mean'):
        """
        One statistic for each query that all connections ran successfully.

        :param statistic: Name of the statistic, a column of :meth:`statistics`, e.g. ``Mean``, ``Median``, ``factor``
        :param kind: See :meth:`statistics`, also for the next arguments
        :param name: Name of the timer or metric
        :param connections: Names of the connections to keep; None for all
        :param warmup: Number of first runs (or seconds) to leave out
        :param cooldown: Number of last runs (or seconds) to leave out
        :param factor_base: The statistic ``factor`` is based on
        :return: DataFrame, one row per connection, one column per query (``Q1``, ...); empty if a query has no measures
        """
        self._check_measures(kind, name)
        _check('statistic', statistic, ['factor', *STATISTICS])
        _check('statistic', factor_base, STATISTICS)
        names = self._real_names(connections)
        columns = []
        for query in self._successful_queries('run', names):
            df = self._statistics(query, kind, name, names, warmup, cooldown)
            if df.empty:
                return self._shown(pd.DataFrame())
            if statistic == 'factor':
                df = evaluator.addFactor(df, factor_base)
            columns.append(df[statistic].rename(f'Q{query}'))
        if len(columns) == 0:
            return self._shown(pd.DataFrame())
        df = pd.concat(columns, axis=1, join='inner')
        return self._shown(df.reindex([c for c in names if c in df.index]))

    def experiment_statistics(self, query_statistic='Mean', total_statistic='Mean', kind='time', name='run',
                              connections=None, warmup=0, cooldown=0, factor_base='Mean'):
        """
        One value per connection for the whole experiment: a statistic over :meth:`query_statistics`.

        :param query_statistic: The statistic per query; None computes ``total_statistic`` over the queries for each run
        :param total_statistic: The statistic over the queries, e.g. ``Mean``, ``Geo``, ``Sum``
        :param kind: See :meth:`statistics`, also for the next arguments
        :param name: Name of the timer or metric
        :param connections: Names of the connections to keep; None for all
        :param warmup: Number of first runs (or seconds) to leave out
        :param cooldown: Number of last runs (or seconds) to leave out
        :param factor_base: The statistic ``factor`` is based on
        :return: DataFrame, one row per connection, one column ``total_<kind>_<name>``, or one column per run
        """
        _check('statistic', total_statistic, STATISTICS)
        if query_statistic is not None:
            df = self.query_statistics(query_statistic, kind, name, connections, warmup, cooldown, factor_base)
            tables = {} if df.empty else {f'total_{kind}_{name}': df}
        else:
            self._check_measures(kind, name)
            names = self._real_names(connections)
            measures = {query: self._shown(self._measures(query, kind, name, names, warmup, cooldown))
                        for query in self._successful_queries('run', names)}
            runs = sorted({run for df in measures.values() for run in df.columns})
            tables = {run: pd.DataFrame({query: df[run] for query, df in measures.items() if run in df.columns})
                      for run in runs}
        columns = {}
        for column, df in tables.items():
            statistics = evaluator.addStatistics(df, drop_nan=False, drop_measures=True)
            if not statistics.empty:
                columns[column] = statistics[total_statistic]
        return pd.DataFrame(columns).rename_axis(index='connection')

    def aggregate_connections(self, dataframe, groups=None, statistic='Mean'):
        """
        Aggregates the rows of a table with one row per connection, e.g. of :meth:`query_statistics`. A connection with
        a missing value (NaN or 0) is left out.

        :param dataframe: DataFrame, one row per connection
        :param groups: Dict, name of each group to list of names of connections, e.g. of :meth:`group_connections`; None
            aggregates all rows
        :param statistic: The statistic, e.g. ``Mean``
        :return: DataFrame, one row per group, or one row named after the statistic; the columns are those of the table.
            NaN if no connection of a group is left
        """
        _check('statistic', statistic, STATISTICS)
        rows = {}
        for group, connections in ({statistic: list(dataframe.index)} if groups is None else groups).items():
            for connection in connections:
                _check('connection', connection, dataframe.index)
            df = evaluator.addStatistics(dataframe.loc[connections].T, drop_measures=True) if len(connections) > 0 else None
            rows[group] = pd.Series(np.nan, index=dataframe.columns) if df is None or df.empty else df[statistic]
        return pd.DataFrame.from_dict(rows, orient='index', columns=dataframe.columns)

    def total_times(self, relative_to=None, connections=None):
        """
        Total time of each query that all connections ran successfully: all runs of a connection, as measured by the
        benchmarker.

        :param relative_to: ``sum``, ``mean`` or ``min`` of the connections per query; None for the time itself
        :param connections: Names of the connections to keep and to consider; None for all
        :return: DataFrame in ms or, with ``relative_to``, as factors; one row per connection, one column per query
            (``Q1``, ...)
        """
        names = self._real_names(connections)
        df = pd.DataFrame({f'Q{query}': {c: self._protocol_of(query)['durations'].get(c, 0.0) for c in names}
                           for query in self._successful_queries('execution', names)}, dtype=float)
        return self._shown(_relative(df, relative_to))

    def _successful_queries(self, timer, names):
        """successful_queries() for real names of connections."""
        if len(names) == 0:
            return []
        timers = [t for t in self._benchmarks.timers if t.name == timer]
        return [i+1 for i in tools.findSuccessfulQueriesAllDBMS(self._benchmarks, None, timers, names)[0]]

    def successful_queries(self, timer='run', connections=None):
        """
        Queries that all connections ran successfully.

        :param timer: Name of a timer, see :meth:`measures`
        :param connections: Names of the connections to consider; None for all
        :return: List of the numbers of the queries
        """
        _check('timer', timer, TIMERS)
        return self._successful_queries(timer, self._real_names(connections))

    # ---- queries and result sets

    def _messages(self, part, column):
        """Table of the entries of a part of the protocol (errors, warnings, explain) that are not empty."""
        rows = [(query, self._names[name], self._protocol_of(query)[part][name])
                for query in self.queries for name in self._evaluation['dbms']
                if self._protocol_of(query).get(part, {}).get(name)]
        return pd.DataFrame(rows, columns=['query', 'connection', column])

    def errors(self):
        """
        Errors of all queries.

        :return: DataFrame, one row per error: query, connection, message
        """
        return self._messages('errors', 'message')

    def warnings(self):
        """
        Warnings of all queries, e.g. about a result set that differs from that of the other connections.

        :return: DataFrame, one row per warning: query, connection, message
        """
        return self._messages('warnings', 'message')

    def plans(self):
        """
        Query plans (EXPLAIN). They are only collected with ``-se`` (``--store-explain``).

        :return: DataFrame, one row per plan: query, connection, plan
        """
        return self._messages('explain', 'plan')

    def query_text(self, query, connection=None, run=1):
        """
        Query as a connection sent it, with the parameters of the run.

        :param query: Number of the query
        :param connection: Name of the connection; None for the text that holds for all DBMS without one of their own
        :param run: Number of the run
        :return: Text of the query, or a list of texts if it consists of several statements
        """
        self._check_run(query, run)
        return self._benchmarks.getQueryString(query, None if connection is None else self._real_name(connection), run-1)

    def parameters(self, query):
        """
        Parameters a randomized query used in each run.

        :param query: Number of the query
        :return: DataFrame, one row per run (from 1), one column per parameter; empty if the query has none
        """
        _check('query', query, self.queries)
        df = pd.DataFrame(self._protocol_of(query).get('parameter', []))
        df.index = pd.RangeIndex(1, len(df)+1, name='run')
        # the benchmarker adds the number of the run, from 0, when it fills the query
        return df.drop(columns='numRun', errors='ignore')

    def reference_result_set(self, query, run=1):
        """
        Result set the result sets of the connections are compared with.

        :param query: Number of the query
        :param run: Number of the run; only a randomized query has a result set per run
        :return: DataFrame, empty if none is stored
        """
        self._check_run(query, run)
        protocol = self._protocol_of(query)
        randomized = len(protocol.get('parameter', [])) > 0 or len(protocol.get('runs', [])) > 0
        stored = protocol.get('dataStorage', [])
        index = run-1 if randomized else 0
        return _result_set(stored[index] if index < len(stored) else [])

    def result_set(self, query, connection, run=1):
        """
        Result set a connection received. The protocol keeps it only if the result sets of the connection differ from
        the reference or between runs.

        :param query: Number of the query
        :param connection: Name of the connection
        :param run: Number of the run
        :return: DataFrame, empty if none is kept
        """
        self._check_run(query, run)
        kept = self._protocol_of(query).get('resultSets', {}).get(self._real_name(connection), [])
        return _result_set(kept[run-1] if len(kept) >= run else [])

    def result_set_sizes(self, relative_to=None):
        """
        Size of the result set each connection received.

        :param relative_to: ``sum``, ``mean`` or ``min`` of the connections per query; None for the size itself
        :return: DataFrame in bytes or, with ``relative_to``, as factors; one row per connection, one column per active
            query (``Q1``, ...). NaN if the size is not known
        """
        names = self._real_names(None)
        sections = {query: self._evaluation['query'][str(query)]['dbms'] for query in self.queries}
        df = pd.DataFrame({f'Q{query}': {c: section.get(c, {}).get('received_size_byte', np.nan) for c in names}
                           for query, section in sections.items()}, index=names, dtype=float)
        return self._shown(_relative(df, relative_to))

    # ---- monitoring and host

    def _metrics(self):
        """Dict, name of each monitoring metric to its definition in the connections."""
        definitions = {}
        for connection in self._benchmarks.dbms.values():
            for key, section in connection.connectiondata.get('monitoring', {}).items():
                if key.startswith('metrics') and isinstance(section, dict):
                    for name, metric in section.items():
                        definitions.setdefault(name, metric)
        return definitions

    def monitoring_components(self):
        """
        Components (phases) with monitoring metrics over time.

        :return: Dict, name of each component to a dict, name of its metrics to their definition (title, type, ...)
        """
        definitions = self._metrics()
        components = {}
        for filename in sorted(os.listdir(self.path)):
            match = re.fullmatch(r'query_(.+?)_metric_(.+)\.csv', filename)
            # neither the metrics of a query nor the files per connection
            if match and not match[1].isdigit() and match[2] in definitions:
                components.setdefault(match[1], {})[match[2]] = definitions[match[2]]
        return components

    def monitoring(self, metric, component):
        """
        Values of a monitoring metric over time.

        :param metric: Name of the metric, e.g. ``total_cpu_util``
        :param component: ``loading``, ``benchmarking`` or ``stream`` (the DBMS in these phases), ``loader``,
            ``benchmarker``, ``datagenerator``, or another one of :meth:`monitoring_components`
        :return: DataFrame, one row per second, one column per connection. Connections that Bexhoma derived from the same
            one (parallel clients of a DBMS) are measured together: they share a column with their original name, or if
            anonymized, the name of the first of them
        """
        _check('metric', metric, self._metrics())
        components = self.monitoring_components()
        _check('component', component, [*COMPONENTS, *(c for c in components if c not in COMPONENTS)])
        if metric not in components.get(component, {}):
            return pd.DataFrame()
        # an empty line is a second without a value
        df = pd.read_csv(f'{self.path}/query_{component}_metric_{metric}.csv', skip_blank_lines=False)
        df = df[natural_sort(df.columns)].rename_axis(index='second')
        if self._benchmarks.anonymize:
            names = {}
            for name, connection in self._benchmarks.dbms.items():
                names.setdefault(connection.connectiondata.get('orig_name', name), self._names[name])
            names.update(self._names)
            df = df[[c for c in df.columns if c in names]].rename(columns=names)
        return df

    def monitoring_means(self):
        """
        Mean of each monitoring metric over the benchmark.

        :return: DataFrame, one column per metric; empty without monitoring
        """
        return self._shown(pd.DataFrame.from_dict(
            {c: section['hardwaremetrics'] for c, section in self._evaluation['dbms'].items()
             if section.get('hardwaremetrics')}, orient='index').astype(float))

    def host_data(self):
        """
        Numbers of the host system, prices and times. The other properties of the host system are in the attribute
        ``connections``.

        :return: DataFrame, one row per connection: e.g. Cores, RAM (divided by 1024 * 1024), disk and datadisk (divided
            by 1024), benchmark_usd (NaN without a price), benchmark_time_s, total_time_s (with loading)
        """
        rows = {}
        for name, section in self._evaluation['dbms'].items():
            row = {key: value*HOST_UNITS.get(key, 1) for key, value in section.get('hostsystem', {}).items()
                   if isinstance(value, (int, float)) and not isinstance(value, bool)}
            benchmark_ms = section['times'].get('benchmark_ms', np.nan)
            row['benchmark_usd'] = section.get('prices', {}).get('benchmark_usd', np.nan)
            row['benchmark_time_s'] = benchmark_ms/1000.0
            row['total_time_s'] = (section['times'].get('load_ms', 0)+benchmark_ms)/1000.0
            rows[name] = row
        return self._shown(pd.DataFrame.from_dict(rows, orient='index').astype(float))
