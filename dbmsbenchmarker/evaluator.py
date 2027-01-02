"""
    Classes for generating evaluation cubes for benchmarks of the Python Package DBMS Benchmarker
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
import json
import re
from os import listdir
from dbmsbenchmarker import evaluationfiles, formats, tools, monitor, reporter  # noqa: F401
from dbmsbenchmarker.__version__ import __version__
import datetime
import sys
import math
import numpy as np
import logging

logger = logging.getLogger(__name__)

#: part of evaluation['general'] per component: method of monitor.metrics that computes it
COMPONENT_METRICS = {
    'loadingmetrics': 'dfHardwareMetricsLoading',
    'streamingmetrics': 'dfHardwareMetricsBenchmarking',
    'loadermetrics': 'dfHardwareMetricsLoader',
    'benchmarkermetrics': 'dfHardwareMetricsBenchmarker',
    'datageneratormetrics': 'dfHardwareMetricsDatagenerator',
}

#: times of loading in the connection data (seconds) and their names in the evaluation (milliseconds)
LOADING_TIMES = {'timeLoad': 'load_ms', 'timeIngesting': 'ingest_ms', 'timeGenerate': 'generate_ms',
                 'timeSchema': 'schema_ms', 'timeIndex': 'index_ms'}


def connection_management_of(connectionmanagement):
    """
    The connection management of a connection as the evaluation shows it: 0 or None is "Unlimited".

    :param connectionmanagement: Dict with numProcesses, runsPerConnection and timeout, each optional
    :return: Dict with the settings that are given
    """
    found = {}
    if "numProcesses" in connectionmanagement:
        found["numProcesses"] = connectionmanagement["numProcesses"]
    for key in ["runsPerConnection", "timeout"]:
        if key in connectionmanagement:
            value = connectionmanagement[key]
            found[key] = value if value is not None and value > 0 else "Unlimited"
    return found


def times_of_connection(c, connectiondata, total):
    """
    The times of a connection: its start, end and reconnects, and those of loading in milliseconds (0 if unknown).

    ``total`` holds only the entry of the connection itself, below its name.

    :param c: Name of the connection
    :param connectiondata: Connection data, with timeLoad, timeIngesting, ... in seconds if known
    :param total: Start, end and reconnects of all connections (protocol['total'])
    :return: Dict
    """
    times = {'total': {c: total[c]} if c in total else {}}
    for key, name in LOADING_TIMES.items():
        times[name] = connectiondata[key]*1000.0 if key in connectiondata else 0
    times['script_times'] = connectiondata.get("script_times", [])
    return times


def metrics_over_queries(queries, successful_queries):
    """
    Metrics of the connections over the queries all connections ran successfully: geometric means.

    Times (``_ms``) are given in milliseconds and seconds (``_s``), throughputs (``_ps``, ``_ph``) per second and
    per hour, both from the same mean.

    :param queries: The part ``query`` of the evaluation
    :param successful_queries: Indices (from 0) of the queries all connections ran successfully
    :return: Dict, connection name to dict of metrics (empty if the connection has none)
    """
    values = {}
    for i, q in queries.items():
        if i-1 not in successful_queries:
            continue
        for c, d in q.get('dbms', {}).items():
            values.setdefault(c, {})
            for m, metric in d.get('metrics', {}).items():
                values[c].setdefault(m, []).append(metric)
    result = {}
    for c, metrics in values.items():
        result[c] = {}
        for m, v in metrics.items():
            mean = geometric_mean(v)
            if m.endswith('_ms'):
                # in seconds and milliseconds
                result[c][m[:-3] + '_s'] = mean / 1000.
                result[c][m] = mean
            elif m.endswith('_ps') or m.endswith('_ph'):
                # per second and per hour, from the same mean
                per_second = mean if m.endswith('_ps') else mean / 3600.
                result[c][m[:-3] + '_ps'] = per_second
                result[c][m[:-3] + '_ph'] = per_second * 3600.
            else:
                result[c][m] = mean
    return result


def geometric_mean(values):
    """
    Geometric mean of values, by the mean of their logarithms, so that products of many values do not overflow.

    :param values: List of numbers, not negative
    :return: The geometric mean, 0 if one of the values is 0
    """
    if any(value == 0 for value in values):
        return 0.0
    return math.exp(sum(math.log(value) for value in values) / len(values))


def geometric_means_of_columns(df):
    """
    Geometric mean of each column of a dataframe, by the mean of the logarithms.

    A missing value (NaN) is left out in its own column only.

    :param df: Dataframe of numbers
    :return: Numpy array, one value per column; 0 for a column with a 0, NaN for a column with a negative value or without any value
    """
    values = np.asarray(df, dtype=float)
    present = ~np.isnan(values)
    with np.errstate(divide='ignore', invalid='ignore'):
        return np.exp(np.sum(np.log(values), axis=0, where=present) / present.sum(axis=0))


def find_non_serializable(obj, path=""):
    """
    Paths and types of the entries of obj that json.dumps() cannot write.

    :param obj: Some value
    :param path: Path of obj, for the entries found
    :return: List of (path, type name)
    """
    try:
        json.dumps(obj)
        return []
    except TypeError:
        pass
    found = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            found.extend(find_non_serializable(v, path=f"{path}.{k}" if path else str(k)))
    elif isinstance(obj, (list, tuple)):
        for i, item in enumerate(obj):
            found.extend(find_non_serializable(item, path=f"{path}[{i}]"))
    else:
        found.append((path, type(obj).__name__))
    return found


class evaluator():
    """
    Computes or loads the evaluation of an experiment: the evaluation cube in evaluation.json.

    The evaluation is kept in the attribute ``evaluation`` of the object, which the inspector reads, so several
    experiments can be open at the same time. The class attribute ``evaluation`` is the one loaded or generated last;
    the module functions (dfMeasuresQ(), ...) read it unless they are given another one.

    :param benchmarker: Benchmarker (or benchmarker.inspector) of the experiment
    :param load: Read evaluation.json instead of computing the evaluation
    :param force: Discard the evaluation held so far; without it, an existing evaluation is kept
    :param silent: Print no status
    :param skip_component_metrics: Do not collect the monitoring metrics of the components (loading, streaming,
        loader, benchmarker, data generator); only the evaluation notebooks use them
    :param basic: Leave out what can be computed from the rest: the statistics per timer. Hardware metrics
        per query are only in evaluation_hardware.parquet then
    :param store: Write the computed evaluation to the result folder; False only keeps it in the object
    """
    evaluation = {}
    def __init__(self, benchmarker, load=False, force=False, silent=False, skip_component_metrics=False, basic=False, store=True):
        """
        Construct a new 'evaluator' object.

        :param benchmarker: Object of benchmarker containing information about queries, connections and benchmark times
        :param silent: No output of status
        :param skip_component_metrics: Skip collecting the loading/streaming/loader/benchmarker/datagenerator
            hardware metric aggregates in evaluation['general']. These are only consumed by the interactive
            evaluation notebooks (get_loading_metrics()/get_streaming_metrics()/...), not by the core cube;
            skipping them avoids the per-connection recomputation (and its "We already have the metrics..."
            output) for callers that don't need them.
        :param basic: Reduced evaluation (``-e basic``), see generate()
        :param store: Write evaluation.json and the Parquet files
        :return: returns nothing
        """
        self.benchmarker = benchmarker
        self.skip_component_metrics = skip_component_metrics
        self.basic = basic
        self.store = store
        if force:
            evaluator.evaluation = {}
        # force: another thread may have loaded its evaluation meanwhile
        if force or len(evaluator.evaluation) == 0:
            if load:
                self.load(silent)
            else:
                evaluation = self.generate()
                # force to use stored format
                if self.store:
                    self.load(silent)
                else:
                    self.evaluation = json.loads(evaluation_to_json(evaluation))
                    evaluator.evaluation = self.evaluation
        else:
            self.evaluation = evaluator.evaluation
    def get_evaluation(self):
        """
        The evaluation of the experiment.

        :return: Dict with the parts ``general``, ``dbms`` and ``query``, as in evaluation.json
        """
        return self.evaluation
    def generate(self):
        """
        Computes the evaluation of the experiment and writes it to evaluation.json. The measured times, and the hardware
        metrics per query if there are any, are also written to Parquet files, see evaluationfiles. The inspector reads
        them; ``general.files`` names them. Without ``store``, nothing is written and ``general.files`` is empty.

        The evaluation holds ``general`` (workload, connection management, monitoring metrics of the components),
        ``dbms`` (per connection: properties, host system, times, prices, hardware averages, metrics over all
        queries) and ``query`` (per query: configuration, measures and statistics of every timer, metrics per
        connection). Next to them are the number of the format and the version of DBMS-Benchmarker that evaluated. The
        benchmark time of a connection counts only the queries that all connections ran
        successfully.

        The reduced evaluation (``basic``) has no statistics per timer, and hardware metrics per query only in the
        Parquet file. The inspector computes statistics from the measures, so its results are the same.

        :return: Dict of the evaluation
        """
        logger.info("Generate Evaluation")
        self.benchmarker.computeTimerRun()
        self.benchmarker.computeTimerSession()
        evaluation = {formats.KEY: formats.EVALUATION_FORMAT, 'dbmsbenchmarker_version': __version__}
        evaluation['general'] = self.general_section()
        successful_queries = self.successful_queries()
        times = self.times_of_successful_queries(successful_queries)
        evaluation['dbms'] = {}
        for c in sorted(self.benchmarker.dbms, key=lambda kv: self.benchmarker.dbms[kv].name):
            if self.benchmarker.dbms[c].connectiondata['active']:
                evaluation['dbms'][c] = self.dbms_section(c, times, evaluation['general'])
        evaluation['query'] = {}
        with_hardware = self.queries_with_hardware_metrics()
        for i in range(1, len(self.benchmarker.queries)+1):
            evaluation['query'][i] = self.query_section(i, evaluation['general'], i in with_hardware)
        for c, metrics in metrics_over_queries(evaluation['query'], successful_queries).items():
            if c in evaluation['dbms']:
                evaluation['dbms'][c]['metrics'] = metrics
        evaluation['general']['results'] = {}
        evaluation['general']['files'] = self.write_parquet_files(evaluation['query']) if self.store else []
        list_nonserializable = find_non_serializable(evaluation)
        if len(list_nonserializable) > 0:
            logger.error(f"Non serializable evaluation: {list_nonserializable}")
        if self.store:
            with open(self.benchmarker.path+'/evaluation.json', 'w', newline='\n') as f:
                f.write(evaluation_to_json(evaluation))
        return evaluation
    def write_parquet_files(self, queries):
        """
        Writes the Parquet files of the evaluation. In the reduced evaluation, the hardware metrics per query are
        removed from the evaluation then.

        :param queries: The part ``query`` of the evaluation
        :return: List of the names of the files written
        """
        files = []
        b = self.benchmarker
        if evaluationfiles.write_times(b.path, [b.timerExecution, b.timerTransfer, b.timerConnect]):
            files.append(evaluationfiles.TIMES)
        if evaluationfiles.write_hardware(b.path, queries):
            files.append(evaluationfiles.HARDWARE)
            if self.basic:
                for section in queries.values():
                    if 'hardwaremetrics' in section:
                        section['hardwaremetrics'] = {m: {} for m in section['hardwaremetrics']}
        return files
    def general_section(self):
        """
        The part ``general`` of the evaluation: workload and connection management of the experiment.

        :return: Dict
        """
        queryconfig = self.benchmarker.queryconfig
        general = {}
        general['now'] = str(datetime.datetime.now())
        general['path'] = self.benchmarker.path
        general['code'] = self.benchmarker.code
        # format title of benchmark
        general['name'] = queryconfig["name"] if len(queryconfig["name"]) > 0 else self.benchmarker.path
        general['intro'] = queryconfig["intro"] if len(queryconfig.get("intro", "")) > 0 else ''
        general['info'] = queryconfig["info"] if len(queryconfig.get("info", "")) > 0 else ''
        if "defaultParameters" in queryconfig:
            general['defaultParameters'] = queryconfig["defaultParameters"]
        connectionmanagement = self.benchmarker.connectionmanagement
        general['connectionmanagement'] = {}
        if connectionmanagement['timeout'] is None:
            general['connectionmanagement']['timeout'] = "Unlimited"
        else:
            general['connectionmanagement']['timeout'] = str(connectionmanagement['timeout'])+"s"
        general['connectionmanagement']['numProcesses'] = connectionmanagement['numProcesses']
        if connectionmanagement['runsPerConnection'] is None:
            general['connectionmanagement']['runsPerConnection'] = "Unlimited"
        else:
            general['connectionmanagement']['runsPerConnection'] = connectionmanagement['runsPerConnection']
        return general
    def successful_queries(self):
        """
        Indices (from 0) of the queries all connections ran successfully, judged by the timer execution.

        :return: List of indices
        """
        # find position of execution timer
        e = [i for i, t in enumerate(self.benchmarker.timers) if t.name == "execution"]
        return tools.findSuccessfulQueriesAllDBMS(self.benchmarker, None, self.benchmarker.timers)[e[0]]
    def times_of_successful_queries(self, successful_queries):
        """
        Sum of the durations per connection over the queries all connections ran successfully.

        :param successful_queries: Indices (from 0) of these queries
        :return: Dict, connection name to milliseconds
        """
        times = {}
        for q, d in self.benchmarker.protocol['query'].items():
            if int(q)-1 in successful_queries:
                for connection, duration in d['durations'].items():
                    times[connection] = times.get(connection, 0) + duration
        return times
    def dbms_section(self, c, times, general):
        """
        The part of a connection in ``dbms`` of the evaluation: properties, host system, times, prices, hardware.

        A connection with hardware metrics also sets the monitoring metrics of the components in ``general``.

        :param c: Name of the connection
        :param times: Benchmark time per connection (times_of_successful_queries())
        :param general: The part ``general`` of the evaluation
        :return: Dict
        """
        connectiondata = self.benchmarker.dbms[c].connectiondata
        section = {}
        section['name'] = self.benchmarker.dbms[c].getName()
        section['script'] = connectiondata.get("script", "")
        section['docker'] = connectiondata.get("docker", "")
        section['docker_alias'] = connectiondata.get("docker_alias", section['docker'])
        section['alias'] = connectiondata.get("alias", section['name'])
        section['version'] = connectiondata["version"]
        section['info'] = connectiondata["info"]
        section['parameter'] = connectiondata.get('parameter', {})
        # settings of the connection, or the global setting
        section['connectionmanagement'] = connection_management_of(
            connectiondata.get('connectionmanagement', self.benchmarker.connectionmanagement))
        if "hostsystem" in connectiondata:
            section['hostsystem'] = connectiondata["hostsystem"].copy()
        if "worker" in connectiondata:
            section['worker'] = connectiondata["worker"].copy()
        section['times'] = times_of_connection(c, connectiondata, self.benchmarker.protocol['total'])
        section['prices'] = {}
        if c in times:
            section['times']['benchmark_ms'] = times[c]
            if 'priceperhourdollar' in connectiondata:
                time = times[c] + connectiondata.get("timeLoad", 0)*1000.0
                section['prices']['perHour_usd'] = connectiondata['priceperhourdollar']
                section['prices']['benchmark_usd'] = connectiondata['priceperhourdollar']*time/3600000
        if self.benchmarker.dbms[c].hasHardwareMetrics():
            section['hardwaremetrics'] = self.hardware_metrics(c, times, general)
        return section
    def hardware_metrics(self, c, times, general):
        """
        Averages of the hardware metrics of a connection; sets the monitoring metrics of the components in ``general``.

        :param c: Name of the connection
        :param times: Benchmark time per connection
        :param general: The part ``general`` of the evaluation
        :return: Dict, metric to average
        """
        hardwaremetrics = {}
        for part in COMPONENT_METRICS:
            general[part] = {}
        metricsReporter = monitor.metrics(self.benchmarker, store=self.store)
        hardwareAverages = metricsReporter.computeAverages()
        if c not in hardwareAverages:
            return hardwaremetrics
        for m, avg in hardwareAverages[c].items():
            hardwaremetrics[m] = avg
        if 'total_gpu_power' in hardwareAverages[c]:
            # basis: per second average power, total time in ms
            hardwaremetrics['total_gpu_energy'] = hardwareAverages[c]['total_gpu_power']*times[c]/3600000
        if not self.skip_component_metrics:
            for m in hardwareAverages[c]:
                for part, frame in COMPONENT_METRICS.items():
                    df = getattr(metricsReporter, frame)(m)
                    df.drop_duplicates(inplace=True) # TODO: Why are there duplicates sometimes?
                    general[part][m] = df.to_dict(orient='index')
        return hardwaremetrics
    def queries_with_hardware_metrics(self):
        """
        Numbers of the queries that have files of hardware metrics (``query_<n>_metric_...``) in the result folder.

        :return: Set of numbers, starting at 1
        """
        matches = (re.match(r'query_(\d+)_metric_', name) for name in listdir(self.benchmarker.path))
        return {int(match[1]) for match in matches if match}
    def query_section(self, i, general, with_hardware=True):
        """
        The part of a query in ``query`` of the evaluation: configuration, errors, warnings, sizes, and if it has
        successful benchmarks, its durations, metrics per connection, measures and (not in the reduced evaluation)
        statistics per timer, hardware.

        :param i: Number of the query, starting at 1
        :param general: The part ``general`` of the evaluation, gets ``reporting`` of the query configuration
        :param with_hardware: False if there are no files of hardware metrics of the query; its metrics are empty then
        :return: Dict
        """
        protocol = self.benchmarker.protocol['query'][str(i)]
        section = {}
        section['config'] = self.benchmarker.queries[i-1]
        queryObject = tools.query(self.benchmarker.queries[i-1])
        section['title'] = queryObject.title
        section['active'] = queryObject.active
        section['dbms'] = {}
        if not queryObject.active:
            return section
        section['is_parametrized'] = len(protocol['parameter']) > 0
        l = protocol['dataStorage']  # noqa: E741
        if len(l) > 0 and len(l[0]) > 0 and len(l[0][0]) > 0:
            l = [x for l1 in l for l2 in l1 for x in l2]  # noqa: E741
            section['storage_size_byte'] = sys.getsizeof(l)
            section['storage_type'] = queryObject.result
        for connection in self.benchmarker.dbms:
            section['dbms'][connection] = {}
        # errors, warnings and received sizes of the active connections that have one
        for part, key, has_value in [('errors', 'error', lambda v: len(v) > 0),
                                     ('warnings', 'warning', lambda v: len(v) > 0),
                                     ('sizes', 'received_size_byte', lambda v: v > 0)]:
            for connection, value in protocol.get(part, {}).items():
                if has_value(value) and self.benchmarker.dbms[connection].connectiondata['active']:
                    section['dbms'][connection][key] = value
        # are there benchmarks for this query?
        if not self.benchmarker.timerExecution.checkForSuccessfulBenchmarks(i):
            return section
        section['duration'] = protocol['duration']
        for c, d in protocol['durations'].items():
            section['dbms'][c]['duration'] = d
        if "reporting" in self.benchmarker.queryconfig:
            general['reporting'] = self.benchmarker.queryconfig["reporting"]
        for c in self.benchmarker.dbms:
            if not self.benchmarker.dbms[c].connectiondata['active']:
                continue
            # query settings (connection manager)
            cm = self.benchmarker.getConnectionManager(i, c)
            section['connectionmanagement'] = cm
            section['dbms'][c]['connectionmanagement'] = cm
            if c in protocol['durations']:
                section['dbms'][c]['metrics'] = self.query_metrics(i, c, cm, queryObject.numRun)
        section['start'] = protocol['start']
        section['end'] = protocol['end']
        section['benchmarks'] = {}
        # report per timer
        for timer in self.benchmarker.timers:
            section['benchmarks'][timer.name] = self.timer_section(i, timer)
        # compute hardware metrics per query
        section['hardwaremetrics'] = self.query_hardware_metrics(i) if with_hardware else {m: {} for m in monitor.metrics.metrics}
        return section
    def query_hardware_metrics(self, i):
        """
        Hardware metrics of a query, one value per connection and second.

        :param i: Number of the query, starting at 1
        :return: Dict, metric to dict of connections; a metric without files is empty
        """
        metricsReporter = monitor.metrics(self.benchmarker, store=self.store)
        return {m: metricsReporter.dfHardwareMetrics(i, m).to_dict(orient='index') for m in monitor.metrics.metrics}
    def timer_section(self, i, timer):
        """
        Measures of a timer at a query and, not in the reduced evaluation, their statistics.

        :param i: Number of the query, starting at 1
        :param timer: Timer
        :return: Dict with ``benchmarks`` and maybe ``statistics``, each connection name to dict
        """
        section = {'benchmarks': self.benchmarker.benchmarksToDataFrame(i, timer).to_dict(orient='index')}
        if not self.basic:
            section['statistics'] = self.benchmarker.statsToDataFrame(i, timer).to_dict(orient='index')
        return section
    def query_metrics(self, numQuery, c, cm, numRun):
        """
        Latency, throughput and queue size of a connection at a query.

        :param numQuery: Number of the query, starting at 1
        :param c: Name of the connection
        :param cm: Connection management of the query at the connection (getConnectionManager())
        :param numRun: Number of runs of the query
        :return: Dict, metric to value
        """
        metrics = {}
        totaltime_ms = self.benchmarker.protocol['query'][str(numQuery)]['durations'][c]
        totaltime_s = totaltime_ms/1000.0
        metrics['totaltime_ms'] = totaltime_ms
        if totaltime_s > 0:
            tps = numRun/totaltime_s
            metrics['throughput_run_total_ps'] = tps
            metrics['throughput_run_total_ph'] = tps*3600.0
            tps = numRun/cm['runsPerConnection']/totaltime_s
            metrics['throughput_session_total_ps'] = tps
            metrics['throughput_session_total_ph'] = tps*3600.0
        for kind, timer in [('run', self.benchmarker.timerRun), ('session', self.benchmarker.timerSession)]:
            if c in timer.stats[numQuery-1]:
                meantime_s = timer.stats[numQuery-1][c][1]/1000.0
                if meantime_s > 0:
                    tps = cm['numProcesses']/meantime_s
                    metrics[f'throughput_{kind}_mean_ps'] = tps
                    metrics[f'latency_{kind}_mean_ms'] = meantime_s*1000.0
                    metrics[f'throughput_{kind}_mean_ph'] = tps*3600.0
            else:
                logger.warning(f"{c} missing in timer{kind.capitalize()} statistics for query Q{numQuery}")
        for kind in ['run', 'session']:
            if f'throughput_{kind}_total_ps' in metrics and f'latency_{kind}_mean_ms' in metrics:
                metrics[f'queuesize_{kind}'] = metrics[f'throughput_{kind}_total_ps'] * metrics[f'latency_{kind}_mean_ms'] / 1000.0
                metrics[f'queuesize_{kind}_percent'] = metrics[f'queuesize_{kind}'] / cm['numProcesses'] * 100.0
        return metrics
    def load(self, silent=False):
        """
        Reads evaluation.json of the result folder into ``evaluation`` of the object and of the class.

        :param silent: Print no message
        :raises ResultFormatError: If this version cannot read the format
        """
        if not silent:
            logger.info("Load Evaluation")
        filename = self.benchmarker.path+'/evaluation.json'
        with open(filename,'r') as f:
            evaluation = json.load(f)
        formats.check_evaluation(evaluation, filename)
        self.evaluation = evaluation
        evaluator.evaluation = self.evaluation
    def pretty(self, d="", indent=0):
        """
        Prints a dict as an indented tree, keys and values.

        :param d: Dict; '' prints the evaluation
        :param indent: Indentation of the first level
        """
        if len(d) == 0:
            d = self.evaluation
        pretty(d, indent)
    def structure(self, d="", indent=0):
        """
        Prints the keys of a dict that hold dicts, as an indented tree: the structure of the evaluation.

        :param d: Dict; '' prints the evaluation
        :param indent: Indentation of the first level
        """
        if len(d) == 0:
            d = self.evaluation
        for key, value in d.items():
            if isinstance(value, dict):
                print('  ' * indent + str(key))
                self.structure(value, indent+1)

def evaluation_to_json(evaluation):
    """
    The text of evaluation.json. NaN is not valid JSON (JSON.parse, jq): a missing value is written as null.

    :param evaluation: Dict of the evaluation
    :return: JSON
    """
    return json.dumps(finite_or_none(evaluation), allow_nan=False)
def finite_or_none(obj):
    """
    A copy of obj in which every float that is NaN or infinite is None, in dicts, lists and tuples (as lists).

    JSON has no NaN: evaluation.json writes a missing value as null. The readers of the evaluation (dfMonitoringQ(),
    dfMeasuresQ(), dfLoadingMetric(), ...) read null as NaN again.

    :param obj: Dict, list or value
    :return: Same structure
    """
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, dict):
        return {k: finite_or_none(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [finite_or_none(v) for v in obj]
    return obj
def pretty(d, indent=0):
    """
    Prints a dict as an indented tree, keys and values.

    :param d: Dict
    :param indent: Indentation of the first level
    """
    for key, value in d.items():
        if isinstance(value, dict):
            print('  ' * indent + str(key))
            pretty(value, indent+1)
        else:
            print('  ' * indent + str(key) + ":" + str(value))

def dfMonitoringQ(query, metric, warmup=0, cooldown=0, evaluation=None):
    """
    Monitoring metric of a query, one value per point in time. Reads the evaluation only: that of ``-e basic`` has no
    hardware metrics per query, inspector.get_hardware_metrics() also reads the Parquet file.

    :param query: Number of the query, starting at 1
    :param metric: Name of the metric, e.g. ``total_cpu_util``
    :param warmup: Number of first runs to leave out
    :param cooldown: Number of last runs to leave out
    :param evaluation: Evaluation to read, e.g. the attribute ``evaluation`` of an evaluator; None for the one loaded or generated last
    :return: DataFrame, one row per connection, one column per point in time; empty without monitoring
    """
    if evaluation is None:
        evaluation = evaluator.evaluation
    if 'hardwaremetrics' not in evaluation['query'][str(query)]:
        logger.info(f'No hardware metrics for query {str(query)}')
        return pd.DataFrame()
    values = {c: list(b.values()) for c, b in evaluation['query'][str(query)]['hardwaremetrics'][metric].items()}
    return dfOfValues(values, warmup, cooldown)
def dfOfValues(values, warmup=0, cooldown=0):
    """
    DataFrame of the values of connections.

    :param values: Dict, name of the connection to list of values
    :param warmup: Number of first values to leave out
    :param cooldown: Number of last values to leave out
    :return: DataFrame, one row per connection, one column per value
    """
    df = pd.DataFrame(values, dtype=float)
    numRunBegin = warmup
    numRunEnd = len(df.index)-cooldown
    df = df[numRunBegin:numRunEnd].T
    df.index.name = 'DBMS'
    return df
def dfMeasuresQ(query, timer, warmup=0, cooldown=0, evaluation=None):
    """
    Measured times of a query, one value per run.

    :param query: Number of the query, starting at 1
    :param timer: Name of the timer: ``connection``, ``execution``, ``datatransfer``, ``run`` or ``session``
    :param warmup: Number of first runs to leave out
    :param cooldown: Number of last runs to leave out
    :param evaluation: Evaluation to read, e.g. the attribute ``evaluation`` of an evaluator; None for the one loaded or generated last
    :return: DataFrame in ms, one row per connection, one column per run; empty if the query has no measures
    """
    if evaluation is None:
        evaluation = evaluator.evaluation
    if 'benchmarks' in evaluation['query'][str(query)]:
        l={c: [x for i,x in b.items()] for c,b in evaluation['query'][str(query)]['benchmarks'][timer]['benchmarks'].items()}  # noqa: E741
        df = pd.DataFrame(l, dtype=float)
        numRunBegin = warmup
        numRunEnd = len(df.index)-cooldown
        df = df[numRunBegin:numRunEnd].T
        df.index.name = 'DBMS'
        return df
    return pd.DataFrame()
def dfLatQ(query, warmup=0, cooldown=0):
    """
    Latencies of a query: the times of the timer ``run``, one value per run. Reads the evaluation in ``evaluator.evaluation``, the one loaded or generated last (see the class evaluator).

    :param query: Number of the query, starting at 1
    :param warmup: Number of first runs to leave out
    :param cooldown: Number of last runs to leave out
    :return: DataFrame in ms, one row per connection, one column per run
    """
    l={c: [x for i,x in b.items()] for c,b in evaluator.evaluation['query'][str(query)]['benchmarks']['run']['benchmarks'].items()}  # noqa: E741
    df = pd.DataFrame(l, dtype=float)
    numRunBegin = warmup
    numRunEnd = len(df.index)-cooldown
    df = df[numRunBegin:numRunEnd].T
    df.index.name = 'DBMS'
    return df
def addStatistics(dataframe, drop_nan=True, drop_measures=False):
    """
    Appends statistics of the measures of each row (connection) as columns.

    A value 0 counts as missing. With ``drop_nan``, a column (run) in which a value is missing is left out for all
    rows; without, all statistics of a row use the values the row has. The statistics are n, Mean, Std Dev (population), cv [%], Median, iqr, qcod [%], Min, Max, Range, Geo
    (geometric mean of the values > 0), 1st, Last (the first and last value), Sum, P25, P75, P90, P95.

    :param dataframe: DataFrame, one row per connection, one column per measure
    :param drop_nan: Leave out the columns with missing values
    :param drop_measures: Return the statistics only, not the measures
    :return: DataFrame, one row per connection; empty if no measure is left
    """
    df = dataframe.copy().T
    # treat 0 as missing value
    df = df.replace(0., np.nan)
    if drop_nan and df.isnull().any().any():
        df = df.dropna()
    if df.empty:
        return pd.DataFrame()
    num_measures = len(df.index)
    stat_mean = df.mean()
    stat_std = df.std(ddof=0)
    stat_q1 = df.quantile(0.25)
    stat_q2 = df.quantile(0.5)
    stat_q3 = df.quantile(0.75)
    stat_90 = df.quantile(0.90)
    stat_95 = df.quantile(0.95)
    stat_min = df.min()
    stat_max = df.max()
    # first and last value of each connection; a run without a value (NaN) is skipped
    stat_first = df.bfill().iloc[0]
    stat_last = df.ffill().iloc[-1]
    stat_sum = df.sum()
    stat_geo = geometric_means_of_columns(df)
    stat_n = df.count(axis=0).array
    df.loc['n']= stat_n
    df.loc['Mean']= stat_mean
    df.loc['Std Dev']= stat_std
    df.loc['Std Dev'] = stat_std.map(lambda x: x if not np.isnan(x) else 0.0)
    df.loc['cv [%]']= df.loc['Std Dev']/df.loc['Mean']*100.0
    df.loc['Median']= stat_q2
    df.loc['iqr']=stat_q3-stat_q1
    df.loc['qcod [%]']=(stat_q3-stat_q1)/(stat_q3+stat_q1)*100.0
    df.loc['Min'] = stat_min
    df.loc['Max'] = stat_max
    df.loc['Range'] = stat_max - stat_min
    df.loc['Geo'] = stat_geo
    df.loc['1st'] = stat_first
    df.loc['Last'] = stat_last
    df.loc['Sum'] = stat_sum
    df.loc['P25'] = stat_q1
    df.loc['P75'] = stat_q3
    df.loc['P90'] = stat_90
    df.loc['P95'] = stat_95
    if drop_measures:
        df = df[num_measures:]
    return df.T


class TimerStatistics():
    """
    The statistics of all timers, queries and connections of an evaluation, computed together.

    The values are those of ``addStatistics(dfMeasuresQ(...), drop_nan=False, drop_measures=True)``, but
    addStatistics() is called once for all rows of the same kind instead of once per query and timer. This is
    possible because no statistic of a connection depends on the other connections of the query.

    :param evaluation: Dict of an evaluation; the statistics do not follow later changes of it
    """

    def __init__(self, evaluation):
        self.evaluation = evaluation
        self._connections = {}
        self._statistics = {}
        self.columns = None
        measures_by_runs = {}
        for query, section in evaluation['query'].items():
            for timer, parts in section.get('benchmarks', {}).items():
                connections = list(parts['benchmarks'])
                if len(connections) == 0:
                    continue
                values = np.array([list(runs.values()) for runs in parts['benchmarks'].values()], dtype=float)
                key = (str(query), timer)
                self._connections[key] = connections
                measures_by_runs.setdefault(values.shape[1], {})[key] = values
        for num_runs, measures_by_key in measures_by_runs.items():
            if num_runs > 0:
                self._compute(measures_by_key)

    def _compute(self, measures_by_key):
        """
        Statistics of the queries and timers that have the same number of runs.

        :param measures_by_key: Dict, (query, timer) to array of measures, one row per connection
        """
        measures = np.vstack(list(measures_by_key.values()))
        # 0 counts as missing, see addStatistics()
        complete = ~(np.isnan(measures) | (measures == 0)).any(axis=1)
        statistics = None
        # quantiles are much slower with missing values, so only the rows that have some are computed that way
        for rows in (complete, ~complete):
            if not rows.any():
                continue
            df = addStatistics(pd.DataFrame(measures[rows]), drop_nan=False, drop_measures=True)
            if statistics is None:
                self.columns = df.columns
                statistics = np.empty((len(measures), len(df.columns)))
            statistics[rows] = df.to_numpy(dtype=float)
        begin = 0
        for key, values in measures_by_key.items():
            end = begin + len(values)
            self._statistics[key] = statistics[begin:end]
            begin = end

    def of_query(self, query, timer, connections=None):
        """
        Statistics of a query, one row per connection.

        :param query: Number of the query, starting at 1
        :param timer: Name of the timer, see dfMeasuresQ()
        :param connections: Names of the connections to keep; empty keeps all
        :return: DataFrame, one column per statistic, see addStatistics(); empty if there are no measures
        """
        key = (str(query), timer)
        if key not in self._statistics:
            return pd.DataFrame()
        names = self._connections[key]
        keep_all = connections is None or len(connections) == 0
        rows = [i for i, name in enumerate(names) if keep_all or name in connections]
        if len(rows) == 0:
            return pd.DataFrame()
        return pd.DataFrame(self._statistics[key][rows], index=pd.Index([names[i] for i in rows], name='DBMS'),
                            columns=self.columns)


def dfStatisticsQ(query, timer, warmup=0, cooldown=0):
    """
    Statistics of the measures of a query, see addStatistics() (runs with a missing value left out). Reads the evaluation in ``evaluator.evaluation``, the one loaded or generated last (see the class evaluator).

    :param query: Number of the query, starting at 1
    :param timer: Name of the timer, see dfMeasuresQ()
    :param warmup: Number of first runs to leave out
    :param cooldown: Number of last runs to leave out
    :return: DataFrame, one row per connection, one column per statistic
    """
    dataframe = dfMeasuresQ(query, timer, warmup, cooldown)
    numValues = len(dataframe.columns)
    dataframe = addStatistics(dataframe)
    return dataframe.iloc[:,numValues:]
def addFactor(dataframe, factor):
    """
    Inserts a column ``factor`` in front: the value of a column divided by its smallest value; rows sorted by it.

    The factor is rounded to 4 digits. If all values of the column are 0, every factor is 1; if the smallest
    value is 0, the factor is the value itself.

    :param dataframe: DataFrame, one row per connection, e.g. from addStatistics()
    :param factor: Name of the column the factor is based on, e.g. ``Mean``
    :return: DataFrame with the column ``factor``, sorted ascending by it
    """
    if dataframe.empty:
        return dataframe
    # select column 0 = connections
    # only consider not 0, starting after n
    if dataframe[factor].max() == 0:
        # there are only zero values
        dataframe.insert(loc=0, column='factor', value=[1 for item in range(len(dataframe.index))])
        return dataframe
    dataframe = dataframe.T
    dataframe_non_zero = dataframe[(dataframe.T != 0).any()]
    # select column for factor and find minimum in cleaned dataframe
    factorlist = dataframe.loc[factor]
    minimum = dataframe_non_zero.loc[factor].min()
    # norm list to mean = 1
    if minimum > 0:
        mean_list_normed = [round(float(item/minimum),4) for item in factorlist]
    else:
        mean_list_normed = [round(float(item),4) for item in factorlist]
    dataframe = dataframe.T
    # insert factor column
    dataframe.insert(loc=0, column='factor', value=mean_list_normed)
    # sort by factor
    dataframe = dataframe.sort_values(dataframe.columns[0], ascending = True)
    # replace float by string
    dataframe = dataframe.replace(0.00, "0.00")
    # drop rows of only 0 (starting after factor and n)
    # replace string by float
    dataframe = dataframe.astype(float)
    # anonymize dbms
    return dataframe
def dfTPSQ(query, numClients):
    """
    Throughputs of a query per run: numClients * 1000 / time of the run. Reads the evaluation in ``evaluator.evaluation``, the one loaded or generated last (see the class evaluator).

    :param query: Number of the query, starting at 1
    :param numClients: Number of parallel clients
    :return: DataFrame in runs per second, one row per run, one column per connection
    """
    df = dfMeasuresQ(query, 'run')
    df = df.T.apply(lambda x: numClients*1000/x)
    return df
def dfHardware():
    """
    Hardware averages and host system of each connection. Reads the evaluation in ``evaluator.evaluation``, the one loaded or generated last (see the class evaluator).

    :return: DataFrame, one row per connection, one column per metric and host property
    """
    df1=pd.DataFrame.from_dict({c:d['hardwaremetrics'] for c,d in evaluator.evaluation['dbms'].items()}).transpose()
    df2=pd.DataFrame.from_dict({c:d['hostsystem'] for c,d in evaluator.evaluation['dbms'].items()}).transpose()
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
    df.index = df.index.map(tools.dbms.anonymizer)
    df = df.map(lambda x: x if not np.isnan(x) else 0.0)
    return df
def dfSubRows(dataframe, l):  # noqa: E741
    """
    Keeps the rows whose index is in a list.

    :param dataframe: DataFrame, one row per connection
    :param l: Names of the rows to keep; None or empty keeps all
    :return: DataFrame
    """
    if l is not None and len(l) > 0:
        return dataframe[dataframe.index.isin(l)]
    return dataframe
def dfLoadingMetric(evaluation, metric):
    """
    Monitoring metric of the loading phase, from ``general.loadingmetrics`` of an evaluation.

    :param evaluation: Dict of an evaluation
    :param metric: Name of the metric, e.g. ``total_cpu_util``
    :return: DataFrame, one row per connection, one column per point in time; empty without monitoring
    """
    if 'loadingmetrics' in evaluation['general'] and metric in evaluation['general']['loadingmetrics']:
        df = pd.DataFrame.from_dict(evaluation['general']['loadingmetrics'][metric], dtype=float).transpose()
        df.index.name = 'DBMS'
    else:
        df = pd.DataFrame()
    return df
def dfStreamingMetric(evaluation, metric):
    """
    Monitoring metric of the benchmarking phase, from ``general.streamingmetrics`` of an evaluation.

    :param evaluation: Dict of an evaluation
    :param metric: Name of the metric, e.g. ``total_cpu_util``
    :return: DataFrame, one row per connection, one column per point in time; empty without monitoring
    """
    if 'streamingmetrics' in evaluation['general'] and metric in evaluation['general']['streamingmetrics']:
        df = pd.DataFrame.from_dict(evaluation['general']['streamingmetrics'][metric], dtype=float).transpose()
        df.index.name = 'DBMS'
    else:
        df = pd.DataFrame()
    return df
def dfLoaderMetric(evaluation, metric):
    """
    Monitoring metric of the loader components, from ``general.loadermetrics`` of an evaluation.

    :param evaluation: Dict of an evaluation
    :param metric: Name of the metric, e.g. ``total_cpu_util``
    :return: DataFrame, one row per connection, one column per point in time; empty without monitoring
    """
    if 'loadermetrics' in evaluation['general'] and metric in evaluation['general']['loadermetrics']:
        df = pd.DataFrame.from_dict(evaluation['general']['loadermetrics'][metric], dtype=float).transpose()
        df.index.name = 'DBMS'
    else:
        df = pd.DataFrame()
    return df
def dfBenchmarkerMetric(evaluation, metric):
    """
    Monitoring metric of the benchmarker components, from ``general.benchmarkermetrics`` of an evaluation.

    :param evaluation: Dict of an evaluation
    :param metric: Name of the metric, e.g. ``total_cpu_util``
    :return: DataFrame, one row per connection, one column per point in time; empty without monitoring
    """
    if 'benchmarkermetrics' in evaluation['general'] and metric in evaluation['general']['benchmarkermetrics']:
        df = pd.DataFrame.from_dict(evaluation['general']['benchmarkermetrics'][metric], dtype=float).transpose()
        df.index.name = 'DBMS'
    else:
        df = pd.DataFrame()
    return df
def dfDatageneratorMetric(evaluation, metric):
    """
    Monitoring metric of the data generators, from ``general.datageneratormetrics`` of an evaluation.

    :param evaluation: Dict of an evaluation
    :param metric: Name of the metric, e.g. ``total_cpu_util``
    :return: DataFrame, one row per connection, one column per point in time; empty without monitoring
    """
    if 'datageneratormetrics' in evaluation['general'] and metric in evaluation['general']['datageneratormetrics']:
        df = pd.DataFrame.from_dict(evaluation['general']['datageneratormetrics'][metric], dtype=float).transpose()
        df.index.name = 'DBMS'
    else:
        df = pd.DataFrame()
    return df
