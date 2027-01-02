"""
    Command line interfaces for the monitoring metrics of an experiment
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
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import urllib3

from dbmsbenchmarker import benchmarker, monitor, tools
from dbmsbenchmarker.scripts.errors import exit_with_message


def _configure_logging(debug):
    """Logging of a command: DEBUG with -db, otherwise only errors."""
    logging.basicConfig(level=logging.DEBUG if debug else logging.ERROR)


def metric_jobs(dbms, connection, component_type, metrics_type, component, container_name, time_start, time_end, path):
    """
    The metrics to fetch, one job per connection and metric.

    A connection uses the metrics of `metrics_type` when its monitoring section has them,
    otherwise its default `metrics`. Prints which metrics it uses, as `metrics.py` always did.

    :param dbms: the connections of a benchmarker, name: tools.dbms
    :param connection: name of the only connection to fetch, None for all
    :param component_type: type of the component, e.g. loading or stream
    :param metrics_type: name of a section of metrics in the monitoring section, '' for the default
    :param component: name of the component
    :param container_name: name of the container, None for the DBMS
    :param time_start: start of the interval, epoch seconds
    :param time_end: end of the interval, epoch seconds
    :param path: result folder to write the metric files into
    :return: list of keyword arguments of monitor.metrics.fetchMetric()
    """
    jobs = []
    for connection_name, connection_data in dbms.items():
        if connection is not None and connection_name != connection:
            print(f"Found {connection_name}, but we only query for {connection}")
            continue
        monitoring = connection_data.connectiondata['monitoring']
        print("URL", monitoring['prometheus_url'])
        # a small application exporter must not get all parallel queries at once
        monitor.metrics.limit_url(monitoring.get('prometheus_url_application', ''), 2)
        if len(metrics_type) > 0 and metrics_type in monitoring:
            print(f"Use custom metrics: metrics type = {metrics_type}")
            metrics_query_path = metrics_type
        else:
            print(f"Use default metrics for components managed by bexhoma: component type = {component_type}")
            metrics_query_path = 'metrics'
        for m in monitoring[metrics_query_path]:
            print("Metric", m)
            jobs.append(dict(query=component_type, metric_code=m, connection=connection_name,
                             connectiondata=connection_data.connectiondata, time_start=time_start, time_end=time_end,
                             path=path, container=container_name, metrics_query_path=metrics_query_path,
                             component=component))
    return jobs


@exit_with_message()
def fetch(argv=None):
    """
    Fetches the monitoring metrics of the connections of an experiment from Prometheus.

    Writes one CSV file per connection and metric into the result folder.
    ``metrics.py`` in the repository calls it, as Bexhoma does in its dashboard pod.

    :param argv: command line arguments, None for sys.argv
    """
    parser = argparse.ArgumentParser(description='A benchmark tool for RDBMS. Fetches loading or benchmarking metrics.')
    parser.add_argument('-r', '--result-folder', help='folder for storing benchmark result folders', default=None)
    parser.add_argument('-e', '--experiment-code', help='folder for storing benchmark result files, default is given by timestamp', default=None)
    parser.add_argument('-f', '--config-folder', help='folder containing query and connection config files. If set, the names connections.config and queries.config are assumed automatically.', default=None)
    parser.add_argument('-c', '--connection', help='Name of the connection (dbms) to use', default=None)
    parser.add_argument('-mt', '--metrics-type', help='Type of metrics definitions (metrics, metrics_special, metrics_custom)', default='')
    parser.add_argument('-com', '--component', help='Component name', default='')
    parser.add_argument('-ct', '--component-type', help='Type of the component (loading or benchmarking)', default='loading')
    parser.add_argument('-cn', '--container-name', help='Name of the container (if not dbms for sut/workers: datagenerator, sensor, dbmsbenchmarker)', default=None)
    parser.add_argument('-cf', '--connection-file', help='name of connection config file', default='connections.config')
    parser.add_argument('-ts', '--time-start', help='Time loading has started', default=None)
    parser.add_argument('-te', '--time-end', help='Time loading has ended', default=None)
    parser.add_argument('-db', '--debug', help='dump debug informations', action='store_true')
    parser.add_argument('-mw', '--max-workers', help='number of metrics queried at the same time (default 4, 1 = one by one); an application endpoint gets at most 2', type=int, default=4)
    args = parser.parse_args(argv)
    _configure_logging(args.debug)
    fetch_metrics(args)


def fetch_metrics(args):
    """
    Fetches the monitoring metrics of a phase, one CSV file per connection and metric in the result folder.

    :param args: options of fetch()
    """
    path = f'{args.result_folder}/{args.experiment_code}/'
    time_start = int(args.time_start)
    time_end = int(args.time_end)
    urllib3.disable_warnings()
    print(f"Interval length {time_end-time_start}s")
    experiments = benchmarker.benchmarker(result_path=path)
    # only the metric files are written, not the config files
    experiments.store_config = False
    experiments.getConfig(args.config_folder, connectionfile=args.connection_file)
    # every metric is one independent range query and one CSV file, so they are fetched in parallel
    jobs = metric_jobs(experiments.dbms, args.connection, args.component_type, args.metrics_type, args.component,
                       args.container_name, time_start, time_end, path)
    max_workers = max(1, args.max_workers)
    time_fetch_start = time.monotonic()
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        # list() re-raises an exception of any fetch here
        list(pool.map(lambda job: monitor.metrics.fetchMetric(**job), jobs))
    print(f"Fetched {len(jobs)} metrics in {time.monotonic() - time_fetch_start:.1f}s ({max_workers} at once)")


class MetricFiles:
    """
    The monitoring metric files of an experiment: per connection, and combined per component.

    Constructor sets

      1. `path`: path to the result folder of the experiment
      1. `code`: Id of the experiment (name of result folder)
    """
    def __init__(self, code, path):
        """
        Initializes object by setting code and path to result folder.

        :param path: path to result folders
        :param code: Id of the experiment (name of result folder)
        """
        self.path = path+"/"+code
        self.code = code

    def transform_monitoring_results(self, component="loading"):
        """
        Transforms csv files (per connection and per metric) to a single csv
        file (per metric), one column per SUT.

        A connection's identity is its `orig_name` when it has one, its own
        `name` otherwise. Once an identity has been merged in, any other
        connection resolving to the same identity is skipped, instead of being
        merged in again. Without that guard, several connections sharing one
        `orig_name` (how DBMSBenchmarker represents parallel loaders/clients
        against a single physical SUT) each load and merge the *same* file under
        the *same* column name, and pandas' merge silently renames the second one
        to `_x`/`_y` instead of erroring, corrupting the combined metric. If the
        job-level file named after the identity doesn't exist (some components,
        e.g. `loading`, only ever write that one; others only write per-pod
        files), a connection's own per-pod file is tried as a fallback and stands
        in for the whole identity.

        Loading any pre-existing combined file first keeps repeated invocations
        for the same component idempotent instead of compounding.

        :param component: Metrics of component loading or benchmark
        """
        connections_sorted = self.get_connection_config()
        list_metrics = self.get_monitoring_metrics()
        for m in list_metrics:
            out_filename = f'/query_{component}_metric_{m}.csv'
            df_all = monitor.metrics.loadMetricsDataframe(self.path+out_filename)
            processed_names = set()
            for connection in connections_sorted:
                connectionname = connection.get('orig_name', connection['name'])
                if connectionname in processed_names:
                    continue
                filename = f"query_{component}_metric_{m}_{connectionname}.csv"
                df = monitor.metrics.loadMetricsDataframe(self.path+"/"+filename)
                if df is None and connection['name'] != connectionname:
                    # job-level file doesn't exist; fall back to this connection's own per-pod file
                    filename = f"query_{component}_metric_{m}_{connection['name']}.csv"
                    df = monitor.metrics.loadMetricsDataframe(self.path+"/"+filename)
                if df is None:
                    continue
                processed_names.add(connectionname)
                df.columns = [connectionname]
                if df_all is None:
                    df_all = df
                else:
                    if connectionname in df_all.columns:
                        df_all = df_all.drop(columns=[connectionname])
                    df_all = df_all.merge(df, how='outer', left_index=True, right_index=True)
            print("Generated", self.path+out_filename)
            monitor.metrics.saveMetricsDataframe(self.path+out_filename, df_all)

    def get_monitoring_metric(self, metric, component="loading"):
        """
        Returns the combined file of a metric.

        :param metric: name of the metric
        :param component: Metrics of component loading or benchmark
        :return: DataFrame of the metric, one column per SUT
        """
        filename = f'/query_{component}_metric_{metric}.csv'
        return pd.read_csv(self.path+"/"+filename)

    def get_monitoring_metrics(self):
        """
        Returns list of names of metrics using during monitoring: those of all
        connections, as DBMS may have different metrics.

        :return: List of monitoring metrics
        """
        names = {}
        for connection in self.get_connection_config():
            names.update(dict.fromkeys((connection.get('monitoring') or {}).get('metrics') or {}))
        return list(names)

    def get_connection_config(self):
        """
        Returns connection.config as Python dict.
        Items are sorted by connection name.

        :return: Python dict of all connection informations
        """
        with open(self.path+"/connections.config") as inf:
            connections = tools.parse_config(inf.read())
        return sorted(connections, key=lambda c: c['name'])

    def print_monitoring_results(self, component="loading"):
        """
        Prints the collected metric files as DataFrames. A metric without data of the component has no file.

        :param component: Metrics of component loading or benchmark
        """
        list_metrics = self.get_monitoring_metrics()
        for m in list_metrics:
            if not os.path.isfile(f'{self.path}/query_{component}_metric_{m}.csv'):
                continue
            df = self.get_monitoring_metric(m, component)
            print(df.T)


def combine(argv=None):
    """
    Combines the metric files of the connections of an experiment into one file per metric.

    ``metrics.evaluation.py`` in the repository calls it, as Bexhoma does in its dashboard pod.

    :param argv: command line arguments, None for sys.argv
    """
    parser = argparse.ArgumentParser(description='A benchmark tool for RDBMS. Transforms loading or benchmarking metrics.')
    parser.add_argument('-r', '--result-folder', help='folder for storing benchmark result folders', default=None)
    parser.add_argument('-e', '--experiment-code', help='folder for storing benchmark result files, default is given by timestamp', default=None)
    parser.add_argument('-ct', '--component-type', help='Type of the component (loading or benchmarking)', default='loading')
    parser.add_argument('-cf', '--connection-file', help='name of connection config file', default='connections.config')
    parser.add_argument('-db', '--debug', help='dump debug informations', action='store_true')
    args = parser.parse_args(argv)
    _configure_logging(args.debug)
    combine_metrics(args.result_folder, args.experiment_code, args.component_type, args.debug)


def combine_metrics(result_folder, code, component_type, show):
    """
    Combines the metric files of the connections of a phase into one file per metric.

    :param result_folder: folder of all experiments
    :param code: code of the experiment
    :param component_type: name of the phase
    :param show: print the combined metrics
    """
    pd.set_option("display.max_rows", None)
    pd.set_option('display.max_colwidth', None)
    files = MetricFiles(code=code, path=result_folder)
    files.transform_monitoring_results(component=component_type)
    if show:
        files.print_monitoring_results(component=component_type)
