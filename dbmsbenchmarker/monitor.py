"""
    Classes for collecting monitoring data for the Python Package DBMS Benchmarker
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
import requests
import pandas as pd
from datetime import datetime
import matplotlib.pyplot as plt
import os.path
import logging
import threading
from dbmsbenchmarker import benchmarker, tools  # noqa: F401
from numpy import nan
# https://www.robustperception.io/productive-prometheus-python-parsing

class metrics():
    """
    Fetches monitoring metrics from Prometheus and evaluates them per query and component.

    ``metrics.metrics`` holds the default PromQL queries by metric name; a connection can override them in
    ``monitoring.metrics`` of its configuration. Metrics are stored as CSV files in the result folder:
    ``query_<query>_metric_<metric>_<connection>.csv``.

    :param benchmarks: The benchmarker of the experiment
    """
    metrics = {
        'total_cpu_memory': {
            'query': '(node_memory_MemTotal_bytes-node_memory_MemFree_bytes-node_memory_Buffers_bytes-node_memory_Cached_bytes)/1024/1024',
            'title': 'CPU Memory [MiB]'
        },
        'total_cpu_memory_cached': {
            'query': '(node_memory_Cached_bytes)/1024/1024',
            'title': 'CPU Memory Cached [MiB]'
        },
        'total_cpu_util': {
            'query': '100 - (avg by (instance) (irate(node_cpu_seconds_total{mode="idle"}[5m])) * 100)',
            'title': 'CPU Util [%]'
        },
        'total_gpu_util': {
            'query': 'sum(dcgm_gpu_utilization)',
            'title': 'GPU Util [%]'
        },
        'total_gpu_power': {
            'query': 'sum(dcgm_power_usage)',
            'title': 'GPU Power Usage [W]'
        },
        'total_gpu_memory': {
            'query': 'sum(dcgm_fb_used)',
            'title': 'GPU Memory [MiB]'
        },
        'total_cpu_throttled': {
            'query': 'sum(rate(container_cpu_cfs_throttled_seconds_total{{job="monitor-node", container_label_io_kubernetes_container_name="dbms"}}[1m]))',
            'title': 'CPU Throttle [%]'
        },
        'total_cpu_util_others': {
            'query': 'sum(irate(container_cpu_usage_seconds_total{{job="monitor-node", container_label_io_kubernetes_container_name!="dbms",id!="/"}}[1m]))',
            'title': 'CPU Others [%]'
        },
        'total_cpu_util_s': {
            'query': 'sum(container_cpu_usage_seconds_total{{job="monitor-node", container_label_io_kubernetes_container_name="dbms"}})',
            'title': 'CPU Util [s]'
        },
        'total_cpu_util_user_s': {
            'query': 'sum(container_cpu_user_seconds_total{{job="monitor-node", container_label_io_kubernetes_container_name="dbms"}})',
            'title': 'CPU Util User [s]'
        },
        'total_cpu_util_sys_s': {
            'query': 'sum(container_cpu_system_seconds_total{{job="monitor-node", container_label_io_kubernetes_container_name="dbms"}})',
            'title': 'CPU Util Sys [s]'
        },
        'total_cpu_throttled_s': {
            'query': 'sum(container_cpu_cfs_throttled_seconds_total{{job="monitor-node", container_label_io_kubernetes_container_name="dbms"}})',
            'title': 'CPU Throttle [s]'
        },
        'total_cpu_util_others_s': {
            'query': 'sum(container_cpu_usage_seconds_total{{job="monitor-node", container_label_io_kubernetes_container_name!="dbms",id!="/"}})',
            'title': 'CPU Util Others [s]'
        },
        'total_network_rx': {
            'query': 'sum(container_network_receive_bytes_total{{container_label_app="dbmsbenchmarker", job="monitor-node"}})',
            'title': 'Net Rx [b]'
        },
        'total_network_tx': {
            'query': 'sum(container_network_transmit_bytes_total{{container_label_app="dbmsbenchmarker", job="monitor-node"}})',
            'title': 'Net Tx [b]'
        },
        'total_fs_read': {
            'query': 'sum(container_fs_reads_bytes_total{{job="monitor-node", container_label_io_kubernetes_container_name="dbms"}})',
            'title': 'FS Read [b]'
        },
        'total_fs_write': {
            'query': 'sum(container_fs_writes_bytes_total{{job="monitor-node", container_label_io_kubernetes_container_name="dbms"}})',
            'title': 'FS Write [b]'
        },
    }
    m_avg = None
    # the benchmarker (experiment) the averages in m_avg belong to
    m_avg_of = None
    # url -> semaphore: at most this many queries at the same time against that endpoint
    url_limits = {}
    def __init__(self, benchmarks):
        self.step = 1
        self.benchmarker = benchmarks
    @staticmethod
    def limit_url(url, max_parallel):
        """
        Limit the number of queries running at the same time against one endpoint.
        Used when metrics are fetched in parallel threads, e.g. to protect a small
        application exporter while the cluster Prometheus gets more parallel queries.

        :param url: Endpoint URL as passed to getMetrics()
        :param max_parallel: Maximum number of queries at the same time
        """
        if url and url not in metrics.url_limits:
            metrics.url_limits[url] = threading.BoundedSemaphore(max(1, int(max_parallel)))
    @staticmethod
    def getMetrics(url, metric, time_start, time_end, step=1, connection=None):
        """
        Fetches a metric from Prometheus (``query_range``), within the limit of limit_url() for that URL.

        :param url: Prometheus API URL, ending in ``/api/v1/``
        :param metric: Dict with ``query`` (PromQL) and ``title``
        :param time_start: Start, Unix time in seconds
        :param time_end: End, Unix time in seconds
        :param step: Seconds between two values
        :param connection: Name of the connection, for log messages
        :return: List of (time, value) pairs, one per second; 0 where Prometheus has no value or the request failed
        """
        limit = metrics.url_limits.get(url)
        if limit is None:
            return metrics._getMetrics(url, metric, time_start, time_end, step, connection)
        with limit:
            return metrics._getMetrics(url, metric, time_start, time_end, step, connection)
    @staticmethod
    def _getMetrics(url, metric, time_start, time_end, step=1, connection=None):
        logging.debug("getMetrics from "+url)
        metric_label = "{title} ({code})".format(title=metric.get('title', ''), code=metric.get('query', ''))
        if connection:
            metric_label = f"{metric_label} for connection {connection}"
        def fetch_interval(time_start, time_end, step):
            """Values of one request, at most 9000 s; the missing end is filled with 0."""
            query = 'query_range'#?query='+metric['query']+'&start='+str(time_start)+'&end='+str(time_end)+'&step='+str(self.step)
            params = {
                'query': metric['query'],
                'start': str(time_start),
                'end': str(time_end),
                'step': str(step),
            }
            logging.debug("Querying metrics: "+url+query, params)
            logging.debug(params)
            #headers = {'Authorization': self.token}
            l = [(t,0) for t in range(time_start, time_end+1)]#[(time_start,0)]  # noqa: E741
            #return l
            #print(self.url+query)
            try:
                #r = requests.post(self.url+query)#, headers=headers)
                r = requests.get(url+query, params=params)#, headers=headers)
                #print(r.json())
                if isinstance(r.json(), dict) and 'data' in r.json() and 'result' in r.json()['data'] and len(r.json()['data']['result']) > 0:
                    l = r.json()['data']['result'][0]['values']  # noqa: E741
                    # missing values due to end of monitoring?
                    n = time_end-time_start-len(l)+1
                    l2 = [(t+len(l)+time_start, 0) for t in range(n)]
                    l = l + l2  # noqa: E741
                else:
                    #print(metric, url+query, r.json())
                    l = [(t,0) for t in range(time_start, time_end+1)]#[(time_start,0)]  # noqa: E741
                    logging.error(f'Metrics missing for {metric_label}: {url}{query}')
                    logging.error(r.text)
            except Exception as e:
                logging.exception(f'Caught an error fetching {metric_label}: {str(e)}')
            return l
        # split the time span into max 9000s intervals
        list_values = []
        max_span_len = 9000
        span = time_end - time_start
        intervals = span//max_span_len+1
        for i in range(0, intervals):
            time_interval_start = i*9000 + time_start
            time_interval_end = min((i+1)*9000-1, span) + time_start
            print(f"Fetch metric interval {time_interval_start} to {time_interval_end} = {time_interval_end - time_interval_start} s span")
            list_values_interval = fetch_interval(time_interval_start, time_interval_end, step)
            list_values = list_values + list_values_interval
        return list_values
    @staticmethod
    def metricsToDataframe(metric, values):
        """
        Convert raw metric records into a normalized, time-indexed DataFrame.

        The function performs the following steps:

        1. Create a DataFrame from the raw records.
        2. Rename columns to ["time [s]", <metric title>].
        3. Convert the time column to integer.
        4. Normalize time so that it starts at 0 seconds.
        5. Set the time column as index.
        6. Convert metric values to float.

        :param metric: Dictionary containing metric metadata.
                       Must contain the key ``'title'`` which will be
                       used as the column name for the metric values.
        :type metric: dict

        :param values: Iterable of records representing metric measurements.
                       Each record must contain two elements:
                       (timestamp, metric_value).
        :type values: iterable

        :return: A pandas DataFrame indexed by normalized time (seconds)
                 containing one float column with metric values.
        :rtype: pandas.DataFrame
        """
        df = pd.DataFrame.from_records(values)
        df.columns = ['time [s]', metric['title']]
        # Convert time column to integer
        df.iloc[:, 0] = pd.to_numeric(df.iloc[:, 0], errors="coerce").astype("Int64")
        # Normalize time to start at 0
        minimum = df.iloc[:, 0].min()
        df.iloc[:, 0] = df.iloc[:, 0] - minimum
        # Set time as index
        df = df.set_index(df.columns[0])
        # Convert metric values to float (ensure dtype is flexible)
        col = metric['title']
        df[col] = pd.to_numeric(df[col].astype(object), errors='coerce')
        return df
    def __OLD_metricsToDataframe(metric, values):
        df = pd.DataFrame.from_records(values)
        df.columns = ['time [s]', metric['title']]
        df.iloc[0:,0] = df.iloc[0:,0].map(int)
        minimum = df.iloc[0:,0].min()
        df.iloc[0:,0] = df.iloc[0:,0].map(lambda x: x-minimum)
        df = df.set_index(df.columns[0])
        df.iloc[0:,0] = df.iloc[0:,0].map(float)
        #df.iloc[:, 0] = pd.to_numeric(df.iloc[:, 0], errors="coerce")
        return df
    @staticmethod
    def saveMetricsDataframe(filename, df):
        """
        Writes a metrics DataFrame as CSV, without index; nothing if it is None.

        :param filename: Path of the file
        :param df: DataFrame or None
        """
        if df is not None:
            logging.debug("saveMetricsDataframe "+filename)
            csv = df.to_csv(index_label=False,index=False)
            # save
            csv_file = open(filename, "w")
            csv_file.write(csv)
            csv_file.close()
    @staticmethod
    def loadMetricsDataframe(filename):
        """
        Reads a metrics CSV file.

        :param filename: Path of the file
        :return: DataFrame, or None if the file does not exist
        """
        if os.path.isfile(filename):
            logging.debug("loadMetricsDataframe "+filename)
            df = pd.read_csv(filename)
            return df
        else:
            return None
    def generatePlots(self):
        """
        Meant to plot the metrics of every query; calls ``generatePlotForQuery()``, which no longer exists
        (see DEPRECATED_generatePlotForQuery()), so it raises AttributeError. Not used in the package.
        """
        for q,d in self.benchmarker.protocol['query'].items():
            logging.debug("Hardware metrics for Q"+str(q))
            self.generatePlotForQuery(q)
    def generateLatexForQuery(self, parameter):
        """
        LaTeX figure with the plots of the metrics of a query that exist as PNG files.

        :param parameter: Dict with ``queryNumber``; used to fill the template
        :return: LaTeX code, '' if there is no plot
        """
        latex = "\\subsubsection{{Hardware Metrics}}\n\\begin{{figure}}[ht]\n\\centering\n"
        query = parameter['queryNumber']
        numPlots = 0
        for m, metric in metrics.metrics.items():
            plotfile = self.benchmarker.path+'/query_'+str(query)+'_metric_'+str(m)+'.png'
            if os.path.isfile(plotfile):
                latex += "    \\hfill\\subfloat["+tools.tex_escape(metric['title']).replace('[','{{[}}').replace(']','{{]}}')+"]{{\\includegraphics[width=0.45\\textwidth,height=0.2\\textheight]{{query_{queryNumber}_metric_"+m+".png}}}}"
                if numPlots % 2:
                    latex += "\\\\\n"
                numPlots = numPlots + 1
        if numPlots > 0:
            latex += "\\caption{{Query {queryNumber}: Server Hardware Metrics}}\\end{{figure}}"
            return latex.format(**parameter)
        else:
            return ""
    @staticmethod
    def fetchMetric(query, metric_code, connection, connectiondata, time_start, time_end, path, container=None, metrics_query_path='metrics', component=''):
        """
        Monitoring metric of a connection for a time span, from its CSV file or else from Prometheus.

        The span is shifted by ``monitoring.shift`` (or ``grafanashift``) and extended by ``monitoring.extend`` seconds on
        both sides. Fetched values are stored in ``query_<query>_metric_<metric_code>_<connection>.csv``.

        :param query: Number of a query, or the name of a phase such as ``loading``
        :param metric_code: Name of the metric
        :param connection: Name of the connection
        :param connectiondata: Configuration of the connection; needs ``monitoring.prometheus_url``
        :param time_start: Start, Unix time in seconds
        :param time_end: End, Unix time in seconds
        :param path: Result folder
        :param container: Container to measure instead of ``dbms`` in the PromQL query
        :param metrics_query_path: Key in ``monitoring`` holding PromQL queries that override the defaults
        :param component: Only metrics of this component (key ``component`` of a metric); '' for all
        :return: DataFrame, one column named after the connection, one row per second; empty if the connection has no
            monitoring, is inactive, or the metric is inactive or of another component
        """
        # metrics_query_path = where to find the promql paths in connectiondata (metrics for components managed by bexhoma, metrics_special otherwise)
        #for m, metric in metrics.metrics.items():
        logging.debug("Metric "+metric_code)
        #for c,t in times["starts"].items():
        if 'monitoring' in connectiondata:
            #self.token = self.benchmarker.dbms[c].connectiondata['monitoring']['grafanatoken']
            #self.url = self.benchmarker.dbms[c].connectiondata['monitoring']['grafanaurl']
            #self.url = connectiondata['monitoring']['prometheus_url']
            url = connectiondata['monitoring']['prometheus_url']
            url_app = connectiondata['monitoring']['prometheus_url_application'] if 'prometheus_url_application' in connectiondata['monitoring'] else ''
            if connectiondata['active'] and url: #
                logging.debug("Connection "+connection)
                # is there a custom query for this metric and dbms?
                if metrics_query_path in connectiondata['monitoring'] and metric_code in connectiondata['monitoring'][metrics_query_path]:
                    metric = connectiondata['monitoring'][metrics_query_path][metric_code].copy()
                else:
                    metric = metrics.metrics[metric_code].copy()
                type = metric['type'] if 'type' in metric else ''  # noqa: A001
                active = metric['active'] if 'active' in metric else True
                if not active:
                    df = pd.DataFrame()
                    return df
                if len(component) > 0 and 'component' in metric and metric['component'] != component:
                    df = pd.DataFrame()
                    return df
                #print(metric)
                if container is not None:
                    metric['query'] = metric['query'].replace('container_label_io_kubernetes_container_name="dbms"', f'container_label_io_kubernetes_container_name="{container}"')
                    metric['query'] = metric['query'].replace('container_label_io_kubernetes_container_name!="dbms"', f'container_label_io_kubernetes_container_name!="{container}"')
                    metric['query'] = metric['query'].replace('container="dbms"', f'container="{container}"')
                    metric['query'] = metric['query'].replace('container!="dbms"', f'container!="{container}"')
                    # open TODO:
                    # container_label_component="worker"
                    # container_label_component="sut"
                # this yields seconds
                # is there a global timeshift
                if 'grafanashift' in connectiondata['monitoring']:
                    time_shift = connectiondata['monitoring']['grafanashift']
                elif 'shift' in connectiondata['monitoring']:
                    time_shift = connectiondata['monitoring']['shift']
                else:
                    time_shift = 0
                time_start = time_start + time_shift
                time_end = time_end + time_shift
                if 'extend' in connectiondata['monitoring']:
                    add_interval = int(connectiondata['monitoring']['extend'])
                else:
                    add_interval = 0
                #add_interval = int(connectiondata['monitoring']['extend'])
                #add_interval = int(connectiondata['monitoring']['grafanaextend'])
                time_start = time_start - add_interval
                time_end = time_end + add_interval
                #print(time_end-time_start)
                csvfile = path+'/query_'+str(query)+'_metric_'+str(metric_code)+'_'+connection+'.csv'
                #print(csvfile)
                if os.path.isfile(csvfile):# and not self.benchmarker.overwrite:
                    logging.debug("Data exists")
                    df = metrics.loadMetricsDataframe(csvfile)
                    df.columns=[connection]
                else:
                    if type == 'application' and len(url_app) > 0:
                        if 'loading' in query or 'benchmarking' in query:
                            # this is the loading or benchmarking phase of a component of SUT
                            url_to_query = url_app
                        else:
                            # application metrics only active for SUT
                            df = pd.DataFrame()
                            return df
                    else:
                        url_to_query = url
                    values = metrics.getMetrics(url_to_query, metric, time_start, time_end, connection=connection)
                    df = metrics.metricsToDataframe(metric, values)
                    df.columns=[connection]
                    metrics.saveMetricsDataframe(csvfile, df)
                #print(df)
                return df
        df = pd.DataFrame()
        return df
    def fetchMetricPerQuery(self, query):
        """
        Fetches every default metric of a query for every connection (see fetchMetric()) and prints it.

        :param query: Number of the query, starting at 1
        """
        times = self.benchmarker.protocol['query'][str(query)]
        for m, metric in metrics.metrics.items():
            logging.debug("Metric "+m)
            for c,t in times["starts"].items():
                time_start = int(datetime.timestamp(datetime.strptime(times["starts"][c],'%Y-%m-%d %H:%M:%S.%f')))
                time_end = int(datetime.timestamp(datetime.strptime(times["ends"][c],'%Y-%m-%d %H:%M:%S.%f')))
                #if 'extend' in self.benchmarker.dbms[c].connectiondata['monitoring']:
                #    add_interval = int(self.benchmarker.dbms[c].connectiondata['monitoring']['extend'])
                #else:
                #    add_interval = 0
                #intervals[c] = time_end-time_start #+1# because of ceil()
                logging.debug(f"Start={time_start} End={time_end}")
                df = self.fetchMetric(query, m, c, self.benchmarker.dbms[c].connectiondata, time_start, time_end, self.benchmarker.path)
                print(df)
    def DEPRECATED_generatePlotForQuery(self, query):
        """
        Plots the metrics of a query as PNG files ``query_<query>_metric_<metric>.png``. Deprecated.

        :param query: Number of the query, starting at 1
        """
        times = self.benchmarker.protocol['query'][str(query)]
        for m, metric in metrics.metrics.items():
            intervals = {}
            df_all = None
            logging.debug("Metric "+m)
            for c,t in times["starts"].items():
                time_start = int(datetime.timestamp(datetime.strptime(times["starts"][c],'%Y-%m-%d %H:%M:%S.%f')))
                time_end = int(datetime.timestamp(datetime.strptime(times["ends"][c],'%Y-%m-%d %H:%M:%S.%f')))
                if 'extend' in self.benchmarker.dbms[c].connectiondata['monitoring']:
                    add_interval = int(self.benchmarker.dbms[c].connectiondata['monitoring']['extend'])
                else:
                    add_interval = 0
                #add_interval = int(self.benchmarker.dbms[c].connectiondata['monitoring']['extend'])
                intervals[c] = time_end-time_start #+1# because of ceil()
                df = metrics.fetchMetric(query, m, c, self.benchmarker.dbms[c].connectiondata, time_start, time_end, self.benchmarker.path)
                if df.empty or len(df.index)==1:
                    continue
                if df_all is None:
                    df_all = df
                else:
                    df_all = df_all.merge(df,how='outer', left_index=True,right_index=True)
            if df_all is None:
                continue
            # options
            remove_delay = True
            show_shift_line = False
            show_end_line = True
            show_first_connection_line = False
            # remove connection delay (metrics are collected, but nothing happens here)
            queryObject = tools.query(self.benchmarker.queries[int(query)-1])
            if remove_delay:
                df_all = df_all.iloc[int(queryObject.delay_connect):]
            # anonymize dbms
            df_all.columns = df_all.columns.map(tools.dbms.anonymizer)
            df_all.index.name = "Seconds"
            if add_interval > 0:
                df_all.index = df_all.index.map(mapper=(lambda i: i-add_interval))
                #print(df_all.index)
            #print(df_all)
            title=metric['title']
            # remove zeros to compensate monitoring shifts
            #df_all = clean_dataframe(df_all.T).T
            # plot lines
            ax = df_all.plot(title=title, color=[tools.dbms.dbmscolors.get(x, '#333333') for x in df_all.columns], legend=False)
            ax.set_ylim(bottom=0, top=df_all.max().max()*1.10+0.00001)
            #plt.legend(title="Metric")
            # show start line
            plt.axvline(x=int(queryObject.delay_connect), linestyle="--", color="black")
            # show shift line
            if show_shift_line and time_shift > 0:  # noqa: F821
                plt.axvline(x=time_shift, linestyle=":", color="black")  # noqa: F821
            # show first connection
            if show_first_connection_line and queryObject.delay_connect > 0:
                plt.axvline(x=queryObject.delay_connect, linestyle=":", color="black")
            #if add_interval > 0:
            # show end line
            if show_end_line:
                i = 0
                for c, end in intervals.items():
                    if self.benchmarker.dbms[c].getName() in df_all.columns:
                        plt.axvline(x=end, linestyle="--", color=tools.dbms.dbmscolors[self.benchmarker.dbms[c].getName()])#list_of_colors[i])
                        i = i + 1
                #plt.axvline(x=len(df_all.index)-2*add_interval-1, linestyle="--", color="black")
            plt.ticklabel_format(useOffset=False)
            plt.savefig(self.benchmarker.path+'/query_'+str(query)+'_metric_'+str(m)+'.png', bbox_inches='tight')
            plt.close()
    def computeAverages(self):
        """
        Mean of each metric per connection over the queries all connections ran successfully.

        The extension interval (``monitoring.extend``) is left out at the start. The result is kept in the class
        attribute ``metrics.m_avg`` and returned again on the next call for the same experiment (benchmarker);
        another experiment gets its own. benchmarker.generateReportsAll() resets it.

        :return: Dict, connection name to dict, metric name to mean
        """
        if metrics.m_avg is not None and metrics.m_avg_of is self.benchmarker:
            return metrics.m_avg
        m_n = {}
        m_sum = {}
        # find position of execution timer
        e = [i for i,t in enumerate(self.benchmarker.timers) if t.name=="execution"]
        # list of active queries for timer e[0] = execution
        qs = tools.findSuccessfulQueriesAllDBMS(self.benchmarker, None, self.benchmarker.timers)[e[0]]
        numContribute = 0
        #print(qs)
        for query, protocol in self.benchmarker.protocol['query'].items():
            if int(query)-1 in qs:
                for c,t in protocol["starts"].items():
                    if 'monitoring' in self.benchmarker.dbms[c].connectiondata:
                        #self.token = self.benchmarker.dbms[c].connectiondata['monitoring']['grafanatoken']
                        #self.url = self.benchmarker.dbms[c].connectiondata['monitoring']['grafanaurl']
                        self.url = self.benchmarker.dbms[c].connectiondata['monitoring']['prometheus_url']
                        if self.benchmarker.dbms[c].connectiondata['active'] and self.url: # and self.token
                            numContribute = numContribute + 1
                            if c not in m_n:
                                m_n[c] = {}
                                m_sum[c] = {}
                            for m, metric in metrics.metrics.items():
                                if m not in m_n[c]:
                                    m_n[c][m] = 0
                                    m_sum[c][m] = 0
                                #logging.debug("Connection "+c)
                                if 'extend' in self.benchmarker.dbms[c].connectiondata['monitoring']:
                                    add_interval = int(self.benchmarker.dbms[c].connectiondata['monitoring']['extend'])
                                else:
                                    add_interval = 0
                                #add_interval = int(self.benchmarker.dbms[c].connectiondata['monitoring']['extend'])
                                csvfile = self.benchmarker.path+'/query_'+str(query)+'_metric_'+str(m)+'_'+c+'.csv'
                                if os.path.isfile(csvfile):
                                    #print(csvfile)
                                    logging.debug("Data exists")
                                    df = self.loadMetricsDataframe(csvfile)
                                    #df = pd.read_csv(csvfile)
                                    #print(df)
                                    m_n[c][m] += len(df.index)-add_interval
                                    # one column, the connection; float() of a Series fails with pandas 3
                                    m_sum[c][m] += float(df.iloc[add_interval:m_n[c][m]+add_interval].sum().iloc[0])
                                    #print(m_n)
        metrics.m_avg = {c:{m:float(m_sum[c][m]/v) if v > 0 else 0 for m,v in a.items()} for c,a in m_n.items()}
        metrics.m_avg_of = self.benchmarker
        #print(m_n)
        #print(m_sum)
        #print(metrics.m_avg)
        #print(numContribute)
        return metrics.m_avg
    def dfHardwareMetrics(self, numQuery, metric):
        """
        Monitoring metric of a query for all connections.

        Reads ``query_<query>_metric_<metric>.csv``, or joins the files per connection and writes it. The first seconds
        before the query connects (``delay_connect``) are left out.

        :param numQuery: Number of the query, starting at 1
        :param metric: Name of the metric
        :return: DataFrame, one row per connection, one column per second; empty if there are no files
        """
        filename = self.benchmarker.path+'/query_'+str(numQuery)+'_metric_'+str(metric)+'.csv'
        #print(filename)
        if os.path.isfile(filename) and not self.benchmarker.overwrite:
            df_all = metrics.loadMetricsDataframe(filename)
        else:
            df_all = None
        if df_all is None:
            dbms_filter = self.benchmarker.protocol['query'][str(numQuery)]["starts"].keys()
            for c in dbms_filter:
                filename = self.benchmarker.path+'/query_'+str(numQuery)+'_metric_'+str(metric)+'_'+c+'.csv'
                df = metrics.loadMetricsDataframe(filename)
                if df is None:
                    continue
                df.columns=[c]
                if df_all is None:
                    df_all = df
                else:
                    df_all = df_all.merge(df, how='outer', left_index=True,right_index=True)
            filename = self.benchmarker.path+'/query_'+str(numQuery)+'_metric_'+str(metric)+'.csv'
            metrics.saveMetricsDataframe(filename, df_all)
        if df_all is None:
            return pd.DataFrame()
        # remove connection delay (metrics are collected, but nothing happens here)
        query = tools.query(self.benchmarker.queries[numQuery-1])
        df_all = df_all.iloc[int(query.delay_connect):]
        #print(df_all)
        # remove extend
        #for c, connection in self.benchmarker.dbms.items():
        #    add_interval = int(connection.connectiondata['monitoring']['grafanaextend'])
        #    #print(add_interval)
        #    #print(c)
        #    #print(df_all[c])
        #    #df_all[c] = list(df_all[c])[add_interval:-add_interval].extend([0]*(2*add_interval))
        # take last extend value
        #df_all = df_all.iloc[add_interval:-add_interval]
        #print(df_all)
        return df_all.T
    def dfHardwareMetricsLoader(self, metric):
        """
        Monitoring metric of the loader components, see dfHardwareMetricsComponentOriginal().

        :param metric: Name of the metric
        :return: DataFrame, one row per connection, one column per second
        """
        return self.dfHardwareMetricsComponentOriginal(metric, component="loader")
    def dfHardwareMetricsBenchmarker(self, metric):
        """
        Monitoring metric of the benchmarker components, see dfHardwareMetricsComponentOriginal().

        :param metric: Name of the metric
        :return: DataFrame, one row per connection, one column per second
        """
        return self.dfHardwareMetricsComponentOriginal(metric, component="benchmarker")
    def dfHardwareMetricsDatagenerator(self, metric):
        """
        Monitoring metric of the data generator components, see dfHardwareMetricsComponentOriginal().

        :param metric: Name of the metric
        :return: DataFrame, one row per connection, one column per second
        """
        return self.dfHardwareMetricsComponentOriginal(metric, component="datagenerator")
    def dfHardwareMetricsLoading(self, metric):
        """
        Monitoring metric of the SUT during loading, see dfHardwareMetricsComponentOriginal().

        :param metric: Name of the metric
        :return: DataFrame, one row per connection, one column per second
        """
        return self.dfHardwareMetricsComponentOriginal(metric, component="loading")
    def dfHardwareMetricsComponentOriginal(self, metric, component="loading"):
        """
        Monitoring metric of a component for all connections, by their original names.

        Reads ``query_<component>_metric_<metric>.csv``, or joins the files per connection and writes it. Metrics of a
        component are fetched before Bexhoma renames a connection, so the files are named after ``orig_name``;
        connections of the same origin appear once.

        :param metric: Name of the metric
        :param component: ``loading``, ``benchmarking``, ``loader``, ``benchmarker`` or ``datagenerator``
        :return: DataFrame, one row per original connection, one column per second; empty if there are no files
        """
        #filename = self.benchmarker.path+'/query_loading_metric_'+str(metric)+'.csv'
        filename = f"{self.benchmarker.path}/query_{component}_metric_{metric}.csv"
        #print(filename)
        if os.path.isfile(filename) and not self.benchmarker.overwrite:
            df_all = metrics.loadMetricsDataframe(filename)
        else:
            df_all = None
        if df_all is None:
            dbms_filter = self.benchmarker.dbms.keys()#self.benchmarker.protocol['query'][str(numQuery)]["starts"].keys()
            for c in dbms_filter:
                # load metrics are fetched before possibly renaming connection
                if 'orig_name' in self.benchmarker.dbms[c].connectiondata:
                    connectionname = self.benchmarker.dbms[c].connectiondata['orig_name']
                else:
                    connectionname = c
                #print(connectionname, df_all)
                if df_all is not None and connectionname in df_all.columns:
                    print(f"We already have the metrics of this instance {c} as {connectionname}")
                    continue
                filename_component = f"{self.benchmarker.path}/query_{component}_metric_{metric}_{connectionname}.csv"
                #filename = self.benchmarker.path+'/query_loading_metric_'+str(metric)+'_'+connectionname+'.csv'
                df = metrics.loadMetricsDataframe(filename_component)
                if df is None:
                    continue
                df.columns=[connectionname]
                if df_all is None:
                    df_all = df
                else:
                    # produces suffixes because of duplicate columns 
                    df_all = df_all.merge(df, how='outer', left_index=True,right_index=True)
            #filename = self.benchmarker.path+'/query_loading_metric_'+str(metric)+'.csv'
            metrics.saveMetricsDataframe(filename, df_all)
        if df_all is None:
            return pd.DataFrame()
        # remove connection delay (metrics are collected, but nothing happens here)
        #query = tools.query(self.benchmarker.queries[numQuery-1])
        #df_all = df_all.iloc[int(query.delay_connect):]
        #print(df_all)
        # remove extend
        #for c, connection in self.benchmarker.dbms.items():
        #    add_interval = int(connection.connectiondata['monitoring']['grafanaextend'])
        #    #print(add_interval)
        #    #print(c)
        #    #print(df_all[c])
        #    #df_all[c] = list(df_all[c])[add_interval:-add_interval].extend([0]*(2*add_interval))
        # take last extend value
        #df_all = df_all.iloc[add_interval:-add_interval]
        #print(df_all)
        #print(df_all)
        return df_all.T
    def dfHardwareMetricsBenchmarking(self, metric):
        """
        Monitoring metric of the SUT during benchmarking, see dfHardwareMetricsComponentOriginal().

        :param metric: Name of the metric
        :return: DataFrame, one row per connection, one column per second
        """
        return self.dfHardwareMetricsComponentOriginal(metric, component="benchmarking")
    def dfHardwareMetricsComponent(self, metric, component="benchmarking"):
        """
        Monitoring metric of a component for all connections, by their current names.

        Like dfHardwareMetricsComponentOriginal(), but the files per connection are named after the connection.

        :param metric: Name of the metric
        :param component: Name of the component, e.g. ``benchmarking``
        :return: DataFrame, one row per connection, one column per second; empty if there are no files
        """
        filename = f"{self.benchmarker.path}/query_{component}_metric_{metric}.csv"
        if os.path.isfile(filename) and not self.benchmarker.overwrite:
            df_all = metrics.loadMetricsDataframe(filename)
        else:
            df_all = None
        if df_all is None:
            dbms_filter = self.benchmarker.dbms.keys()#self.benchmarker.protocol['query'][str(numQuery)]["starts"].keys()
            for c in dbms_filter:
                connectionname = c
                #print(connectionname, df_all)
                filename_component = f"{self.benchmarker.path}/query_{component}_metric_{metric}_{connectionname}.csv"
                df = metrics.loadMetricsDataframe(filename_component)
                if df is None:
                    continue
                df.columns=[connectionname]
                if df_all is None:
                    df_all = df
                else:
                    df_all = df_all.merge(df, how='outer', left_index=True,right_index=True)
            metrics.saveMetricsDataframe(filename, df_all)
        if df_all is None:
            return pd.DataFrame()
        return df_all.T

def clean_dataframe(dataframe):
    """
    Moves the values of each row behind its leading zeros to the start and replaces 0 by NaN, e.g. for GPU
    utilization. Uses ``Series.append()``, which pandas 2 removed, so it raises AttributeError. Not used in the package.

    :param dataframe: DataFrame, one row per connection
    :return: DataFrame
    """
    # helps evaluating GPU util
    # removes leading zeros in each row
    # shifts values > 0 to the beginning
    # appends nan to keep numbers of columns the same
    # replaces all 0 by nan
    #print(dataframe)
    for rows in range(len(dataframe.index)):
        s = dataframe.iloc[rows]
        for i,j in s.items():
            if j > 0:
                break
        #print("{}: remove {} leading zero values".format(dataframe.index[rows], i))
        t = s[i:]
        s = t.append(pd.Series([nan for x in range(i)]))
        s = s.reset_index(drop=True)
        dataframe.iloc[rows] = s
    return dataframe.replace(0, nan)
