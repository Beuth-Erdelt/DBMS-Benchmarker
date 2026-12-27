# Dashboard

The dashboard helps in interactive evaluation of experiment results.

<p align="center">
<img src="https://raw.githubusercontent.com/Beuth-Erdelt/DBMS-Benchmarker/master/docs/dashboard.png" width="960">
</p>

## Start

The dashboard needs the extra `dashboard` of the package: `pip install "dbmsbenchmarker[dashboard]"`.

The dashboard is started using a Python script:

`python dashboard.py -h`

```
usage: dashboard.py [-h] [-r RESULT_FOLDER] [-a] [-u USER] [-p PASSWORD] [-d] [--host HOST]

Dashboard for interactive inspection of dbmsbenchmarker results.

options:
  -h, --help            show this help message and exit
  -r RESULT_FOLDER, --result-folder RESULT_FOLDER
                        Folder storing benchmark result files.
  -a, --anonymize       Anonymize all dbms.
  -u USER, --user USER  User name for auth protected access.
  -p PASSWORD, --password PASSWORD
                        Password for auth protected access.
  -d, --debug           Show debug information. Only with a loopback --host, since the debugger runs code sent by the browser.
  --host HOST           Interface to listen on. Default 127.0.0.1 (this machine only); 0.0.0.0 for all interfaces, e.g. in a container.
```

Options:
* `--result-folder`: Path of a local folder containing result folders. This parameter is the same as for `benchmark.py`
* `--anonymize`: If this flag is set, all DBMS are anonymized following the parameters in their [configuration](Options.html#connection-file). Without an alias they are called DBMS A, DBMS B, ... per experiment. The info windows replace the names of connections and docker images and hide what tells the DBMS otherwise (version, docker image, arguments and parameters of the DBMS, SQL per DBMS, init script).
* `--user`, `--password`: The dashboard asks for this user name and password.
* `--host`: The dashboard listens on `127.0.0.1` and is reachable from this machine only. With `--host 0.0.0.0` it is reachable from other machines, e.g. in a container; without `--user` and `--password`, everyone who can reach it sees the results, and the dashboard warns about that. `--debug` is refused with a host other than a loopback address, since the debugger runs code that the browser sends.

When you start the dashboard it is available at `localhost:8050` (port from the environment variable `PORT`).

### Select Experiment

You will be shown a list of experiments available at the path you have provided.
Select one experiment.
Optionally you can activate to have some default panels that will be included at start.

Browser sessions can look at different experiments at the same time.
The dashboard keeps the five experiments used last in memory.
An experiment that has been evaluated again since then is read again.

The list is read when the dashboard starts.
`Reload` reads the result folder again, so new experiments appear without a restart.
Select an experiment afterwards.

## Concept

The dashboard analyzes the data in [three dimensions](Concept.html#evaluation) using various [aggregation functions](Concept.html#aggregation-functions):
<p align="center">
<img src="https://raw.githubusercontent.com/Beuth-Erdelt/DBMS-Benchmarker/master/docs/Evaluation-Cubes.png">
</p>

### Data

The cells of the runtime cube contain timer (connection, execution, data transfer, run and session) and derived metrics (latencies, throughput).
The cells of the monitoring cube contain hardware metrics.

### Graph Panels

The dashboard is organized into 12 columns and several rows depending on the screen size.
For a single graph panel you can
* change width (number of columns)
* change height (number of rows)
* change ordering on the dashboard
* activate settings
* download underlying data as csv.

#### Graph Types

Available types of display are

* Line Plot
* Boxplot
* Histogramm
* Bar Chart
* Heatmap
* Table of Measures
* Table of Statistics

These can be applied to sliced / diced / aggregated data of the cubes.

There are also some preset graphs

* Heatmap of Errors
* Heatmap of Warnings
* Heatmap Result Set Size
* Heatmap Total Time
* Heatmap Latency Run
* Heatmap Throughput Run
* Heatmap Timer Run Factor
* Bar Chart Run drill-down
* Bar Chart Ingestion Time
* Line Chart [Monitoring Stream](#monitoring-stream)

#### Monitoring Stream

This preset shows a hardware metric per second over a whole phase of the experiment, from its first to its last second.
In the settings you select the

* **Phase**: `benchmarking` and `loading` are the DBMS in these phases, `benchmarker`, `loader` and `datagenerator` are the components that drive it.
  Some DBMS have further components, e.g. `workerbenchmarking`
* **Name**: the metric. Metrics without a value in the phase are marked and cannot be selected
* **Color by**: a property that groups the connections

Please note

* The metrics are measured per DBMS. Parallel clients of the same DBMS (connections with the same `orig_name`) share a line
* Counters, e.g. network traffic, are shown as the increase since the start of the phase. A drop of a counter, e.g. at a restart of the DBMS, does not count
* A second without a value is a gap in the line
* The files `query_<phase>_metric_<name>.csv` in the result folder contain the data
* With `--anonymize`, components and metrics that belong to a certain DBMS are not available


## Menu

The menu allows you to

* open the [filtering](#filter) panel
* open the [favorites](#favorites) panel
* [select](#select-experiment) (change to) an experiment
* see details about the current experiment
* activate all panels on the current dashboard
* close all active panels on the current dashboard
* add a [graph](#graph-panels) (panel)
* open the [settings](#settings) panel

## Favorites

The favorites menu allows you to

* load a dashboard
* append a list of panels to the current dashboard
* save the current list of panels as a favorite
* download a favorite
* upload a favorite

## Settings

<p align="center">
<img align="right" src="https://raw.githubusercontent.com/Beuth-Erdelt/DBMS-Benchmarker/master/docs/dashboard-settings.png">
</p>

In the settings panel you can select the

* [Kind of measure](#data) you want to inspect (kind, name)
* [Type](#graph-panels) of plot (graph type, x-axis, annotate)
* **Color by**: a property that groups the connections, e.g. DBMS or node.
  In a bar chart with the connections on the x-axis, the bars have the color of their group; several queries of a connection are shown from strong to pale
* **Sort**: order of the bars of a bar chart
* [Aggregation functions](Concept.html#aggregation-functions).
  The order of aggregation is
  1. Query (run dimension)
  1. Total (query dimension)
  1. Connection (configuration dimension)  
  Aggregation in the connection dimension can be drilled-down (color by)
* a **number of warmup runs** and a **number of cooldown runs**  
This means the first n runs resp. the last n runs are ignored in evaluation.  
**Note** this is only reliable for non-parallel connections.

## Filter

In the filter panel you can

* filter
  * one or more connections (configurations) using
    * a checkbox list of single connections
    * property filters
      * DBMS
      * Cluster node
      * Number of clients
      * CPU
      * GPU
  * single queries
* receive details about
  * the connections (configurations)
    * [Configuration](Options.html#connection-file)
    * DBMS
    * Resources
  * and the queries like
    * [Configuration](Options.html#query-file)
    * Number of runs
    * Result sets 

<p align="center">
<img align="right" src="https://raw.githubusercontent.com/Beuth-Erdelt/DBMS-Benchmarker/master/docs/dashboard-filter.png">
</p>
