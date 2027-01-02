# Migration Guide

Version 0.24.0 has a new Python interface: the classes `Inspector`, `Experiment` and `Benchmarker`. The command `dbmsbenchmarker` has [new subcommands and options](#commands).
The former classes `inspector.inspector` and `benchmarker.benchmarker` still work next to them, but they will be removed in version 1.0.
This page shows how to replace them.

The new classes do not have the old names, so an old call fails at once.
Result folders do not have to be converted, see [Result Folders](#result-folders).

## Example

Before:

```python
from dbmsbenchmarker import inspector

evaluate = inspector.inspector('./results')
evaluate.load_experiment('1730998769')
measures, statistics = evaluate.get_measures_and_statistics(1, type='latency', name='run', dbms_filter=['PostgreSQL-1'])
```

Now:

```python
from dbmsbenchmarker import Inspector

experiment = Inspector('./results').load('1730998769')
measures = experiment.measures(1, name='run', connections=['PostgreSQL-1'])
statistics = experiment.statistics(1, name='run', connections=['PostgreSQL-1'])
```

More examples are on the pages [Inspector](Inspection.html) and [Running from Python](Running-from-Python.html).

## What Is Different

Check these points even if the code runs without an error:

* **Runs are counted from 1**, as queries are: in arguments, in the columns of `measures()` and in the rows of `parameters()`. Before, they were counted from 0.
* **Relative values are factors**, not percentages: 1.0 is the value they are compared with.
* **Lists of queries hold the numbers of the queries.** `get_experiment_queries_successful` and `get_survey_successful` counted from 0.
* **Result sets that are not known** have the size NaN, not 0.
* **The rows of `statistics()` are sorted by the factor**, as before, but those of `query_statistics()` have the order of the experiment. Select a row by the name of the connection, not by its position.
* **`monitoring()` has one column per connection** and one row per second. The five methods per component, such as `get_loading_metrics`, had one row per connection.
* **Surveys hold connections only.** `monitoring_means()` and `host_data()` do not add rows with statistics across the connections.

These lead to an error or need other code:

* An unknown query, connection, timer, metric or kind raises an `ArgumentError`. Before, some methods returned `None`. If there is no data, the table is empty, never `None`.
* All connections are `connections=None`, not an empty list.
* Errors, warnings and plans are tables with one row per message. Before, they were texts or dicts per query.
* An `Experiment` is an object of its own. Loading another experiment does not change it.
* Anonymized names hold for the whole `Inspector`, and also for arguments: `Inspector(path, anonymize=True)`.

## Inspector

`evaluate` is an object of the former class, `folder` is an `Inspector`, and `experiment` is an `Experiment`.

| `evaluate.` | New |
|---|---|
| `list_experiments` | `folder.experiments` |
| `get_experiments_preview` | `folder.overview()` |
| `load_experiment` | `folder.load(code)`, it returns an `Experiment` |
| `load_experiment` with `load=False` | `folder.load(code, recompute=True)` |
| `load_experiment` with `load=False, store=True` | `folder.load(code, recompute=True, store=True)` |

### Connections and Preparation

| `evaluate.` | `experiment.` |
|---|---|
| `get_experiment_workload_properties` | `workload` |
| `get_experiment_connection_properties` | `connections`, a dict by name |
| `get_experiment_query_properties` | `queries`, a dict from the number (an integer) to the configuration |
| `get_experiment_list_connections` | `connections`, use `sorted(experiment.connections)` for the former order |
| `get_experiment_list_queries` | `queries`, use `list(experiment.queries)` for the numbers only |
| `get_experiment_list_connections_by_dbms` | `group_connections('dbms')` |
| `get_experiment_list_connections_by_script` | `group_connections('script')` |
| `get_experiment_list_connections_by_node` | `group_connections('node')` |
| `get_experiment_list_connections_by_connectionmanagement` | `group_connections('connectionmanagement', key)` |
| `get_experiment_list_connections_by_parameter` | `group_connections('parameter', key)` |
| `get_experiment_list_connections_by_hostsystem` | `group_connections('hostsystem', key)` |
| `get_experiment_list_connections_by_hostsystem_resource_requests` | `group_connections('resource_requests', key)` |
| `get_experiment_list_connections_by_hostsystem_resource_limits` | `group_connections('resource_limits', key)` |
| `get_experiment_list_dbms`, `get_experiment_list_nodes` | the keys of `group_connections('dbms')` and `group_connections('node')` |
| `get_experiment_list_connection_colors` | `connection_colors(groups)` |
| `get_experiment_workflow` | `workflow()` |
| `get_experiment_initscript` | `init_script(connection)` |
| `benchmarks.dbms[connection].connectiondata` | `connection_config(connection)` |
| `benchmarks.protocol` | `protocol` |

If only some connections have a property, the others are in the group `''` now. Before, they were missing.

### Times and Statistics

| `evaluate.` | `experiment.` |
|---|---|
| `get_measures_and_statistics` | `measures(...)` and `statistics(...)` |
| `get_aggregated_query_statistics` | `query_statistics(...)` |
| `get_aggregated_experiment_statistics` | `experiment_statistics(...)`, the column is called `total_time_run` instead of `total_timer_run` |
| `get_aggregated_by_connection` | `aggregate_connections(dataframe, groups, statistic)` |
| `get_total_times` | `total_times()` |
| `get_total_times_normalized` | `total_times(relative_to='sum')`, factors instead of percent |
| `get_total_times_relative` | `total_times(relative_to='mean')`, factors instead of percent |
| `get_experiment_queries_successful`, `get_survey_successful` | `successful_queries(timer)`, from 1 instead of 0 |
| `get_timer`, `get_lat` | `measures(query, name=timer)` |
| `get_tp` | `measures(query, kind='throughput')` |
| `get_hardware_metrics` | `measures(query, kind='monitoring', name=metric)`, without the extension of the monitoring interval |
| `get_total_lat` | `query_statistics('Mean')`, in ms instead of seconds |
| `get_total_throughput` | `query_statistics('Mean', kind='throughput')` |
| `get_total_timer_factors` | `query_statistics('factor', name=timer)`, not rounded |
| `get_survey_arithmetic` | `experiment_statistics('Mean', 'Mean', name=timer)` |
| `get_survey_geometrics` | `experiment_statistics('factor', 'Geo', name=timer)`, not rounded |

`query_statistics()`, `experiment_statistics()` and `total_times()` contain only queries that all connections ran successfully.
All measured times in one table are new: `times()`.

### Queries and Result Sets

| `evaluate.` | `experiment.` |
|---|---|
| `get_error`, `get_total_errors` | `errors()`, a table with the columns `query`, `connection` and `message` |
| `get_warning`, `get_total_warnings` | `warnings()`, a table like that of `errors()` |
| `get_explain` | `plans()`, a table with the columns `query`, `connection` and `plan` |
| `get_querystring` | `query_text(query, connection, run)` |
| `get_parameter_df` | `parameters(query)`, without the column `numRun`: the rows are the runs |
| `get_datastorage_list`, `get_datastorage_df` | `reference_result_set(query, run)` |
| `get_resultset_dict`, `get_resultset_df` | `result_set(query, connection, run)` |
| `get_received_sizes`, `get_total_resultsize` | `result_set_sizes()` |
| `get_total_resultsize_normalized` | `result_set_sizes(relative_to='min')` |

### Monitoring and Host

| `evaluate.` | `experiment.` |
|---|---|
| `get_monitoring_metric` | `monitoring(metric, component)` |
| `get_monitoring_components` | `monitoring_components()` |
| `get_loading_metrics` | `monitoring(metric, 'loading')` |
| `get_streaming_metrics` | `monitoring(metric, 'benchmarking')` |
| `get_loader_metrics` | `monitoring(metric, 'loader')` |
| `get_benchmarker_metrics` | `monitoring(metric, 'benchmarker')` |
| `get_datagenerator_metrics` | `monitoring(metric, 'datagenerator')` |
| `has_monitoring_values` | `monitoring(metric, component)`, and check if it has values |
| `get_survey_monitoring` | `monitoring_means()` |
| `get_survey_hostdata` | `host_data()` |

### Arguments

| Old | New |
|---|---|
| `numQuery` | `query` |
| `numRun`, from 0 | `run`, from 1 |
| `type='timer'`, `type='latency'` | `kind='time'`, the default |
| `type='throughput'`, `type='monitoring'` | `kind='throughput'`, `kind='monitoring'` |
| `dbms_filter` | `connections` |
| `property` | `key` |
| `list_connections` | `groups` |
| `timername` | `timer` |
| `query_aggregate` | `statistic` in `query_statistics()`, `query_statistic` in `experiment_statistics()` |
| `total_aggregate` | `total_statistic` |
| `connection_aggregate` | `statistic` |
| `query_filter` | removed, it had no effect |
| `anonymize` of single methods | removed, set it for the `Inspector` |

`warmup`, `cooldown`, `factor_base` and `name` are not changed, and neither are the names of the statistics, such as `Mean` or `Std Dev`.

### Methods Without Replacement

| `evaluate.` | Instead |
|---|---|
| `get_measures_and_statistics_merged` | put the measures of the connections with the same `orig_name` of `connection_config()` together |
| `get_total_queuesize` | the product of mean throughput and mean latency in seconds, divided by the number of parallel clients |
| `get_survey_ranking` | rank the values of `query_statistics()` with pandas |
| `get_datastorage_size`, `get_number_of_measures`, `dfCleanMonitoring` | internal helpers |
| `measures_reset_zero`, `measures_rolling_difference`, `measures_smoothing`, `plot_measures` | use pandas and a plotting library |
| `anonymize_dbms` | not necessary, all tables have the anonymized names |

## Benchmarker

Before:

```python
from dbmsbenchmarker import benchmarker, parameter

parameter.defaultParameters = {'SF': '10'}
dbms = benchmarker.benchmarker(result_path='./results', numProcesses=8)
dbms.getConfig('./config')
dbms.runBenchmarks()
```

Now:

```python
from dbmsbenchmarker import Benchmarker

benchmarker = Benchmarker('./results', num_processes=8, default_parameters={'SF': '10'})
benchmarker.load_config('./config')
experiment = benchmarker.run()
```

| Old | New |
|---|---|
| `getConfig` | `load_config(config_folder, connection_file, query_file)` |
| `runBenchmarks` | `run()`, it also evaluates the results and returns an `Experiment` |
| `continueBenchmarks` | `run(resume=True)` |
| `continueBenchmarks` with `overwrite=True` | `run()` |
| `readBenchmarks` | not necessary, load the experiment with `Inspector` |
| methods for reading, such as `getError` or `getResultSetDF` | the methods of `Experiment` |
| `addConnection` | `add_connection(connection)` |
| `generateAllParameters`, `store_connectiondata`, `store_querydata` and writing the protocol | `prepare()` |
| `dbms`, `queryconfig` | `connections`, `queries` and `workload` |
| `benchmarker.OutputOptions` | `OutputOptions`, imported from `dbmsbenchmarker` |

These arguments of the constructor have other names:

| Old | New |
|---|---|
| `fixedQuery` | `query` |
| `fixedConnection` | `connection` |
| `fixedAlias` | `connection_alias` |
| `numProcesses` | `num_processes` |
| `numStreams` | `num_streams` |

All arguments except `result_path` are given by keyword.

### Default Parameters

The parameters of a workload, such as the scale factor, belong to an experiment and not to the whole process:

| | Old | New |
|---|---|---|
| set | `parameter.defaultParameters = {'SF': '10'}` | `Benchmarker(result_path, default_parameters={'SF': '10'})` |
| read | `parameter.defaultParameters['SF']` | `experiment.workload['defaultParameters']['SF']` |

If a program still assigns `parameter.defaultParameters`, `load_config()` of the new class raises a `ConfigurationError`. Otherwise the queries would run with other values, and nobody would notice.

## Functions for Files

These functions are imported from `dbmsbenchmarker`:

| Old | New |
|---|---|
| `tools.parse_config` | `parse_config(text)` |
| `tools.config_to_text` | `config_to_text(config)` |
| `monitor.metrics.loadMetricsDataframe` | `read_metrics(filename)`. A missing file raises a `FileNotFoundError`, the old function returned `None` |
| `monitor.metrics.saveMetricsDataframe` | `write_metrics(filename, dataframe)`. It needs a DataFrame, the old function ignored `None` |
| `resultsets.read_result_sets` | `read_result_sets(filename)` |

## Commands

There is one command `dbmsbenchmarker`. The page [Commands](Commands.html) describes it.
The installed command changes with version 0.24.0. The other commands and the scripts in the repository still work with their former options, but they will be removed in version 1.0:

| Old | New |
|---|---|
| `dbmsbenchmarker run`, `benchmark.py run` | `dbmsbenchmarker run` |
| `dbmsbenchmarker continue`, `benchmark.py continue` | `dbmsbenchmarker run --resume` |
| `dbmsbenchmarker read`, `benchmark.py read` | `dbmsbenchmarker read` |
| `dbmsdashboard`, `dashboard.py` | `dbmsbenchmarker dashboard` |
| `dbmsinspect`, `inspect.resultsets.py`, `evaluate.py -d resultsets` | `dbmsbenchmarker inspect result-sets` |
| `evaluate.py resultsets` | `dbmsbenchmarker inspect result-sets --full` |
| `evaluate.py errors`, `evaluate.py warnings`, `evaluate.py query` | `dbmsbenchmarker inspect errors`, `dbmsbenchmarker inspect warnings`, `dbmsbenchmarker inspect query` |
| `merge.py` | `dbmsbenchmarker merge` |
| `metrics.py` | `dbmsbenchmarker metrics fetch` |
| `metrics.evaluation.py` | `dbmsbenchmarker metrics combine` |

Example:

```bash
# before
dbmsbenchmarker continue -r ~/benchmarks/1730998769 -e yes -pn 5
# now
dbmsbenchmarker run --resume -r ~/benchmarks -e 1730998769 --evaluation yes --num-runs 5
```

Check these points:

* **`-r` is the folder of all experiments** and `-e` the code of the experiment. Before, `-r` of `benchmark.py` was the folder of the experiment itself. If `-r` is an experiment, there is an error.
* **`-e` is the experiment**, and `--evaluation` sets the evaluation. `read` writes the full evaluation by default.
* The folder given by `-r` must exist.
* **Runs are counted from 1** by `-n`. Before, `evaluate.py` and `dbmsinspect` counted from 0.
* If an experiment is run again, randomized queries always use the same parameters, unless `--recreate-parameters` is set. Before, `-w query` drew new ones, and the option `-rcp` had no effect.
* An unknown query or connection is an error.

### Options of benchmark.py

| Old | New |
|---|---|
| `-r`, `--result-folder` | `-r` and `-e`, see above |
| `-e`, `--generate-evaluation` | `--evaluation` |
| `-d`, `--debug` | `-d`, `--debug` |
| `-b`, `--batch` | `-b`, `--batch` |
| `-q`, `--query` | `-q`, `--query`, not for `read` |
| `-c`, `--connection` | `-c`, `--connection`, not for `read` |
| `-f`, `--config-folder` | `-f`, `--config-folder` |
| `-w`, `--working` | `-w`, `--working` |
| `-s`, `--seed` | `-s`, `--seed` |
| `-p`, `--numProcesses` | `-p`, `--num-processes` |
| `-pn`, `--num-run` | `--num-runs` |
| `-pp`, `--parallel-processes` | `--parallel-processes` |
| `-rcp`, `--recreate-parameter` | `--recreate-parameters`, without a value |
| `-ssh`, `--stream-shuffle` | `--stream-shuffle`, without a value |
| `-sid`, `--stream-id` | `--stream-id` |
| `-qf`, `--query-file` | `--query-file` |
| `-cf`, `--connection-file` | `--connection-file` |
| `-ca`, `--connection-alias` | `--connection-alias` |
| `-cs`, `--copy-subfolder` | `--copy-subfolder` |
| `-sf`, `--subfolder` | `--subfolder` |
| `-ms`, `--max-subfolders` | `--max-subfolders` |
| `-sl`, `--sleep` | `--sleep` |
| `-st`, `--start-time` | `--start-time` |
| `-sd`, `--store-data` | `--store-data` |
| `-dd`, `--discard-data` | `--discard-data` |
| `-m`, `--metrics` | `--metrics` |
| `-mps`, `--metrics-per-stream` | `--metrics-per-stream` |
| `-scm`, `--skip-component-metrics` | `--skip-component-metrics` |
| `-vq`, `--verbose-queries` | `--verbose-queries` |
| `-vs`, `--verbose-statistics` | `--verbose-statistics` |
| `-vr`, `--verbose-results` | `--verbose-results` |
| `-vp`, `--verbose-process` | `--verbose-process` |
| `-vn`, `--verbose-none` | `--verbose-none` |
| `-ve`, `--verbose-explain` | `--verbose-explain` |
| `-se`, `--store-explain` | `--store-explain` |
| `-wln`, `--workload-name` | `--workload-name` |
| `-wli`, `--workload-intro` | `--workload-intro` |
| `-fixdb`, `--fix-database` | `--fix-database` |
| `-fixs`, `--fix-schema` | `--fix-schema` |
| `-rw`, `--reconnect-wait` | `--reconnect-wait` |

### Options of the Other Commands

| Command | Old | New |
|---|---|---|
| `dbmsinspect` | `-c`, `--code` | `-e`, `--experiment` |
| `dbmsinspect` | `-cn`, `--connection` | `-c`, `--connection` |
| `dbmsinspect` | `-cw`, `--compare-with` | `--compare-with` |
| `dbmsinspect`, `evaluate.py` | `-n`, `--num-run`, from 0 | `-n`, `--run`, from 1 |
| `dbmsinspect`, `evaluate.py` | `-rt`, `--remove-titles` | `--remove-titles` |
| `evaluate.py` | `-d`, `--diff` | the default of `inspect result-sets` |
| `merge.py` | `-c`, `--code` | `-e`, `--experiment` |
| `metrics.py`, `metrics.evaluation.py` | `-e`, `--experiment-code` | `-e`, `--experiment` |
| `metrics.py`, `metrics.evaluation.py` | `-db`, `--debug` | `-d`, `--debug` |
| `metrics.py`, `metrics.evaluation.py` | `-ct`, `--component-type` | `--component-type` |
| `metrics.py` | `-cn`, `--container-name` | `--container` |
| `metrics.py` | `-cf`, `--connection-file` | `--connection-file` |
| `metrics.evaluation.py` | `-cf`, `--connection-file` | removed, had no effect |
| `metrics.py` | `-mt`, `--metrics-type` | `--metrics-type` |
| `metrics.py` | `-com`, `--component` | `--component` |
| `metrics.py` | `-ts`, `--time-start` | `--time-start` |
| `metrics.py` | `-te`, `--time-end` | `--time-end` |
| `metrics.py` | `-mw`, `--max-workers` | `--max-workers` |
| `dbmsdashboard` | `-a`, `--anonymize` | `--anonymize` |
| `dbmsdashboard` | `-u`, `--user` | `--user` |
| `dbmsdashboard` | `-p`, `--password` | `--password` |

Options that are not listed here have not changed.

## Exceptions

The package raises exceptions and does not end the process. All of them are in `dbmsbenchmarker.exceptions` and derive from `BenchmarkerError`:

| Exception | Raised when |
|---|---|
| `ArgumentError` | an argument is not valid, e.g. an unknown query or connection |
| `ConfigurationError` | settings are missing or contradict each other |
| `ConfigFileNotFoundError` | there is no `queries.config` or `connections.config` |
| `EvaluationNotFoundError` | an experiment has not been evaluated yet |
| `ResultFormatError` | a result folder was written by a newer version, in a format this one cannot read |
| `NoFreeSubfolderError` | all subfolders are taken |

The commands turn them into a message and an [exit code](Options.html#exit-code).

## Result Folders

* Experiments of earlier versions can still be loaded. There is a warning that the evaluation has no `format_version`: bug fixes since then can have changed values, so it is better to evaluate them again with `dbmsbenchmarker read -r <folder> -e <code>`.
* What can be read from older folders, and what cannot, is described for the [protocol](Format-Protocol-1.html) and the [evaluation](Format-Evaluation-1.html).
* Loading an experiment does not change its result folder any more. With `recompute=True`, add `store=True` to write the evaluation.

## Dashboard

* Runs are counted from 1, and the column with the names of the connections is called `connection`. This also holds for downloaded tables.
* Favorites can still be used. In an anonymized dashboard, a favorite of an earlier version can highlight other rows in the table of connections; its graphs show the right ones.
