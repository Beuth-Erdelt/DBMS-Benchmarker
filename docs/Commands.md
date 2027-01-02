# Commands

The package installs the command `dbmsbenchmarker`. It has these subcommands:

| Command | Content |
|---|---|
| [`dbmsbenchmarker run`](#run) | Runs benchmarks and stores the results in a result folder. |
| [`dbmsbenchmarker read`](#read) | Evaluates an experiment and prints a report. |
| [`dbmsbenchmarker merge`](#merge) | Merges the partial results in the subfolders of an experiment. |
| [`dbmsbenchmarker metrics fetch`](#metrics-fetch) | Fetches the metrics of a phase from Prometheus, one file per connection and metric. |
| [`dbmsbenchmarker metrics combine`](#metrics-combine) | Combines the metric files of the connections into one file per metric. |
| [`dbmsbenchmarker inspect result-sets`](#inspect-result-sets) | Shows the differences between the result sets of the connections. |
| [`dbmsbenchmarker inspect errors`](#inspect-errors) | Shows the errors of the queries. |
| [`dbmsbenchmarker inspect warnings`](#inspect-warnings) | Shows the warnings of the queries. |
| [`dbmsbenchmarker inspect query`](#inspect-query) | Shows a query as it was sent. |
| [`dbmsbenchmarker dashboard`](#dashboard) | Serves the dashboard; the environment variable PORT sets the port, default is 8050. |

`dbmsbenchmarker <command> -h` shows the options, `dbmsbenchmarker --version` the version.
The commands and options of earlier versions are listed in the [migration guide](Migration.html#commands).

## Common Options

These options have the same meaning in all commands that have them:

| Option | Meaning |
|---|---|
| `-r`, `--result-folder` | folder of all experiments. Each experiment is a subfolder named by its code. Default is the working directory |
| `-e`, `--experiment` | code of an experiment. `run` without it creates a new one, the others take the latest |
| `-c`, `--connection` | name of a connection |
| `-q`, `--query` | number of a query, from 1 |
| `-n`, `--run` | number of a run, from 1 |
| `-d`, `--debug` | show debug output |

Options with one hyphen have one letter and are followed by a space. Options with two hyphens cannot be abbreviated.

The [exit code](Options.html#exit-code) is 0 if the command has finished.

## run

Runs benchmarks and stores the results in a result folder.

Without `-e` it creates a new experiment, named by its code. With the code of an existing experiment it runs its benchmarks again and overwrites the results, or with `--resume` only those that are missing.

```bash
dbmsbenchmarker run -r ~/benchmarks -f ./config --evaluation yes
dbmsbenchmarker run -r ~/benchmarks -e 1730998769 --resume
```

The options are explained on the page [Options](Options.html#command-line-options-and-configuration).

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is a new one |
| `-c`, `--connection NAME` | Name of the only connection to use, default is all |
| `-q`, `--query NUMBER` | Number of the only query to use, from 1, default is all |
| `-d`, `--debug` | Show debug output |
| `--resume` | Run only what is missing in the experiment; otherwise its results are overwritten |
| `-f`, `--config-folder FOLDER` | Folder with the config files, default is the experiment, or the working directory for a new one |
| `--connection-file NAME` | Name of the connection file |
| `--query-file NAME` | Name of the query file |
| `--connection-alias ALIAS` | Alias of the connection given by -c |
| `-w`, `--working query/connection` | Finish one query or one connection after the other, default is connection |
| `-p`, `--num-processes NUMBER` | Number of parallel client processes, a connection can have another setting |
| `--parallel-processes` | The client processes are independent streams, each runs all queries |
| `--num-runs NUMBER` | Number of runs per query |
| `-s`, `--seed SEED` | Random seed |
| `--recreate-parameters` | Draw new parameters for randomized queries, instead of using those of the experiment again |
| `--subfolder NAME` | Store the results in a subfolder of the experiment |
| `--copy-subfolder` | Add a number to the name of the subfolder and of the connection, the first that is free |
| `--max-subfolders NUMBER` | Highest number of a subfolder |
| `--stream-id NUMBER` | Number of this stream, from 1 |
| `--stream-shuffle` | Change the order of the queries, depending on --stream-id |
| `--sleep SECONDS` | Wait before the start |
| `--start-time TIME` | Wait until this time in UTC, as "2027-01-31 12:00:00" |
| `--store-data csv/parquet` | Store the result set of the first run of each query |
| `--discard-data` | Do not fetch any result sets |
| `--evaluation yes/basic/no` | Write an evaluation: yes = with statistics per timer, prints a report; basic = without both, the inspector and the dashboard show the same; default is no |
| `--skip-component-metrics` | Leave out the hardware metrics of the components (loading, stream, ...) in the evaluation |
| `--metrics` | Fetch hardware metrics per query |
| `--metrics-per-stream` | Fetch hardware metrics per stream |
| `-b`, `--batch` | Print reports at the end only, always on with --debug |
| `--verbose-none` | Print as little as possible |
| `--verbose-queries` | Print every query that is sent |
| `--verbose-statistics` | Print statistics of every query |
| `--verbose-results` | Print every result set |
| `--verbose-process` | Print the steps of the workflow |
| `--verbose-explain` | Run the EXPLAIN statements of the connection after each query and print the plans |
| `--store-explain` | Run the EXPLAIN statements after the first run of each query and store the plans in the protocol |
| `--workload-name TEXT` | Name of the workload, replaces that of the query file |
| `--workload-intro TEXT` | Description of the workload, replaces that of the query file |
| `--fix-database NAME` | Replaces DBMSBENCHMARKER_DATABASE in the connection file |
| `--fix-schema NAME` | Replaces DBMSBENCHMARKER_SCHEMA in the connection file |
| `--reconnect-wait SECONDS` | How long to wait for the DBMS when a connection is broken after a failed query; 0 does not reconnect |

## read

Evaluates an experiment and prints a report.

```bash
dbmsbenchmarker read -r ~/benchmarks -e 1730998769
```

It writes the [evaluation](Options.html#generate-evaluation) to the result folder. With `--evaluation no` it writes nothing and prints summaries only.

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is the latest one |
| `-d`, `--debug` | Show debug output |
| `--evaluation yes/basic/no` | Write an evaluation: yes = with statistics per timer, prints a report; basic = without both, the inspector and the dashboard show the same; default is yes |
| `--skip-component-metrics` | Leave out the hardware metrics of the components (loading, stream, ...) in the evaluation |
| `--metrics` | Fetch hardware metrics per query |
| `--metrics-per-stream` | Fetch hardware metrics per stream |
| `-b`, `--batch` | Print reports at the end only, always on with --debug |
| `--verbose-none` | Print as little as possible |

## merge

Merges the partial results in the subfolders of an experiment.

```bash
dbmsbenchmarker merge -r ~/benchmarks -e 1730998769
```

See [Subfolders](Options.html#subfolders). If something cannot be merged, the rest is written, and the exit code is 1.

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is the latest one |
| `-d`, `--debug` | Show debug output |

## metrics fetch

Fetches the metrics of a phase from Prometheus, one file per connection and metric.

```bash
dbmsbenchmarker metrics fetch -r ~/benchmarks -e 1730998769 --component-type loading --time-start 1730998700 --time-end 1730998760
```

It writes the files `query_<component type>_metric_<metric>_<connection>.csv`, see [Monitoring](Options.html#monitoring).

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is the latest one |
| `-c`, `--connection NAME` | Name of the only connection to use, default is all |
| `-d`, `--debug` | Show debug output |
| `-f`, `--config-folder FOLDER` | Folder with the connection file, default is the experiment |
| `--connection-file NAME` | Name of the connection file |
| `--time-start SECONDS` | Begin of the phase, Unix time (required) |
| `--time-end SECONDS` | End of the phase, Unix time (required) |
| `--component-type NAME` | Name of the phase, part of the file names, default is loading |
| `--component NAME` | Fetch only the metrics of this component |
| `--container NAME` | Container to measure, default is that of the DBMS |
| `--metrics-type NAME` | Section of the connection file with the metrics, default is metrics |
| `--max-workers NUMBER` | Number of metrics fetched at the same time, default is 4 |

## metrics combine

Combines the metric files of the connections into one file per metric.

```bash
dbmsbenchmarker metrics combine -r ~/benchmarks -e 1730998769 --component-type loading
```

It writes the files `query_<component type>_metric_<metric>.csv`.

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is the latest one |
| `-d`, `--debug` | Show debug output |
| `--component-type NAME` | Name of the phase, part of the file names, default is loading |

## inspect result-sets

Shows the differences between the result sets of the connections.

```bash
dbmsbenchmarker inspect result-sets -r ~/benchmarks -e 1730998769 -q 4
```

The output is explained at [Compare Result Sets](Inspection.html#compare-result-sets).

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is the latest one |
| `-c`, `--connection NAME` | Name of the only connection to use, default is all |
| `-q`, `--query NUMBER` | Number of the only query to use, from 1, default is all |
| `-n`, `--run NUMBER` | Number of the only run to use, from 1, default is all |
| `-d`, `--debug` | Show debug output |
| `--compare-with NAME` | Connection to compare with, this needs stored result sets; default is the result set the benchmark compared with |
| `--remove-titles` | Ignore the titles |
| `--full` | Show the complete result sets of the connections with warnings instead of the differences |

## inspect errors

Shows the errors of the queries.

```bash
dbmsbenchmarker inspect errors -r ~/benchmarks -e 1730998769
```

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is the latest one |
| `-c`, `--connection NAME` | Name of the only connection to use, default is all |
| `-q`, `--query NUMBER` | Number of the only query to use, from 1, default is all |
| `-d`, `--debug` | Show debug output |

## inspect warnings

Shows the warnings of the queries.

```bash
dbmsbenchmarker inspect warnings -r ~/benchmarks -e 1730998769
```

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is the latest one |
| `-c`, `--connection NAME` | Name of the only connection to use, default is all |
| `-q`, `--query NUMBER` | Number of the only query to use, from 1, default is all |
| `-d`, `--debug` | Show debug output |

## inspect query

Shows a query as it was sent.

```bash
dbmsbenchmarker inspect query -r ~/benchmarks -e 1730998769 -q 1 -c PostgreSQL -n 2
```

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-e`, `--experiment CODE` | Code of the experiment, default is the latest one |
| `-c`, `--connection NAME` | Name of the connection, default is the query without its dialect |
| `-q`, `--query NUMBER` | Number of the query, from 1 (required) |
| `-n`, `--run NUMBER` | Number of the run, from 1, default is 1 |
| `-d`, `--debug` | Show debug output |

## dashboard

Serves the dashboard; the environment variable PORT sets the port, default is 8050.

```bash
dbmsbenchmarker dashboard -r ~/benchmarks
```

It needs the extra `dashboard` of the package, see [Dashboard](Dashboard.html).

| Option | Meaning |
|---|---|
| `-r`, `--result-folder RESULT_FOLDER` | Folder of all experiments, default is the working directory |
| `-d`, `--debug` | Show debug output |
| `--anonymize` | Show anonymized names of the connections |
| `--host HOST` | Interface to listen on, default is 127.0.0.1 (this machine only), 0.0.0.0 is all |
| `--user USER` | User name to protect the dashboard |
| `--password PASSWORD` | Password to protect the dashboard |
