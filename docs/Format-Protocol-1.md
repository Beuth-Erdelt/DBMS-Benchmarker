# Format of the Result Folder

This page describes format 1 of the files with the configuration and the measurements of an experiment.
It is the format with `"format_version": 1` in `protocol.json`.
The evaluation has its own number, see [Format of the Evaluation](Format-Evaluation-1.html).

## Format Number

* `format_version` is an integer and does not depend on the version of DBMS-Benchmarker.
* It is increased only if earlier versions cannot read the files correctly any more, not if a file or field is added. What is added to format 1 is marked with the version of DBMS-Benchmarker.
* Each number has a page of its own, which stays when a new number is introduced.
* A file with a number that is newer than known is not read: there is an error.
* A `protocol.json` without `format_version` is from a version before 0.24.0. It is read as well as possible, without a promise. Its config files may be Python literals, and before 0.21.0 `protocol.json` holds the rows of the result sets itself. Result sets stored as pickle files are not read.
* Continuing or merging an experiment writes `protocol.json` in the current format.

## Files

`<n>` is the number of a query, starting at 1.

| File | Content |
|---|---|
| `connections.config` | the connections as JSON, see [Connection File](Options.html#connection-file); a run adds information about the DBMS and the JDBC driver |
| `queries.config` | the queries as JSON, see [Query File](Options.html#query-file) |
| `protocol.json` | what happened during the run, see [below](#protocol-json) |
| `query_<n>_<timer>.csv` | the times in ms, one column per connection, one row per run; `<timer>` is `connection`, `execution` or `datatransfer` |
| `query_<n>_metric_<metric>_<connection>.csv` | a hardware metric during a query at a connection, if metrics are collected, see [Monitoring](Options.html#monitoring) |
| `query_<n>_metric_<metric>.csv` | the same for all connections, one column per connection |
| `query_<component>_metric_<metric>_<connection>.csv`, `query_<component>_metric_<metric>.csv` | the same for a phase or component, for example `loading` or `stream` |
| `monitoring_gaps.jsonl` | the metrics that could not be fetched, only if there are any, see [below](#monitoring-gaps-jsonl); since 0.24.0 |
| `query_<n>_datastorage.parquet` | the result sets the connections are compared with |
| `query_<n>_resultsets_<connection>.parquet` | the result sets of a connection that differ |
| `query_<n>_resultset_<connection>.parquet`, `.csv` | the result set of the first run, if `store` asks for it, see [Results and Comparison](Options.html#results-and-comparison) |
| `query_<n>_resultset_complete_<connection>.parquet` | the result sets of all runs, in subfolders only, for the comparison when they are merged |
| `<subfolder>/` | partial results in the same format, see [Subfolders](Options.html#subfolders) |

Other programs may add files. Bexhoma adds, for example, `experiments.config`, `<connection>.config` and log files.

## protocol.json

| Field | Content |
|---|---|
| `format_version` | number of the format |
| `query` | per number of a query, as text: see below |
| `total` | per connection: see below |
| `ordering` | the numbers of the queries in the order they were run: a list, or one per stream or subfolder |
| `connection` | not used, empty |

Fields of a query:

| Field | Content |
|---|---|
| `errors`, `warnings` | per connection: the message, empty if there is none |
| `durations` | per connection: time for all runs in ms |
| `duration` | time for all connections in ms |
| `starts`, `ends` | per connection: begin and end |
| `start`, `end` | begin and end of the query for all connections |
| `parameter` | the parameters of a randomized query, one entry per run with its number `numRun`, starting at 0 |
| `runs` | for a sequence of queries ([Query List](Options.html#query-list)): per run, the number of the parameter set its query uses, starting at 0; otherwise empty |
| `sizes` | per connection: size of the received result sets in bytes |
| `dataStorage` | name of the file with the result sets the connections are compared with, or an empty list |
| `resultSets` | per connection: name of the file with its differing result sets, or an empty list |
| `explain` | per connection: the query plan, if `--store-explain` is set |
| `maxTime` | per connection that reached `maxTime`: see [Time Limits](Options.html#time-limits) |

Fields of a connection in `total`:

| Field | Content |
|---|---|
| `time_start`, `time_end` | begin and end of the benchmark in seconds since 1970 |
| `dbmsbenchmarker_version` | version of DBMS-Benchmarker that measured. For information, it does not tell the format |
| `reconnects` | reconnects after a broken connection, if any: see [Broken Connections](Options.html#broken-connections) |

## Result Set Files

A Parquet file of result sets holds one row per row of a result set: the column `run` (number of the run, from 0) and the values in the columns `c0`, `c1`, ... by position.
Its schema metadata `dbmsbenchmarker` (JSON) has the titles per run (`null` for a run without result set) and the numbers of the columns stored as text: a column of mixed or nested types is stored as text, the others keep their type.
`dbmsbenchmarker.resultsets.read_result_sets()` reads such a file as a list per run, the titles first.

## monitoring_gaps.jsonl

Each line is a JSON object about a metric of a connection during a query or a phase.
Lines are only added: for the same `query`, `connection` and `metric`, the last line counts.

| Field | Content |
|---|---|
| `query` | the number of the query or the name of the phase, for example `loading`, as in the name of the metric file; a text |
| `connection` | name of the connection |
| `metric` | name of the metric, as in the name of the metric file |
| `title` | title of the metric |
| `status` | `missing`, `failed` or `complete`, see below |
| `promql` | the query sent to Prometheus |
| `time_start`, `time_end` | begin and end of the query or phase, Unix time in seconds, without `shift` and `extend` of the [Monitoring](Options.html#monitoring) |
| `error` | for `failed`: the error message or what Prometheus answered, at most 500 characters; otherwise empty |

Values of `status`:

* `missing`: Prometheus answered, but without any value for the whole time or, if it is longer than 9000 seconds, for one of the parts it is fetched in. The metric file exists and is empty at these seconds.
* `failed`: a request failed. There is no metric file, and the metric is fetched again next time.
* `complete`: the metric had a gap before and has been fetched since.

If only some seconds have no value, for example because a container restarts, this is not recorded here. They are empty in the metric file.
