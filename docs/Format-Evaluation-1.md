# Format of the Evaluation

This page describes format 1 of the files an evaluation writes into the result folder.
It is the format with `"format_version": 1` in `evaluation.json`.
The evaluation is computed from the measurements, see [Generate Evaluation](Options.html#generate-evaluation) and [Format of the Result Folder](Format-Protocol-1.html).

## Format Number

* The number has the same rules as that of the [result folder](Format-Protocol-1.html#format-number), but it is counted separately: an old measurement can be evaluated again by a newer version.
* A file with a number that is newer than known is not read: there is an error. The evaluation can be computed again with `dbmsbenchmarker read -r <folder> -e <code>`.
* An `evaluation.json` without `format_version` is from a version before 0.24.0. It is read with a warning: bug fixes since then can have changed values, so it is better to evaluate again.

## Files

| File | Content |
|---|---|
| `evaluation.json` | the evaluation, see [below](#evaluation-json) |
| `evaluation_times.parquet` | the times of all `query_<n>_<timer>.csv` in one table, with the columns `timer`, `query`, `connection`, `run` (from 1) and `ms` |
| `evaluation_hardware.parquet` | the hardware metrics per query in one table, with the columns `query`, `metric`, `connection`, `second` and `value`, if there are such metrics |

## evaluation.json

A missing number is `null`.

| Field | Content |
|---|---|
| `format_version` | number of the format |
| `dbmsbenchmarker_version` | version of DBMS-Benchmarker that evaluated. For information, it does not tell the format |
| `general` | about the experiment |
| `dbms` | per connection |
| `query` | per number of a query, as text |

Fields of `general`:

| Field | Content |
|---|---|
| `now`, `path` | time and folder of the evaluation |
| `code`, `name`, `intro`, `info` | code of the experiment and the texts of the query file |
| `defaultParameters` | parameters of the workload, if any |
| `connectionmanagement`, `reporting` | settings of the query file |
| `files` | names of the Parquet files that belong to this evaluation |
| `results` | not used, empty |
| `loadingmetrics`, `streamingmetrics`, `loadermetrics`, `benchmarkermetrics`, `datageneratormetrics` | averages of hardware metrics per component, if collected (not with `--skip-component-metrics`) |

Fields of a connection in `dbms`:

| Field | Content |
|---|---|
| `name`, `alias`, `docker`, `docker_alias`, `script`, `version`, `info`, `parameter` | properties of the connection |
| `connectionmanagement` | its settings |
| `hostsystem`, `worker` | the host, if known |
| `times` | times for loading and benchmarking in ms, begin and end |
| `prices` | costs, if a price is given |
| `metrics` | latency, throughput and queue size over all queries |
| `hardwaremetrics` | averages of hardware metrics, if collected |

Fields of a query in `query`:

| Field | Content |
|---|---|
| `config`, `title`, `active`, `is_parametrized` | the query |
| `connectionmanagement` | its settings |
| `dbms` | per connection: error, warning, size of the result sets, duration and metrics |
| `start`, `end`, `duration` | begin, end and duration in ms for all connections |
| `storage_size_byte`, `storage_type` | size and kind of the result sets that are compared, if any |
| `benchmarks` | per timer (`connection`, `execution`, `datatransfer`, `run`, `session`): `benchmarks` with the times per connection, and `statistics` (not with `--evaluation basic`) |
| `hardwaremetrics` | per metric: the values per connection (with `--evaluation basic` only in `evaluation_hardware.parquet`) |
