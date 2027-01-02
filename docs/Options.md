# Parameter

## Featured Parameters

The lists of [DBMS](#connection-file) and [queries](#query-file) are given in config files in dict format.

Benchmarks can be [parametrized](#query-file) by

* number of benchmark runs: *Is performance stable across time?*
* number of benchmark runs per connection: *How does reusing a connection affect performance?*
* number of warmup and cooldown runs, if any: *How does (re)establishing a connection affect performance?*
* number of parallel clients: *How do multiple user scenarios affect performance?*
* optional list of timers (currently: connection, execution, data transfer, run and session): *Where does my time go?*
* [sequences](#query-list) of queries: *How does sequencing influence performance?*
* optional [comparison](#results-and-comparison) of result sets: *Do I always receive the same results sets?*

Benchmarks can be [randomized](#randomized-query-file) (optionally with specified [seeds](#random-seed) for reproducible results) to avoid caching side effects and to increase variety of queries by taking samples of arbitrary size from a

* list of elements
* dict of elements (one-to-many relations)
* range of integers
* range of floats
* range of days
* range of (first of) months
* range of (first of) years

This is inspired by [TPC-H](http://www.tpc.org/tpch/) and [TPC-DS](http://www.tpc.org/tpcds/) - Decision Support Benchmarks.

# Options

## Command Line Options and Configuration

How to configure the benchmarker can be illustrated best by looking at the source code of the command line tool `benchmark.py`, which will be described in the following.

`python benchmark.py -h`

```
usage: benchmark.py [-h] [-d] [-b] [-qf QUERY_FILE] [-cf CONNECTION_FILE] [-q QUERY] [-c CONNECTION] [-ca CONNECTION_ALIAS] [-f CONFIG_FOLDER] [-r RESULT_FOLDER]
                    [-e {no,yes,basic}] [-scm] [-w {query,connection}] [-p NUMPROCESSES] [-pp] [-s SEED] [-rcp RECREATE_PARAMETER] [-cs] [-ms MAX_SUBFOLDERS] [-sl SLEEP]
                    [-st START_TIME] [-sf SUBFOLDER] [-sd {None,csv,parquet}] [-dd] [-vq] [-vs] [-vr] [-vp] [-vn] [-ve] [-se] [-pn NUM_RUN] [-m] [-mps] [-sid STREAM_ID]
                    [-ssh STREAM_SHUFFLE] [-wli WORKLOAD_INTRO] [-wln WORKLOAD_NAME] [-fixdb FIX_DATABASE] [-fixs FIX_SCHEMA] [-rw RECONNECT_WAIT]
                    {run,read,continue}

DBMS-Benchmarker is a Python-based application-level blackbox benchmark tool for Database Management Systems (DBMS). It connects to a given list of DBMS (via JDBC) and runs a
given list of parametrized and randomized (SQL) benchmark queries. Evaluations are available via Python interface, in reports and at an interactive multi-dimensional dashboard.

positional arguments:
  {run,read,continue}   run benchmarks and save results, or just read benchmark results from folder, or continue with missing benchmarks only

options:
  -h, --help            show this help message and exit
  -d, --debug           dump debug informations
  -b, --batch           batch mode (more protocol-like output), automatically on for debug mode
  -qf, --query-file QUERY_FILE
                        name of query config file
  -cf, --connection-file CONNECTION_FILE
                        name of connection config file
  -q, --query QUERY     number of query to benchmark
  -c, --connection CONNECTION
                        name of connection to benchmark
  -ca, --connection-alias CONNECTION_ALIAS
                        alias of connection to benchmark
  -f, --config-folder CONFIG_FOLDER
                        folder containing query and connection config files. If set, the names connections.config and queries.config are assumed automatically.
  -r, --result-folder RESULT_FOLDER
                        folder for storing benchmark result files, default is given by timestamp
  -e, --generate-evaluation {no,yes,basic}
                        generate new evaluation file: yes = full evaluation, prints a report; basic = without statistics per timer and without report, the inspector and the
                        dashboard show the same
  -scm, --skip-component-metrics
                        skip collecting per-component (loading/streaming/loader/benchmarker/datagenerator) hardware metric aggregates when generating the evaluation cube; only
                        affects the interactive evaluation notebooks, not the core cube
  -w, --working {query,connection}
                        working per query or connection
  -p, --numProcesses NUMPROCESSES
                        Number of parallel client processes. Global setting, can be overwritten by connection. Default is 1.
  -pp, --parallel-processes
                        if parallel execution should be organized as independent processes
  -s, --seed SEED       random seed
  -rcp, --recreate-parameter RECREATE_PARAMETER
                        recreate parameter for randomized queries
  -cs, --copy-subfolder
                        copy subfolder of result folder
  -ms, --max-subfolders MAX_SUBFOLDERS
                        maximum number of subfolders of result folder
  -sl, --sleep SLEEP    sleep SLEEP seconds before going to work
  -st, --start-time START_TIME
                        sleep until START-TIME before beginning benchmarking
  -sf, --subfolder SUBFOLDER
                        stores results in a SUBFOLDER of the result folder
  -sd, --store-data {None,csv,parquet}
                        store result of first execution of each query
  -dd, --discard-data   result sets of all queries are discarded (not fetched at all)
  -vq, --verbose-queries
                        print every query that is sent
  -vs, --verbose-statistics
                        print statistics about queries that have been sent
  -vr, --verbose-results
                        print result sets of every query that has been sent
  -vp, --verbose-process
                        print infos about the workflow steps
  -vn, --verbose-none   stay completely silent
  -ve, --verbose-explain
                        run and print configured EXPLAIN statements after each benchmark query
  -se, --store-explain  run configured EXPLAIN statements after the first run of each benchmark query and store the result in the protocol
  -pn, --num-run NUM_RUN
                        Parameter: Number of executions per query
  -m, --metrics         collect hardware metrics per query
  -mps, --metrics-per-stream
                        collect hardware metrics per stream
  -sid, --stream-id STREAM_ID
                        id of a stream in parallel execution of streams
  -ssh, --stream-shuffle STREAM_SHUFFLE
                        shuffle query execution based on id of stream
  -wli, --workload-intro WORKLOAD_INTRO
                        meta data: intro text for workload description
  -wln, --workload-name WORKLOAD_NAME
                        meta data: name of workload
  -fixdb, --fix-database FIX_DATABASE
                        replace database template with fixed name
  -fixs, --fix-schema FIX_SCHEMA
                        replace schema template with fixed name
  -rw, --reconnect-wait RECONNECT_WAIT
                        seconds to wait for the DBMS when a connection is broken after a failed query (e.g. the DBMS restarted), then reconnect; 0 does not reconnect
```

### Exit Code

| Exit code | When |
|---|---|
| 0 | the command has finished; failed queries are errors in the protocol and do not change the exit code |
| 0 | there is no free [subfolder](#subfolders) up to `-ms`: a surplus client has nothing to do, it prints a message |
| 1 | options contradict each other or a config file is missing: the message is on stderr, `Error: ...` |
| 1 | any other exception, with its traceback |
| 2 | an option is unknown or has an invalid value |

In Python, `run_cli()` and the classes raise exceptions instead, see the [API reference](api.html).

### Result Folder

This optional argument is the name of a folder.

If this folder contains results, results saved inside can be read or benchmarks saved there can be continued.  
Example: `-r /tmp/dbmsresults/1234/` contains benchmarks of code `1234`.

If this folder does not contain results, a new subfolder is generated.
Its name is set automatically to some number derived from current timestamp.
Results and reports are stored there.
Input files for connections and queries are copied to this folder.  
Example: `-r /tmp/dbmsresults/`, and a subfolder, say `1234`, will be generated containing results.

If this folder does not exist, it is created and becomes the result folder itself, without a subfolder.

Files of a result folder:

* `queries.config`, `connections.config`: the configuration as JSON, see [Config Folder](#config-folder)
* `protocol.json`: per query the errors, warnings, durations, parameters and sizes, per connection the DBMS, the JDBC driver and the version of DBMS-Benchmarker
* `query_<n>_<timer>.csv`: the times of the runs per connection, for the timers `connection`, `execution` and `datatransfer`
* `query_<n>_metric_<metric>_<connection>.csv`: the hardware metrics per query, if they are collected, see [Monitoring](#monitoring)
* `evaluation.json`: the evaluation, see [Evaluations](Evaluations.html)
* `evaluation_times.parquet`: the times of all `query_<n>_<timer>.csv` in one table, with the columns `timer`, `query`, `connection`, `run` (from 1) and `ms`; written with the evaluation
* `evaluation_hardware.parquet`: the hardware metrics per query in one table, with the columns `query`, `metric`, `connection`, `second` and `value`; written with the evaluation if there are such metrics
* `query_<n>_datastorage.parquet`, `query_<n>_resultsets_<connection>.parquet`: the result sets the connections are compared with, and those of a connection that differ; `protocol.json` names them (`dataStorage`, `resultSets`)
* `query_<n>_resultset_<connection>.parquet`, `.csv`: the result set of the first run, if `store` asks for it (see [Results and Comparison](#results-and-comparison))

A Parquet file of result sets holds one row per row of a result set: the column `run` (number of the run, from 0) and the values in the columns `c0`, `c1`, ... by position.
Its schema metadata `dbmsbenchmarker` (JSON) has the titles per run (`null` for a run without result set) and the numbers of the columns stored as text: a column of mixed or nested types is stored as text, the others keep their type.
`dbmsbenchmarker.resultsets.read_result_sets()` reads such a file as a list per run, the titles first.

Reading does not change a result folder: the inspector, the dashboard and the mode `read` write no files.
The mode `read` writes the evaluation if `-e yes` or `-e basic` asks for it.

An existing result folder uses its own config files in all modes (`run`, `continue` and `read`), not those of the working directory:

* Without `-f` and `-cf`, the connections are those of the result folder. A new [subfolder](#subfolders) uses the config files of its result folder.
* With `-f` or `-cf`, the given connections are used. `run` and `continue` also store them in the result folder, in place of its own. If the folder has results of connections that are missing in the given file or have another JDBC URL there, a warning names these connections.
* The queries are always those of the result folder if it has a `queries.config`, since results are mapped to queries by their number. A new subfolder has none yet, so it takes them from `-f` if given.

To use the `connections.config` of the working directory for an existing result folder, name it with `-f .`.


### Config Folder

Name of folder containing query and connection config files.
If set, the names `connections.config` and `queries.config` are assumed automatically.

Both config files may be written as JSON or as a Python literal (a `dict` or `list`, as in the examples below).
In the result folder they are always stored as JSON, with the same file names.


### Monitoring

The parameter `--metrics` can be used to activate fetching metrics from a Prometheus server.
In the `connections.config` we may insert a section per connection about where to fetch these metrics from and which metrics we want to obtain.  

More information about monitoring and metrics can be found here: https://github.com/Beuth-Erdelt/Benchmark-Experiment-Host-Manager/blob/master/docs/Monitoring.md

The parameter `--metrics-per-stream` does the same, but collects the metrics per stream - not per query.
This is useful when queries are very fast.


### Query

This parameter sets reading or running benchmarks to one fixed query.
For `mode=run` this means the fixed query is benchmarked (again), no matter if benchmarks already exist for this query.
For `mode=continue` this means missing benchmarks are performed for this fixed query only.
Queries are numbered starting at 1.


### Connection

This parameter sets running benchmarks to one fixed DBMS (connection).
For `mode=run` this means the fixed DBMS is benchmarked (again), no matter if benchmarks already exist for it.
For `mode=continue` this means missing benchmarks are performed for this fixed DBMS only.
Connections are called by name.


### Generate evaluation

If set to `yes` or `basic`, an evaluation file `evaluation.json` is generated. This is a JSON file containing most of the [evaluations](Evaluations.html).
It can be accessed most easily using the inspection class or the interactive dashboard.

| | `-e yes` | `-e basic` |
|---|---|---|
| times of all runs, latency, throughput, queue size, errors, warnings, sizes, average hardware metrics | yes | yes |
| statistics per timer in `evaluation.json` | yes | no |
| hardware metrics per query | `evaluation.json` and `evaluation_hardware.parquet` | `evaluation_hardware.parquet` |
| report on stdout, with statistics of each query | yes | no |

`basic` is faster.
The inspection class and the dashboard compute statistics from the times, so they show the same with both modes.
Use `yes` for the report, or if you read the statistics from the file yourself.

Both modes also write the measured times to `evaluation_times.parquet`.
The inspection class and the dashboard read them from there, which is faster than reading the CSV files; for a result folder without this file, they read the CSV files.
`evaluation.json` names the Parquet files that belong to it in `general.files`.
After new benchmarks, generate the evaluation again.

The mode `read` also prints summaries of the benchmarks it reads, no matter how `-e` is set.


### Debug

This flag activates output of debug infos.


### Batch

This flag changes the output slightly and should be used for logging if script runs in background.
This also means reports are generated only at the end of processing.
Batch mode is automatically turned on if debug mode is used.


### Verbosity Level

Using the flag `-vq` means each query that is sent is dumped to stdout.
Using the flag `-vr` means each result set that is received is dumped to stdout.
Using the flag `-vp` means more information about the process and connections are dumped to stdout.
Using the flag `-vs` means after each query that has been finished, some statistics are logged.
Using the flag `-vn` means output is reduced to minimum (silent mode): only errors are logged.

stdout carries the measurements of each run, the duration (`DBMSBenchmarker duration: ... [s]`) and the evaluation at the end.
Messages about the steps of the workflow (connecting, benchmarking a query, merging, reading results) are logged to stderr, with the level and the module, for example `INFO:dbmsbenchmarker.tools:Connected to ...`.
The level is INFO, DEBUG with `-d` and ERROR with `-vn`.


### Working Querywise or Connectionswise

This options sets if benchmarks are performed per query (one after the other is completed) or per connection (one after the other is completed).

This means processing `-w query` is
* loop over queries q
  * loop over connections c
    * making n benchmarks for q and c
    * compute statistics
    * save results
    * generate reports  

and processing `-w connection` is
* loop over connections c
  * loop over queries q
    * making n benchmarks for q and c
    * compute statistics
    * save results
    * generate reports

Default is `connection`-wise.


### Client Processes

This tool simulates parallel queries from several clients.
The option `-p` can be used to change the global setting for the number of parallel processes.
Moreover each connection can have a local values for this parameter.
If nothing is specified, the default value 1 is used.
The option `-p` also sets `singleConnection` to False. This is required for parallel clients: with `singleConnection`, the runs are sent one after the other, see [Connection Management](#connection-management).
To circumvent Python's GIL, the module `multiprocessing` is used.
For each combination connection/query, a pool of asynchronous subprocesses is spawned.
The subprocesses connect to the DBMS and send the query.
Note this implies a reconnection and the creation of a JVM.
When all subprocesses are finished, results are joined and dbmsbenchmarker may proceed to the next query.
This helps in evaluating concurrency on a query level.
You can for example compare performance of 15 clients running TPC-H Q8 at the same time.
If you want to evaluate concurrency on stream level with a single connection per client, you should start several dbmsbenchmarker or use the `-pp` option. 

This should be changed in align with the number of runs per query (`-pn`), that is, the number of runs must be higher than the number of clients.
Ideally, the number of runs should be a multiple of the number of parallel clients.


### Client Processes in Parallel Streams

The option `-pp` can be used to let the client processes run independently and in parallel.
Example: `dbmsbenchmarker run -e yes -b -f example/tpc-h -p 2 -pp -s 1234`

This runs two streams of the TPC-H workload in parallel against the same DBMS and with a common random seed of 1234.


### Random Seed
The option `-s` can be used to specify a random `seed`.
This should guarantee reproducible results for randomized queries.
Before parameter generation for query `n` the random seed is set to `seed + n`.
Before shuffling of query execution in stream `n` the random seed is set to `seed + n`.


### Subfolders

If the flag `--copy-subfolder` is set, connection and query configuration will be copied from an existing result folder to a subfolder.
The name of the subfolder can be set via `--subfolder`.
These flags can be used to allow parallel quering of independent dbmsbenchmarker:
Each will write in an own subfolder.
These partial results can be merged using the `merge.py` command line tool.
It compares the result sets of the connections with those of the first one: the titles, and the rows in any order, including how often each row occurs. Numbers are rounded to the `precision` of the query (10 decimals if it has none).
If a subfolder or a result set cannot be merged, `merge.py` writes the rest, logs an error per problem and exits with code 1; the queries concerned get the warning `Missing`.
The normal behaviour is: If we run the same connection twice, the results of the first run will be overwritten.
Since we might query the same connection in these instances, the subfolders will be numbered automatically.
Using `MAX_SUBFOLDERS` we can limit the number of subfolders that are allowed.  
Used together, these flags need a fixed connection (`-c`).
Example: `-r /tmp/dbmsresults/1234/ -cs -sf MySQL -c MySQL` will continue the benchmarks of folder `/tmp/dbmsresults/1234/` by creating a folder `/tmp/dbmsresults/1234/MySQL-1`.
If that folder already exists, `/tmp/dbmsresults/1234/MySQL-2` will be used etc.

This is in particular used by https://github.com/Beuth-Erdelt/Benchmark-Experiment-Host-Manager for jobs of parallel benchmarker.

### Delay Start

The parameter `--sleep` makes DBMSBenchmarker wait the given number of seconds before going to work.
This is handy when we want to wait for other systems (e.g. a DBMS) to startup completely.

The parameter `--start-time` sets a start time in UTC, in the format `YYYY-MM-DD HH:MM:SS` (e.g. `-st "2026-11-30 12:00:00"`).
DBMSBenchmarker will wait until the given time is reached; a time in the past starts at once.
A start time in another format stops the run with an error, so that parallel benchmarkers do not start unsynchronised.

This is in particular used by https://github.com/Beuth-Erdelt/Benchmark-Experiment-Host-Manager for synching jobs of parallel benchmarker.


### Shuffle Queries

The default behaviour is, all queries are run in the order given by the query config file.
The parameter `--stream-shuffle` with a number greater than 0 (`-ssh 1`) shuffles the ordering randomly.
In the query config file can be a section `stream_ordering` that predefines the (changed) ordering based on the number of the current stream (a la TPC).
The number of the current stream can be set via `--stream-id`.
Inside the query templates, `{STREAM}` is replaced by that value.
To run such a query without `--stream-id`, define a default in its `parameter`: `'STREAM': {'type': "list", 'range': [1]}`.


### Tag Results with Metadata

Metadata of a workload is set inside the query config file.
For convenience, you can overwrite some metadata via command line.
`--workload-name` sets the name of the workload.
`--workload-intro` sets some introduction information of the workload.


### Store Result Sets

Metadata of a workload is set inside the query config file.
There is a section, that defines if result sets should be retrieved and what happens after retrieval.
For convenience, you can overwrite via command line, if result sets should be stored on disk locally.
The parameter `--store-data` allows the settings `csv` or `parquet` to activate local storage and to set the format.
The parameter `--discard-data` deactivates all fetching of data.
Queries are only sent. After receiving a success message, result is discarded and not fetched or stored. It cannot be combined with `--store-data`.

### Fixed Database or Schema

The strings `DBMSBENCHMARKER_SCHEMA` and `DBMSBENCHMARKER_DATABASE` as parts of the connection file, e.g. of the url, can be replaced by fixed parameters (`-fixdb` and `-fixs`).
This requires a fixed connection (`-c`) together with `-cs -sf`, or independent processes (`-pp`).



## Query File

Contains the queries to benchmark.
The file may be JSON or a Python literal, see [Config Folder](#config-folder).

Example for `QUERY_FILE`:
```
{
  'name': 'Some simple queries',
  'intro': 'Some describing text about this benchmark test setup',
  'info': 'It runs on a P100 GPU',
  'factor': 'mean',
  'queries':
  [
    {
      'title': "Count all rows in test",
      'query': "SELECT COUNT(*) FROM test",
      'delay': 0,
      'numRun': 10,
    },
  ]
}
```

* `name`: Name of the list of queries
* `intro`: Introductional text for reports
* `info`: Short info about the current experiment
* `factor`: Determines the measure for comparing performances (optional). Can be set to `mean` or `median`. Default is `mean`.
* `query`: SQL query string, or a list of them: these are sent one after the other, and the result is that of the last one
* `title`: Title of the query
* `active`: Use this query in benchmarking (optional, default True)
* `delay`: Number of seconds to wait before each execution statement. This is for throttling. Default is 0.
* `numRun`: Number of runs of this query for benchmarking, including warmup and cooldown
* `numWarmup`, `numCooldown`: Number of first and last runs that are left out of the statistics (optional, default 0)
* `maxTime`: Limit in seconds for all runs of this query together (optional), see [Time Limits](#time-limits). Default is None, i.e. no limit.

Such a query will be executed 10 times and the time of execution will be measured each time.

### Extended Query File

Extended example for `QUERY_FILE`:
```
{
  'name': 'Some simple queries',
  'intro': 'This is an example workload',
  'info': 'It runs on a P100 GPU',
  'connectionmanagement': {
    'timeout': 600,             # in seconds
    'numProcesses': 4,          # number of parallel client processes
    'runsPerConnection': 5,     # number of runs performed before connection is closed
    'singleConnection': False   # if connection should be used for the complete stream
  },
  'queries':
  [
    {
      'title': "Count all rows in test",
      'query': "SELECT COUNT(*) c FROM test",
      'DBMS': {
        'MySQL': "SELECT COUNT(*) AS c FROM test"
      },
      'delay': 1,
      'numRun': 10,
      'connectionmanagement': {
        'timeout': 100,
        'numProcesses': 1,
        'runsPerConnection': None
      },
      'timer':
      {
        'connection':
        {
          'active': True,
          'delay': 0
        },
        'datatransfer':
        {
          'active': True,
          'sorted': True,
          'compare': 'result',
          'store': 'parquet',
          'precision': 4,
        }
      }
    },
  ]
}
```

#### SQL Dialects

The `DBMS` key allows to specify SQL dialects. All connections whose name starts with the key in this dict (ignoring case) will use the specified alternative query. In the example above, for instance a connection 'MySQL-InnoDB' will use the alternative.
Optionally at the definition of the connections an attribute `dialect` can be used. For example MemSQL may use the dialect `MySQL`. It must equal the key, and a match by name takes precedence.

#### Connection Management

The first `connectionmanagement` options set global values valid for all DBMS. This can be overwritten by the settings in the [connection config](#connection-file). The second `connectionmanagement` is fixed valid for this particular query and cannot be overwritten.
  * `timeout`: Limit per run in seconds, see [Time Limits](#time-limits). Default is None, i.e. no limit.
  * `numProcesses`: Number of parallel client processes. Default is 1.
  * `runsPerConnection`: Number of runs performed before connection is closed. Default is None, i.e. no limit.
  * `singleConnection`: This indicates if the connection should be used for the complete stream of queries. Default is True, or False if `-p` is set. Switch this off, if you want to have parallel clients or reconnects during the stream: otherwise `numProcesses` and `runsPerConnection` have no effect.

#### Time Limits

There are two limits, both in seconds. None or 0 means no limit.
  * `timeout` in `connectionmanagement` limits a single run. It is passed to the JDBC driver (setQueryTimeout) for each statement, rounded up to whole seconds. A run that reaches it is an error; the remaining runs are still executed. So a query can take about `numRun` * `timeout`.
  * `maxTime` of a query limits all its runs at one connection together, including warmup runs, delays, the time for connecting (without `singleConnection`) and for EXPLAIN (`-ve`, `-se`).

For example, this query has 10 minutes per run, but not more than 15 minutes for all three runs:
```
{
  'title': "Count all rows in test",
  'query': "SELECT COUNT(*) c FROM test",
  'numRun': 3,
  'maxTime': 900,
  'connectionmanagement': {
    'timeout': 600
  }
},
```

Each statement gets the smaller one of `timeout` and the rest of `maxTime` as its limit. When `maxTime` is reached, the run in progress is stopped and the following runs are skipped:
  * The results of the finished runs are kept. The stopped and the skipped runs have no times and are left out of the statistics and of the comparison of result sets.
  * It is stored in the protocol, at `query`, `<number>`, `maxTime`, `<connection>`: the limit, the numbers of the runs that were `stopped` and `skipped` (starting at 1) and the error of the first stopped run.
  * If no run finished (apart from `numWarmup` and `numCooldown` runs), the query is an error.

Both limits depend on the DBMS and its driver:
  * Some DBMS stop a statement late, and `maxTime` is exceeded by this time. This was observed for TiDB, CedarDB, MonetDB and PgDuckDB.
  * Most drivers do not limit fetching the result set.
  * A statement that took longer than its limit counts as timed out, even if the DBMS reports no error, since the result can be incomplete. This was observed for MariaDB ColumnStore.

#### Broken Connections

A connection can break during a stream, for example when the DBMS is killed for lack of memory and restarts. After a run with an error, the benchmarker checks its connection (with the JDBC method isValid). If it is broken, it connects again before the next query and waits for the DBMS, with growing pauses of up to 30 seconds, at most `-rw` seconds (default 300). The query that failed stays an error; the following queries are measured again.

  * The wait comes before the next query starts, so it is in no time of a query (run times, `durations`). It is in the time span of the stream, for example in the queries per hour computed from the first start to the last end.
  * Each reconnect is stored in the protocol, at `total`, `<connection>`, `reconnects`: the query before which it reconnected, the time, the seconds waited and, if the DBMS did not come back in time, the error. The summary lists them.
  * If the DBMS does not come back in time, that query fails, and the following queries try once to connect, without waiting again.
  * Without `singleConnection` every batch of runs opens its own connection; after a broken connection, a probe connection in a new process waits for the DBMS in the same way. An error with an intact connection (e.g. a missing table) starts no probe.
  * Measurements after a reconnect ran on a restarted DBMS (e.g. with empty caches) and are not comparable to those before.
  * `-rw 0` switches this off: a broken connection then stays broken for the rest of the stream.


#### Connection Latency
The `connection` timer will also measure the time for establishing a connection. This requires `singleConnection` to be False.
It is possible to force sleeping before each establishment by using `delay` (in seconds).
Default is 0.

#### Results and Comparison

The `datatransfer` timer will also measure the time for data transfer.
The tool can store retrieved data to compare different queries and dbms.
This helps to be sure different approaches yield the same results.
For example the query above should always return the same number of rows in table `test`.

`compare` can be used to compare result sets obtained from different runs and dbms.
`compare` is optional and can be 
* `result`: Compare complete result set. Every cell is trimmed. Floats can be rounded to a given `precision` (decimal places), if `sorted` is set. This is important for example for comparing CPU and GPU based DBMS.
* `hash`: Compare hash value of result set.
* `size`: Compare size of result set.

If comparison detects any difference in result sets, a warning is generated.

The result set can optionally be sorted by each column before comparison by using `sorted`.
This helps avoid mismatch due to different orderings in the received sets.

Note that comparing result sets necessarily means they have to be stored, so `result` should only be used for small data sets. The parameter `store` commands the tool to keep the result set and is automatically set to `True` if any of the above is used. It can be set to `False` to command the tool to fetch the result set and immediately forget it. This helps measuring the time for data transfer without having to store all result sets, which in particular for large result sets and numbers of runs can exhaust the RAM.
Setting `store` can also yield the result set of the first run to be stored in extra files. Possible values are: `'store': ['parquet', 'csv']`. `'dataframe'` and `'pandas'` (pickled DataFrames in earlier versions) are stored as `'parquet'`.



### Randomized Query File

Example for `QUERY_FILE` with randomized parameters:
```
{
  'name': 'Some simple queries',
  'defaultParameters': {'SF': '10'},
  'queries':
  [
    {
      'title': "Count rows in test",
      'query': "SELECT COUNT(*) FROM test WHERE name = '{NAME}' AND size < {SF}",
      'parameter': {
        'NAME': {
          'type': "list",
          'size': 1,
          'range': ["AUTOMOBILE","BUILDING","FURNITURE","MACHINERY","HOUSEHOLD"]
        }
      },
      'numWarmup': 5,
      'numRun': 10,
    },
  ]
}
```
A `parameter` consists of a name `NAME`, a `range` (list), a `size`(optional, default 1) and a `type`, which can be
* `list`: list of values - random element
* `dict`: dict of lists - random key `{NAME1}` and random element `{NAME2}` of its list
* `integer`: 2 integers - random value in between
* `float`: 2 floats - random value in between
* `date`: 2 dates in format 'YYYY-mm-dd' - random date in between
* `firstofmonth`: 2 dates in format 'YYYY-mm-dd' - first of random month in between
* `firstofyear`: 2 years as integers - first of January of random year in between, in format 'YYYY-mm-dd'
* `hexcode`: 2 integers - random value in between as hexcode

For each benchmark run, `{NAME}` is replaced by a (uniformly) randomly chosen value in the range and type given above.
By `size` we can specify the size of the sample (without replacement).
If set, each generated value will receive a `{NAME}` concatenated with the number of the sample.
Python3's `format()` is used for replacement.
The values are generated once per query.
This means if a query is rerun or run for different dbms, the same list of values is used.

Example:
```
'NAME': {
  'type': "integer",
  'range': [1,100]
},
```
in a query with `numWarmup=5` and `numRun=10` will generate a random list of 10 integers between 1 and 100.
Each time the benchmark for this query is done, the same 10 numbers are used.

```
'NAME': {
  'type': "integer",
  'size': 2,
  'range': [1,100]
},
```
in a query with `numWarmup=5` and `numRun=10` will generate a random list of 10 pairs of integers between 1 and 100.
These pairs will replace `{NAME1}` and `{NAME2}` in the query.
Both elements of each pair will be different from eachother.
Each time the benchmark for this query is done, the same 10 pairs are used.

`defaultParameters` can be used to set parameters that hold for the complete workload. They are filled in only for queries that have a `parameter` of their own.
A Python program can also assign a dict to `dbmsbenchmarker.parameter.defaultParameters` before it loads an experiment; its values win over those of the file. They are stored in the result folder if the program runs the benchmark, not if it only reads the experiment.

### Query List

Example for `QUERY_FILE` with a query that is a sequence:
```
{
  'name': 'Some simple queries',
  'queries':
  [
    {
      'title': "Sequence",
      'queryList': [2,3,4,5],
      'connectionmanagement': {
        'timeout': 600,
        'numProcesses': 1,
        'runsPerConnection': 4
      },
      'numRun': 12,
    },
  ]
}
```
This query does not have a `query` attribute, but an attribute `queryList`.
It is a list of other queries, here number `2`, `3`, `4` and `5`.
The 12 benchmark runs are done by running these four queries one after the other, three times in total.
Here, we reconnect each time the sequence is through (`runsPerConnection` = 4) and we simulate one parallel client (`numProcesses` = 1).

This also respects randomization, i.e. every DBMS receives exactly the same versions of the queries in the same order.


## Connection File

Contains infos about JDBC connections.
The file may be JSON or a Python literal, see [Config Folder](#config-folder).

Example for `CONNECTION_FILE`:
```
[
  {
    'name': "MySQL",
    'version': "CE 8.0.13",
    'info': "This uses engine innodb",
    'active': True,
    'alias': "DBMS A",
    'docker': "MySQL",
    'docker_alias': "DBMS A",
    'dialect': "MySQL",
    'timeLoad': 100,
    'priceperhourdollar': 1.0,
    'JDBC': {
      'driver': "com.mysql.cj.jdbc.Driver",
      'url': "jdbc:mysql://localhost:3306/database",
      'auth': ["username", "password"],
      'jar': "mysql-connector-java-8.0.13.jar",
      'options': ["-Xms312m", "-Xmx312m"],
      'explain': ['EXPLAIN (VERBOSE, FORMAT JSON) {query}'],
    },
    'init_SQL': "USE tpch",
    'connectionmanagement': {
      'timeout': 600,
      'numProcesses': 4,
      'runsPerConnection': 5,
      'singleConnection': False
    },
    'hostsystem': {
      'RAM': 61.0,
      'CPU': 'Intel(R) Xeon(R) CPU E5-2686 v4 @ 2.30GHz\n',
      'Cores': '8\n',
      'host': '4.4.0-1075-aws\n',
      'disk': '82G\n',
      'CUDA': ' NVIDIA-SMI 410.79       Driver Version: 410.79       CUDA Version: 10.0',
      'instance': 'p3.2xlarge'
    },
    'monitoring': {
      'shift': 0,
      'extend': 20,
      'prometheus_url': 'http://127.0.0.1:9090/api/v1/',
      'metrics': {
        'total_cpu_memory': {
          'query': 'container_memory_working_set_bytes{job="monitor-node"}/1024/1024',
          'title': 'CPU Memory [MiB]'
        }
      }
    }
},
]
```

* `name`: References the connection
* `version` and `info`: Just info texts for implementation in reports
* `active`: Use this connection in benchmarking and reporting (optional, default True)
* `alias`: Alias for anonymized reports (optional, default is `DBMS A`, `DBMS B`, ...)
* `docker`: Name of the docker image. This helps aggregating connections using the same docker image.
* `docker_alias`: Anonymized name of the docker image. This helps aggregating connections using the same docker image in anonymized reports.
* `dialect`: Key for (optional) alternative SQL statements in the query file
* `driver`, `url`, `auth`, `jar`: JDBC data (`options` contains optional parameter for the JVM)
* `explain`: Optional list of query templates (or a single template string), each containing the placeholder `{query}`. Has no effect unless CLI flag `-ve`/`--verbose-explain` or `-se`/`--store-explain` is set. When set, right after a benchmark query has run, `{query}` is substituted with the literal query text just executed and the resulting statement is sent to the same connection. `-ve` prints the result to stdout for every run; `-se` additionally (and independently) stores the result of the first run in the protocol, under `query[n]['explain'][connection]` - it is not re-run for subsequent repetitions of the same query, since the plan is assumed constant.
* `init_SQL`: Optional command (or list of commands), that is sent once, when the connection has been established. If it fails, the connection fails, and the error appears in the protocol of each query of the connection.
* Additional information useful for reporting and also used for computations
  * `timeLoad`: Time for ingest (in seconds), because not part of the benchmark
  * `priceperhourdollar`: Used to compute total cost based on the time for benchmarking and `timeLoad` (optional)
* `connectionmanagement`: Parameter for connection management. This overwrites general settings made in the [query config](#extended-query-file) and can be overwritten by query-wise settings made there.
  * `timeout`: Limit per run in seconds, see [Time Limits](#time-limits). Default is None, i.e. no limit.
  * `numProcesses`: Number of parallel client processes. Default is 1.
  * `runsPerConnection`: Number of runs performed before connection is closed. Default is None, i.e. no limit.
  * `singleConnection`: This indicates if the connection should be used for the complete stream of queries. Default is True, or False if `-p` is set. Switch this off, if you want to have parallel clients or reconnects during the stream: otherwise `numProcesses` and `runsPerConnection` have no effect.
* `hostsystem`: Describing information for report in particular about the host system.
  This can be written automatically by https://github.com/Beuth-Erdelt/Benchmark-Experiment-Host-Manager
* `monitoring`: We might also add information about fetching [monitoring](#monitoring) metrics.
  * `prometheus_url`: URL to API of Prometheus instance monitoring the system under test
  * `shift`: Shifts the fetched interval by `n` seconds to the future.
  * `extend`: Extends the fetched interval by `n` seconds at both ends.

