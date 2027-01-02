# Inspector

There is a Python interface to access all details about the experiment: `Inspector` for the result folder and `Experiment` for a loaded experiment.

```python
from dbmsbenchmarker import Inspector

folder = Inspector('~/benchmarks')
print(folder.overview())

experiment = folder.load('1730998769')
experiment.statistics(1)                                   # query 1, all connections
experiment.measures(1, name='execution', warmup=1)         # one value per run, without the first run
experiment.query_statistics('Median')                      # one value per connection and query
experiment.total_times(relative_to='mean')                 # 1.0 is the mean of the connections
experiment.errors()
```

* Tables are pandas DataFrames with one row per connection, unless the [API reference](api.html) says otherwise.
* Queries and runs are counted from 1.
* An argument the experiment does not know, such as a query or connection, raises an `ArgumentError`. If there is no data, the table is empty.
* Relative values are factors: 1.0 is the value they are compared with.
* Several experiments can be loaded at the same time.
* `Inspector(path, anonymize=True)` replaces the names of the connections everywhere, also as arguments. Recorded details such as configurations, messages and query texts are not changed and can tell the DBMS.

Loading an experiment does not change its result folder.
`load(code, recompute=True)` computes the evaluation again and keeps it in memory; add `store=True` to write it to the result folder.

For more examples see `demo-interactive-inspection.py` and the notebook `Evaluation-Demo.ipynb` in the [repository](https://github.com/Beuth-Erdelt/DBMS-Benchmarker).

## Former Interface

The class `inspector.inspector` is still there, but it will be removed in version 1.0. The [migration guide](Migration.html) lists how to replace its methods.
The [rendered example](https://beuth-erdelt.github.io/DBMS-Benchmarker/Evaluation-Demo.html) still shows it, the notebook itself uses the new interface.
Here, `load_experiment(code)` loads an experiment into the inspector, and `load_experiment(code, load=False)` computes the evaluation again.

There are also commands that show [differences between result sets](#compare-result-sets), and [queries, errors and warnings](#show-queries-errors-and-warnings).

The Python interface prints nothing; it logs to the loggers `dbmsbenchmarker.<module>`.
Warnings and errors are shown on stderr.
To see the steps too, configure logging, for example `logging.basicConfig(level=logging.INFO)`, or only for the package: `logging.getLogger('dbmsbenchmarker').setLevel(logging.INFO)` with a handler of your own.

# Compare Result Sets

Run `dbmsbenchmarker inspect result-sets -r ~/benchmarks -e 1730998769 -q 4` to inspect the differences between all benchmarked DBMS of an experiment (here: for query 4).
Without `-e` it is the latest experiment, without `-q` all queries.
The experiment must have been evaluated before, for example with `dbmsbenchmarker read -r ~/benchmarks -e 1730998769`.

For each query there is one line per connection, followed by the titles and rows that differ:

```
===Q4: Order Priority Checking===
PostgreSQL-1: same (no warning)
MySQL-1: different at run 2; run 2: 0 rows only in the reference, 1 row only in MySQL-1 (warning: Different at run #2)
Only in MySQL-1:
O_ORDERPRIORITY  ORDER_COUNT
       1-URGENT          999
```

* `same`: The rows are the same. `no warning` means the result sets did not differ in the benchmark or when it was merged; they are not compared again.
* `same rows, different titles`: Only the column titles differ. Option `--remove-titles` ignores titles.
* `different`: The rows that only one side has follow, for the first run that differs. Runs are counted from 1.
* `not comparable`: There is no result set to compare, and the reason is given.

The reference is the result set the connections were compared with in the benchmark.
The order of the rows does not matter, but how often each row occurs does.
Numbers are rounded to the `precision` of the query (10 decimals if it has none).
For a query with parameters each run is compared with the same run of the reference.

| Option | Meaning |
|---|---|
| `-c` | show this connection only |
| `--compare-with` | compare with this connection instead of the reference |
| `-n` | compare this run only |
| `--remove-titles` | ignore the titles |
| `--full` | show the complete result sets instead of the differences: the reference, and those of the connections with a warning |

With `--compare-with` any two connections can be compared, also if there is no warning: `dbmsbenchmarker inspect result-sets -r ~/benchmarks -e 1730998769 -c MySQL-1 --compare-with PostgreSQL-1`.
This reads the result sets stored in the result folder.
A benchmark with subfolders stores them for all connections; otherwise there is only the first run, and only if the query has the option `store` (see [Options](Options.html#results-and-comparison)).

# Show Queries, Errors and Warnings

`dbmsbenchmarker inspect query -r ~/benchmarks -e 1730998769 -q 1` shows query number 1 as it was sent in the first run.
Another run is set by `-n`. With `-c` it is the text for this connection, which can differ between DBMS.

`dbmsbenchmarker inspect errors -r ~/benchmarks -e 1730998769` shows which connection has an error at which query, and the messages.
`dbmsbenchmarker inspect warnings` does the same for warnings. `-q` and `-c` limit both to a query or a connection.

All options are listed on the page [Commands](Commands.html#inspect-result-sets).
