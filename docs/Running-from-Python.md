# Running from Python

`Benchmarker` runs a workload from a Python program:

```python
from dbmsbenchmarker import Benchmarker

if __name__ == '__main__':
    benchmarker = Benchmarker('~/benchmarks', default_parameters={'SF': '10'})
    benchmarker.load_config('./config')
    experiment = benchmarker.run()
    print(experiment.errors())
    print(experiment.query_statistics('Mean'))
```

* The first argument is a folder that exists. `Benchmarker` creates a result folder in it, named by the code of the experiment. An existing result folder can also be given.
* `load_config()` reads `connections.config` and `queries.config`, see [Options](Options.html).
* `run()` runs the benchmarks, stores the results with their evaluation, and returns an `Experiment`, see [Inspector](Inspection.html).
* `if __name__ == '__main__':` is necessary because benchmarks run in processes of their own.

All arguments are listed in the [API reference](api.html).

## Use a Result Folder Again

```python
benchmarker = Benchmarker('~/benchmarks/1730998769')
benchmarker.load_config()
experiment = benchmarker.run(resume=True)
```

* `run(resume=True)` runs only what is missing, for example a connection that was added.
* `run()` overwrites the results. It uses the random parameters of the queries again.
* `run(recreate_parameters=True)` also draws new random parameters.

## Change the Configuration

After `load_config()`, the configuration can be changed until it is run:

```python
benchmarker.queries[3]['active'] = False
benchmarker.workload['info'] = 'Without query 3'
benchmarker.add_connection({'name': 'MySQL', 'JDBC': {...}})
```

`default_parameters` are the `defaultParameters` of `queries.config`. Given values win over those of the file and are stored in the result folder. They hold for this `Benchmarker` only.

## Prepare a Result Folder

`prepare()` writes the config files, and the protocol with the random parameters of the queries, but runs nothing.
Several benchmarkers can use the folder then, and all of them use the same parameters.

```python
benchmarker.add_connection(connection)
benchmarker.prepare()
```
