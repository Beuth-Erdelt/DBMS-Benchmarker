# Plan: smaller and faster evaluation of DBMSBenchmarker (`-e basic`, Parquet)

Status: steps 1 and 2 **implemented** (2026-12-27), `Geo` (D4, #354) and step 4 **implemented**
(2026-12-28), step 3 planned. All steps are in this repository, except
that bexhoma then has to use the new mode. Issues: see [Steps](#steps).

## Goal

`python benchmark.py read -e yes -scm` builds `evaluation.json` at the end of every
DBMSBenchmarker experiment (TPC-H, TPC-DS, SSB, ClickBench). Bexhoma reads only a small part of it.

- Bexhoma gets a mode that writes only what is needed and prints no report.
- Later use (dashboard, notebooks, inspector) must not become slower. It should become faster.
- `-e yes` stays the full evaluation, so other tools keep working.

## What bexhoma reads

| Part of `evaluation.json` | Used for |
|---|---|
| raw times of the timers `run` and `execution` | Geo Times, Power@Size, latencies, successful queries |
| title and active flag of a query, error and warning flags | tables of errors and warnings |
| own start and end time and reconnects of a connection | Throughput@Size, phase windows, reconnects |

Everything else is either not used by bexhoma or read from another file (`protocol.json`,
`connections.config`, `query_<component>_metric_<metric>.csv`). The printed report only goes to
`evaluate_results.log`, which nothing reads.

## Measurements (2026-12-27)

Windows PC, 8 cores, copies of three result folders, DBMS-Benchmarker master. Not measured on the
cluster.

**Today, `read -e yes -scm`:**

| Step | 1795979623 (2 connections, 99 queries) | 1793529751 (4, 99) | 1791684371 (183, 22) |
|---|---|---|---|
| total | 21.7 s | 26.9 s | 6.3 s |
| reload and print the report | 12.9 s | 16.1 s | 2.6 s |
| build the cube | 4.5 s | 5.9 s | 1.5 s |
| of which statistics per timer | 2.8 s | 3.6 s | 0.2 s |

**Later use: precomputed or on demand?**

| Data | Read precomputed | On demand |
|---|---|---|
| latency, throughput, queue size (99 queries, 4 connections) | 0.001-0.002 s each | 0.004 s for all three |
| all statistics, 1,584 values (real folder) | - | 0.011 s with one groupby |
| all statistics, 316,800 values (99 queries, 64 connections, 10 runs; synthetic) | 0.014 s | 0.19 s with one groupby, about 7 s with today's code |
| all statistics, 2,150,000 values (43 queries, 200 connections, 50 runs; synthetic) | 0.009 s | 0.55 s with one groupby, about 4 s with today's code |
| hardware metrics per query, CSV files (17 metrics) | - | about 12 ms per file: 18 s for 22 queries x 4 connections, 81 s for 99 x 4, 20 min for 99 x 64 |
| hardware metrics per query, one Parquet file (40,800 values) | 0.05 s, averages included | - |
| hardware metrics of a component, merged CSV (17 metrics) | about 0.1 s | - |

The times of "today's code" and of the hardware files are extrapolated from 10 calls and 680
synthetic files.

**Loading an experiment** (`load_experiment()`) takes 0.9 s and 2.1 s although the cube is
precomputed. Reading `evaluation.json` is only 0.01 s of it; the rest reads the CSV files of the
times, the protocol and the configs again.

**Hardware metrics per query:** none of the 263 result folders with a cube has such files.
The evaluation still looks for them (1,683 calls for 99 queries).

## Decision: what is precomputed

The first idea was to compute missing parts on demand. The measurements say when this is fine:

1. **Precompute what needs many files:** raw times and hardware metrics per query. On demand,
   hardware metrics can take minutes.
2. **Compute statistics on demand**, but only with one groupby over all queries and timers.
   With today's code (one call per query and timer) it would take seconds, so the groupby has to
   come first (step 1).
3. **Do not store statistics.** They are up to 0.5 s of computation, and today they do not even speed up later
   use: `get_measures_and_statistics()` computes them again from the raw times. Only
   `get_total_timer_factors()` reads them from the cube.

## Files of the evaluation

| File | Content | `-e basic` | `-e yes` |
|---|---|---|---|
| `evaluation.json` | metadata: workload, queries, connections, errors, warnings, sizes | without statistics | as today |
| `evaluation_times.parquet` | timer, query, connection, run, ms | yes | yes |
| `evaluation_hardware.parquet` | query, metric, connection, second, value | only if there are files per query; then not in `evaluation.json` | same, also in `evaluation.json` |
| `evaluation.dict` | same content as `evaluation.json` | no | no (D2) |
| printed report | - | no | yes |

**Parquet and not xarray (#81):** `pyarrow` is already a dependency. The data has gaps (failed
queries, different numbers of runs), so a long table fits better than a dense array. The times of
the three folders take 7-22 KB.

## Open decisions

| # | Question | Recommendation |
|---|---|---|
| D1 | Name of the mode | `-e basic`; `yes` and `no` keep their meaning |
| D2 | Remove `evaluation.dict` from `-e yes`, too? | Yes. No reader was found; bexhoma's RO-Crate export describes it if it exists |
| D3 | Start and end times of all connections are repeated in each connection (2.4 of 4.2 MB with 183 connections). Store only the own ones? | Yes, in both modes, still below the name of the connection, so readers do not change |
| D4 | `Geo` leaves out a run for all connections if one of them misses it; mean and median do not | Decided: the values of each connection. This changes numbers, so it is an issue of its own |

## Steps

| Step | Repository | Content | Issue |
|---|---|---|---|
| 1 | DBMS-Benchmarker | statistics with one groupby | #353 |
| 2 | DBMS-Benchmarker | `-e basic` | #355 |
| 3 | bexhoma | use `-e basic` | Beuth-Erdelt/Benchmark-Experiment-Host-Manager#1145 |
| 4 | DBMS-Benchmarker | times and hardware metrics in Parquet, faster loading | #81 |
| - | DBMS-Benchmarker | `Geo` with missing runs (D4), independent | #354 |

**Step 1.** `addStatistics()` stays for single tables. The inspector gets one table with all
statistics, computed at first use and kept. Compared with the inspector on the three folders
(43,000 values, timers `run` and `execution`), the groupby gives the same values except:
- `factor`: the library rounds to 4 digits. The groupby has to do the same.
- `Geo` with missing runs (D4), seen in 1791684371 only. Step 1 keeps the values, #354 changes them:
  338 of 1,074 rows of the timers `run` and `execution` there. The totals over queries do not change in the
  three folders.

**Step 2.** `get_total_timer_factors()` takes the factors from the timers (`timer.factors()`), not from
step 1: they have another definition (2 digits, a failed run counts as 0 in the mean, no warmup). The
`get_*` methods return the same with both modes; a test compares them. Only
`get_experiment_query_properties()` without a number shows the difference, as it returns the evaluation
itself. D1, D2 and D3 are implemented as recommended: no mode writes `evaluation.dict`.

**Step 3.** Expected for the three folders: about 6, 7 and 3.5 s instead of 21.7, 26.9 and 6.3 s
(calculated, not measured). Merging, metrics and transfers are not affected.

**Step 4.** `load_experiment()` reads the times from Parquet and falls back to the CSV files.
- `general.files` in `evaluation.json` names the Parquet files. If an earlier version of DBMS-Benchmarker evaluates
  the folder again, it does not name them, so outdated files are not read.
- `read` and `continue` still read the CSV files: these are the measured data.
- The times stay in `evaluation.json`: reading it takes 0.01-0.02 s.
- Hardware metrics of a query are read from Parquet when they are asked for.

`load_experiment()`, median of 5 calls in one process: 0.30 -> 0.09 s (1795979623), 0.65 -> 0.18 s (1793529751),
0.78 -> 0.75 s (1791684371, where nearly all the time is spent parsing `connections.config`). Synthetic hardware
metrics (99 queries, 17 metrics, 4 connections, 60 s): 0.8 instead of 5.5 MB, one metric of one query in 0.006 s.

## Risks

- **Two versions:** the dashboard pod uses the version built into its image (a fixed tag), the summary
  uses the version installed locally. Bexhoma may use `-e basic` only after the required version of
  `dbmsbenchmarker` is raised and the image is built with it.
- **Old result folders** have no Parquet files and must stay readable.
- **`queries.config`** is rewritten by `read` when the config is loaded, not by the evaluation, so
  `-e basic` keeps this.

## Done when

- The summaries of TPC-H, TPC-DS and one multi-tenant experiment are identical with `-e yes` and
  `-e basic`.
- The dashboard and `Evaluation-Demo.ipynb` work with a cube of each mode and with an old folder.
- The times above are measured again, also in the dashboard pod.
