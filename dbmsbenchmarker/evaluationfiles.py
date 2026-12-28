"""
    Parquet files of an evaluation, for the Python Package DBMS Benchmarker
    Copyright (C) 2026  Patrick Erdelt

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

An evaluation joins many CSV files into two, one row per value:

* ``evaluation_times.parquet``: the measured times, from ``query_<n>_<timer>.csv``. Columns ``timer``, ``query``,
  ``connection``, ``run`` (from 1), ``ms``.
* ``evaluation_hardware.parquet``: the hardware metrics per query, from ``query_<n>_metric_<metric>.csv``. Columns
  ``query``, ``metric``, ``connection``, ``second``, ``value``. Only if there are such metrics.

A missing value is null. ``evaluation.json`` names the files in ``general.files``. A file it does not name belongs to
another evaluation and is not read.
"""
import logging
import os
import threading

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

TIMES = 'evaluation_times.parquet'
HARDWARE = 'evaluation_hardware.parquet'
#: rows per block of a file; a reader of one query and metric skips the blocks without them
ROW_GROUP_SIZE = 100_000


def _replace(tmp, target):
    """Renames tmp to target, see :func:`dbmsbenchmarker.benchmarker._replace` (retried while Windows locks it)."""
    from dbmsbenchmarker.benchmarker import _replace as replace
    replace(tmp, target)


def _write(filename, names, series):
    """
    Writes series of values to a Parquet file, one row per value, in one step (temporary file, then renamed).

    :param filename: Parquet file
    :param names: Names of the columns: three labels of a series, the position in it, the value
    :param series: List of (labels, positions, values); a value that is None, NaN or infinite is written as null
    """
    repeat = pa.array(np.repeat(np.arange(len(series)), [len(values) for _, _, values in series]))
    columns = [pa.array([labels[i] for labels, _, _ in series]).take(repeat) for i in range(3)]
    columns.append(pa.array(np.concatenate([np.asarray(positions, dtype=np.int32) for _, positions, _ in series])))
    values = np.concatenate([np.array(values, dtype=float) for _, _, values in series])
    columns.append(pa.array(values, mask=~np.isfinite(values)))
    tmp = f'{filename}.{os.getpid()}.{threading.get_ident()}.tmp'
    pq.write_table(pa.table(columns, names=names), tmp, compression='zstd', row_group_size=ROW_GROUP_SIZE)
    _replace(tmp, filename)


def _write_or_remove(filename, names, series):
    """Writes the file, or removes that of an earlier evaluation if there is nothing to write. True if written."""
    if len(series) == 0:
        if os.path.isfile(filename):
            os.remove(filename)
        return False
    _write(filename, names, series)
    return True


def write_times(path, timers):
    """
    Writes the times of timers as the CSV files hold them: only of queries with a time other than 0, and a run that
    only other connections have is a missing value.

    :param path: Result folder
    :param timers: List of timers (tools.timer)
    :return: True if there are times
    """
    series = []
    for timer in timers:
        for i, times in enumerate(timer.times):
            if not timer.checkForSuccessfulBenchmarks(i + 1):
                continue
            num_runs = max(len(runs) for runs in times.values())
            for connection, runs in times.items():
                runs = list(runs) + [None] * (num_runs - len(runs))
                series.append(((timer.name, i + 1, connection), range(1, num_runs + 1), runs))
    return _write_or_remove(f'{path}/{TIMES}', ['timer', 'query', 'connection', 'run', 'ms'], series)


def write_hardware(path, queries):
    """
    Writes the hardware metrics of the queries.

    :param path: Result folder
    :param queries: The part ``query`` of an evaluation
    :return: True if there are hardware metrics
    """
    series = []
    for i, section in queries.items():
        for metric, connections in section.get('hardwaremetrics', {}).items():
            for connection, values in connections.items():
                if len(values) > 0:
                    series.append(((int(i), metric, connection), list(values), list(values.values())))
    return _write_or_remove(f'{path}/{HARDWARE}', ['query', 'metric', 'connection', 'second', 'value'], series)


def _read(path, filename, evaluation, **options):
    """
    Reads a Parquet file, if it belongs to the evaluation.

    :param path: Result folder
    :param filename: TIMES or HARDWARE
    :param evaluation: Evaluation that names the file
    :param options: Options of pyarrow.parquet.read_table()
    :return: pyarrow.Table, or None if the evaluation does not name the file or it cannot be read
    """
    if filename not in evaluation['general'].get('files', []):
        return None
    try:
        return pq.read_table(f'{path}/{filename}', **options)
    except (OSError, pa.ArrowException) as e:
        logger.warning(f"{filename} cannot be read: {e}")
        return None


def _values(column):
    """Values of a column as an array of floats, NaN for a missing value."""
    return column.to_numpy().astype(float)


def read_times(path, evaluation):
    """
    Reads the times written by :func:`write_times`.

    :param path: Result folder
    :param evaluation: Evaluation of the folder
    :return: Dict, (name of the timer, number of the query) to dict of connection to list of times in ms; None if the
        evaluation has no file of times, or it cannot be read
    """
    table = _read(path, TIMES, evaluation)
    if table is None:
        return None
    values = _values(table['ms'])
    # each series starts with run 1
    begins = np.flatnonzero(table['run'].to_numpy() == 1)
    labels = table.select(['timer', 'query', 'connection']).take(pa.array(begins)).to_pydict()
    times = {}
    for timer, query, connection, begin, end in zip(labels['timer'], labels['query'], labels['connection'],
                                                    begins, [*begins[1:], len(values)]):
        times.setdefault((timer, query), {})[connection] = values[begin:end].tolist()
    return times


def read_hardware(path, evaluation, query, metric):
    """
    Reads a hardware metric of a query written by :func:`write_hardware`.

    :param path: Result folder
    :param evaluation: Evaluation of the folder
    :param query: Number of the query, starting at 1
    :param metric: Name of the metric
    :return: Dict, connection to array of values, one per second; empty if there are none
    """
    table = _read(path, HARDWARE, evaluation, columns=['connection', 'value'],
                  filters=[('query', '=', int(query)), ('metric', '=', metric)])
    if table is None:
        return {}
    connections = table['connection'].to_numpy()
    values = _values(table['value'])
    return {c: values[connections == c] for c in dict.fromkeys(connections)}
