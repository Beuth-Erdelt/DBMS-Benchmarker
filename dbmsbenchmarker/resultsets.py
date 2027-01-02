"""
    Result sets in Parquet files, for the Python Package DBMS Benchmarker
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

The result sets of a query at a connection are a list with one entry per run; an entry is a list of rows with the
titles first, or empty for a run without result set. A result set file holds such a list:

* one Parquet row per row of a result set, the column ``run`` (number of the run, from 0) and the values in the
  columns ``c0``, ``c1``, ... by position, so titles may repeat or be of any type
* the schema metadata ``dbmsbenchmarker`` (JSON): the titles of every run (``null`` for a run without result set)
  and the columns stored as text
* a column keeps its type (integer, float, decimal, text, date, time, ...); a column of mixed or nested types is
  stored as text, None stays None

``protocol.json`` names the result set files instead of holding the rows: :func:`protocol_to_files` and
:func:`protocol_from_files`. An older ``protocol.json`` holds the rows itself and is read as it is.
"""
import collections
import json
import logging
import math
import os
import threading

import pyarrow as pa
import pyarrow.parquet as pq

from dbmsbenchmarker import formats

logger = logging.getLogger(__name__)

#: key of the schema metadata
METADATA_KEY = b'dbmsbenchmarker'
#: decimals numbers are compared with if a query has no ``precision``, as in a run
DEFAULT_PRECISION = 10
#: Arrow types a column keeps; other columns are stored as text
_PLAIN_TYPES = (pa.types.is_null, pa.types.is_boolean, pa.types.is_integer, pa.types.is_floating,
                pa.types.is_decimal, pa.types.is_string, pa.types.is_large_string, pa.types.is_binary,
                pa.types.is_date, pa.types.is_time, pa.types.is_timestamp, pa.types.is_duration)


def _replace(tmp, target):
    """Renames tmp to target, see :func:`dbmsbenchmarker.benchmarker._replace` (retried while Windows locks it)."""
    from dbmsbenchmarker.benchmarker import _replace as replace
    replace(tmp, target)


def _column(values):
    """
    Arrow array of the values of a column, and whether it is stored as text.

    :param values: Values of the column (list)
    :return: (pyarrow.Array, bool)
    """
    try:
        array = pa.array(values)
        if any(is_type(array.type) for is_type in _PLAIN_TYPES):
            return array, False
    except (pa.ArrowException, OverflowError, TypeError, ValueError):
        pass
    return pa.array([None if v is None else str(v) for v in values], pa.string()), True


def _title(title):
    """A title as JSON can hold it: text, number, bool or None stay, anything else becomes text."""
    return title if title is None or isinstance(title, (str, int, float, bool)) else str(title)


def write_result_sets(data, filename):
    """
    Writes result sets to a Parquet file, in one step (temporary file, then renamed).

    :param data: Result sets, one entry per run: a list of rows with the titles first, or empty
    :param filename: Parquet file
    """
    titles = [[_title(t) for t in run[0]] if len(run) > 0 else None for run in data]
    width = max([len(t) for t in titles if t is not None], default=0)
    runs = []
    columns = [[] for _ in range(width)]
    for num_run, run in enumerate(data):
        for row in run[1:]:
            runs.append(num_run)
            for i in range(width):
                columns[i].append(row[i] if i < len(row) else None)
    arrays = [pa.array(runs, pa.int32())]
    as_text = []
    for i, values in enumerate(columns):
        array, text = _column(values)
        arrays.append(array)
        if text:
            as_text.append(i)
    metadata = {'titles': titles, 'as_text': as_text}
    fields = [pa.field('run', pa.int32())] + [pa.field(f'c{i}', a.type) for i, a in enumerate(arrays[1:])]
    schema = pa.schema(fields, metadata={METADATA_KEY: json.dumps(metadata).encode()})
    tmp = f'{filename}.{os.getpid()}.{threading.get_ident()}.tmp'
    pq.write_table(pa.Table.from_arrays(arrays, schema=schema), tmp, compression='zstd')
    _replace(tmp, filename)


def read_result_sets(filename):
    """
    Reads result sets from a Parquet file written by :func:`write_result_sets`.

    :param filename: Parquet file
    :return: Result sets, one entry per run: a list of rows with the titles first, or empty
    """
    table = pq.read_table(filename)
    metadata = json.loads(table.schema.metadata[METADATA_KEY])
    data = [[] if titles is None else [titles] for titles in metadata['titles']]
    runs = table.column('run').to_pylist()
    columns = [table.column(name).to_pylist() for name in table.column_names[1:]]
    for j, num_run in enumerate(runs):
        data[num_run].append([column[j] for column in columns[:len(data[num_run][0])]])
    return data


def result_set_as_frame(filename):
    """
    The result set of the first run in a Parquet file, as a DataFrame.

    :param filename: Parquet file
    :return: DataFrame; empty if the first run has no result set
    """
    import pandas as pd
    data = read_result_sets(filename)
    if len(data) == 0 or len(data[0]) == 0:
        return pd.DataFrame()
    return pd.DataFrame(data[0][1:], columns=data[0][0])


def _comparable(value, precision):
    """Value of a cell as it is compared: numbers (also as text) before texts, numbers rounded."""
    try:
        number = round(float(value), precision)
    except (TypeError, ValueError, OverflowError):
        return 1, str(value)
    # NaN is not equal to itself
    return (1, 'nan') if math.isnan(number) else (0, number)


def count_rows(run, precision=None):
    """
    How often each row of a result set occurs, for comparing result sets regardless of the order of the rows.

    :param run: Result set of a run, a list of rows with the titles first, or empty
    :param precision: Decimals numbers are rounded to; None for :data:`DEFAULT_PRECISION`
    :return: collections.Counter, row (tuple of comparable values) to number of occurrences
    """
    precision = DEFAULT_PRECISION if precision is None else int(precision)
    return collections.Counter(tuple(_comparable(value, precision) for value in row) for row in run[1:])


def same_result_set(run1, run2, precision=None):
    """
    Whether two result sets have the same titles and the same rows, each as often, in any order.

    :param run1: Result set of a run, a list of rows with the titles first, or empty
    :param run2: Result set to compare with
    :param precision: Decimals numbers are rounded to; None for :data:`DEFAULT_PRECISION`
    :return: bool
    """
    return run1[:1] == run2[:1] and count_rows(run1, precision) == count_rows(run2, precision)


def rows_missing(run1, run2, precision=None):
    """
    The rows of a result set that another one does not have, or has less often: a row that occurs three times in the
    first and once in the second is missing twice.

    :param run1: Result set of a run, a list of rows with the titles first, or empty
    :param run2: Result set to compare with
    :param precision: Decimals numbers are rounded to; None for :data:`DEFAULT_PRECISION`
    :return: List of rows of run1 (without titles), as they are stored
    """
    precision = DEFAULT_PRECISION if precision is None else int(precision)
    available = count_rows(run2, precision)
    missing = []
    for row in run1[1:]:
        key = tuple(_comparable(value, precision) for value in row)
        if available[key] > 0:
            available[key] -= 1
        else:
            missing.append(row)
    return missing


def filename_data_storage(numQuery):
    """Name of the file of the result sets of a query that the other connections are compared with."""
    return f'query_{numQuery}_datastorage.parquet'


def filename_result_sets(numQuery, connection):
    """Name of the file of the result sets of a connection that differ from those of the query."""
    return f'query_{numQuery}_resultsets_{connection}.parquet'


class ProtocolFiles:
    """
    Writes the result sets of a protocol to files, and only those that changed since the last call.

    A result folder writes its protocol after every query; without this, all result sets would be written again
    each time. A list is written again if it is another list or has another length than at the last call.
    """
    def __init__(self):
        self.written = {}
    def to_files(self, protocol, folder):
        """
        Copy of the protocol for ``protocol.json``: result sets are replaced by the names of their files.

        :param protocol: Protocol, holding the result sets; not changed
        :param folder: Folder of ``protocol.json``, the files are written there
        :return: Protocol for ``protocol.json``
        """
        result = dict(protocol)
        if 'query' not in protocol:
            return result
        result['query'] = {}
        for numQuery, query in protocol['query'].items():
            query_file = dict(query)
            if isinstance(query.get('dataStorage'), list):
                query_file['dataStorage'] = self._to_file(query['dataStorage'], folder, filename_data_storage(numQuery))
            if isinstance(query.get('resultSets'), dict):
                query_file['resultSets'] = {
                    connection: self._to_file(data, folder, filename_result_sets(numQuery, connection))
                    if isinstance(data, list) else data
                    for connection, data in query['resultSets'].items()}
            result['query'][numQuery] = query_file
        return result
    def _to_file(self, data, folder, filename):
        """Name of the file holding the result sets, or an empty list if there are none."""
        if len(data) == 0:
            return []
        path = os.path.join(folder, filename)
        last = self.written.get(path)
        if last is None or last[0] is not data or last[1] != len(data) or not os.path.isfile(path):
            write_result_sets(data, path)
            # keeps the list, so its id cannot be taken by another list
            self.written[path] = (data, len(data))
        return filename


def protocol_to_files(protocol, folder):
    """
    Copy of the protocol for ``protocol.json``: result sets are written to files and replaced by their names.

    :param protocol: Protocol, holding the result sets; not changed
    :param folder: Folder of ``protocol.json``, the files are written there
    :return: Protocol for ``protocol.json``
    """
    return ProtocolFiles().to_files(protocol, folder)


def protocol_from_files(protocol, folder):
    """
    Protocol as read from ``protocol.json``, with the result sets read from the files it names.

    An older protocol holds the result sets itself, they stay. A missing or unreadable file gives a warning and no
    result sets.

    :param protocol: Protocol from ``protocol.json``; changed and returned
    :param folder: Folder of ``protocol.json``
    :return: Protocol holding the result sets
    """
    def load(name):
        """Result sets of the file of that name; anything else (older protocols hold the rows) stays."""
        if not isinstance(name, str):
            return name
        try:
            return read_result_sets(os.path.join(folder, name))
        except (OSError, ValueError, KeyError, pa.ArrowException) as e:
            logger.warning(f"Result sets cannot be read: {os.path.join(folder, name)}: {e}")
            return []
    for query in protocol.get('query', {}).values():
        if 'dataStorage' in query:
            query['dataStorage'] = load(query['dataStorage'])
        if isinstance(query.get('resultSets'), dict):
            query['resultSets'] = {connection: load(data) for connection, data in query['resultSets'].items()}
    return protocol


def read_protocol(folder):
    """
    Reads ``protocol.json`` of a folder, with the result sets.

    :param folder: Folder of ``protocol.json``
    :return: Protocol, without the format number: it belongs to the file, and writing sets the current one
    :raises ResultFormatError: If this version cannot read the format
    """
    filename = os.path.join(folder, 'protocol.json')
    with open(filename) as f:
        protocol = json.load(f)
    formats.check_protocol(protocol, filename)
    protocol.pop(formats.KEY, None)
    return protocol_from_files(protocol, folder)


def write_protocol(protocol, folder, files=None):
    """
    Writes ``protocol.json`` of a folder in the current format, the result sets to files next to it.

    :param protocol: Protocol, holding the result sets; not changed
    :param folder: Folder of ``protocol.json``
    :param files: :class:`ProtocolFiles` that remembers what has been written; None writes all
    """
    content = {formats.KEY: formats.PROTOCOL_FORMAT, **(files or ProtocolFiles()).to_files(protocol, folder)}
    filename = os.path.join(folder, 'protocol.json')
    tmp = f'{filename}.{os.getpid()}.{threading.get_ident()}.tmp'
    with open(tmp, 'w', newline='\n') as f:
        json.dump(content, f)
    _replace(tmp, filename)


def copy_protocol(folder_from, folder_to):
    """
    Copies ``protocol.json`` with the result set files it names.

    :param folder_from: Folder of the protocol
    :param folder_to: Folder of the copy
    """
    write_protocol(read_protocol(folder_from), folder_to)


__all__ = ['write_result_sets', 'read_result_sets', 'result_set_as_frame', 'count_rows',
           'same_result_set', 'rows_missing', 'filename_data_storage', 'filename_result_sets', 'ProtocolFiles', 'protocol_to_files', 'protocol_from_files', 'read_protocol',
           'write_protocol', 'copy_protocol']
