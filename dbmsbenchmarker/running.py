"""
    Python interface to run benchmarks, for the Python Package DBMS Benchmarker
    Copyright (C) 2027  Patrick Erdelt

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

:class:`Benchmarker` runs a workload, or prepares a result folder for others that run it:

>>> from dbmsbenchmarker import Benchmarker
>>> benchmarker = Benchmarker(result_path)
>>> benchmarker.load_config(config_folder)
>>> experiment = benchmarker.run()

Each run opens connections in processes of its own. A program that runs benchmarks therefore needs
``if __name__ == '__main__':`` on Windows and macOS.
"""
import os

from dbmsbenchmarker import benchmarker as engine, formats, parameter
from dbmsbenchmarker.exceptions import ArgumentError, ConfigurationError
from dbmsbenchmarker.experiment import Experiment

#: order of the benchmarks: all connections per query, or all queries per connection
WORKING = ['query', 'connection']


class Benchmarker:
    """
    Runs the queries of a workload at connections and stores the results in a result folder.

    :param result_path: Folder in which a new result folder is created, named by its code; or an existing result folder
        (with its config files), which is used again. None creates the result folder in the working directory
    :param working: ``query`` runs a query at all connections before the next query, ``connection`` runs all queries at a
        connection before the next connection
    :param batch: Report the results at the end only, not after each query
    :param query: Number of the only query to run; None for all
    :param connection: Name of the only connection to run; None for all
    :param connection_alias: Alias of this connection in the connection file, to be replaced by ``rename_alias``
    :param rename_connection: New name for ``connection`` in the result folder
    :param rename_alias: New alias for ``connection`` in the result folder
    :param anonymize: Show anonymized names of the connections
    :param unanonymize: Names of connections that keep their name nevertheless
    :param num_processes: Number of parallel clients, each a process with its own connection; a connection or query can
        have another setting. None runs one after the other with a single connection
    :param num_streams: Number of independent benchmarkers that run at the same time; only recorded
    :param seed: Seed for the random parameters and the order of the queries; None draws different ones each time
    :param code: Code of a new experiment; None takes the current time
    :param subfolder: Write into this subfolder of the result folder, as one of several benchmarkers of an experiment
    :param stream_id: Number of this stream, for its order of the queries and the parameter ``STREAM``
    :param stream_shuffle: Shuffle the order of the queries
    :param output: OutputOptions, what is printed and stored besides the measurements
    :param query_template: Dict of settings that replace those of every query, e.g. ``{'numRun': 3}``
    :param reconnect_wait: Seconds to wait for a DBMS that closed the connection after a failed query; 0 does not
        reconnect
    :param default_parameters: Dict of parameters for all queries of the workload, e.g. ``{'SF': '10'}``; they win over
        ``defaultParameters`` of queries.config and are stored in the result folder
    :raises ArgumentError: If ``result_path`` does not exist or ``working`` is unknown
    """

    def __init__(self, result_path=None, *, working='query', batch=False, query=None, connection=None,
                 connection_alias='', rename_connection='', rename_alias='', anonymize=False, unanonymize=(),
                 num_processes=None, num_streams=1, seed=None, code=None, subfolder=None, stream_id=None,
                 stream_shuffle=False, output=None, query_template=None, reconnect_wait=300, default_parameters=None):
        if working not in WORKING:
            raise ArgumentError(f"Unknown working {working!r}, there are: {', '.join(WORKING)}")
        if result_path is not None:
            result_path = os.path.expanduser(result_path).replace('\\', '/')
            if not os.path.isdir(result_path):
                raise ArgumentError(f"Folder for results does not exist: {result_path}")
        self._engine = engine.benchmarker(
            result_path=result_path, working=working, batch=batch, fixedQuery=query, fixedConnection=connection,
            fixedAlias=connection_alias, rename_connection=rename_connection, rename_alias=rename_alias,
            anonymize=anonymize, unanonymize=list(unanonymize), numProcesses=num_processes, numStreams=num_streams,
            seed=seed, code=code, subfolder=subfolder, stream_id=stream_id, stream_shuffle=stream_shuffle, output=output,
            # {}: not the template of the process
            query_template=query_template or {}, reconnect_wait=reconnect_wait, default_parameters=default_parameters or {})
        self._engine.keep_parameters = True
        self._workload = None

    def __repr__(self):
        return f"<Benchmarker {self.code}: {self.path}>"

    @property
    def path(self):
        """Result folder, or its subfolder."""
        return self._engine.path

    @property
    def code(self):
        """Code of the experiment."""
        return self._engine.code

    @property
    def queries(self):
        """
        Dict, number of each query (from 1) to its configuration, also of inactive ones. Changes, e.g. of ``active``,
        hold for :meth:`run` and :meth:`prepare`.
        """
        return dict(enumerate(self._engine.queries, start=1))

    @property
    def connections(self):
        """
        Dict, name of each connection to its configuration, also of inactive ones. Changes hold for :meth:`run` and
        :meth:`prepare`; use :meth:`add_connection` to add one.
        """
        return {name: dbms.connectiondata for name, dbms in self._engine.dbms.items()}

    @property
    def workload(self):
        """
        Dict, the rest of queries.config: name, intro, info, defaultParameters, ... Entries can be changed or added, this
        holds for :meth:`run` and :meth:`prepare`.
        """
        self._check_loaded()
        return self._workload

    def _check_loaded(self):
        """Raises a ConfigurationError if there is no configuration yet."""
        if self._workload is None:
            raise ConfigurationError('There is no configuration yet, use load_config() first')

    def load_config(self, config_folder=None, connection_file=None, query_file=None):
        """
        Reads the configuration and stores it in the result folder.

        An existing result folder keeps its queries. Its connections are replaced if a folder or connection file is given.
        Without arguments, the files of the result folder are used, or those of the working directory if it is new.

        :param config_folder: Folder with the config files
        :param connection_file: Name of the file with the connections, in ``config_folder`` if given; None is
            ``connections.config``
        :param query_file: Name of the file with the queries, in ``config_folder`` if given; None is ``queries.config``
        :raises ConfigFileNotFoundError: If one of the files does not exist
        :raises ConfigurationError: If the program has set ``parameter.defaultParameters``
        :raises ResultFormatError: If this version cannot continue the experiment of the result folder
        """
        if parameter.defaultParameters and not isinstance(parameter.defaultParameters, parameter.LoadedParameters):
            # ignoring them would run the queries with other values, e.g. another scale factor
            raise ConfigurationError('parameter.defaultParameters is not used any more, '
                                     'use the argument default_parameters of Benchmarker')
        # before the config files of the result folder are written
        formats.check_protocol_file(self.path)
        names = [(connection_file, 'connections.config'), (query_file, 'queries.config')]
        if config_folder is None:
            files = [engine.config_file_of_result_folder(self._engine, default) if name is None else os.path.expanduser(name)
                     for name, default in names]
        else:
            config_folder = os.path.expanduser(config_folder)
            files = [name or default for name, default in names]
        self._engine.getConfig(config_folder, *files)
        self._workload = {key: value for key, value in self._engine.queryconfig.items() if key != 'queries'}

    def add_connection(self, connection):
        """
        Adds a connection to the configuration. It replaces a connection of the same name.

        :param connection: Dict, the configuration as in connections.config
        :raises ArgumentError: If it has no name
        """
        self._check_loaded()
        name = connection.get('name')
        if not name:
            raise ArgumentError('A connection needs a name')
        others = [(other, dbms) for other, dbms in self._engine.dbms.items() if other != name]
        number = sum(1 for _, dbms in others if dbms.anonymous and not dbms.connectiondata.get('alias'))
        self._engine.addConnection(connection, number)

    def _store_config(self):
        """Takes over changes of the workload, and writes the config files."""
        self._check_loaded()
        self._engine.queryconfig.update(self._workload)
        # a copy: a run adds the number of the stream
        self._engine.loaded_default_parameters = dict(self._workload.get('defaultParameters', {}))
        self._engine.connectionmanagement = self._workload['connectionmanagement']
        self._engine.store_querydata()
        self._engine.store_connectiondata()

    def prepare(self):
        """
        Prepares the result folder for other benchmarkers without running anything: writes the config files, and the
        protocol with the random parameters of the queries. So all of them use the same parameters. Parameters and
        results the protocol already has are kept.
        """
        self._store_config()
        self._engine.reporterStore.readProtocol()
        self._engine.generateAllParameters()
        self._engine.reporterStore.writeProtocol()

    def run(self, resume=False, recreate_parameters=False):
        """
        Runs the benchmarks, and evaluates and stores the results.

        :param resume: If the result folder has results, run only what is missing. Otherwise, they are overwritten
        :param recreate_parameters: Draw new random parameters for the queries that are run. Otherwise, those of the
            protocol are used again, if there are any
        :return: Experiment
        :raises ArgumentError: If the only query or connection to run does not exist, or if both ``resume`` and
            ``recreate_parameters`` are set: results of different parameters cannot be compared
        """
        self._check_loaded()
        if resume and recreate_parameters:
            raise ArgumentError('resume keeps results, so it cannot be used with recreate_parameters')
        for what, value, allowed in [('query', self._engine.fixedQuery, self.queries),
                                     ('connection', self._engine.fixedConnection, self.connections)]:
            if value is not None and value not in allowed:
                raise ArgumentError(f"Unknown {what} {value!r}, there are: {', '.join(str(a) for a in allowed) or 'none'}")
        self._store_config()
        self._engine.overwrite = not resume
        if os.path.isfile(self.path+'/protocol.json'):
            self._engine.readResultfolder(silent=True)
        if recreate_parameters:
            for number in self.queries if self._engine.fixedQuery is None else [self._engine.fixedQuery]:
                self._engine.protocol['query'][str(number)]['parameter'] = []
        self._engine.runBenchmarks()
        folder, name = os.path.split(os.path.abspath(self.path))
        return Experiment(folder.replace('\\', '/'), name, anonymize=self._engine.anonymize,
                          unanonymize=self._engine.unanonymize, recompute=True, store=True)
