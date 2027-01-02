"""
    The command dbmsbenchmarker of the Python Package DBMS Benchmarker, with its subcommands.
    Copyright (C) 2020  Patrick Erdelt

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
"""
import argparse
import logging
import os
import re
import sys
import time
from types import SimpleNamespace

from dbmsbenchmarker import Inspector, __version__, benchmarker
from dbmsbenchmarker.exceptions import ArgumentError, ConfigFileNotFoundError, ConfigurationError, NoFreeSubfolderError
from dbmsbenchmarker.scripts.errors import exit_with_message

EVALUATIONS = ['yes', 'basic', 'no']


def positive_number(text):
    """Type of an option: a whole number from 1, as queries and runs are counted."""
    number = int(text)
    if number < 1:
        raise argparse.ArgumentTypeError(f'{text} is not a number from 1')
    return number


def _add_common(parser, *names, **changes):
    """
    Adds options that have the same meaning in all subcommands, and --debug.

    :param parser: Parser of a subcommand
    :param names: Names of the options
    :param changes: Name of an option to a dict of settings that differ, e.g. the default
    """
    options = {
        'result-folder': (['-r', '--result-folder'], dict(default='.', help='folder of all experiments, default is the working directory')),
        'experiment': (['-e', '--experiment'], dict(default=None, metavar='CODE', help='code of the experiment, default is the latest one')),
        'new-experiment': (['-e', '--experiment'], dict(default=None, metavar='CODE', help='code of the experiment, default is a new one')),
        'connection': (['-c', '--connection'], dict(default=None, metavar='NAME', help='name of the only connection to use, default is all')),
        'query': (['-q', '--query'], dict(default=None, type=positive_number, metavar='NUMBER', help='number of the only query to use, from 1, default is all')),
        'run': (['-n', '--run'], dict(default=None, type=positive_number, metavar='NUMBER', help='number of the only run to use, from 1, default is all')),
        'debug': (['-d', '--debug'], dict(action='store_true', help='show debug output')),
    }
    for name in [*names, 'debug']:
        flags, settings = options[name]
        parser.add_argument(*flags, **{**settings, **changes.get(name, {})})


def _add_evaluation(parser, default):
    """Adds the options about the evaluation and the metrics, which run and read have."""
    parser.add_argument('--evaluation', choices=EVALUATIONS, default=default,
                        help='write an evaluation: yes = with statistics per timer, prints a report; basic = without both, '
                             f'the inspector and the dashboard show the same; default is {default}')
    parser.add_argument('--skip-component-metrics', action='store_true',
                        help='leave out the hardware metrics of the components (loading, stream, ...) in the evaluation')
    parser.add_argument('--metrics', action='store_true', help='fetch hardware metrics per query')
    parser.add_argument('--metrics-per-stream', action='store_true', help='fetch hardware metrics per stream')
    parser.add_argument('-b', '--batch', action='store_true', help='print reports at the end only, always on with --debug')
    parser.add_argument('--verbose-none', action='store_true', help='print as little as possible')


def _add_run(commands):
    parser = commands('run', run, 'runs benchmarks and stores the results in a result folder')
    _add_common(parser, 'result-folder', 'new-experiment', 'connection', 'query')
    parser.add_argument('--resume', action='store_true',
                        help='run only what is missing in the experiment; otherwise its results are overwritten')
    parser.add_argument('-f', '--config-folder', default=None, metavar='FOLDER',
                        help='folder with the config files, default is the experiment, or the working directory for a new one')
    parser.add_argument('--connection-file', default='connections.config', metavar='NAME', help='name of the connection file')
    parser.add_argument('--query-file', default='queries.config', metavar='NAME', help='name of the query file')
    parser.add_argument('--connection-alias', default='', metavar='ALIAS', help='alias of the connection given by -c')
    parser.add_argument('-w', '--working', choices=['query', 'connection'], default='connection',
                        help='finish one query or one connection after the other, default is connection')
    parser.add_argument('-p', '--num-processes', type=positive_number, default=None, metavar='NUMBER',
                        help='number of parallel client processes, a connection can have another setting')
    parser.add_argument('--parallel-processes', action='store_true',
                        help='the client processes are independent streams, each runs all queries')
    parser.add_argument('--num-runs', type=positive_number, default=None, metavar='NUMBER', help='number of runs per query')
    parser.add_argument('-s', '--seed', type=int, default=None, help='random seed')
    parser.add_argument('--recreate-parameters', action='store_true',
                        help='draw new parameters for randomized queries, instead of using those of the experiment again')
    parser.add_argument('--subfolder', default=None, metavar='NAME', help='store the results in a subfolder of the experiment')
    parser.add_argument('--copy-subfolder', action='store_true',
                        help='add a number to the name of the subfolder and of the connection, the first that is free')
    parser.add_argument('--max-subfolders', type=positive_number, default=None, metavar='NUMBER',
                        help='highest number of a subfolder')
    parser.add_argument('--stream-id', type=positive_number, default=None, metavar='NUMBER', help='number of this stream, from 1')
    parser.add_argument('--stream-shuffle', action='store_true', help='change the order of the queries, depending on --stream-id')
    parser.add_argument('--sleep', type=int, default=0, metavar='SECONDS', help='wait before the start')
    parser.add_argument('--start-time', default=None, metavar='TIME', help='wait until this time in UTC, as "2027-01-31 12:00:00"')
    parser.add_argument('--store-data', choices=['csv', 'parquet'], default=None, help='store the result set of the first run of each query')
    parser.add_argument('--discard-data', action='store_true', help='do not fetch any result sets')
    _add_evaluation(parser, 'no')
    parser.add_argument('--verbose-queries', action='store_true', help='print every query that is sent')
    parser.add_argument('--verbose-statistics', action='store_true', help='print statistics of every query')
    parser.add_argument('--verbose-results', action='store_true', help='print every result set')
    parser.add_argument('--verbose-process', action='store_true', help='print the steps of the workflow')
    parser.add_argument('--verbose-explain', action='store_true', help='run the EXPLAIN statements of the connection after each query and print the plans')
    parser.add_argument('--store-explain', action='store_true', help='run the EXPLAIN statements after the first run of each query and store the plans in the protocol')
    parser.add_argument('--workload-name', default='', metavar='TEXT', help='name of the workload, replaces that of the query file')
    parser.add_argument('--workload-intro', default='', metavar='TEXT', help='description of the workload, replaces that of the query file')
    parser.add_argument('--fix-database', default='', metavar='NAME', help='replaces DBMSBENCHMARKER_DATABASE in the connection file')
    parser.add_argument('--fix-schema', default='', metavar='NAME', help='replaces DBMSBENCHMARKER_SCHEMA in the connection file')
    parser.add_argument('--reconnect-wait', type=float, default=300, metavar='SECONDS',
                        help='how long to wait for the DBMS when a connection is broken after a failed query; 0 does not reconnect')


def _add_metrics(commands):
    parser = commands('metrics', None, 'fetches or combines monitoring metrics of a phase')
    subcommands = _subcommands(parser)
    fetch = subcommands('fetch', fetch_metrics, 'fetches the metrics of a phase from Prometheus, one file per connection and metric')
    _add_common(fetch, 'result-folder', 'experiment', 'connection')
    fetch.add_argument('-f', '--config-folder', default=None, metavar='FOLDER', help='folder with the connection file, default is the experiment')
    fetch.add_argument('--connection-file', default='connections.config', metavar='NAME', help='name of the connection file')
    fetch.add_argument('--time-start', type=int, required=True, metavar='SECONDS', help='begin of the phase, Unix time')
    fetch.add_argument('--time-end', type=int, required=True, metavar='SECONDS', help='end of the phase, Unix time')
    fetch.add_argument('--component-type', default='loading', metavar='NAME', help='name of the phase, part of the file names, default is loading')
    fetch.add_argument('--component', default='', metavar='NAME', help='fetch only the metrics of this component')
    fetch.add_argument('--container', default=None, metavar='NAME', help='container to measure, default is that of the DBMS')
    fetch.add_argument('--metrics-type', default='', metavar='NAME', help='section of the connection file with the metrics, default is metrics')
    fetch.add_argument('--max-workers', type=positive_number, default=4, metavar='NUMBER', help='number of metrics fetched at the same time, default is 4')
    combine = subcommands('combine', combine_metrics, 'combines the metric files of the connections into one file per metric')
    _add_common(combine, 'result-folder', 'experiment')
    combine.add_argument('--component-type', default='loading', metavar='NAME', help='name of the phase, part of the file names, default is loading')


def _add_inspect(commands):
    parser = commands('inspect', None, 'shows result sets, errors, warnings or a query of an evaluated experiment')
    subcommands = _subcommands(parser)
    result_sets = subcommands('result-sets', inspect_result_sets, 'shows the differences between the result sets of the connections')
    _add_common(result_sets, 'result-folder', 'experiment', 'connection', 'query', 'run')
    result_sets.add_argument('--compare-with', default=None, metavar='NAME',
                             help='connection to compare with, this needs stored result sets; default is the result set '
                                  'the benchmark compared with')
    result_sets.add_argument('--remove-titles', action='store_true', help='ignore the titles')
    result_sets.add_argument('--full', action='store_true',
                             help='show the complete result sets of the connections with warnings instead of the differences')
    for kind in ['errors', 'warnings']:
        messages = subcommands(kind, inspect_messages, f'shows the {kind} of the queries')
        _add_common(messages, 'result-folder', 'experiment', 'connection', 'query')
        messages.set_defaults(kind=kind)
    query = subcommands('query', inspect_query, 'shows a query as it was sent')
    _add_common(query, 'result-folder', 'experiment', 'connection', 'query', 'run',
                connection={'help': 'name of the connection, default is the query without its dialect'},
                query={'required': True, 'help': 'number of the query, from 1'},
                run={'default': 1, 'help': 'number of the run, from 1, default is 1'})


def _add_dashboard(commands):
    parser = commands('dashboard', dashboard, 'serves the dashboard; the environment variable PORT sets the port, default is 8050')
    _add_common(parser, 'result-folder')
    parser.add_argument('--anonymize', action='store_true', help='show anonymized names of the connections')
    parser.add_argument('--host', default='127.0.0.1', help='interface to listen on, default is 127.0.0.1 (this machine only), 0.0.0.0 is all')
    parser.add_argument('--user', default=None, help='user name to protect the dashboard')
    parser.add_argument('--password', default=None, help='password to protect the dashboard')


def _subcommands(parser):
    """
    Lets a parser have subcommands.

    :param parser: Parser of the command
    :return: Function that adds a subcommand with its name, function and description, and returns its parser
    """
    group = parser.add_subparsers(required=True, metavar='COMMAND', title='commands')

    def add(name, function, text):
        """Adds a subcommand, see above."""
        command = group.add_parser(name, help=text, description=f'{text[0].upper()}{text[1:]}.', allow_abbrev=False)
        command.set_defaults(function=function, parser=command)
        return command
    return add


def create_parser():
    """
    The options of the command and its subcommands.

    :return: ArgumentParser
    """
    parser = argparse.ArgumentParser(prog='dbmsbenchmarker', allow_abbrev=False, description='Benchmarks Database Management Systems (DBMS) that are '
                                     'connected by JDBC, and evaluates the results.')
    parser.add_argument('--version', action='version', version=f'%(prog)s {__version__}')
    commands = _subcommands(parser)
    _add_run(commands)
    read_parser = commands('read', read, 'evaluates an experiment and prints a report')
    _add_common(read_parser, 'result-folder', 'experiment')
    _add_evaluation(read_parser, 'yes')
    merge_parser = commands('merge', merge, 'merges the partial results in the subfolders of an experiment')
    _add_common(merge_parser, 'result-folder', 'experiment')
    _add_metrics(commands)
    _add_inspect(commands)
    _add_dashboard(commands)
    return parser


def find_result_folder(result_folder):
    """
    Checks the folder given by -r.

    :param result_folder: Folder of all experiments; ``~`` is the home directory
    :return: The folder with ``/`` as separator
    :raises ArgumentError: If it does not exist or is an experiment itself
    """
    folder = os.path.expanduser(result_folder).replace('\\', '/')
    if not os.path.isdir(folder):
        raise ArgumentError(f'Folder for results does not exist: {folder}')
    parent, name = os.path.split(os.path.abspath(folder))
    if os.path.isfile(f'{folder}/protocol.json') or (name.isdigit() and os.path.isfile(f'{folder}/connections.config')):
        raise ArgumentError(f'{folder} is an experiment, not a folder of experiments. Hint: -r {parent} -e {name}')
    return folder.rstrip('/') or '/'


def _check_code(folder, code):
    """
    Raises an ArgumentError if there is no such experiment in the folder.
    """
    if os.path.basename(code) != code or code in ('', '.', '..') or not os.path.isdir(f'{folder}/{code}'):
        # the option -e of earlier versions
        hint = '. Hint: -e is the code of an experiment, --evaluation sets the evaluation' if code in EVALUATIONS else ''
        raise ArgumentError(f"There is no experiment {code!r} in '{folder}'{hint}")


def find_experiment(args):
    """
    The experiment given by -r and -e.

    :param args: Options, with ``result_folder`` and ``experiment``
    :return: Folder of all experiments and code, that of the latest one if none is given
    :raises ArgumentError: If there is no such experiment
    """
    folder = find_result_folder(args.result_folder)
    if args.experiment is None:
        codes = sorted(Inspector(folder).experiments, key=int)
        if not codes:
            raise ArgumentError(f"There is no experiment in '{folder}'")
        return folder, codes[-1]
    _check_code(folder, args.experiment)
    return folder, args.experiment


def _create_experiment(args, folder):
    """
    Creates a new experiment with the config files the options name.

    :param args: Options of run
    :param folder: Folder of all experiments
    :return: Code of the experiment
    :raises ConfigFileNotFoundError: If a config file does not exist; then nothing is created
    """
    files = {}
    for name, given in [('connections.config', args.connection_file), ('queries.config', args.query_file)]:
        files[name] = given if args.config_folder is None else f'{args.config_folder}/{given}'
        if not os.path.isfile(files[name]):
            raise ConfigFileNotFoundError(f'Config file not found: {files[name]}')
    code = args.experiment or str(round(time.time()))
    while True:
        try:
            os.makedirs(f'{folder}/{code}')
            break
        except FileExistsError:
            # another experiment was created in the same second
            code = str(int(code)+1)
    for name, filename in files.items():
        benchmarker.copy_config_atomic(filename, f'{folder}/{code}/{name}')
    return code


def _engine_options(args, result_folder, **settings):
    """The options as benchmarker.run_cli() takes them."""
    options = {**vars(create_parser().parse_args(['run'])), **vars(args), **settings}
    # the options go to other processes
    del options['function'], options['parser']
    options.update(result_folder=result_folder, numProcesses=options['num_processes'],
                   generate_evaluation=options['evaluation'], num_run=options['num_runs'] or 0)
    return options


def run(args):
    """
    Runs benchmarks: a new experiment, or an existing one again or what is missing in it.

    :param args: Options
    :raises ArgumentError: If options contradict each other or the experiment does not exist
    """
    folder = find_result_folder(args.result_folder)
    # before anything is created
    benchmarker.query_template_from_args(SimpleNamespace(discard_data=args.discard_data, store_data=args.store_data, num_run=0))
    for other, text in [('recreate_parameters', 'keeps results, so it cannot be used with --recreate-parameters'),
                        ('parallel_processes', 'cannot be used with --parallel-processes, which creates a new experiment')]:
        if args.resume and getattr(args, other):
            raise ArgumentError(f'--resume {text}')
    if args.parallel_processes and args.num_processes is None:
        raise ArgumentError('--parallel-processes needs the number of processes. Hint: add -p')
    exists = args.experiment is not None and os.path.isdir(f'{folder}/{args.experiment}')
    settings = {'mode': 'continue' if args.resume else 'run'}
    if args.resume or args.copy_subfolder:
        option = '--resume' if args.resume else '--copy-subfolder'
        if args.experiment is None:
            raise ArgumentError(f'{option} needs an experiment. Hint: add -e')
        _check_code(folder, args.experiment)
        if args.resume and not os.path.isfile(f'{folder}/{args.experiment}/protocol.json'):
            raise ArgumentError(f'The experiment {args.experiment} has no results to resume')
    elif exists:
        _check_code(folder, args.experiment)
        if args.parallel_processes:
            raise ArgumentError(f'--parallel-processes creates a new experiment, but {args.experiment} exists already')
    else:
        if args.experiment is not None and not args.experiment.isdecimal():
            _check_code(folder, args.experiment)
        code = _create_experiment(args, folder)
        # the experiment has the config files now
        settings.update(experiment=code, config_folder=None, connection_file='connections.config', query_file='queries.config')
    options = _engine_options(args, f"{folder}/{settings.get('experiment', args.experiment)}", **settings)
    try:
        benchmarker.run_cli(options)
    except NoFreeSubfolderError as error:
        # a surplus client has nothing to do, this is no failure
        if not args.verbose_none:
            print(error)


def read(args):
    """
    Reads an experiment, prints summaries and writes the evaluation.

    :param args: Options
    """
    folder, code = find_experiment(args)
    for name in ['connections.config', 'queries.config', 'protocol.json']:
        # otherwise the benchmarker would take it for a new experiment
        if not os.path.isfile(f'{folder}/{code}/{name}'):
            raise ConfigurationError(f'The experiment {code} has no {name}, maybe it is not merged yet')
    benchmarker.run_cli(_engine_options(args, f'{folder}/{code}', mode='read'))


def merge(args):
    """
    Merges the partial results in the subfolders of an experiment. What can be merged is written anyway.

    :param args: Options
    :raises SystemExit: With exit code 1 if something cannot be merged
    """
    folder, code = find_experiment(args)
    if not any(entry.is_dir() for entry in os.scandir(f'{folder}/{code}')):
        raise ArgumentError(f'The experiment {code} has no subfolders to merge')
    problems = benchmarker.tools.merge_partial_results(f'{folder}/', code)
    if problems:
        sys.exit(f'{len(problems)} problem(s) when merging, see the errors above')


def fetch_metrics(args):
    """
    Fetches the monitoring metrics of a phase.

    :param args: Options
    """
    from dbmsbenchmarker.scripts import monitoring
    folder, code = find_experiment(args)
    monitoring.fetch_metrics(SimpleNamespace(**{
        **vars(args), 'result_folder': folder, 'experiment_code': code, 'container_name': args.container,
        'config_folder': args.config_folder or f'{folder}/{code}'}))


def combine_metrics(args):
    """
    Combines the metric files of the connections.

    :param args: Options
    """
    from dbmsbenchmarker.scripts import monitoring
    folder, code = find_experiment(args)
    monitoring.combine_metrics(folder, code, args.component_type, args.debug)


def _load(args):
    """Loads the evaluated experiment and checks that it has the query given by -q and the connection given by -c."""
    folder, code = find_experiment(args)
    experiment = Inspector(folder).load(code)
    for what, value, allowed in [('query', args.query, experiment.queries), ('connection', args.connection, experiment.connections),
                                 ('connection', getattr(args, 'compare_with', None), experiment.connections)]:
        if value is not None and value not in allowed:
            raise ArgumentError(f"Unknown {what} {value}, the experiment has: {', '.join(str(name) for name in allowed)}")
    return experiment


def inspect_result_sets(args):
    """
    Shows the differences between result sets, or complete result sets.

    :param args: Options
    """
    from dbmsbenchmarker.scripts import evaluate, inspect
    if args.compare_with is not None and args.full:
        raise ArgumentError('--full shows result sets without comparing them, so it cannot be used with --compare-with')
    if args.compare_with is not None and args.compare_with == args.connection:
        raise ArgumentError('-c and --compare-with name the same connection')
    experiment = _load(args)
    # the functions count runs from 0
    num_run = None if args.run is None else args.run-1
    if args.full:
        evaluate.show_resultsets(experiment, SimpleNamespace(connection=args.connection, query=args.query, num_run=num_run,
                                                             diff=False, remove_titles=args.remove_titles))
        return
    connections = list(experiment.connections) if args.connection is None else [args.connection]
    for number in experiment.queries if args.query is None else [args.query]:
        inspect.show_differences(experiment, number, connections, args.compare_with, num_run, args.remove_titles)


def inspect_messages(args):
    """
    Shows errors or warnings.

    :param args: Options, with ``kind``
    """
    from dbmsbenchmarker.scripts import evaluate
    evaluate.show_messages(_load(args), args, args.kind)


def inspect_query(args):
    """
    Shows a query as it was sent.

    :param args: Options
    """
    print(_load(args).query_text(args.query, args.connection, args.run))


def dashboard(args):
    """
    Serves the dashboard.

    :param args: Options
    """
    args.result_folder = find_result_folder(args.result_folder)
    # needs the packages of the extra dashboard
    from dbmsbenchmarker.scripts import dashboardcli
    dashboardcli.serve(args, args.parser.error)


def check_short_options(parser, argv):
    """
    Ends the command if an option of earlier versions such as -cs is given: it would be read as -c with the value s.

    :param parser: Parser of the command
    :param argv: Arguments
    """
    for argument in argv:
        if re.fullmatch(r'-[A-Za-z]{2,}', argument):
            parser.error(f'unknown option {argument}: options with one hyphen have one letter and are followed by a space. '
                         'The migration guide in the documentation lists the new names of earlier options')


@exit_with_message()
def main(argv=None):
    """
    The command ``dbmsbenchmarker``.

    :param argv: Command line arguments, None for sys.argv
    """
    argv = sys.argv[1:] if argv is None else list(argv)
    parser = create_parser()
    check_short_options(parser, argv)
    args = parser.parse_args(argv)
    # logging is configured here, not in the library; the steps of a benchmark are messages of the level INFO
    level = logging.WARNING
    if args.debug:
        level = logging.DEBUG
    elif args.function in (run, read):
        level = benchmarker.logging_level_of_command_line(args)
    logging.basicConfig(level=level)
    args.function(args)


if __name__ == '__main__':
    main()
