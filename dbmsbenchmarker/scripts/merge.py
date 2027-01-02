"""
    Command line interface for merging partial results of the Python Package DBMS Benchmarker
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
import sys

from dbmsbenchmarker import tools
from dbmsbenchmarker.scripts.errors import exit_with_message


@exit_with_message()
def merge(argv=None):
    """
    Merges the partial results in the subfolders of a result folder.

    The merged result is written anyway; the exit code 1 shows that parts are missing.
    ``merge.py`` in the repository calls it, as Bexhoma does in its dashboard pod.

    :param argv: command line arguments, None for sys.argv
    """
    logging.basicConfig(level=logging.ERROR)
    parser = argparse.ArgumentParser(description="""Merge partial subfolder of a result folder
	""")
    parser.add_argument('-r', '--result-folder', help='folder for storing benchmark result files, default is given by timestamp', default=None)
    parser.add_argument('-c', '--code', help='folder for storing benchmark result files, default is given by timestamp', default=None)
    args = parser.parse_args(argv)
    problems = tools.merge_partial_results(args.result_folder, str(args.code))
    if problems:
        print(f"{len(problems)} problem(s) when merging, see the errors above", file=sys.stderr)
        sys.exit(1)
