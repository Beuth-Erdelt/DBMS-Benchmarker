"""
    Small demo how to inspect result sets of the Python Package DBMS Benchmarker.
    This prints the first difference in result sets for each query in the latest benchmark in the current folder.
    TODO: Improve usability and flexibility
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
# The same as the command dbmsinspect that the package installs; Bexhoma runs this file.
from dbmsbenchmarker.scripts.inspect import result


if __name__ == '__main__':
    result()
