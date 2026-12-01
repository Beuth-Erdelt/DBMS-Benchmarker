"""
    Small demo how to inspect results of the Python Package DBMS Benchmarker.
    Mode resultsets prints the first difference in result sets for each query in the latest benchmark in the current folder.
    Copyright (C) 2021  Patrick Erdelt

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
# Debug tool for a result folder, see docs/Inspection.md.
from dbmsbenchmarker.scripts.evaluate import evaluate


if __name__ == '__main__':
    evaluate()
