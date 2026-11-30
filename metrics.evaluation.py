"""
    Command line interface for the Python Package DBMS Benchmarker
    This tranforms csv files of metrics per connection to a csv file per metric.
    It so collects metrics from several dbms connections into a single file (per metric).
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
# Combines the monitoring metric files per connection into one file per metric; Bexhoma runs this file in its dashboard pod.
from dbmsbenchmarker.scripts.monitoring import combine


if __name__ == '__main__':
    combine()
