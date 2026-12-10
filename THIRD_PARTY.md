# Third-party material

DBMS-Benchmarker is licensed under the GNU Affero General Public License v3.0 or later (see [LICENSE](LICENSE)).
This file lists material from others that is included in the repository or needed to run it, with its licence.

## Included in the repository

| Material | Location | Source | Licence |
|---|---|---|---|
| Dashboard icons | `dbmsbenchmarker/scripts/assets/icons/*.svg` | [Material Icons](https://github.com/google/material-design-icons) by Google | Apache-2.0 |
| TPC-H query texts | `example/tpc-h/queries.config` | Derived from the [TPC-H specification](https://www.tpc.org/tpch/) | See the note on TPC below |
| TPC-DS query texts | `example/tpc-ds/queries.config` | Derived from the [TPC-DS specification](https://www.tpc.org/tpcds/) | See the note on TPC below |
| HSL colour conversion | `_rgb_to_hsl()` and `_hsl_to_rgb()` in `dbmsbenchmarker/inspector.py` | Adapted from [colour](https://github.com/vaab/colour) by Valentin Lab | BSD, see the note on colour below |

### Note on TPC

TPC-H and TPC-DS are trademarks of the Transaction Processing Performance Council (TPC).
The query texts in `example/` are derived from the TPC specifications and adapted to several SQL dialects.
Results obtained with DBMS-Benchmarker are not TPC benchmark results: they have not been audited, do not follow all rules of the specifications, and must not be compared with published TPC results.

### Note on colour

The licence of colour, which the adapted code retains:

```
Copyright (c) 2012-2017, Valentin Lab
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
   list of conditions and the following disclaimer.
2. Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR
ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

## Not included: JDBC drivers

DBMS-Benchmarker connects to database systems through JDBC drivers.
The drivers are not part of the repository or the Python package; users supply them for the systems they benchmark (see the `JDBC` entries in `connections.config`).
Each driver is subject to the licence of its vendor.
The tests download the [SQLite JDBC driver](https://github.com/xerial/sqlite-jdbc) (Apache-2.0) from Maven Central; it is not stored in the repository.

## Python dependencies

The dependencies in [requirements.txt](requirements.txt), for the dashboard (extra `dashboard`) in [requirements-dashboard.txt](requirements-dashboard.txt) and for plots in notebooks (extra `notebooks`) in [requirements-notebooks.txt](requirements-notebooks.txt) are installed by pip and not distributed with DBMS-Benchmarker.
Their licences, as stated in the metadata of the installed versions (checked 2026-11-18):

| Package | Licence |
|---|---|
| JayDeBeApi | LGPL-3.0 |
| JPype1, pyarrow | Apache-2.0 |
| pandas, numpy | BSD-3-Clause |
| idna | BSD-3-Clause |
| tabulate, zipp, urllib3 | MIT |
| tqdm | MPL-2.0 and MIT |
| certifi | MPL-2.0 |
| requests | Apache-2.0 |
| python-dateutil | Apache-2.0 or BSD-3-Clause (dual) |
| Dashboard: dash, dash-auth, dash-daq, plotly | MIT |
| Dashboard: Flask, Werkzeug, MarkupSafe, jinja2 | BSD-3-Clause |
| Notebooks: matplotlib | Matplotlib licence (PSF-based) |
