API reference
=============

The Python interface of DBMS-Benchmarker. The inspector reads the result folder of an
experiment; its ``get_*`` methods return the measures, statistics and result sets as
pandas DataFrames, with one row per connection.

Inspector
---------

.. automodule:: dbmsbenchmarker.inspector
   :members:
   :member-order: bysource

Benchmarker
-----------

.. automodule:: dbmsbenchmarker.benchmarker
   :members:
   :member-order: bysource

Evaluation
----------

.. automodule:: dbmsbenchmarker.evaluator
   :members:
   :member-order: bysource

Parameters of queries
---------------------

.. automodule:: dbmsbenchmarker.parameter
   :members: generateParameters, randomizer
   :member-order: bysource

Monitoring
----------

.. automodule:: dbmsbenchmarker.monitor
   :members:
   :member-order: bysource

Tools
-----

.. automodule:: dbmsbenchmarker.tools
   :members:
   :member-order: bysource

Format of the result folder
---------------------------

.. automodule:: dbmsbenchmarker.formats
   :members:
   :member-order: bysource

Exceptions
----------

.. automodule:: dbmsbenchmarker.exceptions
   :members:
   :show-inheritance:
   :member-order: bysource

Commands
--------

The commands the package installs; ``benchmark.py``, ``dashboard.py`` and ``inspect.resultsets.py``
in the repository call them.

.. autofunction:: dbmsbenchmarker.scripts.cli.run_benchmarker

.. autofunction:: dbmsbenchmarker.scripts.dashboardcli.startup

.. autofunction:: dbmsbenchmarker.scripts.inspect.result
