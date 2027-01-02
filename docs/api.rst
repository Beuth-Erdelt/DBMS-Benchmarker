API reference
=============

The Python interface of DBMS-Benchmarker. ``Inspector`` lists the experiments of a result
folder, ``Experiment`` returns the measures, statistics and result sets of one of them as
pandas DataFrames. ``Benchmarker`` runs a workload.

Inspector and Experiment
------------------------

.. automodule:: dbmsbenchmarker.experiment
   :members: Inspector, Experiment
   :member-order: bysource

Benchmarker
-----------

.. automodule:: dbmsbenchmarker.running
   :members: Benchmarker
   :member-order: bysource

.. autoclass:: dbmsbenchmarker.benchmarker.OutputOptions

Former inspector
----------------

The class ``inspector`` will be removed in version 1.0, use ``Inspector`` and ``Experiment``, see the `migration guide <Migration.html>`_.

.. automodule:: dbmsbenchmarker.inspector
   :members:
   :member-order: bysource

Former benchmarker
------------------

The class ``benchmarker`` will be removed in version 1.0, use ``Benchmarker``, see the
`migration guide <Migration.html#benchmarker>`__.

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
