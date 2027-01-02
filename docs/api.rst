API reference
=============

This page describes the public Python interface of DBMS-Benchmarker. All names are imported from ``dbmsbenchmarker``:

.. code-block:: python

   from dbmsbenchmarker import Inspector, Benchmarker

``Inspector`` lists the experiments of a result folder, ``Experiment`` returns the measures, statistics and result sets
of one of them as pandas DataFrames. ``Benchmarker`` runs a workload.

What Is Public
--------------

Only the following is public:

* the classes, functions and exceptions on this page
* the command ``dbmsbenchmarker`` and its `options <Commands.html>`__
* the format of the `config files <Options.html#connection-file>`__ ``connections.config`` and ``queries.config``
* the files of the `result folder <Format-Protocol-1.html>`__, including the `evaluation <Format-Evaluation-1.html>`__

Everything else is internal and may change at any time: all other modules, classes and functions, also those with
a docstring, and all names that begin with an underscore.

From version 1.0, what is public stays compatible in all versions 1.x. Changed numbers are named in the release notes, see
`Versions and releases <CONTRIBUTING.html#versions-and-releases>`__.

The former classes ``inspector.inspector`` and ``benchmarker.benchmarker`` still work, but they will be removed in
version 1.0. The `migration guide <Migration.html>`__ lists what replaces them.

Inspector and Experiment
------------------------

.. autoclass:: dbmsbenchmarker.Inspector
   :members:
   :member-order: bysource

.. autoclass:: dbmsbenchmarker.Experiment
   :members:
   :member-order: bysource

Benchmarker
-----------

.. autoclass:: dbmsbenchmarker.Benchmarker
   :members:
   :member-order: bysource

.. autoclass:: dbmsbenchmarker.OutputOptions

Functions for Files
-------------------

These functions read and write files of a result folder.

.. autofunction:: dbmsbenchmarker.parse_config

.. autofunction:: dbmsbenchmarker.config_to_text

.. autofunction:: dbmsbenchmarker.read_metrics

.. autofunction:: dbmsbenchmarker.write_metrics

.. autofunction:: dbmsbenchmarker.read_result_sets

Exceptions
----------

The exceptions are imported from ``dbmsbenchmarker.exceptions``.

.. automodule:: dbmsbenchmarker.exceptions
   :members:
   :show-inheritance:
   :member-order: bysource
