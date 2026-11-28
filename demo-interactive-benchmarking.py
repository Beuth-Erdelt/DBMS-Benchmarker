"""
:Date: 2018-02-03
:Version: 0.1
:Authors: Patrick Erdelt

Small demo for manual configuration and usage of DBMS Benchmarker in an interactive python shell.

"""
from dbmsbenchmarker import *  # noqa: F403
import logging

resultfolder = "tmp/results"
configfolder = "tmp"
logging.basicConfig(level=logging.DEBUG)

dbms = benchmarker.benchmarker(result_path=resultfolder, numProcesses=8)  # noqa: F405
dbms.getConfig(configfolder)
dbms.reporter.append(benchmarker.reporter.pickler(dbms))  # noqa: F405
dbms.reporter.append(benchmarker.reporter.dataframer(dbms))  # noqa: F405
dbms.runBenchmarks()
#dbms.continueBenchmarks(overwrite = False)
#dbms.readBenchmarks()

