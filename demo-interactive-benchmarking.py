"""
:Date: 2018-02-03
:Version: 0.1
:Authors: Patrick Erdelt

Small demo for manual configuration and usage of DBMS Benchmarker in an interactive python shell.

"""
import logging
import os

from dbmsbenchmarker import Benchmarker

resultfolder = "tmp/results"
configfolder = "tmp"

# a run starts processes of its own, which import this script again
if __name__ == '__main__':
    logging.basicConfig(level=logging.DEBUG)
    os.makedirs(resultfolder, exist_ok=True)

    benchmarker = Benchmarker(resultfolder, num_processes=8)
    benchmarker.load_config(configfolder)
    # benchmarker.run(resume=True) runs only what is missing in an existing result folder
    experiment = benchmarker.run()
    print(experiment.experiment_statistics('Median', 'Geo'))
