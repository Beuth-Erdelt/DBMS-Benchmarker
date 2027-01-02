"""
    Small demo for inspection of finished benchmarks.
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
from pprint import pprint

import pandas as pd
import plotly.graph_objects as go

from dbmsbenchmarker import Inspector

#import logging
#logging.basicConfig(level=logging.DEBUG)

###################
##### general properties
###################

# path of folder containing experiment results
resultfolder = "./"

# the experiments of the result folder
folder = Inspector(resultfolder)

# list of all experiments in folder, the latest first
folder.experiments

# dataframe of experiments
folder.overview()

# pick latest experiment
code = folder.experiments[0]

# load it; several experiments can be used side by side
experiment = folder.load(code)


###################
##### general experiment properties
###################

# get experiment workflow
experiment.workflow()

# get workload properties
experiment.workload['name']
experiment.workload['info']
experiment.workload['intro']
experiment.workload['connectionmanagement']

# list queries
queries = list(experiment.queries)

# list connections
connections = list(experiment.connections)

# group connections by one of their properties
connections_by_node = experiment.group_connections('node')
connections_by_dbms = experiment.group_connections('dbms')
connections_by_clients = experiment.group_connections('connectionmanagement', 'numProcesses')
connections_by_gpu = experiment.group_connections('hostsystem', 'GPU')

# fix some examples:
# first connection, first query, first run
# queries and runs are counted from 1
connection = connections[0]
query = queries[0]
run = 1

# show some values
pprint(connections_by_dbms)
pprint(experiment.connections[connection])

# get single connection properties
experiment.connections[connection]['name']
# this is only known if Bexhoma ran the experiment
experiment.connections[connection].get('hostsystem')
experiment.connections[connection]['connectionmanagement']['numProcesses']

# get configuration of a connection as in connections.config
experiment.connection_config(connection)

# get single connection initialization script
experiment.init_script(connection)

# get single query properties as in queries.config
experiment.queries[query]['title']
experiment.queries[query]['query']


###################
##### general survey
###################

# some dataframes
# showing per DBMS and query overview
#
# measures, show as table
experiment.query_statistics('Mean')
experiment.query_statistics('Mean', kind='throughput')
experiment.query_statistics('Mean', name='connection')
experiment.query_statistics('Mean', name='execution')
experiment.query_statistics('Mean', name='datatransfer')
# measures, show as heatmap (normalized)
experiment.query_statistics('factor')
# example: filter connections
first_dbms = list(connections_by_dbms.values())[0]
experiment.query_statistics('factor', factor_base='Max', connections=first_dbms)
# example: aggregate connections of the same DBMS
experiment.aggregate_connections(experiment.query_statistics('Mean'), connections_by_dbms, 'Mean')
# size of result sets in bytes
experiment.result_set_sizes()
# relative size of result sets (minimum=1.0), show as heatmap
experiment.result_set_sizes(relative_to='min')
# errors, one row per error
experiment.errors()
# warnings, one row per warning
experiment.warnings()
# total times benchmarking a query took, show as table
experiment.total_times()
# same, normalized to a sum of 1.0 per query, show as stacked area plot
experiment.total_times(relative_to='sum')
# same, relative to the mean per query, show as heatmap
experiment.total_times(relative_to='mean')


# some dataframes
# showing metrics per connection by aggregation
#
# from measures, show as bar plot
experiment.experiment_statistics('Mean', 'Mean')
experiment.experiment_statistics('Mean', 'Geo', kind='throughput')
experiment.experiment_statistics('factor', 'Geo')
# host data obtained from config
experiment.host_data()
# average data obtained from monitoring
# average per second - this differs from mean of mean, because not all queries have the same duration
experiment.monitoring_means()
# example for merging two dataframes (by index)
experiment.monitoring_means().join(experiment.host_data(), how='outer')


###################
##### monitoring
###################

# hardware metrics per component: the DBMS while loading and benchmarking, the loader, the benchmarker, ...
components = experiment.monitoring_components()
for component, metrics in components.items():
    for metric, definition in metrics.items():
        print(component, metric, definition.get('title', ''))
        # dataframe, one row per second, one column per connection
        experiment.monitoring(metric, component)


###################
##### per query details
###################

# get measures of a query, one value per run, for plot, boxplot, histogramm
experiment.measures(query)
experiment.measures(query, name='execution')
experiment.measures(query, kind='throughput', name='session')
# get statistics as table
experiment.statistics(query)
experiment.statistics(query, name='execution')
experiment.statistics(query, kind='throughput', name='session')

# example: filter connections, ignore 1 warmup
experiment.statistics(query, connections=first_dbms, warmup=1)

# get all measured times of all queries in one table
experiment.times()

# get errors for query
errors = experiment.errors()
errors[errors['query'] == query]
# restrict to connection
errors[(errors['query'] == query) & (errors['connection'] == connection)]

# get query as sent
experiment.query_text(query, connection, run)

# get (sql) parameters of a query as dataframe
experiment.parameters(query)

# get the result set the connections are compared with
experiment.reference_result_set(query, run)

# get result set of a connection
# this only contains results if they differ
# the command dbmsinspect shows the differences
experiment.result_set(query, connection, run)


###################
##### per query aggregation
###################

# collect 3 aggregated metrics for query, show as table and bar chart
pd.DataFrame({
    'time_run_mean': experiment.statistics(query)['Mean'],
    'time_session_mean': experiment.statistics(query, name='session')['Mean'],
    'throughput_session_median': experiment.statistics(query, kind='throughput', name='session')['Median'],
})


###################
##### examples
###################

# colors by dbms
connection_colors = experiment.connection_colors(connections_by_dbms)

measures = experiment.measures(query)
# using colors in matplotlib plots
#import matplotlib.pyplot as plt
#measures.T.plot(color=[connection_colors[c] for c in measures.index])
#plt.show()


# Some plotly figures

# Plots
fig = go.Figure()
for name, values in measures.iterrows():
    fig.add_trace(go.Scatter(x=values.index, y=values, name=name, line=dict(color=connection_colors[name], width=1)))

fig.show()

# Boxplots
fig = go.Figure()
for name, values in measures.iterrows():
    fig.add_trace(go.Box(y=values, name=name, line=dict(color=connection_colors[name], width=1), boxmean='sd'))

fig.show()

# Histograms
fig = go.Figure(layout=go.Layout(barmode='overlay'))
for name, values in measures.iterrows():
    fig.add_trace(go.Histogram(x=values, name=name, opacity=0.75, marker=dict(color=connection_colors[name])))

fig.show()

# Table of statistics
df = experiment.statistics(query).round(2).reset_index()
fig = go.Figure(data=[go.Table(
    header=dict(values=list(df.columns), fill_color='paleturquoise', align='left'),
    cells=dict(values=df.T.values.tolist(), fill_color='lavender', align='left'))
])
fig.show()

# Table of aggregated measures
df = experiment.query_statistics('Mean').round(2).reset_index()
fig = go.Figure(data=[go.Table(
    header=dict(values=list(df.columns), fill_color='paleturquoise', align='left'),
    cells=dict(values=df.T.values.tolist(), fill_color='lavender', align='left'))
])
fig.show()

# Heatmap
df = experiment.query_statistics('factor').sort_index()
fig = go.Figure(data=[go.Heatmap(z=df.T.values.tolist(), x=df.index, y=df.columns, colorscale='Reds')])
# optionally fixed size
#fig.update_layout(autosize=False,height=2000)
fig.show()

# Bar
means = experiment.statistics(query)['Mean']
fig = go.Figure()
for name, value in means.items():
    fig.add_trace(go.Bar(x=[name], y=[value], name=name, marker=dict(color=connection_colors[name])))

fig.show()
