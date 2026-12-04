# Metrics

A metric is a quantity a parser reports for each region. The constants here are the ones the parsers in this
package use, and those that `ProfilingResults.with_cost` computes from them.

::: access.profiling.metrics

The charge rates of NCI's Gadi, which `ProfilingResults.with_cost` charges the job of each experiment at, are in a
module of their own:

::: access.profiling.nci
