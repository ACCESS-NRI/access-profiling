# Managers

A manager runs a profiling study. It creates the experiments, or registers existing ones, submits them and follows their
status. It can also archive them, and read their logs into [results](results.md), which select, plot and compare
them.
[`ProfilingManager`][access.profiling.manager.ProfilingManager] does everything that is the same for all workflow
engines, and each subclass adds what is specific to one engine. The managers for the workflow engines of the ACCESS
models are documented under [Payu](payu.md) and [Cylc and Rose](cylc-rose.md).

::: access.profiling.manager

A notebook usually starts by printing the versions of the packages it runs with, which
[`show_versions`][access.profiling.versions.show_versions] does.

::: access.profiling.versions

The guide to writing a study notebook ships with the package, and `python -m access.profiling guide` prints it, which
the module below does.

::: access.profiling.__main__
