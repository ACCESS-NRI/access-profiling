# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""Classes and utilities to define profiling metrics.

A metric is one quantity a parser reports for each profiling region: a time, a count, or the processing element
(PE) on which something was recorded. A `ProfilingMetric` couples a name with units and a description, and parsed
data is keyed by the metric objects themselves, so `dataset[tavg]` rather than `dataset["average time"]`.

**What the predefined metrics are statistics of**

The timers the parsers in this package read - FMS's `mpp_clock`s, the UM's timer summary, ESMF's profile summary
and CICE's timers - all report the same kind of statistic. Each PE accumulates the time it spends in a region over
every call to it, and the timer then summarises those per-PE totals across the PEs that ran the region:

- `tmin`, `tmax`, `tavg`, `tmed` and `tstd` are the minimum, maximum, mean, median and standard deviation across
  PEs of the total time spent in the region.
- `tfrac` is that mean as a fraction of the total runtime.
- `count` is the number of times the region was entered.
- `pemin` and `pemax` are the PEs on which the minimum and maximum times were recorded.

Logs that record one elapsed time per region rather than a distribution over PEs - Payu's job timings, the Cylc
suite log and task database, and the UM's total walltime - store it as `tmax`.

**Metrics computed rather than parsed**

No log reports what an experiment cost or how fast it simulated. `ProfilingResults.with_cost` computes both from the
`tmax` of a region spanning the job, which stands for the walltime NCI charges for, with the CPUs the job was charged
for and the model years one run simulates:

- `service_units` is what NCI charges for the job, in its service units (SU).
- `service_units_per_model_year` is that cost divided by the model years one run simulates.
- `model_years_per_day` is the model years one run simulates, divided by the time charged in days.

pint knows no service unit, so this module defines `SU` in pint's application registry, which `pint.Unit` reads.
It defines `model_year` there too, as a dimension of its own. pint's `year` is a Julian year of 365.25 days, so a
model year counted in it would convert to days, or cancel against a day, in whatever calendar the model ran. A
larger number of model years per day is better, unlike every other metric here, which is why a metric says which
way is better: the selections and the plots that keep the best of several experiments keep the largest of it.

**Naming new metrics**

Metrics are classified by the dimension(s) they aggregate over:

- `call`: a single invocation of a profiling region. Statistics over this dimension describe how timing varies
  across repeated calls to the same region within one run.
- `pe`: a processing element (MPI process). Statistics over this dimension describe how timing varies across
  parallel processes for a given call (or a call-aggregated value).
- `call_pe`: both dimensions simultaneously - global statistics across all calls and PEs.

New metric names encode the aggregation dimension(s) as underscore-separated suffixes, `<base>_<stat>_<dimension>`:

| Name | Meaning |
|---|---|
| `tavg_max_pe` | maximum across PEs of the per-call average time |
| `t_min_call_pe` | global minimum across both calls and PEs |

The pre-defined constants below keep their short legacy names. In this convention they are statistics over the
`pe` dimension of a value aggregated over calls, so their implicit suffix is `_pe`. New metrics should always make
the dimension suffix explicit.

The metrics computed rather than parsed, `service_units`, `service_units_per_model_year` and `model_years_per_day`,
are the exception. They are not statistics over any of these dimensions, but quantities of the whole job, so they
are named for what they are, with no suffix.
"""

from pint import Unit, get_application_registry

# NCI's service unit, which pint does not know. It is a dimension of its own, since a charge is neither a time nor a
# count, and its name is its symbol, so that the units of a metric print as "SU" and "SU / model_year".
get_application_registry().define("SU = [service_unit]")
# A year of the model's calendar: the module docstring says why it is a dimension of its own.
get_application_registry().define("model_year = [model_time]")


class ProfilingMetric:
    """A quantity reported for each profiling region, with its units and a description.

    Metrics are compared by identity: the parsed data is keyed by the metric objects, so a metric is looked up with
    the object itself rather than with its name. The description is used as the title of the bar charts plotting
    the metric.
    """

    def __init__(self, name: str, units: Unit, description: str, *, larger_is_better: bool = False):
        """Class representing a profiling metric.

        Args:
            name (str): Name of the metric.
            units (pint.Unit): Units of the metric.
            description (str): Description of the metric.
            larger_is_better (bool): Whether a larger value is the better one, as for a rate. False (the default)
                for a time or a cost, where the smaller is better.

        Raises:
            ValueError: If name or description are empty or whitespace-only strings.
        """

        if not name.strip():
            raise ValueError("Metric name cannot be empty!")

        if not description.strip():
            raise ValueError("Metric description cannot be empty!")

        self._name = name
        self._units = units
        self._description = description
        self._larger_is_better = larger_is_better

    @property
    def name(self) -> str:
        """Returns the name of the metric, which is also what the metric prints as."""
        return self._name

    @property
    def units(self) -> Unit:
        """Returns the units the metric's values are in."""
        return self._units

    @property
    def description(self) -> str:
        """Returns the description of the metric."""
        return self._description

    @property
    def larger_is_better(self) -> bool:
        """Returns whether a larger value of the metric is the better one, which a selection keeps."""
        return self._larger_is_better

    def __str__(self) -> str:
        return self._name

    def __repr__(self) -> str:
        """Returns the name and the units of the metric, which is how a message names it.

        A dataset is keyed by the metric objects, so a message about one of its variables, such as xarray's for a key
        it does not hold, shows them by this rather than by an address in memory. It is deliberately not a call that
        makes one: a metric is a key by identity, so a second one made with the same name is another key, and the
        metric to use is the one its module defines, such as `tmax` in `access.profiling.metrics`.
        """
        return f"<ProfilingMetric {self._name!r} [{self._units}]>"


# The metrics the parsers in this package report; the module docstring says what each one is a statistic of.
count = ProfilingMetric("count", Unit("dimensionless"), "Number of calls to region")
"""Number of times the region was entered."""
tmin = ProfilingMetric("minimum time", Unit("second"), "Minimum across PEs of the total time spent in the region")
"""Minimum across PEs of the total time spent in the region."""
tmax = ProfilingMetric("maximum time", Unit("second"), "Maximum across PEs of the total time spent in the region")
"""Maximum across PEs of the total time spent in the region, or the one elapsed time of logs that record no more."""
pemin = ProfilingMetric("minimum PE", Unit("dimensionless"), "PE on which the minimum time was recorded")
"""PE on which the minimum time was recorded."""
pemax = ProfilingMetric("maximum PE", Unit("dimensionless"), "PE on which the maximum time was recorded")
"""PE on which the maximum time was recorded."""
tavg = ProfilingMetric("average time", Unit("second"), "Mean across PEs of the total time spent in the region")
"""Mean across PEs of the total time spent in the region."""
tmed = ProfilingMetric("median time", Unit("second"), "Median across PEs of the total time spent in the region")
"""Median across PEs of the total time spent in the region."""
tstd = ProfilingMetric(
    "time std", Unit("second"), "Standard deviation across PEs of the total time spent in the region"
)
"""Standard deviation across PEs of the total time spent in the region."""
tfrac = ProfilingMetric("time fraction", Unit("%"), "Mean time in the region as a fraction of the total runtime")
"""Mean across PEs of the total time spent in the region, as a percentage of the total runtime."""

# The metrics ProfilingResults.with_cost computes from the tmax of the job; the module docstring says what each one is.
service_units = ProfilingMetric("service units", Unit("SU"), "Service units NCI charges for the job")
"""Service units NCI charges for the job of an experiment: its CPUs, times the hours charged, times the charge rate of
its queue."""
service_units_per_model_year = ProfilingMetric(
    "service units per model year", Unit("SU / model_year"), "Service units NCI charges per model year simulated"
)
"""Service units NCI charges for the job of an experiment, divided by the model years one run simulates."""
model_years_per_day = ProfilingMetric(
    "model years per day",
    Unit("model_year / day"),
    "Model years simulated per day of the job",
    larger_is_better=True,
)
"""Model years one run simulates, divided by the time charged for its job in days. A larger value is better."""
