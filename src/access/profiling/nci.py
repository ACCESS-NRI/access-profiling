# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""What the jobs of a study cost on NCI's Gadi, in service units.

NCI charges a job on Gadi in service units (SU), for the walltime it used rather than the walltime it requested:

```text
SU = charge rate of the queue x max(CPUs requested, memory requested / memory per CPU of the queue's nodes) x hours
```

The charge rate depends on the queue, and the rates here are those NCI's Queue Limits page states,
<https://opus.nci.org.au/spaces/Help/pages/236881198/Queue+Limits>, for the queues of Gadi's CPU nodes. They have to
follow that page if NCI changes them. `with_cost` charges for the CPUs alone: the number of CPUs of the job, which is
the number of whole nodes' cores where a job takes more than one node. A job that asked for more memory than its CPUs'
share of a node is charged more by NCI than that.

pint knows no service unit, so this module defines `SU` in pint's application registry, which `pint.Unit` reads. It
defines it only where the registry lacks it, and makes the units it computes in once, at import, as
`access.profiling.run_length` does for `model_year` and says why.
`service_units` and `service_units_per_model_year` are not statistics over the calls or the PEs, as the metrics of
`access.profiling.metrics` are, but quantities of the whole job, so they are named for what they are, with no suffix.
"""

from collections.abc import Mapping
from types import MappingProxyType

from pint import Unit

from access.profiling.metrics import ProfilingMetric, tmax
from access.profiling.model_years import _job_times, _known_model_years
from access.profiling.results import ProfilingResults, Region
from access.profiling.run_length import _define_base_unit, model_year

# NCI's service unit, which pint does not know. It is a dimension of its own, since a charge is neither a time nor a
# count, and its name is its symbol, so that the units of a metric print as "SU" and "SU / model_year".
_define_base_unit("SU", "service_unit")

# The units of a charge rate, made at import as those of the metrics are.
_SU_PER_HOUR = Unit("SU / hour")

GADI_CHARGE_RATES: Mapping[str, float] = MappingProxyType(
    {
        "normal": 2.0,
        "express": 6.0,
        "hugemem": 3.0,
        "megamem": 5.0,
        "normalsr": 2.0,
        "expresssr": 6.0,
        "normalbw": 1.25,
        "expressbw": 3.75,
        "hugemembw": 1.25,
        "megamembw": 1.25,
        "normalsl": 1.5,
    }
)
"""The service units each queue of Gadi's CPU nodes charges for one CPU for one hour, keyed by the queue's name."""

COST_LOG: str = "cost"
"""The log `with_cost` adds, read as `Region("cost", "job")`."""

service_units = ProfilingMetric("service units", Unit("SU"), "Service units NCI charges for the job")
"""Service units NCI charges for the job of an experiment: its CPUs, times the hours charged, times the charge rate of
its queue."""
service_units_per_model_year = ProfilingMetric(
    "service units per model year", Unit("SU / model_year"), "Service units NCI charges per model year simulated"
)
"""Service units NCI charges for the job of an experiment, divided by the model years one run simulates."""


def with_cost(results: ProfilingResults, queue: str, *, job: Region) -> ProfilingResults:
    """Returns results adding what the job of each experiment cost on NCI's Gadi.

    NCI charges a job for the walltime it used, times the CPUs it was charged for, times the charge rate of its
    queue. No log records that walltime, so you name the region whose `tmax` stands for it: one that spans the
    job whose CPUs `ncpus` counts. The results gain a log of their own, "cost", with one region, "job", which
    holds three metrics:

    - `tmax`: the time of the region you named, which is the time charged.
    - `service_units`: what NCI charges for that time, in its service units (SU). That is the CPUs of the
      experiment, times the hours, times the charge rate of the queue.
    - `service_units_per_model_year`: that cost, divided by the model years one run of the experiment simulates.

    The other logs are kept as they are, and the cost is read as any other region is. For example, the cost of
    each experiment of a Payu study, at the best of its runs:

    ```python
    best = results.select_best_run(Region("payu", "payu_model_run_duration_seconds"))
    costed = with_cost(best, "normalsr", job=Region("payu", "payu_total_duration_seconds"))
    costed.table(Region("cost", "job"), "ncpus", metric=service_units)
    ```

    For an experiment run by Payu, `payu_total_duration_seconds` in the log "payu" spans Payu's run, from its
    setup to its archiving. It leaves out only what the job does before Payu starts timing it and after Payu
    stops. `payu_model_run_duration_seconds` spans the model's run alone, so it gives a lower cost. For a Rose suite,
    `ncpus` counts the CPUs of the UM's task, so the region is the time of one of its tasks, such as its region in the
    log "cylc_tasks". The Cylc suite log's `pipeline_elapsed_time` spans every task of every cycle, so it is not the
    time of one job. The model years are those `access.profiling.model_years.with_model_years_per_day` divides by too.

    NCI charges a job for the larger of its CPUs and the memory it asked for, counted in the memory that each
    CPU of the queue comes with. Only the CPUs are counted here, so a job that asked for more memory than its
    CPUs come with cost more than this says.

    An experiment whose application states no run length, as ACCESS-rAM3 and ACCESS-CM3 state none, is given
    its service units only, with a warning. So is an experiment whose model years could not be read, such as a
    run length in days in a calendar with leap years, with a warning that names it and says why. The datasets are
    deep copies, and the results this is called on are left as they were.

    Args:
        results (ProfilingResults): The results to add the cost to.
        queue (str): The Gadi queue the jobs ran in, which sets the charge rate, such as "normal" or "normalsr":
            one of the keys of `GADI_CHARGE_RATES`.
        job (Region): The region whose `tmax` is the time NCI charged for, in a log of the job whose CPUs
            `ncpus` counts.

    Returns:
        ProfilingResults: The results, with the log "cost" added to each experiment.

    Raises:
        TypeError: If `job` is not one Region.
        ValueError: If the queue is not one of `GADI_CHARGE_RATES`, if these results hold no experiments, if their
            profiling data still has a 'run' dimension, if an experiment has no `tmax` of the region, or more
            than one, if an experiment has a log named "cost" already, or if the number of CPUs of an experiment
            could not be read.
    """
    if queue not in GADI_CHARGE_RATES:
        raise ValueError(
            f"There is no charge rate for the queue {queue!r}. The queues of Gadi with one are "
            f"{list(GADI_CHARGE_RATES)}."
        )
    charge = GADI_CHARGE_RATES[queue] * _SU_PER_HOUR
    times = _job_times(results, job, ["ncpus"])
    times[service_units] = (times[tmax] * times["ncpus"] * charge).pint.to(service_units.units)
    years = _known_model_years(results, without=[service_units_per_model_year])
    data = {}
    for exp_name in results.experiments:
        cost = times.sel(experiment=exp_name, drop=True)
        if exp_name in years:
            cost[service_units_per_model_year] = (cost[service_units] / (years[exp_name] * model_year)).pint.to(
                service_units_per_model_year.units
            )
        data[exp_name] = cost
    return results.with_log(COST_LOG, data)
