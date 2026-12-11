# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""How many model years each experiment of a climate model simulates per day of its job.

How fast a climate model runs is told in model years per day: the model years one run simulates, divided by the time
of its job in days. No log records it. `with_model_years_per_day` computes it from the `tmax` of a region spanning the
job, which you name, and from the model years the workflow engine read when the experiment was parsed, which
`ParsedExperiment.attrs` holds under `access.profiling.run_length.MODEL_YEARS`. The results gain a log of their own,
"throughput", with one region, "job", read as any other region is.

`model_years_per_day` is not a statistic over the calls or the PEs, as the metrics of `access.profiling.metrics` are,
but a quantity of the whole job, so it is named for what it is, with no suffix. A larger value of it is better, which
it says with `larger_is_better`: the selections and the plots that keep the best of several experiments keep the
largest.

`_job_times` and `_known_model_years` read the time of each job and the model years of each experiment, for this
module and for `access.profiling.nci`, which charges for the same time.
"""

import logging
from collections.abc import Sequence

import xarray as xr
from pint import Unit

from access.profiling.metrics import ProfilingMetric, tmax
from access.profiling.results import ProfilingResults, Region
from access.profiling.run_length import MODEL_YEARS, model_year

logger = logging.getLogger(__name__)

JOB_REGION: str = "job"
"""The region of the logs that `with_model_years_per_day` and `access.profiling.nci.with_cost` add."""

THROUGHPUT_LOG: str = "throughput"
"""The log `with_model_years_per_day` adds, read as `Region("throughput", "job")`."""

model_years_per_day = ProfilingMetric(
    "model years per day",
    Unit("model_year / day"),
    "Model years simulated per day of the job",
    larger_is_better=True,
)
"""Model years one run simulates, divided by the time of its job in days. A larger value is better."""


def _job_times(results: ProfilingResults, job: Region, coords: Sequence[str] = ()) -> xr.Dataset:
    """Returns the time of the job of every experiment, which is the `tmax` of the region named for it.

    The region is relabelled "job", so that a log made of the dataset holds one region of that name, whatever region
    stood for the job.

    Args:
        results (ProfilingResults): The results to read.
        job (Region): The region whose `tmax` is the time of the job, in a log of that job.
        coords (Sequence[str]): Coordinates to add along `experiment`, as `ProfilingResults.gather` adds them, such
            as "ncpus". Empty by default.

    Returns:
        xr.Dataset: The `tmax` of every experiment, along `experiment` and `region`.

    Raises:
        TypeError: If `job` is not one Region.
        ValueError: For the reasons `ProfilingResults.gather` gives, or if an experiment has more than one `tmax` of
            the region, such as one for each PE.
    """
    if not isinstance(job, Region):
        raise TypeError(
            "The time of a job is that of one region, given as a Region, such as "
            f"Region('payu', 'payu_total_duration_seconds'). Got {job!r}."
        )
    times = results.gather(job, coords, metric=tmax).assign_coords(region=[JOB_REGION])
    for exp_name in results.experiments:
        extra = sorted(set(results.data[exp_name][job.log][tmax].dims) - {"region"})
        if extra:
            raise ValueError(
                f"The region '{job.name}' of log '{job.log}' has a {tmax} for each of {extra} in experiment "
                f"'{exp_name}', so it is not the time of one job. Name a region with one time."
            )
    return times


def _known_model_years(results: ProfilingResults, without: Sequence[ProfilingMetric]) -> dict[str, float]:
    """Returns the model years one run of each experiment simulates, where they are known.

    The others are named in warnings, which say that they go without the metrics computed from them. An experiment
    whose model years could not be read is named with the reason. Those whose workflow engine or application reads no
    run length are named together: ACCESS-rAM3 and ACCESS-CM3 state none, for example.

    Args:
        results (ProfilingResults): The results to read.
        without (Sequence[ProfilingMetric]): The metrics that an experiment without its model years goes without.

    Returns:
        dict[str, float]: The model years of each experiment where they are known, keyed by its name.
    """
    metrics = " and no ".join(str(metric) for metric in without)
    known = {}
    no_run_length = []
    for exp_name, experiment in results.experiments.items():
        if experiment.attrs_error is not None:
            logger.warning(
                f"The model years of experiment '{exp_name}' could not be read, so it is given no {metrics}: "
                f"{experiment.attrs_error}"
            )
        elif experiment.attrs.get(MODEL_YEARS) is None:
            no_run_length.append(exp_name)
        else:
            known[exp_name] = experiment.attrs[MODEL_YEARS]
    if no_run_length:
        logger.warning(
            f"{results.application.name!r} reads no run length from experiments {no_run_length}, so they are given "
            f"no {metrics}."
        )
    return known


def with_model_years_per_day(results: ProfilingResults, *, job: Region) -> ProfilingResults:
    """Returns results adding how many model years each experiment simulates per day of its job.

    No log records the time of the job, so you name the region whose `tmax` stands for it, as for
    `access.profiling.nci.with_cost`. The results gain a log of their own, "throughput", with one region, "job",
    which holds two metrics:

    - `tmax`: the time of the region you named, which is the time of the job.
    - `model_years_per_day`: the model years one run simulates, divided by that time in days.

    The other logs are kept as they are, and the throughput is read as any other region is. For example, the model
    years per day of each experiment of a Payu study, at the best of its runs:

    ```python
    best = results.select_best_run(Region("payu", "payu_model_run_duration_seconds"))
    fast = with_model_years_per_day(best, job=Region("payu", "payu_total_duration_seconds"))
    fast.table(Region("throughput", "job"), "ncpus", metric=model_years_per_day)
    ```

    The model years are those of one Payu run, or of one cycle of a Rose suite, which the UM's task simulates, read
    from the experiment's configuration when it is parsed. An experiment whose application states no run length, as
    ACCESS-rAM3 and ACCESS-CM3 state none, is given the time of its job alone, with a warning. So is an experiment
    whose model years could not be read, such as a run length in days in a calendar with leap years, with a warning
    that names it and says why. The datasets are deep copies, and the results this is called on are left as they
    were.

    Args:
        results (ProfilingResults): The results to add the throughput to.
        job (Region): The region whose `tmax` is the time of the job.

    Returns:
        ProfilingResults: The results, with the log "throughput" added to each experiment.

    Raises:
        TypeError: If `job` is not one Region.
        ValueError: If these results hold no experiments, if their profiling data still has a 'run' dimension, if an
            experiment has no `tmax` of the region, or more than one, or if an experiment has a log named
            "throughput" already.
    """
    times = _job_times(results, job)
    years = _known_model_years(results, without=[model_years_per_day])
    data = {}
    for exp_name in results.experiments:
        throughput = times.sel(experiment=exp_name, drop=True)
        if exp_name in years:
            throughput[model_years_per_day] = (years[exp_name] * model_year / throughput[tmax]).pint.to(
                model_years_per_day.units
            )
        data[exp_name] = throughput
    return results.with_log(THROUGHPUT_LOG, data)
