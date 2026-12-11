# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""Functions to calculate metrics related to parallel scaling of applications, and the plots of them.

The plots return the axes they drew on and show nothing themselves, as the module docstring of
`access.profiling.plotting_utils` explains.
"""

import math

import matplotlib.gridspec as gridspec
import matplotlib.pyplot as plt
import numpy as np
import xarray as xr
from matplotlib.axes import Axes
from matplotlib.transforms import Bbox

from access.profiling.metrics import ProfilingMetric
from access.profiling.plotting_utils import _calculate_column_widths


def parallel_speedup(stats: xr.Dataset, metric: ProfilingMetric, xcoordinate: str = "ncpus") -> xr.DataArray:
    """Calculates the parallel speedup from scaling data.

    The speedup is relative to the point where xcoordinate is smallest. xcoordinate may be a dimension of the data
    or any other coordinate along one, such as a number of nodes kept along the CPUs.

    Args:
        stats (Dataset): Scaling data, stored as a xarray dataset.
        metric (ProfilingMetric): Metric to use for the speedup calculation.
        xcoordinate (str): The coordinate the data scales along, e.g. "ncpus" (the default).

    Returns:
        DataArray: Parallel speedup.

    Raises:
        ValueError: If metric units are not time (e.g., seconds).
    """
    if stats[metric].pint.dimensionality != "[time]":
        raise ValueError("Metric units must be time (e.g., seconds)!")
    x = stats[xcoordinate]
    (dim,) = x.dims
    speedup = stats[metric].isel({dim: int(x.argmin(dim))}, drop=True) / stats[metric]
    speedup.name = "speedup"
    return speedup


def parallel_efficiency(stats: xr.Dataset, metric: ProfilingMetric, xcoordinate: str = "ncpus") -> xr.DataArray:
    """Calculates the parallel efficiency from scaling data.

    Args:
        stats (Dataset): Scaling data, stored as a xarray dataset.
        metric (ProfilingMetric): Metric to use for the efficiency calculation.
        xcoordinate (str): The coordinate the data scales along, e.g. "ncpus" (the default). See
            parallel_speedup.

    Returns:
        DataArray: Parallel efficiency.
    """
    speedup = parallel_speedup(stats, metric, xcoordinate)
    x = stats[xcoordinate]
    eff = speedup * (x.min() / x)
    eff = eff.pint.to("percent")
    eff.name = "parallel efficiency"
    return eff


def _curves(stat: xr.Dataset, metric: ProfilingMetric, xcoordinate: str) -> tuple[xr.DataArray, xr.DataArray]:
    """Returns the speedup and the efficiency of one dataset, as plot_scaling_metrics draws them.

    Every point is relative to the timing at the smallest value of xcoordinate, so a region without one there, or
    with a timing of zero, is refused. A timing of zero elsewhere gives an infinite speedup, which is left out of the
    curves, as a missing timing is.

    Args:
        stat (xr.Dataset): The timings of one series.
        metric (ProfilingMetric): The metric to compute them from.
        xcoordinate (str): The coordinate the data scales along.

    Returns:
        tuple[xr.DataArray, xr.DataArray]: The speedup and the efficiency, NaN wherever they are not finite.

    Raises:
        ValueError: If the metric is not a time, or if a region has no timing, or a timing of zero, at the smallest
            value of xcoordinate.
    """
    speedup = parallel_speedup(stat, metric, xcoordinate)
    x = stat[xcoordinate]
    (dim,) = x.dims
    starts = stat[metric].isel({dim: int(x.argmin(dim))}).pint.dequantify()
    for region in stat.region.values:
        start = float(starts.sel(region=region))
        if math.isnan(start) or start == 0:
            raise ValueError(
                f"The region '{region}' has no timing, or a timing of zero, at the smallest value of "
                f"'{xcoordinate}', {x.min().item()}, which its speedup and its efficiency are relative to. Plot it "
                "without that value, or leave the region out."
            )
    efficiency = parallel_efficiency(stat, metric, xcoordinate)
    return speedup.where(np.isfinite(speedup)), efficiency.where(np.isfinite(efficiency))


def plot_scaling_metrics(
    stats: list[xr.Dataset],
    metric: ProfilingMetric,
    xcoordinate: str = "ncpus",
    xlabel: str | None = None,
    first_col_fraction: float = 0.4,
) -> tuple[Axes, Axes]:
    """Plots parallel speedup and efficiency from a list of datasets, with a table of the timings beneath.

    Each dataset is a series of its own, such as the experiments of one setting of a study that varied one: its
    speedup and its efficiency are relative to its own smallest value of xcoordinate, and its ideal speedup starts
    there and runs over its own values. The table has a column for every value of xcoordinate that any of the
    datasets has, and leaves a cell empty where a dataset has no value there.

    A timing of zero has no finite speedup, and a missing one (NaN) has none at all, so such a point is left out of
    the curves, while the table still shows it. A region with either at the smallest value of xcoordinate of its
    dataset is refused, since every point of its curves is relative to that one.

    The figure is made with pyplot and shown by nothing here, as the other plots of this package are not.

    Args:
        stats (list[xr.Dataset]): The raw times to plot.
        metric (ProfilingMetric): The metric to plot for each stat.
        xcoordinate (str): The x-axis variable e.g. "ncpus".
        xlabel (str | None): Optional custom label for the x-axis of both subplots. If None, the
            default label derived from xcoordinate is kept.
        first_col_fraction (float): The fraction of table width to assign to the row labels. Default 0.4.

    Returns:
        tuple[Axes, Axes]: The axes of the speedup and of the efficiency. The table of timings is on a third axes of
            the same figure.

    Raises:
        ValueError: If the metric is not a time, if a dataset has one value of xcoordinate more than once, if a
            region has no timing, or a timing of zero, at the smallest value of xcoordinate of its dataset, or if
            first_col_fraction is not between 0.0 (inclusive) and 1.0 (exclusive).
        IndexError: If stats is empty.
    """

    # The units of the table's title are those of the first dataset, which every dataset of one metric shares.
    reference = stats[0]

    # Every value any dataset has, so that the table has a column for each and the ideal efficiency spans them all.
    x_values = sorted({x for stat in stats for x in stat[xcoordinate].values.tolist()})

    # Everything is worked out and checked before the figure is made, so that an error leaves no empty figure for a
    # notebook to show: the speedup and the efficiency of each dataset, the table of raw timings and its widths.
    tbl = [[xlabel if xlabel is not None else xcoordinate] + x_values]  # first row
    curves = []
    # The last value of the series that start at each value, so that an ideal line runs no further than they do.
    ends: dict[float, float] = {}
    for stat in stats:
        xs = stat[xcoordinate].values.tolist()
        if repeated := sorted({x for x in xs if xs.count(x) > 1}):
            raise ValueError(
                f"A dataset has the values {repeated} of '{xcoordinate}' more than once, so each of its timings could "
                "not have a column of the table. Give each dataset one value of each."
            )
        curves.append(_curves(stat, metric, xcoordinate))
        ends[min(xs)] = max(ends.get(min(xs), max(xs)), max(xs))
        for region in stat.region.values:
            # By value rather than by position, so that a dataset without some of the values leaves their cells
            # empty instead of moving its timings under the wrong heading.
            values = stat[metric].sel(region=region).pint.dequantify()
            timings = dict(zip(xs, values.values.tolist(), strict=True))
            tbl.append([region] + [f"{timings[x]:.2f}" if x in timings else "" for x in x_values])
    col_widths = _calculate_column_widths(tbl, first_col_fraction)

    # setup plots
    fig = plt.figure(figsize=(15, 6))
    # using gridspec so table can be added
    gs = gridspec.GridSpec(2, 2, height_ratios=[3, 1], hspace=0.3)
    ax1, ax2 = fig.add_subplot(gs[0, 0]), fig.add_subplot(gs[0, 1])
    ax_tbl = fig.add_subplot(gs[1, :])

    # The ceiling spans every dataset, so it is set once rather than per dataset. Resetting it inside the
    # loop would fit the axis to the last dataset alone and clip the curves of all the others - which is
    # the very silent dropping the dequantify below exists to prevent.
    max_eff = 100

    for stat, (speedup, efficiency) in zip(stats, curves, strict=True):
        # plots speedup and efficiency on their respective axes. Regions are selected by name, whichever order
        # the dimensions of the data come in.
        for region in stat.region.values:
            speedup.sel(region=region).plot.line(x=xcoordinate, ax=ax1, marker="o", label=region)
            efficiency.sel(region=region).plot.line(x=xcoordinate, ax=ax2, marker="o", label=region)
            # find max efficiency for setting efficiency axis
            # pint compares a bare number against a percent Quantity's fractional (base-unit) magnitude rather
            # than its percent magnitude, so dequantify first or values above 100% get silently dropped.
            max_eff = max(max_eff, float(efficiency.sel(region=region).max().pint.dequantify()))

    # ideal speedup/scaling: one line from each point a series starts at, since each is relative to its own start,
    # running over the values of those series. One running further would stretch the axis past every curve.
    for index, start in enumerate(sorted(ends)):
        later = [x for x in x_values if start <= x <= ends[start]]
        ax1.plot(later, [x / start for x in later], "k:", label="ideal" if index == 0 else None)
    ax2.plot(x_values, [100] * len(x_values), "k:", label="ideal")

    # formatting
    ax1.legend()
    ax1.grid()
    ax2.grid()
    ax2.set_ylim((0, 1.1 * max_eff))
    ax1.set_title("Parallel Speedup")
    ax2.set_title("Parallel Efficiency")
    if xlabel is not None:
        ax1.set_xlabel(xlabel)
        ax2.set_xlabel(xlabel)
    ax_tbl.axis("off")
    tbl_chart = ax_tbl.table(
        tbl,
        bbox=Bbox.from_bounds(0.05, 0, 0.9, 1),
        cellLoc="center",
        colWidths=col_widths,
    )
    ax_tbl.set_title(f"Timings ({reference[metric].pint.units})")
    for i in range(len(tbl[0])):
        tbl_chart[(0, i)].set_text_props(weight="bold")
    for i in range(len(tbl)):
        tbl_chart[(i, 0)].set_text_props(weight="bold")

    return ax1, ax2


def plot_component_scaling(
    stats: list[xr.Dataset],
    metric: ProfilingMetric,
    xcoordinate: str = "ncpus",
    xlabel: str | None = None,
    ylabel: str | None = None,
    ax: Axes | None = None,
) -> Axes:
    """Plots a metric against the cores each component was given, one line per region.

    This asks a different question from plot_scaling_metrics. That one reads every component against the
    whole job, which is what a scaling study costs; this one reads each component against its own cores,
    which is what tells you whether giving the ocean more of them bought anything. Two components therefore
    sit on different points of the same axis, and each line carries the label of its region. Region names are
    only unique within one log, so two components may well each have a "Total", which then need labels of their
    own.

    The metric is plotted as it stands rather than turned into a speedup, so there is no baseline to choose. It
    must be a time, since the ideal below is that of a time. A rate, such as the work done per day, would double as
    the cores double, and the cost of the cores would stay flat. `ProfilingResults.plot_metric` plots any
    metric against a component's cores, given `component_cores`, and draws no ideal.

    The data comes as a list rather than a mapping because the same log may appear more than once: a log
    holding several components' regions is read once per component, each time against different cores.

    Every curve is drawn with the one it would be if the component scaled perfectly: the same time at the
    fewest cores it was given, halving as those cores double. The two meet at the left by construction, and
    how far the measured curve rises above its ideal to the right is what the extra cores did not buy.

    Both axes are logarithmic, which is what makes an ideal a straight line: halving the time for twice the
    cores is a constant step down for a constant step along, so perfect scaling falls at a slope of one in
    every direction. Against plain axes an ideal is a hyperbola, and over the right-hand half of such a
    plot every curve looks flat whether it is scaling or not; straight is a shape the eye can judge
    departures from. It also gives room to regions that differ by orders of magnitude, which the regions of
    one component commonly do.

    A metric of zero cannot be shown on a logarithmic axis and is dropped from the curve it belongs to. A
    region that took no measurable time is not one a scaling plot has anything to say about. A region with no time
    (NaN), or a time of zero, at the fewest cores it was given is refused, since that is where its ideal starts.

    The figure carries no title. What it is saying belongs in the caption of whatever it goes into, and
    the y axis already names the metric.

    Note that a region measuring a wait rather than work sits above its ideal and climbs - MOM5's
    oasis_recv and the ACCESS-OM3 couplers do, since a component given more cores finishes its own work
    sooner and waits longer on the components that have not.

    Args:
        stats (list[xr.Dataset]): The data to plot, one dataset per component. Each holds the regions read against
            that component's cores, its region coordinate being the label each curve is to carry.
        metric (ProfilingMetric): The metric to plot, which labels the y axis unless ylabel is given.
        xcoordinate (str): The coordinate holding the core counts. Default: "ncpus".
        xlabel (str | None): Optional label for the x-axis. If None, a default naming the component's own
            cores is used, since the coordinate name alone reads as the whole job's.
        ylabel (str | None): Optional label for the y-axis. If None, the metric names it.
        ax (Axes | None): The axes to draw on. None (the default) draws on a figure of its own.

    Returns:
        Axes: The axes the lines are drawn on.

    Raises:
        ValueError: If the metric is not a time, or if a region has no time, or a time of zero, at the fewest cores
            it was given.
    """
    if metric.units.dimensionality != "[time]":
        raise ValueError(
            f"The metric '{metric.name}' is in {metric.units}, not a time. The ideal of a component scaling plot "
            "halves as the cores double, which only a time does. Plot another metric against a component's cores "
            "with ProfilingResults.plot_metric and component_cores, which draws no ideal."
        )
    # Every curve and its ideal are worked out before the figure is made, so that an error leaves no figure open.
    curves = []
    ideals = []
    for stat in stats:
        for region in stat.region.values:
            values = stat[metric].sel(region=region)

            # What this curve would be if every core it was given were bought in full, anchored where it
            # starts. Taken from the magnitudes, as the measured curve is plotted from them.
            cores = values[xcoordinate].values
            times = values.pint.dequantify().values
            start = times[cores.argmin()]
            if math.isnan(start) or start == 0:
                raise ValueError(
                    f"The region '{region}' has no time, or a time of zero, at the fewest cores it was given, "
                    f"{cores.min()}, where its ideal starts. Plot it without those cores, or leave the region out."
                )
            # A logarithmic axis would draw a zero at its foot rather than leave it out.
            curves.append((region, values.where(values.pint.dequantify() != 0)))
            ideals.append((cores, start * cores.min() / cores))

    own_figure = ax is None
    if ax is None:
        _, ax = plt.subplots(figsize=(10, 6))

    for region, values in curves:
        values.plot.line(x=xcoordinate, ax=ax, marker="o", label=region)

    # After the measured curves rather than beside each of them, which puts the references on top of what
    # they are references for and leaves them at the end of the legend. One colour and one label for all of
    # them: they say the same thing about every curve, so saying it once says it.
    for index, (cores, ideal) in enumerate(ideals):
        ax.plot(cores, ideal, "k-", label="Ideal" if index == 0 else None)

    ax.set_xscale("log")
    ax.set_yscale("log")

    ax.set_xlabel(xlabel if xlabel is not None else "Cores assigned to the component")
    ax.set_ylabel(ylabel if ylabel is not None else f"{metric.name} ({metric.units})")
    # Cleared rather than never set: plotting one region at a time leaves xarray titling the axes after
    # the region it selected, which names whichever curve happened to be drawn last.
    ax.set_title("")
    ax.legend()
    ax.grid(linestyle="--", alpha=0.7)
    if own_figure:
        ax.figure.tight_layout()

    return ax
