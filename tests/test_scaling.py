# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

from unittest import mock

import matplotlib.pyplot as plt
import numpy as np
import pint
import pytest
import xarray as xr
from conftest import legend_labels
from matplotlib.figure import Figure
from matplotlib.ticker import LogLocator

from access.profiling.metrics import ProfilingMetric, count, tavg
from access.profiling.scaling import (
    parallel_efficiency,
    parallel_speedup,
    plot_component_scaling,
    plot_scaling_metrics,
)


@pytest.fixture()
def simple_scaling_data():
    """Fixture instantiating a dataset containing scaling data.

    The mock data contains two regions, "Region 1" and "Region 2", and two metrics, hits and tavg.
    Hits are always [1, 2] while tavg depends on the number of CPUs:
        - For 1 CPU: [600365 s, 2.345388 s]
        - For 2 CPUs: [300182.5 s, 1.172694 s]
        - For 4 CPUs: [300182.5 s, 1.172694 s]
    """
    ncpus = [1, 2, 4]
    datasets = []
    for n in ncpus:
        datasets.append(
            xr.Dataset(
                data_vars={
                    count: xr.DataArray([[1, 2]], dims=["ncpus", "region"]),
                    tavg: xr.DataArray(
                        [[value / min(n, 2) for value in [600365, 2.345388]]], dims=["ncpus", "region"]
                    ).pint.quantify("seconds"),
                },
                coords={"region": ["Region 1", "Region 2"], "ncpus": [n]},
            )
        )
    return xr.concat(datasets, dim="ncpus")


def test_parallel_speedup(simple_scaling_data):
    """Test parallel speedup calculation."""
    speedup = parallel_speedup(simple_scaling_data, tavg)

    assert speedup.shape == (2, 3)
    assert speedup.name == "speedup"
    assert str(speedup.pint.units) == "dimensionless"
    assert speedup.attrs == {}
    assert list(speedup.coords) == ["region", "ncpus"]
    assert list(speedup["ncpus"].values) == [1, 2, 4]
    assert list(speedup["region"].values) == ["Region 1", "Region 2"]
    speedup = speedup.pint.dequantify()  # Dequantify to remove warnings when getting values
    assert speedup.sel(ncpus=1, region="Region 1").values == pytest.approx(1.0)
    assert speedup.sel(ncpus=2, region="Region 1").values == pytest.approx(2.0)
    assert speedup.sel(ncpus=4, region="Region 1").values == pytest.approx(2.0)
    assert speedup.sel(ncpus=1, region="Region 2").values == pytest.approx(1.0)
    assert speedup.sel(ncpus=2, region="Region 2").values == pytest.approx(2.0)
    assert speedup.sel(ncpus=4, region="Region 2").values == pytest.approx(2.0)


def test_parallel_efficiency(simple_scaling_data):
    """Test parallel efficiency calculation."""
    ureg = pint.UnitRegistry()

    eff = parallel_efficiency(simple_scaling_data, tavg)

    assert eff.shape == (2, 3)
    assert eff.name == "parallel efficiency"
    assert str(eff.pint.units) == "percent"
    assert eff.attrs == {}
    assert list(eff.coords) == ["region", "ncpus"]
    assert list(eff["ncpus"].values) == [1, 2, 4]
    assert list(eff["region"].values) == ["Region 1", "Region 2"]
    eff = eff.pint.dequantify()  # Dequantify to remove warnings when getting values
    assert eff.sel(ncpus=1, region="Region 1").values == pytest.approx(100 * ureg.percent)
    assert eff.sel(ncpus=2, region="Region 1").values == pytest.approx(100 * ureg.percent)
    assert eff.sel(ncpus=4, region="Region 1").values == pytest.approx(50 * ureg.percent)
    assert eff.sel(ncpus=1, region="Region 2").values == pytest.approx(100 * ureg.percent)
    assert eff.sel(ncpus=2, region="Region 2").values == pytest.approx(100 * ureg.percent)
    assert eff.sel(ncpus=4, region="Region 2").values == pytest.approx(50 * ureg.percent)


class TestAnotherXCoordinate:
    """Speedup and efficiency are taken along the coordinate the data is plotted against, not always ncpus."""

    @staticmethod
    def along(dim, values, times, **coords):
        """One region's times along the given dimension, with further coordinates along it."""
        return xr.Dataset(
            {tavg: xr.DataArray([times], dims=["region", dim]).pint.quantify("seconds")},
            coords={"region": ["Region 1"], dim: values} | {name: (dim, value) for name, value in coords.items()},
        )

    def test_a_dimension_other_than_ncpus(self):
        stats = self.along("nodes", [1, 2, 4], [100.0, 50.0, 40.0])

        speedup = parallel_speedup(stats, tavg, xcoordinate="nodes").pint.dequantify()
        efficiency = parallel_efficiency(stats, tavg, xcoordinate="nodes").pint.dequantify()

        assert list(speedup.sel(region="Region 1").values) == pytest.approx([1.0, 2.0, 2.5])
        assert list(efficiency.sel(region="Region 1").values) == pytest.approx([100.0, 100.0, 62.5])

    def test_a_coordinate_along_ncpus(self):
        """The cores of one component, say, which do not grow in proportion to the job's."""
        stats = self.along("ncpus", [100, 200, 400], [100.0, 50.0, 40.0], ocean_cores=[20, 40, 100])

        efficiency = parallel_efficiency(stats, tavg, xcoordinate="ocean_cores").pint.dequantify()

        assert list(efficiency.sel(region="Region 1").values) == pytest.approx([100.0, 100.0, 50.0])

    def test_the_speedup_is_relative_to_the_smallest_value(self):
        stats = self.along("nodes", [4, 1, 2], [40.0, 100.0, 50.0])

        speedup = parallel_speedup(stats, tavg, xcoordinate="nodes").pint.dequantify()

        assert list(speedup.sel(region="Region 1").values) == pytest.approx([2.5, 1.0, 2.0])

    def test_the_plots_follow_it(self):
        stats = self.along("nodes", [1, 2, 4], [100.0, 50.0, 40.0])

        fig = plot_scaling_metrics([stats], tavg, xcoordinate="nodes")[0].figure

        efficiency_line = next(line for line in fig.axes[1].get_lines() if line.get_label() == "Region 1")
        assert list(efficiency_line.get_ydata()) == pytest.approx([100.0, 100.0, 62.5])


def test_plot_scaling_metrics_whatever_the_order_of_the_dimensions(simple_scaling_data):
    """Regions are picked by name, so data with region first plots and tabulates the same as with ncpus first."""
    fig = plot_scaling_metrics([simple_scaling_data.transpose("region", "ncpus")], tavg)[0].figure

    rows = fig.axes[2].tables[0].get_celld()
    assert [rows[(1, column)].get_text().get_text() for column in range(4)] == [
        "Region 1",
        "600365.00",
        "300182.50",
        "300182.50",
    ]


def test_incorrect_units(simple_scaling_data):
    """Test calculation with incorrect units."""
    with pytest.raises(ValueError):
        parallel_speedup(simple_scaling_data, count)


def test_plot_scaling_metrics(simple_scaling_data):
    """Test plotting scaling metrics. Currently only checks that the function runs without errors."""

    speedup, efficiency = plot_scaling_metrics(
        stats=[simple_scaling_data],
        metric=tavg,
        xcoordinate="ncpus",
    )

    assert (speedup.get_title(), efficiency.get_title()) == ("Parallel Speedup", "Parallel Efficiency")
    assert speedup.figure is efficiency.figure, "the two axes, and the table beneath them, are one figure"


def test_plot_scaling_metrics_draws_the_ideal_efficiency_at_100_percent(simple_scaling_data):
    """A dotted line over every size, which a curve that scales perfectly sits on."""
    _, efficiency = plot_scaling_metrics(stats=[simple_scaling_data], metric=tavg)

    (ideal,) = [line for line in efficiency.get_lines() if line.get_linestyle() == ":"]
    assert ideal.get_xydata().tolist() == [[1, 100], [2, 100], [4, 100]]


def test_plot_scaling_metrics_tables_the_timings_with_their_units(simple_scaling_data):
    """Beneath the plots, on axes of their own drawn without a frame, the headings of the rows and the columns in
    bold."""
    speedup, _ = plot_scaling_metrics(stats=[simple_scaling_data], metric=tavg)

    table_axes = speedup.figure.axes[2]
    assert table_axes.get_title() == "Timings (second)"
    assert not table_axes.axison
    cells = table_axes.tables[0].get_celld()
    bold = {key for key, cell in cells.items() if cell.get_text().get_fontweight() == "bold"}
    assert bold == {key for key in cells if 0 in key}


def test_plot_scaling_metrics_default_xlabel(simple_scaling_data):
    """Without an explicit xlabel, the default label derived from xcoordinate is kept."""

    fig = plot_scaling_metrics(
        stats=[simple_scaling_data],
        metric=tavg,
        xcoordinate="ncpus",
    )[0].figure
    assert fig.axes[0].get_xlabel() == "ncpus"
    assert fig.axes[1].get_xlabel() == "ncpus"
    tbl_chart = fig.axes[2].tables[0]
    assert tbl_chart.get_celld()[(0, 0)].get_text().get_text() == "ncpus"


def test_plot_scaling_metrics_custom_xlabel(simple_scaling_data):
    """An explicit xlabel overrides the default label on both subplots."""

    fig = plot_scaling_metrics(
        stats=[simple_scaling_data],
        metric=tavg,
        xcoordinate="ncpus",
        xlabel="Number of CPUs",
    )[0].figure
    assert fig.axes[0].get_xlabel() == "Number of CPUs"
    assert fig.axes[1].get_xlabel() == "Number of CPUs"


def test_plot_scaling_metrics_custom_xlabel_updates_table_header(simple_scaling_data):
    """The table's header cell must reflect a custom xlabel, not just the subplot axes."""

    fig = plot_scaling_metrics(
        stats=[simple_scaling_data],
        metric=tavg,
        xcoordinate="ncpus",
        xlabel="Number of CPUs",
    )[0].figure
    tbl_chart = fig.axes[2].tables[0]
    assert tbl_chart.get_celld()[(0, 0)].get_text().get_text() == "Number of CPUs"


def test_plot_scaling_metrics_efficiency_ylim_covers_superlinear_efficiency():
    """The efficiency ylim must auto-adjust to cover efficiency above 100%, not silently clip it.

    Regression test: comparing a bare int against a pint percent Quantity via max() compares against the
    Quantity's fractional (base-unit) magnitude rather than its percent magnitude, so values above 100% were
    previously dropped when computing the default axis limit.
    """
    ncpus = [1, 2]
    datasets: list[xr.Dataset] = []
    for n, val in zip(ncpus, [1000, 400], strict=True):  # superlinear: 2 cpus is >2x faster than 1 cpu
        datasets.append(
            xr.Dataset(
                data_vars={tavg: xr.DataArray([[val]], dims=["ncpus", "region"]).pint.quantify("seconds")},
                coords={"region": ["R1"], "ncpus": [n]},
            )
        )
    stat = xr.concat(datasets, dim="ncpus")

    fig = plot_scaling_metrics(stats=[stat], metric=tavg, xcoordinate="ncpus")[0].figure
    ax2 = fig.axes[1]

    assert ax2.get_ylim()[1] >= 1.1 * 125  # true max efficiency is 125%; default ylim must cover it


def test_plot_scaling_metrics_efficiency_ylim_covers_every_dataset():
    """The ylim must span all the datasets, not whichever one happened to be plotted last.

    Regression test: max_eff used to be initialised inside the loop over datasets, so it ended up holding
    the maximum of the last one alone. A caller passing a superlinear dataset first and a linear one second
    got an axis fitted to the second, with the first one's curve clipped off it - exactly the silent drop
    the dequantify above guards against, reintroduced one level up.
    """

    def dataset(times: list[float]) -> xr.Dataset:
        return xr.concat(
            [
                xr.Dataset(
                    data_vars={tavg: xr.DataArray([[t]], dims=["ncpus", "region"]).pint.quantify("seconds")},
                    coords={"region": ["R1"], "ncpus": [n]},
                )
                for n, t in zip([1, 2], times, strict=True)
            ],
            dim="ncpus",
        )

    superlinear = dataset([1000, 400])  # 125% efficiency at 2 cpus
    linear = dataset([1000, 500])  # 100% efficiency at 2 cpus

    fig = plot_scaling_metrics(stats=[superlinear, linear], metric=tavg, xcoordinate="ncpus")[0].figure

    assert fig.axes[1].get_ylim()[1] >= 1.1 * 125, "the first dataset's 125% must still be on the axis"
    plt.close(fig)


class TestPlotScalingMetricsShowsNothing:
    """The figure is handed back, as the axes of its two plots, and never put on screen here.

    A notebook shows a figure made with pyplot at the end of the cell, so a plot that also called plt.show() would be
    shown twice when it is the last line of a cell. A script shows it, or saves it, itself.
    """

    @mock.patch("matplotlib.pyplot.show", autospec=True)
    def test_it_is_not_shown(self, mock_show, simple_scaling_data):
        speedup, efficiency = plot_scaling_metrics(stats=[simple_scaling_data], metric=tavg, xcoordinate="ncpus")

        mock_show.assert_not_called()
        assert [ax.get_title() for ax in (speedup, efficiency)] == ["Parallel Speedup", "Parallel Efficiency"]
        plt.close(speedup.figure)


class TestSeriesOfDifferentSizes:
    """Each dataset is a series of its own, which need not have the sizes of the others."""

    @staticmethod
    def dataset(cores, times, region):
        return xr.Dataset(
            data_vars={tavg: xr.DataArray([[t] for t in times], dims=["ncpus", "region"]).pint.quantify("seconds")},
            coords={"region": [region], "ncpus": cores},
        )

    def test_each_is_relative_to_its_own_start(self):
        first = self.dataset([1, 2], [100.0, 50.0], "first")
        second = self.dataset([2, 4], [80.0, 40.0], "second")

        speedup, _ = plot_scaling_metrics(stats=[first, second], metric=tavg)

        by_label = {line.get_label(): list(line.get_ydata()) for line in speedup.get_lines()}
        assert by_label["first"] == pytest.approx([1.0, 2.0])
        assert by_label["second"] == pytest.approx([1.0, 2.0])

    def test_an_ideal_from_each_start(self):
        first = self.dataset([1, 2], [100.0, 50.0], "first")
        second = self.dataset([2, 4], [80.0, 40.0], "second")

        speedup, _ = plot_scaling_metrics(stats=[first, second], metric=tavg)

        ideals = [list(line.get_xydata().tolist()) for line in speedup.get_lines() if line.get_linestyle() == ":"]
        assert ideals == [[[1, 1.0], [2, 2.0]], [[2, 1.0], [4, 2.0]]]
        assert legend_labels(speedup).count("ideal") == 1

    def test_an_ideal_runs_over_the_sizes_of_its_own_series(self):
        """One running on to the sizes of a later series would stretch the axis far past every curve."""
        small = self.dataset([48, 96, 192], [100.0, 55.0, 30.0], "small")
        large = self.dataset([960, 1920, 3840], [100.0, 55.0, 30.0], "large")

        speedup, _ = plot_scaling_metrics(stats=[small, large], metric=tavg)

        ideals = [line.get_xdata().tolist() for line in speedup.get_lines() if line.get_linestyle() == ":"]
        assert ideals == [[48, 96, 192], [960, 1920, 3840]]
        assert speedup.get_ylim()[1] < 5, "the axis fits the curves, whose speedup is at most 4"

    def test_the_ideal_efficiency_spans_every_size_of_any_series(self):
        """Unlike an ideal speedup, it is the same for every series, so one line runs over the sizes of all of them."""
        first = self.dataset([1, 2], [100.0, 50.0], "first")
        second = self.dataset([2, 4], [80.0, 40.0], "second")

        _, efficiency = plot_scaling_metrics(stats=[first, second], metric=tavg)

        (ideal,) = [line for line in efficiency.get_lines() if line.get_linestyle() == ":"]
        assert ideal.get_xydata().tolist() == [[1, 100], [2, 100], [4, 100]]

    @pytest.mark.parametrize("longer_first", [False, True], ids=["shorter-first", "longer-first"])
    def test_series_with_one_start_share_an_ideal_over_the_longer(self, longer_first):
        """Whichever of them comes first."""
        stats = [self.dataset([1, 2], [100.0, 50.0], "short"), self.dataset([1, 2, 4], [80.0, 40.0, 20.0], "long")]

        speedup, _ = plot_scaling_metrics(stats=stats[::-1] if longer_first else stats, metric=tavg)

        ideals = [line.get_xdata().tolist() for line in speedup.get_lines() if line.get_linestyle() == ":"]
        assert ideals == [[1, 2, 4]]

    def test_the_table_has_every_size_and_leaves_the_others_empty(self):
        first = self.dataset([1, 2], [100.0, 50.0], "first")
        second = self.dataset([2, 4], [80.0, 40.0], "second")

        speedup, _ = plot_scaling_metrics(stats=[first, second], metric=tavg)

        cells = speedup.figure.axes[2].tables[0].get_celld()
        rows = [[cells[(row, column)].get_text().get_text() for column in range(4)] for row in range(3)]
        assert rows == [["ncpus", "1", "2", "4"], ["first", "100.00", "50.00", ""], ["second", "", "80.00", "40.00"]]


class TestCheckedBeforeTheFigure:
    """Everything is checked before the figure is made: a notebook shows every open figure, an empty one too."""

    def test_a_metric_that_is_not_a_time(self, simple_scaling_data):
        before = plt.get_fignums()

        with pytest.raises(ValueError, match="Metric units must be time"):
            plot_scaling_metrics(stats=[simple_scaling_data], metric=count)

        assert plt.get_fignums() == before

    @pytest.mark.parametrize(
        "metric",
        [count, ProfilingMetric("work per day", pint.Unit("1 / day"), "Work done per day", larger_is_better=True)],
        ids=lambda metric: metric.name,
    )
    def test_a_metric_that_is_not_a_time_in_the_component_plot(self, component_scaling_data, metric):
        """Its ideal halves as the cores double, which a count does not do, nor a rate, which doubles."""
        before = plt.get_fignums()

        with pytest.raises(ValueError, match=f"The metric '{metric.name}' is in .*, not a time.*plot_metric"):
            plot_component_scaling(component_scaling_data, metric)

        assert plt.get_fignums() == before

    def test_a_dataset_with_one_value_twice(self):
        """The table would have one column for the value, and drop one of its timings without a word."""
        twice = TestSeriesOfDifferentSizes.dataset([1, 2, 2], [100.0, 50.0, 60.0], "twice")
        before = plt.get_fignums()

        with pytest.raises(ValueError, match="A dataset has the values \\[2\\] of 'ncpus' more than once"):
            plot_scaling_metrics(stats=[twice], metric=tavg)

        assert plt.get_fignums() == before

    def test_a_fraction_of_the_table_out_of_range(self, simple_scaling_data):
        before = plt.get_fignums()

        with pytest.raises(ValueError, match="first_col_fraction must be between 0 and 1"):
            plot_scaling_metrics(stats=[simple_scaling_data], metric=tavg, first_col_fraction=1.5)

        assert plt.get_fignums() == before

    @pytest.mark.parametrize("time", [np.nan, 0.0], ids=["missing", "zero"])
    def test_a_region_without_a_timing_at_its_smallest_size(self, time):
        """Every point of its curves is relative to that timing, so every one of them would be NaN, or zero."""
        first = TestSeriesOfDifferentSizes.dataset([1, 2, 4], [time, 50.0, 25.0], "first")
        before = plt.get_fignums()

        with pytest.raises(
            ValueError,
            match="The region 'first' has no timing, or a timing of zero, at the smallest value of 'ncpus', 1, which",
        ):
            plot_scaling_metrics(stats=[first], metric=tavg)

        assert plt.get_fignums() == before

    @pytest.mark.parametrize("time", [np.nan, 0.0], ids=["missing", "zero"])
    def test_a_region_without_a_time_at_its_fewest_cores_in_the_component_plot(self, time):
        """Its ideal starts there, so it would be NaN, or zero."""
        ice = TestSeriesOfDifferentSizes.dataset([30, 60, 120], [time, 50.0, 25.0], "CICE6: Total")
        before = plt.get_fignums()

        with pytest.raises(
            ValueError, match="The region 'CICE6: Total' has no time, or a time of zero, at the fewest cores it was"
        ):
            plot_component_scaling([ice], tavg)

        assert plt.get_fignums() == before


class TestATimingOfZero:
    """A region that took no measurable time at one size, which the curves leave out and the table shows."""

    def test_the_speedup_and_the_efficiency_leave_it_out(self):
        """Its speedup is infinite, which no axis can hold."""
        first = TestSeriesOfDifferentSizes.dataset([1, 2, 4], [100.0, 0.0, 25.0], "first")

        speedup, efficiency = plot_scaling_metrics(stats=[first], metric=tavg)

        for ax in (speedup, efficiency):
            (curve,) = [line for line in ax.get_lines() if line.get_label() == "first"]
            assert np.isnan(curve.get_ydata()[1])
        assert efficiency.get_ylim() == pytest.approx((0, 110))
        cells = speedup.figure.axes[2].tables[0].get_celld()
        assert [cells[(1, column)].get_text().get_text() for column in range(4)] == ["first", "100.00", "0.00", "25.00"]

    def test_the_component_plot_leaves_it_out(self):
        """A logarithmic axis would otherwise draw it at its foot."""
        ice = TestSeriesOfDifferentSizes.dataset([30, 60, 120], [100.0, 0.0, 25.0], "CICE6: Total")

        ax = plot_component_scaling([ice], tavg)

        (curve,) = [line for line in ax.lines if line.get_color() != "k"]
        assert np.isnan(curve.get_ydata()[1])
        assert curve.get_ydata()[[0, 2]].tolist() == [100.0, 25.0]


@pytest.fixture()
def component_scaling_data():
    """Two components, each with its own core counts, as the results hand them over.

    The ocean is given 60, 120 and 240 cores and the sea ice 30, 60 and 120, so the two sit at different
    points of one axis - which is the whole difference between this plot and plot_scaling_metrics. The
    region coordinate carries the label each curve is to be plotted under, the results having settled it.

    The ocean's regions halve as its cores double, so they scale perfectly and sit on their ideal. The sea
    ice's scales too, but only as the square root of its cores, so it falls away from its ideal - and does
    so by bending, which is what the axis is laid out to show.
    """
    stats = []
    for cores, regions, seconds in [
        ([60, 120, 240], ["MOM6: Ocean dynamics", "MOM6: Ocean"], lambda n: 600.0 * 60 / n),
        ([30, 60, 120], ["CICE6: Total"], lambda n: 100.0 * (30 / n) ** 0.5),
    ]:
        datasets = [
            xr.Dataset(
                data_vars={
                    tavg: xr.DataArray([[seconds(n) for _ in regions]], dims=["ncpus", "region"]).pint.quantify(
                        "seconds"
                    )
                },
                coords={"region": regions, "ncpus": [n]},
            )
            for n in cores
        ]
        stats.append(xr.concat(datasets, dim="ncpus"))
    return stats


def _measured(fig) -> dict[str, list]:
    """The x data of each measured curve, keyed by its label. The ideals are black; these are not."""

    return {line.get_label(): list(line.get_xdata()) for line in fig.axes[0].lines if line.get_color() != "k"}


def _ideals(fig) -> list:
    """The ideal curves, which are the black ones."""

    return [line for line in fig.axes[0].lines if line.get_color() == "k"]


class TestPlotComponentScaling:
    """The walltime of a component's regions against the cores that component was given."""

    def test_one_line_per_region_of_every_component_with_the_label_it_was_given(self, component_scaling_data):
        """The results settle the labels, so that a relabelled region can stand on its own name."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        assert isinstance(fig, Figure)
        assert list(_measured(fig)) == ["MOM6: Ocean dynamics", "MOM6: Ocean", "CICE6: Total"]

    def test_each_component_carries_its_own_cores(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg).figure
        by_label = _measured(fig)
        assert by_label["MOM6: Ocean"] == [60, 120, 240]
        assert by_label["CICE6: Total"] == [30, 60, 120]

    def test_the_y_axis_is_labelled_from_the_metric(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg).figure
        ax = fig.axes[0]
        assert tavg.name in ax.get_ylabel()
        assert str(tavg.units) in ax.get_ylabel()

    def test_a_custom_y_label(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg, ylabel="Ocean walltime").figure
        assert fig.axes[0].get_ylabel() == "Ocean walltime"

    def test_there_is_no_title(self, component_scaling_data):
        """A figure going into a document is captioned there rather than in the image."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        assert fig.axes[0].get_title() == ""

    def test_the_default_x_label_says_whose_cores_they_are(self, component_scaling_data):
        """ "ncpus" on its own would read as the whole job's, which is the other plot's question."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        assert fig.axes[0].get_xlabel() == "Cores assigned to the component"

    def test_a_custom_x_label(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg, xlabel="Ocean cores").figure
        assert fig.axes[0].get_xlabel() == "Ocean cores"

    @mock.patch("matplotlib.pyplot.show", autospec=True)
    def test_it_is_not_shown(self, mock_show, component_scaling_data):
        plot_component_scaling(component_scaling_data, tavg)
        mock_show.assert_not_called()

    def test_it_draws_on_the_axes_it_is_given(self, component_scaling_data):
        """Which is how it shares a figure with another plot, whose layout it leaves alone."""

        fig, (left, right) = plt.subplots(1, 2)
        before = [ax.get_position().bounds for ax in fig.axes]

        assert plot_component_scaling(component_scaling_data, tavg, ax=right) is right
        assert len(left.lines) == 0 and len(right.lines) == 6
        assert [ax.get_position().bounds for ax in fig.axes] == before
        plt.close(fig)

    def test_it_lays_out_a_figure_of_its_own(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg).figure
        default = plt.subplots(figsize=fig.get_size_inches())[0]

        assert fig.axes[0].get_position().bounds != default.axes[0].get_position().bounds

    def test_one_log_read_twice_keeps_both(self, component_scaling_data):
        """A log holding two components' regions is read once per component, and neither is dropped."""

        ocean, _ = component_scaling_data
        repeated = [ocean, ocean.isel(region=[0])]

        fig = plot_component_scaling(repeated, tavg).figure

        measured = [line for line in fig.axes[0].lines if line.get_color() != "k"]
        assert len(measured) == 3, "two regions from the first, one from the second"
        assert [line.get_label() for line in measured] == [
            "MOM6: Ocean dynamics",
            "MOM6: Ocean",
            "MOM6: Ocean dynamics",
        ]


class TestIdealScaling:
    """The curve each measured one would be if every core it was given were bought in full."""

    def test_one_ideal_per_measured_curve(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg).figure
        assert len(_ideals(fig)) == len(_measured(fig)) == 3

    def test_they_are_all_one_solid_black_line(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg).figure
        assert all(line.get_linestyle() == "-" for line in _ideals(fig))

    def test_the_legend_names_them_once(self, component_scaling_data):
        """They say the same thing about every curve, so saying it three times would only crowd it."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        labels = legend_labels(fig.axes[0])
        assert labels == ["MOM6: Ocean dynamics", "MOM6: Ocean", "CICE6: Total", "Ideal"]

    def test_an_ideal_meets_its_curve_at_the_fewest_cores(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg).figure
        for measured, ideal in zip(
            [line for line in fig.axes[0].lines if line.get_color() != "k"], _ideals(fig), strict=True
        ):
            assert list(np.asarray(ideal.get_xdata())) == list(np.asarray(measured.get_xdata()))
            assert np.asarray(ideal.get_ydata())[0] == pytest.approx(np.asarray(measured.get_ydata())[0])

    def test_it_halves_as_the_cores_double(self, component_scaling_data):
        """The sea ice only scales as the square root of its cores, so its ideal is what it did not manage."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        (ice,) = [line for line in _ideals(fig) if list(line.get_xdata()) == [30, 60, 120]]
        assert list(ice.get_ydata()) == pytest.approx([100.0, 50.0, 25.0])

    def test_a_curve_that_scales_perfectly_sits_on_its_ideal(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg).figure
        measured = [line for line in fig.axes[0].lines if line.get_color() != "k"][0]
        ideal = _ideals(fig)[0]
        assert list(np.asarray(ideal.get_ydata())) == pytest.approx(list(np.asarray(measured.get_ydata())))

    def test_a_curve_of_a_single_point(self):
        """One core count is one point, and its ideal is that same point rather than an error."""

        dataset = xr.Dataset(
            data_vars={tavg: xr.DataArray([[10.0]], dims=["ncpus", "region"]).pint.quantify("seconds")},
            coords={"region": ["Only"], "ncpus": [48]},
        )

        fig = plot_component_scaling([dataset], tavg).figure

        (ideal,) = _ideals(fig)
        assert list(ideal.get_xdata()) == [48]
        assert list(ideal.get_ydata()) == pytest.approx([10.0])


def _cross(a, b) -> float:
    """The cross product of two points on the screen, which is a number rather than a vector.

    Written out rather than left to numpy.cross, which took two-dimensional vectors until NumPy 2
    deprecated them and now refuses them outright.
    """
    return float(a[0] * b[1] - a[1] * b[0])


def _is_straight_on_screen(line) -> bool:
    """Whether a line is drawn straight, which is a question about the axis and not about the data."""

    points = line.axes.transData.transform(list(zip(line.get_xdata(), line.get_ydata(), strict=True)))
    first, last = points[0], points[-1]
    # The area of the triangle each point makes with the ends, which is zero exactly when it is on the line
    # between them. Scaled by the length of that line, so the tolerance is a distance in pixels.
    span = np.hypot(*(last - first))
    return all(abs(_cross(last - first, point - first)) / span < 0.5 for point in points[1:-1])


def _screen_slope(line) -> float:
    """How steeply a line falls across the figure, which on logarithmic axes is the power it scales by."""

    points = line.axes.transData.transform(list(zip(line.get_xdata(), line.get_ydata(), strict=True)))
    return float((points[-1][1] - points[0][1]) / (points[-1][0] - points[0][0]))


class TestTheAxesStraightenTheIdeal:
    """Both axes are logarithmic, which is what makes perfect scaling a straight line."""

    def test_an_ideal_is_drawn_straight(self, component_scaling_data):
        """It is a hyperbola in the data, so this holds only because of how the axes are laid out."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        assert all(_is_straight_on_screen(line) for line in _ideals(fig))

    def test_it_would_not_be_on_plain_axes(self, component_scaling_data):
        """The same points, laid out evenly, bend - which is what was worth changing."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        fig.axes[0].set_xscale("linear")
        fig.axes[0].set_yscale("linear")
        fig.canvas.draw()

        assert not any(_is_straight_on_screen(line) for line in _ideals(fig))

    def test_a_curve_keeping_up_with_its_cores_runs_parallel_to_its_ideal(self, component_scaling_data):
        """What tells the two apart on these axes is the slope, every power of the cores being straight."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        measured = [line for line in fig.axes[0].lines if line.get_color() != "k"]
        ideals = _ideals(fig)

        assert _screen_slope(measured[0]) == pytest.approx(_screen_slope(ideals[0]), rel=1e-6), (
            "the ocean halves as its cores double, so it falls exactly as its ideal does"
        )
        assert _screen_slope(measured[-1]) == pytest.approx(0.5 * _screen_slope(ideals[-1]), rel=1e-6), (
            "the sea ice only scales as their square root, so it falls at half the slope"
        )

    def test_the_ticks_are_matplotlib_s_own(self, component_scaling_data):
        """Pinning them to the sizes that were run is what made them collide on a wide sweep."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        assert isinstance(fig.axes[0].xaxis.get_major_locator(), LogLocator)

    def test_both_axes_are_logarithmic(self, component_scaling_data):
        fig = plot_component_scaling(component_scaling_data, tavg).figure
        assert (fig.axes[0].get_xscale(), fig.axes[0].get_yscale()) == ("log", "log")


def _axis_fractions(fig) -> list[float]:
    """Where every plotted point sits across the axis, 0 being its left edge and 1 its right."""

    ax = fig.axes[0]
    fig.canvas.draw()
    fractions = []
    for line in ax.lines:
        for x, y in zip(line.get_xdata(), line.get_ydata(), strict=True):
            pixels = ax.transData.transform((x, y))
            fractions.append(float(ax.transAxes.inverted().transform(pixels)[0]))
    return fractions


def _one_group(cores: list[int]):
    """A single region timed at each of the given core counts."""

    datasets = [
        xr.Dataset(
            data_vars={tavg: xr.DataArray([[1000.0 / n]], dims=["ncpus", "region"]).pint.quantify("seconds")},
            coords={"region": ["Region"], "ncpus": [n]},
        )
        for n in cores
    ]
    return [xr.concat(datasets, dim="ncpus")]


class TestTheAxesHoldThePoints:
    """However wide the sweep, every point it measured has to be on the figure that reports it."""

    @pytest.mark.parametrize(
        "cores",
        [
            pytest.param([48, 96, 192, 384, 768, 1536], id="a thirty-two-fold sweep"),
            pytest.param([24, 12288], id="a five-hundred-fold sweep"),
            pytest.param([48, 96, 1000, 2000], id="sizes in two clusters"),
        ],
    )
    def test_every_point_is_on_the_canvas_however_wide_the_sweep(self, cores):
        """A sweep of hundreds of cores to thousands is what a real scaling study looks like."""

        fig = plot_component_scaling(_one_group(cores), tavg).figure
        assert all(0.0 <= fraction <= 1.0 for fraction in _axis_fractions(fig))

    @pytest.mark.parametrize("cores", [[48, 1536], [60, 120, 240], [240], [24, 12288]])
    def test_the_axis_runs_between_core_counts(self, cores):
        """A count of cores is a positive thing, and the larger runs belong to the right of the smaller."""

        fig = plot_component_scaling(_one_group(cores), tavg).figure
        low, high = fig.axes[0].get_xlim()
        assert 0 < low < high

    def test_a_narrow_sweep_keeps_its_margins(self, component_scaling_data):
        """The fix is not paying for itself by cramping the studies that were never broken."""

        fig = plot_component_scaling(component_scaling_data, tavg).figure
        fractions = _axis_fractions(fig)
        assert min(fractions) == pytest.approx(0.05, abs=0.01)
        assert max(fractions) == pytest.approx(0.95, abs=0.01)

    def test_a_single_core_count_is_on_the_figure(self):
        """One size is a study of one point, which is still a point that has to be shown."""

        fig = plot_component_scaling(_one_group([240]), tavg).figure
        assert all(0.0 <= fraction <= 1.0 for fraction in _axis_fractions(fig))
