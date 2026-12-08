# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""Narrowing helpers shared by the tests.

Several things a layout search returns are optional in general and present in every case these tests build:
a component a configuration declares, and the decomposition of a component that carries a domain. Reaching
through them directly works, but when the assumption is ever wrong the test dies on an AttributeError that
names neither the layout nor the component.

These say what was assumed, so a broken assumption reads as a failed assertion rather than as a crash. They
are for test code only: production code states the same thing with an explicit ValueError, since there the
reader is a user rather than whoever is holding the test output.

It also holds what more than one test module needs: a stand-in parser, the layout search of a Payu application,
the variables of a Rose suite, the closing of the figures a test draws, and parsed studies, which the tests of the
results and of the functions computing from them describe.
"""

import tempfile
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import matplotlib.pyplot as plt
import pytest
import xarray as xr
from access.config import ComponentLayout, DomainDecompositionSpec

from access.profiling.application import Application, LogSpec
from access.profiling.metrics import count, tavg, tmax
from access.profiling.parser import ProfilingParser
from access.profiling.payu_configuration import PayuConfiguration
from access.profiling.payu_manager import PayuManager
from access.profiling.results import ParsedExperiment, ProfilingResults
from access.profiling.run_length import MODEL_YEARS


@pytest.fixture(autouse=True)
def close_figures() -> Iterator[None]:
    """Closes the figures a test drew once it is done.

    The plotting functions leave their figure open for the caller to show or save, so without this they pile up
    over the session, and matplotlib warns about the memory they hold.
    """
    yield
    plt.close("all")


def fake_parser() -> ProfilingParser:
    """Returns a stand-in parser, for the tests that carry a parser to where a log is declared without running it.

    What the parser reads never matters there, and a real one would only tie those tests to a log format.

    Returns:
        ProfilingParser: The stand-in.
    """
    return mock.Mock(spec=ProfilingParser)


def select_layouts(application: PayuConfiguration, total_cores: int, **kwargs) -> list[ComponentLayout]:
    """Returns the layouts of a Payu application at a size, through the manager that searches for them.

    Args:
        application (PayuConfiguration): The application to search over.
        total_cores (int): Cores the layouts must distribute among the components.
        **kwargs: As for ProfilingManager.select_layouts.

    Returns:
        list[ComponentLayout]: The layouts found, fewest idle cores first.
    """
    # In empty directories, since a manager reads the study of its directories as it is built.
    with tempfile.TemporaryDirectory() as directory:
        manager = PayuManager(Path(directory) / "work", Path(directory) / "archive", application)
        return manager.select_layouts(total_cores, **kwargs)


def write_suite_conf(directory: Path, variables: dict[str, str], file: str = "rose-suite.conf") -> Path:
    """Writes the variables of a Rose suite into the `[jinja2:suite.rc]` section of its configuration.

    Args:
        directory (Path): The suite directory, or its run directory. Created if need be.
        variables (dict[str, str]): The values, as the file is to state them, keyed by variable.
        file (str): The file, relative to the directory: `rose-suite.conf` (the default), or the copy of it a run
            records, `log/rose-suite-run.conf`.

    Returns:
        Path: The file.
    """
    path = directory / file
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("[jinja2:suite.rc]\n" + "".join(f"{name}={value}\n" for name, value in variables.items()))
    return path


class MockApplication(Application):
    """The application axis these tests do not exercise, with the one member they do.

    What the tests of the manager and of the results cover - parsing, archiving, bookkeeping, plotting - takes an
    application only to read a layout back and to say which component a log belongs to. The rest raises, so a test
    that reached the layout search by accident would say so.

    Args:
        layouts (dict[str, ComponentLayout]): What parse_layout reports, keyed by the name of the directory
            it is asked about. Anything absent reports None, meaning the layout could not be told.
        log_components (dict[str, str]): The component each log belongs to, keyed by log name.
    """

    def __init__(self, layouts: dict[str, ComponentLayout] | None = None, log_components: dict[str, str] | None = None):
        self.layouts = layouts if layouts is not None else {}
        self.log_components = log_components if log_components is not None else {}
        self.parse_layout_calls: list[Path] = []

    name = "mock"
    experiment_prefix = "mock-layout"

    @property
    def parallel_component(self):
        raise NotImplementedError

    @property
    def logs(self):
        return tuple(
            LogSpec(name, lambda _: None, mock.Mock(), component=component)
            for name, component in self.log_components.items()
        )

    def layout_key(self, layout):
        raise NotImplementedError

    def config_changes(self, layout):
        raise NotImplementedError

    def parse_layout(self, output_dir):
        self.parse_layout_calls.append(output_dir)
        return self.layouts.get(output_dir.name)


def leaf_layout(name: str, n_cores: int) -> ComponentLayout:
    """Returns a single component of a layout, one thread per rank as the ACCESS models have it.

    Args:
        name (str): Name of the component.
        n_cores (int): Its cores, which are also its ranks.

    Returns:
        ComponentLayout: The component, with no decomposition.
    """
    return ComponentLayout(name=name, n_cores=n_cores, n_ranks=n_cores, threads_per_rank=1, decomposition=None)


def layout_with(**cores: int) -> ComponentLayout:
    """Returns a layout named "model" whose components run side by side.

    Args:
        **cores (int): The cores of each component, keyed by its name.

    Returns:
        ComponentLayout: The layout.
    """
    sub_layouts = tuple(leaf_layout(name, n) for name, n in cores.items())
    total = sum(sub_layout.n_cores for sub_layout in sub_layouts)
    return ComponentLayout(
        name="model",
        n_cores=total,
        n_ranks=total,
        threads_per_rank=None,
        decomposition=None,
        sub_layouts=sub_layouts,
    )


def layout_of(layout: ComponentLayout | None) -> ComponentLayout:
    """Returns a layout that was read back, asserting it could be told.

    Args:
        layout (ComponentLayout | None): What was read back.

    Returns:
        ComponentLayout: The layout.
    """
    assert layout is not None, "the layout could not be told"
    return layout


def decomposition_of(sub_layout: ComponentLayout) -> DomainDecompositionSpec:
    """Returns the decomposition a component was given.

    Args:
        sub_layout (ComponentLayout): What that component was given.

    Returns:
        DomainDecompositionSpec: Its domain and the process grid it is split over.
    """
    assert sub_layout.decomposition is not None, (
        f"{sub_layout.name!r} states no decomposition, so the search chose no process grid for it"
    )
    return sub_layout.decomposition


def grid_of(sub_layout: ComponentLayout) -> tuple[int, ...]:
    """Returns the process grid a component was given, as its extents.

    Args:
        sub_layout (ComponentLayout): What that component was given.

    Returns:
        tuple[int, ...]: The extents of its process grid.
    """
    return tuple(decomposition_of(sub_layout).grid)


def legend_labels(ax) -> list[str]:
    """Returns the labels of an axes' legend, asserting there is one.

    Args:
        ax (Axes): The axes to read.

    Returns:
        list[str]: The labels, in the order the legend lists them.
    """
    legend = ax.get_legend()
    assert legend is not None, "the axes carries no legend"
    return [text.get_text() for text in legend.get_texts()]


class ParsedStudy:
    """Parsed experiments that a test describes by changing them, read through results made afresh for every call.

    Results cannot be changed, so the parts of each experiment are kept here instead, where a test can give an
    experiment a layout, a label or a log of its own. Any other attribute is read off results made from them at that
    moment, so `study.gather(...)` is `study.results().gather(...)`.

    Args:
        paths (list[Path]): The experiments, named after the last part of each path.
        ncpus (list[int] | None): The CPUs each experiment occupied, or None to leave them unknown.
        datasets (list[dict[str, xr.Dataset]] | None): The data of each experiment, keyed by log, or None for none.
    """

    def __init__(self, paths, ncpus=None, datasets=None):
        names = [path.name for path in paths]
        self.application = MockApplication()
        self.data = {name: dict(data) for name, data in zip(names, datasets or [{}] * len(names), strict=True)}
        counts = ncpus if ncpus is not None else [None] * len(names)
        self.experiments = {
            name: SimpleNamespace(
                labels={},
                layout=None,
                ncpus=n,
                layout_error=None,
                ncpus_error=None,
                attrs={},
                attrs_error=None,
            )
            for name, n in zip(names, counts, strict=True)
        }

    def results(self):
        return ProfilingResults(
            self.application,
            {
                name: ParsedExperiment(
                    self.data[name],
                    part.labels,
                    part.layout,
                    part.ncpus,
                    part.layout_error,
                    part.ncpus_error,
                    part.attrs,
                    part.attrs_error,
                )
                for name, part in self.experiments.items()
            },
        )

    def __getattr__(self, name):
        return getattr(self.results(), name)


def make_component_dataset(tavg_values: list[float]) -> dict[str, xr.Dataset]:
    """Builds mock parsed profiling data for a single component with two regions.

    Args:
        tavg_values (list[float]): Values of the tavg metric for "Region 1" and "Region 2".

    Returns:
        dict[str, xr.Dataset]: Mock data for a single component, named "component".
    """
    regions = ["Region 1", "Region 2"]
    count_array = xr.DataArray([1, 2], dims=["region"]).pint.quantify(count.units)
    tavg_array = xr.DataArray(list(tavg_values), dims=["region"]).pint.quantify(tavg.units)
    return {"component": xr.Dataset(data_vars={count: count_array, tavg: tavg_array}, coords={"region": regions})}


def timed(seconds):
    """Returns the data of a log holding the time of two regions, "Total" and "Ocean", as tmax and as its count.

    Args:
        seconds (list[float]): The tmax of each region.

    Returns:
        dict[str, xr.Dataset]: The data, of a log named "payu".
    """
    return {
        "payu": xr.Dataset(
            {
                tmax: xr.DataArray(seconds, dims=["region"]).pint.quantify(tmax.units),
                count: xr.DataArray([1, 1], dims=["region"]).pint.quantify(count.units),
            },
            coords={"region": ["Total", "Ocean"]},
        )
    }


def timed_study(**model_years):
    """Returns a study of two experiments of 104 CPUs, one taking half an hour and one an hour, with their logs.

    Args:
        **model_years (float | None): The model years each run of an experiment simulates, keyed by its name, which
            its attributes hold under MODEL_YEARS. Both simulate a year by default, and None is no run length.

    Returns:
        ParsedStudy: The study.
    """
    study = ParsedStudy(
        [Path("fast"), Path("slow")],
        ncpus=[104, 104],
        datasets=[{**timed([1800.0, 900.0]), **make_component_dataset([1.0, 2.0])}, timed([3600.0, 1800.0])],
    )
    for name in ("fast", "slow"):
        study.experiments[name].attrs = {MODEL_YEARS: model_years.get(name, 1.0)}
    return study


def values_of(results, exp_name, metric, log):
    """Returns the values of a metric in a log of an experiment, without their units, as a list."""
    return results.data[exp_name][log][metric].pint.dequantify().values.tolist()
