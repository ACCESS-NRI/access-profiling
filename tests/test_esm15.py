# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import dataclasses
from pathlib import Path
from unittest import mock

import pytest
from access.config import FixedAllocation, FreeAllocation, RootAllocation, SubdomainAspectRatioConstraint
from conftest import decomposition_of, grid_of, layout_of, select_layouts

from access.profiling.cice5_parser import CICE5ProfilingParser
from access.profiling.control import GitControlSource
from access.profiling.fms_parser import FMSProfilingParser
from access.profiling.models.esm15 import (
    ESM15_1DEG_OCEAN,
    ESM15_CICE4_NAME,
    ESM15_CICE4_RANKS,
    ESM15_HISTORICAL,
    ESM15_HISTORICAL_SOURCE,
    ESM15_MOM5_NAME,
    ESM15_N96_ATMOSPHERE,
    ESM15_PREINDUSTRIAL,
    ESM15_PREINDUSTRIAL_CORES,
    ESM15_PREINDUSTRIAL_SOURCE,
    ESM15_UM7_NAME,
    ESM15Configuration,
)
from access.profiling.payu_manager import PayuManager
from access.profiling.um_parser import UMProfilingParser, UMTotalRuntimeParser

# The release ran on 9 nodes of 48 cores, every one of them used.
PREINDUSTRIAL_TOTAL_CORES = 432
PREINDUSTRIAL_UM7_GRID = (16, 15)
PREINDUSTRIAL_MOM5_GRID = (18, 10)
PREINDUSTRIAL_KEY = "esm1p5-layout_preindustrial+concentrations_atm_16x15_mom_18x10_ice_12"
PREINDUSTRIAL_ALLOCATIONS = RootAllocation(
    subcomponents={
        ESM15_UM7_NAME: FixedAllocation(240, local_constraints=(SubdomainAspectRatioConstraint(1.5),)),
        ESM15_MOM5_NAME: FixedAllocation(180, local_constraints=(SubdomainAspectRatioConstraint(1.5),)),
        ESM15_CICE4_NAME: FixedAllocation(12),
    },
)


@pytest.fixture(scope="function")
def esm15():
    """The released pre-industrial configuration."""
    return ESM15_PREINDUSTRIAL


@pytest.fixture(scope="function")
def preindustrial_layout(esm15):
    """The released layout, picked out of the ones the search returns by its two process grids."""

    layouts = select_layouts(esm15, PREINDUSTRIAL_TOTAL_CORES, allocations=PREINDUSTRIAL_ALLOCATIONS)
    released = [
        layout
        for layout in layouts
        if (grid_of(layout.sub_layouts[0]), grid_of(layout.sub_layouts[1]))
        == (PREINDUSTRIAL_UM7_GRID, PREINDUSTRIAL_MOM5_GRID)
    ]
    assert len(released) == 1, "The layout search should find the released layout exactly once."
    return released[0]


def test_esm15_names_the_model_payu_runs(esm15):
    """Payu calls ACCESS-ESM1.5 `access`, and the tree's root is the model and the configuration."""

    assert esm15.model_type == "access"
    assert esm15.parallel_component.name == "ACCESS-ESM1.5 preindustrial+concentrations"
    assert [component.name for component in esm15.parallel_component.subcomponents] == ["UM7", "MOM5", "CICE4"]
    assert sum(ESM15_PREINDUSTRIAL_CORES.values()) == PREINDUSTRIAL_TOTAL_CORES


def test_esm15_reproduces_the_released_layout(preindustrial_layout):
    """Test that the layout search reproduces the released ACCESS-ESM1.5 pre-industrial configuration."""

    um7, mom5, cice4 = preindustrial_layout.sub_layouts
    assert grid_of(um7) == PREINDUSTRIAL_UM7_GRID
    assert grid_of(mom5) == PREINDUSTRIAL_MOM5_GRID
    assert decomposition_of(um7).domain.shape == (192, 144), "the N96 grid"
    assert decomposition_of(mom5).domain.shape == (360, 300), "the one-degree grid"
    assert (cice4.n_ranks, cice4.decomposition) == (ESM15_CICE4_RANKS, None)
    assert preindustrial_layout.idle_cores == 0


def test_esm15_experiment_name(esm15, preindustrial_layout):
    assert esm15.layout_key(preindustrial_layout) == PREINDUSTRIAL_KEY


def test_esm15_config_changes(esm15, preindustrial_layout):
    """What the released layout comes to in the configuration files: nothing for the sea ice."""

    changes = esm15.config_changes(preindustrial_layout)

    assert changes["config.yaml"] == {
        "ncpureq": PREINDUSTRIAL_TOTAL_CORES,
        "submodels": [[{"ncpus": 240}, {"ncpus": 180}, {"ncpus": 12}, "PRESERVE"]],
    }
    assert changes["atmosphere/um_env.yaml"] == {"UM_ATM_NPROCX": "16", "UM_ATM_NPROCY": "15", "UM_NPES": "240"}
    assert changes["ocean/input.nml"] == {"ocean_model_nml": {"layout": "18, 10"}}
    assert "ice/cice_in.nml" not in changes, "CICE4's decomposition is compiled in, so there is nothing to write"


def test_esm15_sea_ice_runs_only_on_the_ranks_its_executable_is_built_for(esm15):
    """A strategy leaving the sea ice free still gets 12 ranks, and nothing else, since the model requires it."""

    allocations = RootAllocation(
        subcomponents={
            ESM15_UM7_NAME: FixedAllocation(240),
            ESM15_MOM5_NAME: FixedAllocation(180),
            ESM15_CICE4_NAME: FreeAllocation(min_cores=6, max_cores=24),
        },
    )
    layouts = select_layouts(esm15, PREINDUSTRIAL_TOTAL_CORES, allocations=allocations)

    assert layouts
    assert {layout.sub_layouts[2].n_ranks for layout in layouts} == {ESM15_CICE4_RANKS}


def test_esm15_refuses_a_sea_ice_built_for_no_ranks():
    with pytest.raises(ValueError, match="must be positive"):
        ESM15Configuration(name="none", atmosphere=ESM15_N96_ATMOSPHERE, sea_ice=0)


def test_esm15_historical_is_the_same_layout_under_another_name(esm15, preindustrial_layout):
    """Both releases run the same components on the same grids and the same cores, so the name tells them apart."""

    assert ESM15_HISTORICAL.parallel_component.subcomponents == esm15.parallel_component.subcomponents
    assert ESM15_HISTORICAL.layout_key(preindustrial_layout) == PREINDUSTRIAL_KEY.replace("preindustrial", "historical")


def test_esm15_sources_point_at_the_releases():
    repository = "git@github.com:ACCESS-NRI/access-esm1.5-configs.git"
    for source, release in (
        (ESM15_PREINDUSTRIAL_SOURCE, "release-preindustrial+concentrations-2.0"),
        (ESM15_HISTORICAL_SOURCE, "release-historical+concentrations-2.0"),
    ):
        assert (source.repository, source.start_point) == (repository, release)


class TestESM15ConfigurationsAreValues:
    """A configuration is a value that names experiments, so it cannot change once built, and its fields are named."""

    def test_it_cannot_be_changed(self):
        """Assigning to a field raises, rather than renaming the experiments of a study."""
        configuration = ESM15Configuration(name="frozen", atmosphere=ESM15_N96_ATMOSPHERE)
        with pytest.raises(dataclasses.FrozenInstanceError, match="cannot assign to field 'name'"):
            configuration.name = "other"

    def test_it_is_built_by_keyword(self):
        """Positional arguments are refused."""
        with pytest.raises(TypeError, match="takes 1 positional argument"):
            ESM15Configuration("preindustrial+concentrations", ESM15_N96_ATMOSPHERE)


class TestESM15Logs:
    """Which profiling logs a configuration says it writes, and where they are."""

    @staticmethod
    def _output(tmp_path: Path) -> Path:
        (tmp_path / "atmosphere" / "pe_output").mkdir(parents=True)
        (tmp_path / "atmosphere" / "um_env.yaml").write_text("UM_STDOUT_FILE: pe_output/atm.fort6.pe\n")
        (tmp_path / "atmosphere" / "pe_output" / "atm.fort6.pe0").write_text("")
        (tmp_path / "config.yaml").write_text("model: access\n")
        (tmp_path / "access.out").write_text("")
        (tmp_path / "ice").mkdir()
        (tmp_path / "ice" / "ice_diag.d").write_text("")
        return tmp_path

    def test_every_log_is_found_and_read_with_its_own_parser(self, esm15, tmp_path):
        """CICE4 prints its timers in CICE5's format, so the CICE5 parser reads its log."""

        logs = esm15.component_logs(self._output(tmp_path))

        assert set(logs) == {"UM", "UM_Total_Walltime", "MOM5", "CICE4"}
        assert isinstance(logs["UM"].parser, UMProfilingParser)
        assert isinstance(logs["UM_Total_Walltime"].parser, UMTotalRuntimeParser)
        assert isinstance(logs["MOM5"].parser, FMSProfilingParser)
        assert isinstance(logs["CICE4"].parser, CICE5ProfilingParser)
        assert logs["CICE4"].filepath == tmp_path / "ice" / "ice_diag.d"

    def test_each_log_names_the_component_it_was_run_on(self, esm15):
        assert esm15.component_for_log("UM") == ESM15_UM7_NAME
        assert esm15.component_for_log("MOM5") == ESM15_MOM5_NAME
        assert esm15.component_for_log("CICE4") == ESM15_CICE4_NAME


def test_esm15_parse_layout_reads_the_cores_of_every_submodel(esm15, tmp_path):
    (tmp_path / "config.yaml").write_text(
        "model: access\nsubmodels:\n  - name: atmosphere\n    ncpus: 240\n  - name: ocean\n    ncpus: 180\n"
        "  - name: ice\n    ncpus: 12\n  - name: coupler\n    ncpus: 0\n"
    )

    layout = layout_of(esm15.parse_layout(tmp_path))

    assert {sub.name: sub.n_cores for sub in layout.sub_layouts} == ESM15_PREINDUSTRIAL_CORES
    assert layout.n_cores == PREINDUSTRIAL_TOTAL_CORES


class TestESM15ModelYears:
    """The model years of a run are read as Payu's driver reads its length: config.yaml first, then the sea ice."""

    CONFIG = "model: access\ncalendar:\n  start:\n    year: 101\n    month: 1\n    days: 1\n"

    @staticmethod
    def _input_ice(tmp_path, coupling):
        (tmp_path / "ice").mkdir(exist_ok=True)
        (tmp_path / "ice" / "input_ice.nml").write_text(f"&coupling\n{coupling}\n/\n")

    def test_the_calendar_runtime_of_config_yaml_gives_them(self, esm15, tmp_path):
        """The release runs a year at a time, which needs no calendar."""
        (tmp_path / "config.yaml").write_text(self.CONFIG + "  runtime:\n    years: 1\n    months: 0\n    days: 0\n")

        assert esm15.parse_model_years(tmp_path) == 1.0

    @pytest.mark.parametrize("caltype", [0, 1])
    def test_days_of_the_calendar_runtime_are_refused_whatever_the_calendar(self, esm15, tmp_path, caltype):
        """Payu adds them on the Gregorian calendar and leaves out each 29 February they span where caltype is 0, so
        365 days from 0104-01-01 run 364 model days.
        """
        (tmp_path / "config.yaml").write_text(self.CONFIG + "  runtime:\n    years: 0\n    months: 0\n    days: 73\n")
        self._input_ice(tmp_path, f"  caltype = {caltype}\n  runtime = 31536000")

        with pytest.raises(ValueError, match=r"config.yaml states 73 days. Payu adds them to the date the run starts"):
            esm15.parse_model_years(tmp_path)

    @pytest.mark.parametrize(("runtime", "years"), [("years: 2", 2.0), ("months: 6", 0.5)])
    def test_years_or_months_alone_give_them(self, esm15, tmp_path, runtime, years):
        """What the calendar runtime leaves out counts for nothing."""
        (tmp_path / "config.yaml").write_text(self.CONFIG + f"  runtime:\n    {runtime}\n")

        assert esm15.parse_model_years(tmp_path) == years

    def test_seconds_of_the_calendar_runtime_count_in_the_calendar_of_the_sea_ice(self, esm15, tmp_path):
        """Payu adds them after leaving out the 29 Februaries, so caltype 0 makes a year of 365 days of them."""
        (tmp_path / "config.yaml").write_text(
            self.CONFIG + "  runtime:\n    years: 1\n    months: 0\n    days: 0\n    seconds: 6307200\n"
        )
        self._input_ice(tmp_path, "  caltype = 0\n  runtime = 0")

        assert esm15.parse_model_years(tmp_path) == pytest.approx(1.2)

    def test_an_empty_calendar_runtime_falls_back_on_the_sea_ice(self, esm15, tmp_path):
        """Payu's driver tests the runtime for truth, so an empty one is not a run of no time."""
        (tmp_path / "config.yaml").write_text(self.CONFIG + "  runtime: {}\n")
        self._input_ice(tmp_path, "  caltype = 0\n  runtime = 31536000")

        assert esm15.parse_model_years(tmp_path) == 1.0

    def test_without_a_calendar_runtime_the_sea_ice_states_the_length(self, esm15, tmp_path):
        """Payu's driver falls back on the runtime of the coupling group, in seconds."""
        (tmp_path / "config.yaml").write_text(self.CONFIG)
        self._input_ice(tmp_path, "  caltype = 0\n  runtime0 = 0\n  runtime = 31536000")

        assert esm15.parse_model_years(tmp_path) == 1.0

    def test_a_length_in_seconds_in_the_gregorian_calendar_is_refused(self, esm15, tmp_path):
        """caltype 1 has leap years, so how many years 365 days are depends on the dates."""
        (tmp_path / "config.yaml").write_text(self.CONFIG)
        self._input_ice(tmp_path, "  caltype = 1\n  runtime = 31536000")

        with pytest.raises(ValueError, match=r"The coupling runtime of .*input_ice.nml states a run length"):
            esm15.parse_model_years(tmp_path)

    def test_a_calendar_it_does_not_know_is_refused(self, esm15, tmp_path):
        """A length in seconds cannot be counted in a calendar that is not told."""
        (tmp_path / "config.yaml").write_text(self.CONFIG)
        self._input_ice(tmp_path, "  caltype = 2\n  runtime = 31104000")

        with pytest.raises(ValueError, match="states the calendar as caltype 2, which is neither 0"):
            esm15.parse_model_years(tmp_path)

    def test_a_sea_ice_stating_no_runtime_is_refused(self, esm15, tmp_path):
        """Nothing then states how long a run is."""
        (tmp_path / "config.yaml").write_text(self.CONFIG)
        self._input_ice(tmp_path, "  caltype = 0")

        with pytest.raises(ValueError, match="states no runtime either, so the length of a run cannot be told"):
            esm15.parse_model_years(tmp_path)

    def test_a_sea_ice_namelist_without_its_coupling_group_is_refused(self, esm15, tmp_path):
        """The group is where both the length and the calendar are."""
        (tmp_path / "config.yaml").write_text(self.CONFIG)
        (tmp_path / "ice").mkdir()
        (tmp_path / "ice" / "input_ice.nml").write_text("&setup_nml\n  diagfreq = 24\n/\n")

        with pytest.raises(ValueError, match="input_ice.nml has no coupling group"):
            esm15.parse_model_years(tmp_path)


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_esm15_generate_scaling_experiments(mock_experiment_generator, esm15, tmp_path):
    """Test that ACCESS-ESM1.5 scaling experiments can be generated end to end, as Payu's `access` model."""

    manager = PayuManager(
        tmp_path / "test_path",
        tmp_path / "archive_path",
        esm15,
        GitControlSource("https://example.com/repo", "commit"),
        lab_dir=tmp_path / "lab",
    )
    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[9.0], cores_per_node=48, walltime=2.0, allocations=PREINDUSTRIAL_ALLOCATIONS
        )
    )

    config = mock_experiment_generator.call_args[0][0]
    assert config["model_type"] == "access"
    assert PREINDUSTRIAL_KEY in {
        manager.application.layout_key(experiment.layout) for experiment in manager.experiments.values()
    }


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_esm15_historical_refuses_the_study_of_the_preindustrial_configuration(mock_experiment_generator, tmp_path):
    """The two run the same components on the same grids, so the historical configuration keys every pre-industrial
    layout without error. A manager of it would skip generating those layouts and read the pre-industrial runs as
    historical ones, so it is refused, from what the study file records."""
    directories = (tmp_path / "work", tmp_path / "archive")
    control = GitControlSource("https://example.com/repo", "commit")
    study = PayuManager(*directories, ESM15_PREINDUSTRIAL, control, lab_dir=tmp_path / "lab")
    study.generate(
        study.plan_scaling_experiments(
            num_nodes_list=[9.0], cores_per_node=48, walltime=2.0, allocations=PREINDUSTRIAL_ALLOCATIONS
        )
    )

    message = (
        r"was made with ESM15Configuration 'preindustrial\+concentrations', as its study file records, but this "
        r"manager's application is ESM15Configuration 'historical\+concentrations'"
    )
    with pytest.raises(ValueError, match=message):
        PayuManager(*directories, ESM15_HISTORICAL, control, lab_dir=tmp_path / "lab")


def _esm15_control(path: Path, submodels: list[tuple[str, str, int | None]], jobname: str = "pre-industrial") -> Path:
    """Writes a control the way the ACCESS-ESM1.5 releases are laid out, as far as the reader looks."""

    lines = [f"jobname: {jobname}", "model: access", "submodels:"]
    for name, model, ncpus in submodels:
        lines += [f"  - name: {name}", f"    model: {model}"] + ([f"    ncpus: {ncpus}"] if ncpus is not None else [])
    (path / "config.yaml").write_text("\n".join(lines) + "\n")
    return path


RELEASE_SUBMODELS = [("atmosphere", "um", 240), ("ocean", "mom", 180), ("ice", "cice", 12), ("coupler", "oasis", 0)]


class TestESM15FromControl:
    """Reading a configuration off a control's own files, by the Payu model types its submodels name."""

    def test_the_releases_read_as_the_presets(self, tmp_path):
        control = _esm15_control(tmp_path, RELEASE_SUBMODELS)

        assert ESM15Configuration.from_control(control, name="preindustrial+concentrations") == ESM15_PREINDUSTRIAL
        assert ESM15Configuration.from_control(control, name="historical+concentrations") == ESM15_HISTORICAL
        assert ESM15Configuration.from_control(control).name == "pre-industrial", "the jobname, with no name given"

    def test_the_sea_ice_takes_the_ranks_the_control_gives_it(self, tmp_path):
        control = _esm15_control(tmp_path, [("atmosphere", "um", 240), ("ice", "cice", 24), ("coupler", "oasis", 0)])

        assert ESM15Configuration.from_control(control).sea_ice == 24

    @pytest.mark.parametrize(
        ("submodels", "components"),
        [
            (RELEASE_SUBMODELS[1:], {"ocean": ESM15_1DEG_OCEAN, "sea_ice": 12}),
            (
                [*RELEASE_SUBMODELS[:2], RELEASE_SUBMODELS[3]],
                {"atmosphere": ESM15_N96_ATMOSPHERE, "ocean": ESM15_1DEG_OCEAN},
            ),
            (RELEASE_SUBMODELS[:1], {"atmosphere": ESM15_N96_ATMOSPHERE}),
        ],
        ids=["without an atmosphere", "without a sea ice", "the atmosphere alone"],
    )
    def test_a_control_of_some_of_the_components_reads_as_a_configuration_of_those(
        self, tmp_path, submodels, components
    ):
        """A configuration declares the submodels of the components it runs, and the coupler only where there are two
        to couple, as the control does: they are what config_changes writes, by position."""
        control = _esm15_control(tmp_path, submodels)

        assert ESM15Configuration.from_control(control) == ESM15Configuration(name="pre-industrial", **components)

    def test_a_sea_ice_given_no_cores_is_refused(self, tmp_path):
        control = _esm15_control(tmp_path, [("atmosphere", "um", 240), ("ice", "cice", None)])

        with pytest.raises(ValueError, match="states no core count for its sea ice"):
            ESM15Configuration.from_control(control)

    def test_a_control_with_two_sea_ices_is_refused(self, tmp_path):
        """ACCESS-ESM1.5 runs one CICE4, and the message names the submodels rather than failing to unpack them."""
        control = _esm15_control(tmp_path, [("atmosphere", "um", 240), ("ice", "cice", 12), ("ice2", "cice", 12)])

        with pytest.raises(ValueError, match=r"2 submodels of type `cice`, \['ice', 'ice2'\], but .* runs one sea ice"):
            ESM15Configuration.from_control(control)

    def test_an_access_esm1_6_control_is_told_apart_by_its_sea_ice(self, tmp_path):
        control = _esm15_control(tmp_path, [("atmosphere", "um", 256), ("ice", "cice5", 12)])

        with pytest.raises(ValueError, match="ACCESS-ESM1.6"):
            ESM15Configuration.from_control(control)

    def test_a_submodel_of_another_model_is_refused(self, tmp_path):
        control = _esm15_control(tmp_path, [("atmosphere", "um", 240), ("ocean", "mom6", 180)])

        with pytest.raises(ValueError, match=r"types \['mom6'\], which ACCESS-ESM1.5 does not run"):
            ESM15Configuration.from_control(control)

    def test_a_control_declaring_its_submodels_in_another_order_is_refused(self, tmp_path):
        """The cores are written by position, so the ocean's would go to the atmosphere."""
        control = _esm15_control(tmp_path, [RELEASE_SUBMODELS[1], RELEASE_SUBMODELS[0], *RELEASE_SUBMODELS[2:]])

        with pytest.raises(
            ValueError, match=r"declares the submodels \[\('ocean', 'mom'\), .* writes \[\('atmosphere', 'um'\)"
        ):
            ESM15Configuration.from_control(control)
