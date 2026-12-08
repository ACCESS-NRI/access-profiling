# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import dataclasses
from pathlib import Path
from unittest import mock

import pytest
from access.config import FixedAllocation, FreeAllocation, RootAllocation, SubdomainAspectRatioConstraint
from conftest import grid_of, layout_of, select_layouts

from access.profiling.cice5_parser import CICE5ProfilingParser
from access.profiling.control import GitControlSource
from access.profiling.fms_parser import FMSProfilingParser
from access.profiling.models.om2 import (
    OM2_01DEG,
    OM2_01DEG_CORES,
    OM2_025DEG,
    OM2_025DEG_CORES,
    OM2_1DEG,
    OM2_1DEG_CORES,
    OM2_1DEG_GRID,
    OM2_CICE5_NAME,
    OM2_MOM5_NAME,
    OM2_YATM_NAME,
    OM2Configuration,
)
from access.profiling.payu_manager import PayuManager

# YATM on 1 core, MOM5 on its 16 x 15 process grid unmasked, CICE5 on 24: the release's layout, bar the mask.
ONE_DEGREE_TOTAL_CORES = 265
ONE_DEGREE_MOM5_GRID = (16, 15)
ONE_DEGREE_KEY = "om2-layout_1deg_atm_1_mom_16x15_ice_24"


def _pinned(mom5: int, cice5: int) -> RootAllocation:
    """An allocation pinning every component, with near-square ocean subdomains."""
    return RootAllocation(
        subcomponents={
            OM2_YATM_NAME: FixedAllocation(1),
            OM2_MOM5_NAME: FixedAllocation(mom5, local_constraints=(SubdomainAspectRatioConstraint(1.5),)),
            OM2_CICE5_NAME: FixedAllocation(cice5),
        },
    )


def _layout_with(configuration: OM2Configuration, total_cores: int, mom5: int, cice5: int, grid: tuple[int, int]):
    """The one layout of the given cores whose ocean is split over the given process grid."""
    layouts = select_layouts(configuration, total_cores, allocations=_pinned(mom5, cice5))
    picked = [layout for layout in layouts if grid_of(layout.sub_layouts[1]) == grid]
    assert len(picked) == 1, f"The layout search should find the ocean's {grid} process grid exactly once."
    return picked[0]


@pytest.fixture(scope="function")
def one_degree_layout():
    return _layout_with(OM2_1DEG, ONE_DEGREE_TOTAL_CORES, 240, 24, ONE_DEGREE_MOM5_GRID)


def test_om2_names_the_model_payu_runs():
    assert {preset.model_type for preset in (OM2_1DEG, OM2_025DEG, OM2_01DEG)} == {"access-om2"}
    assert [preset.name for preset in (OM2_1DEG, OM2_025DEG, OM2_01DEG)] == ["1deg", "025deg", "01deg"]
    assert OM2_1DEG.parallel_component.name == "ACCESS-OM2 1deg"
    assert [component.name for component in OM2_1DEG.parallel_component.subcomponents] == ["YATM", "MOM5", "CICE5"]


def test_om2_1deg_reproduces_the_released_layout(one_degree_layout):
    """Test that the search reproduces release-1deg_jra55_ryf-4.1, with its ocean unmasked."""

    yatm, mom5, cice5 = one_degree_layout.sub_layouts
    assert (yatm.n_ranks, yatm.decomposition) == (1, None)
    assert grid_of(mom5) == ONE_DEGREE_MOM5_GRID
    assert grid_of(cice5) == (24,), "the 24 block columns the control's block size makes, one per rank"
    assert one_degree_layout.idle_cores == 0
    assert OM2_1DEG_CORES[OM2_CICE5_NAME] == 24 and OM2_1DEG_CORES[OM2_YATM_NAME] == 1


def test_om2_1deg_experiment_name(one_degree_layout):
    assert OM2_1DEG.layout_key(one_degree_layout) == ONE_DEGREE_KEY


def test_om2_1deg_config_changes(one_degree_layout):
    """What the released layout comes to: the ocean's grid, and the sea ice's rank count, grid and blocks per rank."""

    changes = OM2_1DEG.config_changes(one_degree_layout)

    assert changes["config.yaml"] == {
        "ncpureq": ONE_DEGREE_TOTAL_CORES,
        "submodels": [[{"ncpus": 1}, {"ncpus": 240}, {"ncpus": 24, "exe": ["cice_auscom.exe"]}]],
    }
    assert changes["ocean/input.nml"] == {"ocean_model_nml": {"layout": "16, 15"}}
    assert changes["ice/cice_in.nml"] == {
        "domain_nml": {"nprocs": "24", "nx_global": "360", "ny_global": "300", "max_blocks": "1"}
    }
    assert "atmosphere/um_env.yaml" not in changes, "YATM has no decomposition to write"


def test_om2_yatm_is_serial():
    """A strategy leaving the data atmosphere a band of cores still gets one, since the model requires it."""

    allocations = RootAllocation(
        subcomponents={
            OM2_YATM_NAME: FreeAllocation(min_cores=1, max_cores=4),
            OM2_MOM5_NAME: FixedAllocation(240),
            OM2_CICE5_NAME: FixedAllocation(24),
        },
    )
    layouts = select_layouts(OM2_1DEG, 268, allocations=allocations)

    assert layouts
    assert {layout.sub_layouts[0].n_ranks for layout in layouts} == {1}


def test_om2_1deg_sea_ice_shares_out_its_block_columns():
    """The control pins 15 x 300 blocks, 24 columns of them, so CICE5's ranks divide 24 and each holds its share."""

    allocations = RootAllocation(
        subcomponents={
            OM2_YATM_NAME: FixedAllocation(1),
            OM2_MOM5_NAME: FixedAllocation(240, local_constraints=(SubdomainAspectRatioConstraint(1.5),)),
            OM2_CICE5_NAME: FreeAllocation(min_cores=1, max_cores=30),
        },
    )
    layouts = select_layouts(OM2_1DEG, ONE_DEGREE_TOTAL_CORES, allocations=allocations)

    ranks = {layout.sub_layouts[2].n_ranks for layout in layouts}
    assert ranks == {1, 2, 3, 4, 6, 8, 12, 24}
    for layout in layouts:
        n_ranks = layout.sub_layouts[2].n_ranks
        domain_nml = OM2_1DEG.config_changes(layout)["ice/cice_in.nml"]["domain_nml"]
        assert domain_nml["max_blocks"] == str(24 // n_ranks)
        assert "block_size_x" not in domain_nml, "the block size is the control's"


@pytest.mark.parametrize(
    ("configuration", "cores", "total_cores", "mom5", "cice5", "grid", "masked"),
    [
        pytest.param(OM2_025DEG, OM2_025DEG_CORES, 2282, 1920, 361, (48, 40), 1456, id="025deg"),
        pytest.param(OM2_01DEG, OM2_01DEG_CORES, 6723, 6000, 722, (80, 75), 4358, id="01deg"),
    ],
)
def test_om2_finer_resolutions_choose_the_sea_ice_rank_count_alone(
    configuration, cores, total_cores, mom5, cice5, grid, masked
):
    """Roundrobin and sectrobin form no process grid, so the sea ice is given its ranks and nothing else.

    The ocean runs on its release's process grid unmasked, which is more cores than the masked release count.
    """

    layout = _layout_with(configuration, total_cores, mom5, cice5, grid)

    assert layout.sub_layouts[2].decomposition is None
    assert layout.idle_cores == 0
    expected = {OM2_YATM_NAME: 1, OM2_MOM5_NAME: masked, OM2_CICE5_NAME: cice5}
    assert cores == expected, "the release's counts, the ocean's with its land-only ranks masked out"

    changes = configuration.config_changes(layout)
    nx, ny = configuration.ocean.shape
    assert changes["ice/cice_in.nml"] == {
        "domain_nml": {"nprocs": str(cice5), "nx_global": str(nx), "ny_global": str(ny), "max_blocks": "-1"}
    }
    assert configuration.layout_key(layout).endswith(f"_mom_{grid[0]}x{grid[1]}_ice_{cice5}")


def test_om2_the_sea_ice_runs_on_the_ocean_grid():
    for preset in (OM2_1DEG, OM2_025DEG, OM2_01DEG):
        assert preset.sea_ice.grid == preset.ocean.shape


def test_om2_needs_a_name():
    with pytest.raises(ValueError, match="name must be non-empty"):
        OM2Configuration(name="", ocean=OM2_1DEG.ocean, sea_ice=OM2_1DEG.sea_ice)


class TestOM2Logs:
    """Which profiling logs a configuration says it writes, and where they are."""

    @staticmethod
    def _output(tmp_path: Path) -> Path:
        (tmp_path / "config.yaml").write_text("model: access-om2\n")
        (tmp_path / "access-om2.out").write_text("")
        (tmp_path / "ice").mkdir()
        (tmp_path / "ice" / "ice_diag.d").write_text("")
        return tmp_path

    def test_the_ocean_and_the_sea_ice_write_logs_and_the_data_atmosphere_none(self, tmp_path):
        logs = OM2_1DEG.component_logs(self._output(tmp_path))

        assert set(logs) == {"MOM5", "CICE5"}
        assert isinstance(logs["MOM5"].parser, FMSProfilingParser)
        assert logs["MOM5"].filepath == tmp_path / "access-om2.out"
        assert isinstance(logs["CICE5"].parser, CICE5ProfilingParser)

    def test_each_log_names_the_component_it_was_run_on(self):
        assert OM2_1DEG.component_for_log("MOM5") == OM2_MOM5_NAME
        assert OM2_1DEG.component_for_log("CICE5") == OM2_CICE5_NAME
        assert OM2_1DEG.component_for_log("YATM") is None


def test_om2_parse_layout_reads_the_cores_of_every_submodel(tmp_path):
    (tmp_path / "config.yaml").write_text(
        "model: access-om2\nsubmodels:\n  - name: atmosphere\n    ncpus: 1\n  - name: ocean\n    ncpus: 216\n"
        "  - name: ice\n    ncpus: 24\n"
    )

    layout = layout_of(OM2_1DEG.parse_layout(tmp_path))

    assert {sub.name: sub.n_cores for sub in layout.sub_layouts} == OM2_1DEG_CORES
    assert layout.n_cores == 241


class TestOM2ModelYears:
    """The model years of a run are read from the restart period libaccessom2 runs each job for."""

    @staticmethod
    def _accessom2_nml(tmp_path, restart_period):
        (tmp_path / "accessom2.nml").write_text(
            "&accessom2_nml\n    log_level = 'DEBUG'\n    ice_ocean_timestep = 3600\n/\n\n"
            "&date_manager_nml\n    forcing_start_date = '1900-01-01T00:00:00'\n"
            f"    forcing_end_date = '1901-01-01T00:00:00'\n{restart_period}/\n"
        )
        return tmp_path

    def test_years_give_them(self, tmp_path):
        """The 1° release runs five years at a time."""
        path = self._accessom2_nml(tmp_path, "    restart_period = 5, 0, 0\n")

        assert OM2_1DEG.parse_model_years(path) == 5.0

    def test_months_are_twelfths_of_a_year(self, tmp_path):
        """The 0.1° release runs three months at a time."""
        path = self._accessom2_nml(tmp_path, "    restart_period = 0, 3, 0\n")

        assert OM2_01DEG.parse_model_years(path) == 0.25

    def test_a_length_in_seconds_is_refused(self, tmp_path):
        """The calendar is the forcing's, which no file states, so the length of a year is not known."""
        path = self._accessom2_nml(tmp_path, "    restart_period = 0, 0, 864000\n")

        with pytest.raises(ValueError, match=r"The restart_period of .*accessom2.nml states a run length of 864000"):
            OM2_1DEG.parse_model_years(path)

    @pytest.mark.parametrize(
        ("line", "stated"), [("", "None"), ("    restart_period = 0, 3\n", r"\[0, 3\]")], ids=["none", "two-numbers"]
    )
    def test_a_namelist_stating_no_restart_period_of_three_numbers_is_refused(self, tmp_path, line, stated):
        """Nothing then states how long a run is, in years, months and seconds."""
        path = self._accessom2_nml(tmp_path, line)

        with pytest.raises(ValueError, match=f"states the restart_period of its date_manager_nml group as {stated}, "):
            OM2_1DEG.parse_model_years(path)


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_om2_generate_scaling_experiments(mock_experiment_generator, tmp_path):
    """Test that ACCESS-OM2 scaling experiments can be generated end to end."""

    manager = PayuManager(
        tmp_path / "test_path",
        tmp_path / "archive_path",
        OM2_1DEG,
        GitControlSource("https://example.com/repo", "release-1deg_jra55_ryf-4.1"),
        lab_dir=tmp_path / "lab",
    )
    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[5.0], cores_per_node=53, walltime=2.0, allocations=_pinned(240, 24)
        )
    )

    config = mock_experiment_generator.call_args[0][0]
    assert config["model_type"] == "access-om2"
    assert ONE_DEGREE_KEY in {
        manager.application.layout_key(experiment.layout) for experiment in manager.experiments.values()
    }


RUNTIME_CICE_IN = """&domain_nml
    block_size_x = 15
    block_size_y = 300
    distribution_type = 'cartesian'
    nprocs = 24
    nx_global = 360
    ny_global = 300
    processor_shape = 'slenderX1'
/
"""
RUNTIME_CICE_IN_FINER = """&domain_nml
    block_size_x = {}
    block_size_y = {}
    distribution_type = '{}'
    nprocs = {}
    nx_global = {}
    ny_global = {}
    processor_shape = 'square-ice'
/
"""
# The domain_nml of release-1deg_jra55_ryf-4.1, whose CICE5 is compiled for its grid and its blocks.
COMPILED_CICE_IN = """&domain_nml
    distribution_type = 'cartesian'
    distribution_wght = 'latitude'
    nprocs = 24
    processor_shape = 'slenderX1'
/
"""
STATING_NO_GRID = OM2Configuration(name="1deg_jra55_ryf", ocean=None, sea_ice=None, sea_ice_executable=None)


def _om2_control(path: Path, cice_in: str, types: tuple[str, str, str] = ("yatm", "mom", "cice5")) -> Path:
    """Writes a control the way the ACCESS-OM2 releases are laid out, as far as the reader looks."""

    lines = ["jobname: 1deg_jra55_ryf", "model: access-om2", "submodels:"]
    for name, model, ncpus in zip(("atmosphere", "ocean", "ice"), types, (1, 216, 24), strict=True):
        lines += [f"  - name: {name}", f"    model: {model}", f"    ncpus: {ncpus}"]
    (path / "config.yaml").write_text("\n".join(lines) + "\n")
    (path / "ice").mkdir()
    (path / "ice" / "cice_in.nml").write_text(cice_in)
    return path


class TestOM2FromControl:
    """Reading a configuration off a control's own files."""

    def test_a_runtime_grid_control_reads_as_the_preset_of_its_resolution(self, tmp_path):
        control = _om2_control(tmp_path, RUNTIME_CICE_IN)

        assert OM2Configuration.from_control(control, name="1deg") == OM2_1DEG
        assert OM2Configuration.from_control(control).name == "1deg_jra55_ryf", "the jobname, with no name given"

    @pytest.mark.parametrize(
        ("cice_in", "preset"),
        [
            (RUNTIME_CICE_IN_FINER.format(30, 27, "roundrobin", 361, 1440, 1080), OM2_025DEG),
            (RUNTIME_CICE_IN_FINER.format(40, 30, "sectrobin", 722, 3600, 2700), OM2_01DEG),
        ],
        ids=["025deg", "01deg"],
    )
    def test_a_finer_runtime_grid_control_reads_as_the_preset_of_its_resolution(self, tmp_path, cice_in, preset):
        """Its blocks, distribution type and processor shape included, which its namelist states as the preset does."""

        assert OM2Configuration.from_control(_om2_control(tmp_path, cice_in), name=preset.name) == preset

    def test_a_control_whose_cice5_is_built_for_its_grid_reads_as_one_stating_none(self, tmp_path):
        """The -4.1 and _bgc releases: no setting of their control states the grid, so nothing here can tell it."""

        control = _om2_control(tmp_path, COMPILED_CICE_IN)

        assert OM2Configuration.from_control(control) == STATING_NO_GRID

    @pytest.mark.parametrize(
        ("cice_in", "match"),
        [
            ("&domain_nml /\n", "states no distribution_type or no processor_shape"),
            (COMPILED_CICE_IN.replace("    nprocs", "    nx_global = 360\n    nprocs"), "states one grid extent"),
            (RUNTIME_CICE_IN.replace("ny_global", "ny_globl"), "states one grid extent"),
        ],
        ids=["an empty group", "one extent", "a misspelt extent"],
    )
    def test_a_namelist_of_neither_build_is_refused(self, tmp_path, cice_in, match):
        """Only one stating neither extent, and all else the reader needs, reads as a CICE5 compiled for its grid."""

        with pytest.raises(ValueError, match=match):
            OM2Configuration.from_control(_om2_control(tmp_path, cice_in))

    def test_a_control_without_its_namelist_is_refused(self, tmp_path):
        control = _om2_control(tmp_path, RUNTIME_CICE_IN)
        (control / "ice" / "cice_in.nml").unlink()

        with pytest.raises(ValueError, match="has no ice/cice_in.nml"):
            OM2Configuration.from_control(control)

    def test_a_control_declaring_its_submodels_in_another_order_is_refused(self, tmp_path):
        """The cores are written by position, so the sea ice's would go to the atmosphere, which YATM pins to one."""
        control = _om2_control(tmp_path, RUNTIME_CICE_IN)
        lines = (control / "config.yaml").read_text().splitlines()
        (control / "config.yaml").write_text("\n".join(lines[:3] + lines[9:12] + lines[6:9] + lines[3:6]) + "\n")

        with pytest.raises(
            ValueError,
            match=r"declares the submodels \[\('ice', 'cice5'\), \('ocean', 'mom'\), \('atmosphere', 'yatm'\)\]",
        ):
            OM2Configuration.from_control(control)

    def test_a_control_of_another_model_is_refused(self, tmp_path):
        control = _om2_control(tmp_path, RUNTIME_CICE_IN, types=("um", "mom", "cice5"))

        with pytest.raises(ValueError, match="where ACCESS-OM2 runs yatm, mom and cice5"):
            OM2Configuration.from_control(control)


class TestOM2StatingNoGrid:
    """A configuration stating no grid is read, but no layout of it is searched for or written."""

    def test_its_runs_write_the_logs_of_every_resolution(self, tmp_path):
        """No log depends on the grid, so they are found as the presets find them."""

        output = TestOM2Logs._output(tmp_path)

        found = {name: (log.filepath, type(log.parser)) for name, log in STATING_NO_GRID.component_logs(output).items()}

        assert set(found) == {"MOM5", "CICE5"}
        assert found == {
            name: (log.filepath, type(log.parser)) for name, log in OM2_1DEG.component_logs(output).items()
        }
        assert STATING_NO_GRID.component_for_log("CICE5") == OM2_CICE5_NAME

    def test_its_runs_are_read_for_their_layouts(self, tmp_path):
        layout = layout_of(STATING_NO_GRID.parse_layout(_om2_control(tmp_path, COMPILED_CICE_IN)))

        assert {sub.name: sub.n_cores for sub in layout.sub_layouts} == OM2_1DEG_CORES

    @pytest.mark.parametrize(
        "configuration",
        [
            STATING_NO_GRID,
            dataclasses.replace(STATING_NO_GRID, ocean=OM2_1DEG_GRID),
            dataclasses.replace(OM2_1DEG, ocean=None),
        ],
        ids=["neither", "no sea ice", "no ocean"],
    )
    def test_its_layouts_are_not_searched_for(self, configuration):
        """Nor are those of one stating either alone, which would fail in the search with less advice."""

        with pytest.raises(
            ValueError, match=r"states no grid, so its layouts can be neither.*access-om2/2026\.08\.002"
        ):
            _ = configuration.parallel_component

    def test_no_layout_is_written_for_it(self, one_degree_layout):
        """A layout given in a configuration choice gets the same advice as a search."""

        with pytest.raises(
            ValueError, match=r"states no grid, so its layouts can be neither.*access-om2/2026\.08\.002"
        ):
            STATING_NO_GRID.config_changes(one_degree_layout)


def test_om2_ships_a_control_for_every_released_configuration():
    """Eighteen: three resolutions, two forcings, each plain, with WOMBAT and with the older BGC, at their releases."""

    from access.profiling.models import om2

    sources = {name: value for name, value in vars(om2).items() if name.endswith("_SOURCE")}

    assert {source.repository for source in sources.values()} == {"git@github.com:ACCESS-NRI/access-om2-configs.git"}
    assert {name: source.start_point for name, source in sources.items()} == {
        f"OM2_{resolution.upper()}_JRA55_{forcing.upper()}{variant}_SOURCE": (
            f"release-{resolution}_jra55_{forcing}{release}"
        )
        for resolution in ("1deg", "025deg", "01deg")
        for forcing in ("ryf", "iaf")
        for variant, release in (("", "-4.1"), ("_BGC", "_bgc-3.0"), ("_WOMBATLITE", "+wombatlite-3.0"))
    }


class TestOM2ConfigurationsAreValues:
    """A configuration is a value that names experiments, so it cannot change once built, and its fields are named."""

    def test_it_cannot_be_changed(self):
        """Assigning to a field raises, rather than renaming the experiments of a study."""
        configuration = OM2Configuration(name="frozen", ocean=None, sea_ice=None)
        with pytest.raises(dataclasses.FrozenInstanceError, match="cannot assign to field 'name'"):
            configuration.name = "other"

    def test_it_is_built_by_keyword(self):
        """Positional arguments are refused."""
        with pytest.raises(TypeError, match="takes 1 positional argument"):
            OM2Configuration("frozen", None, None)
