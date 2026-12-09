# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import re
from dataclasses import replace

import pytest
from access.config import CoreSharing, Domain, FixedAllocation, RootAllocation, WholeRangeAllocation, iter_layouts
from conftest import grid_of, write_suite_conf

from access.profiling.models import um_suites
from access.profiling.models.components import UM_CONSTRAINTS
from access.profiling.models.um_suites import (
    AM3_N96E,
    AM3_N96E_SOURCE,
    AM3_N512E,
    AM3_N512E_SOURCE,
    CM3_O25KM,
    CM3_O25KM_SOURCE,
    RAM3,
    UM_SUITE_PARSERS,
    am3_from_control,
)
from access.profiling.rose_configuration import SUITE_CONF
from access.profiling.um_parser import UMProfilingParser, UMTotalRuntimeParser


def test_the_um_suites_read_their_logs_with_both_um_parsers():
    """One for the regions, one for the total run time, which is what every suite's task logs hold."""

    for configuration in (AM3_N96E, RAM3, CM3_O25KM):
        assert isinstance(configuration.parsers["UM_regions"], UMProfilingParser)
        assert isinstance(configuration.parsers["UM_total"], UMTotalRuntimeParser)
        assert configuration.parsers is UM_SUITE_PARSERS, "the same two parsers, not a copy of them"


def test_am3_states_its_process_grid_in_two_variables_and_ram3_its_nests_in_one_each():
    """Which, with the nests sharing the cores, is the whole of what tells the two suites apart."""

    (um,) = AM3_N96E.components
    assert um.variables == ("MAIN_ATM_PROCX", "MAIN_ATM_PROCY")
    assert (um.threads_variable, um.io_server_variable) == ("MAIN_OMPTHR_ATM", "MAIN_IOS_NPROC")
    assert um.local_constraints == UM_CONSTRAINTS
    assert AM3_N96E.walltime_variable == "MAIN_CLOCK"
    assert AM3_N96E.parallel_component.name == "ACCESS-AM3 n96e"

    assert [nest.variables for nest in RAM3.components] == [("rg01_rs01_m01_nproc",), ("rg01_rs02_m01_nproc",)]
    assert all(nest.threads_variable is None and nest.io_server_variable is None for nest in RAM3.components)
    assert RAM3.core_sharing is CoreSharing.SHARED
    assert RAM3.walltime_variable is None, "rAM3 states its walltime in site/nci-gadi/suite-adds.rc"


def test_am3_counts_the_cpus_its_pbs_macro_asks_for(tmp_path):
    """cpus(x, y, i, nt) = (x*y + i)*nt, as site/nci_gadi.rc states it."""

    conf = write_suite_conf(
        tmp_path, {"MAIN_ATM_PROCX": "32", "MAIN_ATM_PROCY": "24", "MAIN_OMPTHR_ATM": "2", "MAIN_IOS_NPROC": "48"}
    )

    assert AM3_N96E.occupied_cpus(conf) == (32 * 24 + 48) * 2


def test_ram3_occupies_the_cpus_of_its_larger_nest(tmp_path):
    """Each nest is a job of its own, so the suite never holds the two nests' cores at once."""

    conf = write_suite_conf(tmp_path, {"rg01_rs01_m01_nproc": "32,24", "rg01_rs02_m01_nproc": "16,24"})

    assert RAM3.occupied_cpus(conf) == 32 * 24
    layout = RAM3.parse_layout(tmp_path)
    assert (layout.name, RAM3.layout_key(layout)) == ("ACCESS-rAM3 ram3", "ram3-layout_ram3_rs01_32x24_rs02_16x24")


def test_am3_n512e_is_n96e_on_another_grid():
    """The n512e release states its process grid, its threads and its I/O server in the same variables."""

    assert AM3_N512E.name == "n512e"
    assert AM3_N512E.components[0].grid == Domain((1024, 768))
    assert replace(AM3_N512E.components[0], grid=Domain((192, 144))) == AM3_N96E.components[0]
    assert AM3_N512E.experiment_prefix == AM3_N96E.experiment_prefix
    assert AM3_N512E.walltime_variable == AM3_N96E.walltime_variable
    assert (AM3_N96E_SOURCE.start_point, AM3_N512E_SOURCE.start_point) == ("release-n96e-3.0", "release-n512e-1.0")


def test_am3_reads_the_model_years_of_a_cycle_and_the_other_suites_none(tmp_path):
    """Each cycle runs the UM's task once over EXPT_RESUB, so each of its logs records that many model years."""

    write_suite_conf(tmp_path, {"EXPT_RESUB": "'P1M'", "EXPT_RUNLEN": "'P1Y'", "EXPT_CALENDAR": "'gregorian'"})

    assert (AM3_N96E.run_length_variable, AM3_N96E.calendar_variable) == ("EXPT_RESUB", "EXPT_CALENDAR")
    assert (AM3_N512E.run_length_variable, AM3_N512E.calendar_variable) == ("EXPT_RESUB", "EXPT_CALENDAR")
    assert AM3_N96E.read_model_years(tmp_path / SUITE_CONF) == pytest.approx(1 / 12)
    assert RAM3.read_model_years(tmp_path / SUITE_CONF) is None
    assert CM3_O25KM.read_model_years(tmp_path / SUITE_CONF) is None


def test_am3_has_the_um_s_task_apply_the_optional_configuration_of_its_resolution(tmp_path):
    """As `am3_from_control` reads the grid: generation then checks changes to the UM's app against it too."""
    write_suite_conf(tmp_path, {"EXPT_HORIZ_ATM": "'n512e'"})

    for configuration in (AM3_N96E, AM3_N512E):
        assert configuration.app_opt_conf_keys("app/um/rose-app.conf", tmp_path / SUITE_CONF) == ["(n512e)"]
    assert RAM3.app_opt_conf_variables == {}
    assert CM3_O25KM.app_opt_conf_variables == {}


def test_cm3_adds_the_ocean_and_the_sea_ice_to_the_um_s_request(tmp_path):
    """NPROC = ATM_NPROCX*ATM_NPROCY + OCN_NPROC + ICE_NPROC + FLUME_IOS_NPROC, as the cm3_O25km suite.rc states it."""

    conf = write_suite_conf(
        tmp_path,
        {"ATM_NPROCX": "24", "ATM_NPROCY": "24", "OCN_NPROC": "1152", "ICE_NPROC": "192", "FLUME_IOS_NPROC": "0"},
    )

    assert CM3_O25KM.occupied_cpus(conf) == 1920
    layout = CM3_O25KM.parse_layout(tmp_path)
    assert [(sub.name, sub.n_cores) for sub in layout.sub_layouts] == [("UM", 576), ("MOM6", 1152), ("CICE6", 192)]
    assert (layout.name, CM3_O25KM.layout_key(layout)) == (
        "ACCESS-CM3 O25km",
        "cm3-layout_O25km_atm_576_ocn_1152_ice_192",
    )
    assert CM3_O25KM.components[0].threads_variable is None, "OMP_NUM_THREADS is fixed at 1 in its suite.rc"
    assert CM3_O25KM_SOURCE.start_point == "cm3_O25km", "a branch: ACCESS-CM3 has no release yet"


def test_cm3_is_read_but_not_searched():
    """The grid its UM decomposes is not stated, so there is no process grid to choose."""

    with pytest.raises(ValueError, match="UM states no grid"):
        _ = CM3_O25KM.parallel_component


def test_every_source_names_its_suite_s_repository():
    sources = {name: value for name, value in vars(um_suites).items() if name.endswith("_SOURCE")}

    assert {name: source.repository for name, source in sources.items()} == {
        "AM3_N96E_SOURCE": "git@github.com:ACCESS-NRI/ACCESS-AM3-configs.git",
        "AM3_N512E_SOURCE": "git@github.com:ACCESS-NRI/ACCESS-AM3-configs.git",
        "CM3_O25KM_SOURCE": "git@github.com:ACCESS-NRI/access-cm3-configs.git",
    }
    assert all(source.start_point for source in sources.values())


class TestSearches:
    """The layouts the search finds for the suites, with the allocations a study of each would give."""

    def test_am3_on_the_whole_of_96_cores(self):
        """The UM takes every core, so only its process grid varies: one even along x, with subdomains not too long."""

        allocations = RootAllocation(subcomponents={"UM": FixedAllocation(core_fraction=1.0)})

        layouts = list(iter_layouts(AM3_N96E.parallel_component, 96, allocations=allocations))

        assert [AM3_N96E.layout_key(layout) for layout in layouts] == [
            "am3-layout_n96e_atm_6x16",
            "am3-layout_n96e_atm_8x12",
            "am3-layout_n96e_atm_12x8",
            "am3-layout_n96e_atm_16x6",
        ]

    def test_am3_with_two_threads_a_rank(self):
        allocations = RootAllocation(thread_range=(2, 2), subcomponents={"UM": FixedAllocation(core_fraction=1.0)})

        layouts = list(iter_layouts(AM3_N96E.parallel_component, 96, allocations=allocations))

        assert [AM3_N96E.layout_key(layout) for layout in layouts] == [
            "am3-layout_n96e_atm_4x12_t2",
            "am3-layout_n96e_atm_6x8_t2",
            "am3-layout_n96e_atm_8x6_t2",
            "am3-layout_n96e_atm_12x4_t2",
            "am3-layout_n96e_atm_16x3_t2",
        ]
        assert AM3_N96E.config_changes(layouts[0]) == {
            "rose-suite.conf": {
                "jinja2:suite.rc": {"MAIN_ATM_PROCX": "4", "MAIN_ATM_PROCY": "12", "MAIN_OMPTHR_ATM": "2"}
            }
        }

    @pytest.mark.parametrize(
        "allocations",
        [
            None,
            RootAllocation(),
            RootAllocation(subcomponents={"UM rs01": WholeRangeAllocation(), "UM rs02": WholeRangeAllocation()}),
        ],
        ids=["no strategy", "no nest named", "whole ranges"],
    )
    @pytest.mark.parametrize(("total_cores", "count"), [(48, 16), (576, 49)])
    def test_ram3_runs_each_nest_on_the_whole_budget(self, allocations, total_cores, count):
        """Each nest is offered every process grid of the budget, so the two choose theirs independently.

        A nest that no strategy names takes the whole budget, which the search of the Cylc Rose suites page relies on.
        """

        layouts = list(iter_layouts(RAM3.parallel_component, total_cores, allocations=allocations))

        assert len(layouts) == count
        assert all(sub.n_cores == total_cores for layout in layouts for sub in layout.sub_layouts)
        assert all(grid_of(sub)[0] % 2 == 0 for layout in layouts for sub in layout.sub_layouts)
        assert RAM3.config_changes(layouts[0]) == {
            "rose-suite.conf": {
                "jinja2:suite.rc": {
                    "rg01_rs01_m01_nproc": ",".join(map(str, grid_of(layouts[0].sub_layouts[0]))),
                    "rg01_rs02_m01_nproc": ",".join(map(str, grid_of(layouts[0].sub_layouts[1]))),
                }
            }
        }


class TestAM3FromControl:
    """An ACCESS-AM3 configuration read from a suite checked out by hand, its grid stated where the UM reads it."""

    N96E_SIZES = {"global_row_length": 192, "global_rows": 144}

    @staticmethod
    def suite(directory, nlsizes, resolution="'n96e'", opt=None):
        """Writes the UM app of a suite, its sizes as `nlsizes` gives them, and its rose-suite.conf.

        Args:
            directory (Path): The suite directory.
            nlsizes (dict): The settings of `[namelist:nlsizes]` in `app/um/rose-app.conf`.
            resolution (str | None): The value of `EXPT_HORIZ_ATM`, as the file states it. None leaves it out.
            opt (str | None): The text of the optional configuration of the UM app for `n512e`. None writes none.
        """
        conf = directory / "app/um/rose-app.conf"
        conf.parent.mkdir(parents=True)
        sizes = "".join(f"{key}={value}\n" for key, value in nlsizes.items())
        conf.write_text(f"meta=um-atmos/vn13.8\n\n[namelist:nlsizes]\nbl_levels=70\n{sizes}model_levels=85\n")
        write_suite_conf(
            directory, {"EXPT_HORIZ_ATM": resolution} if resolution is not None else {"MAIN_CLOCK": "'PT1H'"}
        )
        if opt is not None:
            (directory / "app/um/opt").mkdir()
            (directory / "app/um/opt/rose-app-n512e.conf").write_text(opt)
        return directory

    def test_the_n96e_release_gives_back_its_preset(self, tmp_path):
        """It has the optional configuration of N512e, as the release has, which its resolution does not select."""
        suite = self.suite(tmp_path, self.N96E_SIZES, opt="[namelist:nlsizes]\nglobal_row_length=1024\n")

        assert am3_from_control(suite) == AM3_N96E

    def test_the_n512e_release_gives_back_its_preset(self, tmp_path):
        """It states its grid in the optional configuration of its resolution, over the N96e grid of rose-app.conf."""
        opt = "[namelist:easyaerosol]\nl_easyaerosol_lw=.false.\n\n[namelist:nlsizes]\nglobal_row_length=1024\n"
        opt += "global_rows=768\n"
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution="'n512e'", opt=opt)

        assert am3_from_control(suite) == AM3_N512E

    def test_the_optional_configuration_changes_only_the_sizes_it_states(self, tmp_path):
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution='"n512e"', opt="[namelist:nlsizes]\nglobal_rows=768\n")

        assert am3_from_control(suite).components[0].grid == Domain((192, 768))

    def test_an_optional_configuration_that_states_no_sizes_changes_none(self, tmp_path):
        opt = "[namelist:run_gwd]\nussp_launch_factor=1.2\n"
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution="'n512e'", opt=opt)

        assert am3_from_control(suite) == AM3_N96E

    @pytest.mark.parametrize(
        "opt",
        [
            "[!namelist:nlsizes]\nglobal_row_length=1024\n",
            "[namelist:nlsizes]\nglobal_row_length=1024\n\n[!namelist:nlsizes]\nglobal_row_length=1024\n",
        ],
        ids=["ignored", "ignored where it writes its header last"],
    )
    def test_sizes_the_optional_configuration_ignores_are_refused(self, tmp_path, opt):
        """Rose ignores the whole section, so the UM is not run with the sizes of rose-app.conf either."""
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution="'n512e'", opt=opt)

        with pytest.raises(ValueError, match=r"rose-app-n512e.conf has no section \[namelist:nlsizes\] in use"):
            am3_from_control(suite)

    def test_a_size_the_optional_configuration_ignores_is_refused(self, tmp_path):
        """Rose ignores the setting, so the UM is not run with the value of rose-app.conf either."""
        suite = self.suite(
            tmp_path, self.N96E_SIZES, resolution="'n512e'", opt="[namelist:nlsizes]\n!!global_rows=768\n"
        )

        with pytest.raises(ValueError, match=r"rose-app-n512e.conf states no \['global_rows'\]"):
            am3_from_control(suite)

    def test_sizes_rose_app_conf_ignores_are_read_where_the_optional_configuration_uses_them(self, tmp_path):
        """Rose uses the section, its header in the optional configuration being written last."""
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution="'n512e'", opt="[namelist:nlsizes]\nglobal_rows=768\n")
        conf = suite / "app/um/rose-app.conf"
        conf.write_text(conf.read_text().replace("[namelist:nlsizes]", "[!namelist:nlsizes]"))

        assert am3_from_control(suite).components[0].grid == Domain((192, 768))

    def test_the_optional_configurations_of_opts_are_read_first(self, tmp_path):
        """Those that the `opts=` of rose-app.conf names, and then that of the resolution, each over the one before."""
        opt = "[namelist:nlsizes]\nglobal_rows=768\n"
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution="'n512e'", opt=opt)
        conf = suite / "app/um/rose-app.conf"
        conf.write_text(conf.read_text().replace("meta=um-atmos/vn13.8\n", "meta=um-atmos/vn13.8\nopts=amip\n"))
        (suite / "app/um/opt/rose-app-amip.conf").write_text(
            "[namelist:nlsizes]\nglobal_row_length=1024\nglobal_rows=7\n"
        )

        assert am3_from_control(suite) == AM3_N512E

    def test_the_grid_may_be_stated_in_one_of_opts(self, tmp_path):
        """Whatever resolution the suite names, such as one it has no optional configuration for."""
        opt = "[namelist:nlsizes]\nglobal_row_length=1024\nglobal_rows=768\n"
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution="'n96e'", opt=opt)
        conf = suite / "app/um/rose-app.conf"
        conf.write_text(conf.read_text().replace("meta=um-atmos/vn13.8\n", "meta=um-atmos/vn13.8\nopts=n512e\n"))

        assert am3_from_control(suite) == AM3_N512E

    def test_the_resolution_may_be_stated_in_an_optional_configuration_of_the_suite(self, tmp_path):
        """One that the `opts=` of rose-suite.conf names, which Rose reads the suite's variables with."""
        opt = "[namelist:nlsizes]\nglobal_row_length=1024\nglobal_rows=768\n"
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution="'n96e'", opt=opt)
        conf = suite / "rose-suite.conf"
        conf.write_text("opts=hires\n" + conf.read_text())
        (suite / "opt").mkdir()
        (suite / "opt/rose-suite-hires.conf").write_text("[jinja2:suite.rc]\nEXPT_HORIZ_ATM='n512e'\n")

        assert am3_from_control(suite) == AM3_N512E

    @pytest.mark.parametrize("conf", ["app/um/rose-app.conf", "rose-suite.conf"])
    def test_an_optional_configuration_of_opts_that_is_not_there_is_refused(self, tmp_path, conf):
        """Rose refuses to run the suite, so the grid it would run cannot be told."""
        suite = self.suite(tmp_path, self.N96E_SIZES)
        path = suite / conf
        path.write_text("opts=amip\n" + path.read_text())

        with pytest.raises(FileNotFoundError, match=r"There is no .*opt/rose-(app|suite)-amip.conf"):
            am3_from_control(suite)

    @pytest.mark.parametrize("conf", ["app/um/rose-app.conf", "rose-suite.conf"])
    def test_a_file_that_imports_others_is_refused(self, tmp_path, conf):
        """Rose reads their settings too: an imported rose-suite.conf can state the resolution, and with it the grid."""
        suite = self.suite(tmp_path, self.N96E_SIZES)
        path = suite / conf
        path.write_text("import=base\n" + path.read_text())

        with pytest.raises(ValueError, match=r"rose-(app|suite).conf states import as base\. Rose reads the"):
            am3_from_control(suite)

    @pytest.mark.parametrize("conf", ["app/um/rose-app.conf", "rose-suite.conf"])
    def test_an_optional_configuration_that_imports_others_is_refused(self, tmp_path, conf):
        """Rose reads `import=` once the optional configurations are applied, so one of them can set it."""
        suite = self.suite(tmp_path, self.N96E_SIZES)
        path = suite / conf
        path.write_text("opts=amip\n" + path.read_text())
        (path.parent / "opt").mkdir(exist_ok=True)
        (path.parent / f"opt/{path.stem}-amip.conf").write_text("import=base\n")

        with pytest.raises(
            ValueError, match=r"rose-(app|suite).conf with .*/opt/rose-\1-amip.conf states import as base"
        ):
            am3_from_control(suite)

    @pytest.mark.parametrize("conf", ["app/um/rose-app.conf", "rose-suite.conf"])
    def test_a_file_the_parser_cannot_read_is_refused(self, tmp_path, conf):
        """Rose reads an empty header, which returns to the settings of no section, but the parser cannot."""
        suite = self.suite(tmp_path, self.N96E_SIZES)
        path = suite / conf
        path.write_text(path.read_text() + "\n[]\nroot-dir=*=/scratch/tm70\n")

        with pytest.raises(ValueError, match=rf"^{re.escape(str(path))} cannot be read \(UnexpectedCharacters: "):
            am3_from_control(suite)

    def test_a_suite_that_names_no_resolution(self, tmp_path):
        """A fork may select its optional configurations otherwise: the grid is that of rose-app.conf."""
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution=None, opt="[namelist:nlsizes]\nglobal_rows=768\n")

        assert am3_from_control(suite) == AM3_N96E

    @pytest.mark.parametrize(
        "resolution",
        ["RESOLUTION", "'n512e' if HIRES else 'n96e'", "'n' ~ '512' ~ 'e'"],
        ids=["a variable", "a conditional", "a concatenation"],
    )
    def test_a_resolution_that_is_not_a_quoted_string_is_refused(self, tmp_path, resolution):
        """An expression of Jinja2, whose value would have to be guessed, and with it the grid.

        One that starts and ends with a quote is no string either: read as one, it would select no optional
        configuration, and the suite would be read on the grid of N96e whichever it runs.
        """
        opt = "[namelist:nlsizes]\nglobal_row_length=1024\nglobal_rows=768\n"
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution=resolution, opt=opt)

        with pytest.raises(
            ValueError,
            match=rf"^The variable EXPT_HORIZ_ATM of .*rose-suite.conf is {re.escape(resolution)}, which is not a "
            r"quoted string\. It names the optional configuration that the task of the app of app/um/rose-app.conf "
            r"applies, which therefore cannot be told\. The UM's grid, which the optional configuration of the "
            r"resolution may state, therefore cannot be read either\.$",
        ):
            am3_from_control(suite)

    def test_a_name_of_your_own(self, tmp_path):
        suite = self.suite(tmp_path, {"global_row_length": 192, "global_rows": 144})

        assert am3_from_control(suite, name="n96e-amip") == replace(AM3_N96E, name="n96e-amip")

    def test_sizes_it_does_not_state_are_refused(self, tmp_path):
        suite = self.suite(tmp_path, {"global_row_length": 192, "!!global_rows": 144})

        with pytest.raises(ValueError, match=r"\[namelist:nlsizes\] of .* states no \['global_rows'\]"):
            am3_from_control(suite)

    def test_sizes_that_are_not_whole_numbers_are_refused(self, tmp_path):
        """Named with the file and the sizes, as a missing size is, rather than as Python's bare int() error."""
        suite = self.suite(tmp_path, {"global_row_length": "192,", "global_rows": 144})

        with pytest.raises(ValueError, match=r"states the UM's grid as .*'192,'.*, which are not two positive whole"):
            am3_from_control(suite)

    def test_sizes_of_the_optional_configuration_name_it(self, tmp_path):
        suite = self.suite(tmp_path, self.N96E_SIZES, resolution="'n512e'", opt="[namelist:nlsizes]\nglobal_rows=7x\n")

        with pytest.raises(ValueError, match=r"rose-app.conf with .*/app/um/opt/rose-app-n512e.conf states the UM's"):
            am3_from_control(suite)

    def test_a_suite_without_a_um_app_is_refused(self, tmp_path):
        write_suite_conf(tmp_path, {"EXPT_HORIZ_ATM": "'n96e'"})

        with pytest.raises(FileNotFoundError, match="app/um/rose-app.conf"):
            am3_from_control(tmp_path)
