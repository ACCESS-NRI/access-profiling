# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import re

import pytest
from access.config import (
    ComponentLayout,
    CoreSharing,
    Domain,
    FixedThreadsPerRankConstraint,
    FreeAllocation,
    ProcessGridDimEvenConstraint,
    RootAllocation,
    iter_layouts,
)
from conftest import fake_parser, grid_of, layout_of, write_suite_conf

from access.profiling.rose_configuration import (
    SUITE_CONF,
    RoseProcessGrid,
    RoseRanks,
    RoseSuiteConfiguration,
    opt_conf_paths,
    read_section,
    refuse_import,
)

UM = RoseProcessGrid(
    name="UM",
    token="atm",
    variables=("PROCX", "PROCY"),
    grid=Domain((12, 8)),
    threads_variable="OMPTHR",
    io_server_variable="IOS",
    local_constraints=(ProcessGridDimEvenConstraint(dim=0),),
)
OCEAN = RoseRanks(name="ocean", token="ocn", variable="OCN_NPROC")
SUITE = RoseSuiteConfiguration(name="mock", model_name="Mock", components=(UM, OCEAN))


def searched(configuration, total_cores, thread_range=(1, 1)):
    """Returns the layouts of a configuration at a size, each component free to take any share."""
    allocations = RootAllocation(
        thread_range=thread_range,
        subcomponents={component.name: FreeAllocation() for component in configuration.components},
    )
    return list(iter_layouts(configuration.parallel_component, total_cores, allocations=allocations))


def sub_layout(layout, name):
    """Returns what a layout gave the named component."""
    return next(sub for sub in layout.sub_layouts if sub.name == name)


class TestReadSection:
    """The settings of one section of a Rose configuration file that Rose uses."""

    def test_the_settings_in_use_are_returned(self, tmp_path):
        """An ignored setting is one the suite does not run with, and an empty one reads as Rose reads it."""

        conf = tmp_path / "rose-suite.conf"
        conf.write_text(
            "root-dir=*=/scratch\n[jinja2:suite.rc]\nPROCX=6\n!!IOS=48\n!OMPTHR=2\nEMPTY=\n[env]\nPROCY=4\n"
        )

        assert read_section(conf, "jinja2:suite.rc") == {"PROCX": "6", "EMPTY": ""}

    @pytest.mark.parametrize(
        "text",
        [
            "[env]\nPROCX=6\n",
            "[!jinja2:suite.rc]\nPROCX=6\n",
            "[jinja2:suite.rc]\nPROCX=6\n[!jinja2:suite.rc]\nPROCX=6\n",
        ],
        ids=["absent", "ignored", "ignored where it is written last"],
    )
    def test_a_section_not_in_use_is_refused(self, tmp_path, text):
        conf = tmp_path / "rose-suite.conf"
        conf.write_text(text)

        with pytest.raises(ValueError, match=r"has no section \[jinja2:suite.rc\] in use"):
            read_section(conf, "jinja2:suite.rc")

    def test_a_file_that_is_not_there_is_refused(self, tmp_path):
        with pytest.raises(FileNotFoundError, match="rose-suite.conf"):
            read_section(tmp_path / "rose-suite.conf", "jinja2:suite.rc")

    @pytest.mark.parametrize(
        ("text", "where"),
        [
            ("[jinja2:suite.rc]\nPROCX=6\n[]\nroot-dir=x\n", "line 3 col 2"),
            (" [jinja2:suite.rc]\nPROCX=6\n", "line 1 col 2"),
            ("[ jinja2:suite.rc ]\nPROCX=6\n", "line 1 col 2"),
            ("[jinja2:suite.rc]\nPROCX=6\n[a]=1\n", "line 3 col 4"),
        ],
        ids=[
            "an empty header",
            "a header with blanks before it",
            "a header with blanks inside its brackets",
            "a setting whose name starts with a bracket",
        ],
    )
    def test_a_file_the_parser_cannot_read_is_refused(self, tmp_path, text, where):
        """Rose reads each of these, but the parser cannot, so the file is named with the line, rather than the parser's
        own error raised alone."""
        conf = tmp_path / "rose-suite.conf"
        conf.write_text(text)

        with pytest.raises(
            ValueError, match=rf"^{re.escape(str(conf))} cannot be read \(Unexpected.* at {where}\)\. Rose"
        ):
            read_section(conf, "jinja2:suite.rc")

    @pytest.mark.parametrize(
        ("text", "expected"),
        [("[jinja2:suite.rc]\nIOS=48\n!!IOS=0\n", {}), ("[jinja2:suite.rc]\n!!IOS=0\nIOS=48\n", {"IOS": "48"})],
        ids=["ignored last", "in use last"],
    )
    def test_a_setting_both_in_use_and_ignored_is_in_the_state_written_last(self, tmp_path, text, expected):
        """As Rose reads it. Taking the one in use would count the 48 ranks of an I/O server that Rose ignores."""
        conf = tmp_path / "rose-suite.conf"
        conf.write_text(text)

        assert read_section(conf, "jinja2:suite.rc") == expected

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("[!jinja2:suite.rc]\nPROCX=6\n[jinja2:suite.rc]\nPROCY=4\n", {"PROCX": "6", "PROCY": "4"}),
            (
                "[jinja2:suite.rc]\nPROCX=6\nIOS=48\n[!jinja2:suite.rc]\n!!IOS=0\n[jinja2:suite.rc]\nPROCY=4\n",
                {"PROCX": "6", "PROCY": "4"},
            ),
            (
                "[jinja2:suite.rc]\n!!IOS=0\n[!jinja2:suite.rc]\nIOS=48\n[jinja2:suite.rc]\nPROCY=4\n",
                {"IOS": "48", "PROCY": "4"},
            ),
            ("[!jinja2:suite.rc]\nPROCX=6\n[jinja2:suite.rc]\nPROCX=8\n", {"PROCX": "8"}),
        ],
        ids=["ignored, then in use", "a setting ignored last", "a setting in use last", "a setting given two values"],
    )
    def test_a_section_both_in_use_and_ignored_holds_the_settings_under_every_header(self, tmp_path, text, expected):
        """As Rose reads it, a setting as it is written last. Reading only the last header would lose PROCX, taking
        IOS where it is ignored last would count the 48 ranks of an I/O server that Rose ignores, and leaving it out
        where it is in use last, or keeping the first value of PROCX, would give a wrong layout."""
        conf = tmp_path / "rose-suite.conf"
        conf.write_text(text)

        assert read_section(conf, "jinja2:suite.rc") == expected

    def test_a_setting_ignored_twice_is_left_out(self, tmp_path):
        """Both forms are ignored, so Rose uses neither, whichever is written last."""
        conf = tmp_path / "rose-suite.conf"
        conf.write_text("[jinja2:suite.rc]\nPROCX=6\n!OMPTHR=2\n!!OMPTHR=1\n")

        assert read_section(conf, "jinja2:suite.rc") == {"PROCX": "6"}


class TestReadSectionWithAnOptionalConfiguration:
    """Optional configurations are read over the file they change, as Rose applies them: as if written after it."""

    @staticmethod
    def files(directory, conf, opt):
        """Writes an app's `rose-app.conf` and an optional configuration of it, and returns their paths."""
        (directory / "opt").mkdir()
        conf_path, opt_path = directory / "rose-app.conf", directory / "opt/rose-app-n512e.conf"
        conf_path.write_text(conf)
        opt_path.write_text(opt)
        return conf_path, opt_path

    @pytest.mark.parametrize(
        ("opt", "expected"),
        [
            (
                "[namelist:nlsizes]\nglobal_rows=768\nmodel_levels=85\n",
                {"global_row_length": "192", "global_rows": "768", "model_levels": "85"},
            ),
            ("[namelist:nlsizes]\n!!global_rows=768\n", {"global_row_length": "192"}),
            ("[namelist:run_gwd]\nglobal_rows=768\n", {"global_row_length": "192", "global_rows": "144"}),
            (
                "meta=um-atmos/vn13.9\nglobal_rows=768\n\n[namelist:run_gwd]\nl_gwd=.true.\n",
                {"global_row_length": "192", "global_rows": "144"},
            ),
        ],
        ids=["a setting changed and one added", "a setting ignored", "another section", "settings of no section"],
    )
    def test_its_section_of_the_same_name_changes_the_file_s(self, tmp_path, opt, expected):
        """A setting it ignores is ignored, though the file uses it. Its settings before its first header are of no
        section, as Rose reads them, though the section read is the last of the file."""
        conf, opt = self.files(tmp_path, "[namelist:nlsizes]\nglobal_row_length=192\nglobal_rows=144\n", opt)

        assert read_section(conf, "namelist:nlsizes", [opt]) == expected

    @pytest.mark.parametrize(
        "conf",
        ["[!namelist:nlsizes]\nglobal_row_length=192\nglobal_rows=144\n", "[namelist:nlsizes]\n!global_rows=144\n"],
        ids=["a section the file ignores", "a setting the file ignores"],
    )
    def test_what_it_uses_is_used_though_the_file_ignores_it(self, tmp_path, conf):
        conf, opt = self.files(tmp_path, conf, "[namelist:nlsizes]\nglobal_row_length=192\nglobal_rows=768\n")

        assert read_section(conf, "namelist:nlsizes", [opt]) == {"global_row_length": "192", "global_rows": "768"}

    @pytest.mark.parametrize(
        "opt",
        ["[!namelist:nlsizes]\nglobal_rows=768\n", "[namelist:nlsizes]\nglobal_rows=768\n\n[!namelist:nlsizes]\n"],
        ids=["ignored", "ignored where its header is written last"],
    )
    def test_a_section_it_ignores_is_refused_though_the_file_uses_it(self, tmp_path, opt):
        """Rose does not use it, and the message names both files, since neither alone ignores the section."""
        conf, opt = self.files(tmp_path, "[namelist:nlsizes]\nglobal_rows=144\n", opt)

        with pytest.raises(
            ValueError, match=r"rose-app.conf with .*rose-app-n512e.conf has no section \[namelist:nlsiz"
        ):
            read_section(conf, "namelist:nlsizes", [opt])

    @pytest.mark.parametrize("faulty", ["opt", "conf"], ids=["the optional configuration", "the file"])
    def test_an_error_is_placed_in_the_file_holding_it(self, tmp_path, faulty):
        """At its own line, and named with that file alone, as a file read alone is. Placed in the text of both, an
        error of the optional configuration would be at line 8, after the lines of the file, in neither file."""
        good = "[namelist:nlsizes]\nglobal_row_length=192\nglobal_rows=144\n"
        bad = "[namelist:nlsizes]\nglobal_rows=768\n[]\n"
        conf, opt = self.files(tmp_path, bad if faulty == "conf" else good, bad if faulty == "opt" else good)
        path = conf if faulty == "conf" else opt

        with pytest.raises(
            ValueError, match=rf"^{re.escape(str(path))} cannot be read \(Unexpected.* at line 3 col 2\)"
        ):
            read_section(conf, "namelist:nlsizes", [opt])

    def test_one_that_is_not_there_is_refused(self, tmp_path):
        conf = tmp_path / "rose-app.conf"
        conf.write_text("[namelist:nlsizes]\nglobal_rows=144\n")

        with pytest.raises(FileNotFoundError, match="rose-app-n512e.conf"):
            read_section(conf, "namelist:nlsizes", [tmp_path / "opt/rose-app-n512e.conf"])

    def test_several_are_read_in_the_order_given(self, tmp_path):
        """Each over the file and those before it, its settings of no section kept out of the section before it."""
        conf, first = self.files(tmp_path, "[namelist:nlsizes]\nglobal_row_length=192\nglobal_rows=144\n", "")
        first.write_text("[namelist:nlsizes]\nglobal_row_length=1024\nglobal_rows=768\n")
        second = tmp_path / "opt/rose-app-amip.conf"
        second.write_text("model_levels=85\n\n[namelist:nlsizes]\n!!global_rows=324\n")

        assert read_section(conf, "namelist:nlsizes", [first, second]) == {"global_row_length": "1024"}
        assert read_section(conf, "namelist:nlsizes", [second, first]) == {
            "global_row_length": "1024",
            "global_rows": "768",
        }

    def test_an_error_in_the_second_is_placed_in_it(self, tmp_path):
        """As in the first: each is read alone first."""
        conf, first = self.files(
            tmp_path, "[namelist:nlsizes]\nglobal_rows=144\n", "[namelist:nlsizes]\nglobal_rows=7\n"
        )
        second = tmp_path / "opt/rose-app-amip.conf"
        second.write_text("[namelist:nlsizes]\n[]\n")

        with pytest.raises(
            ValueError, match=rf"^{re.escape(str(second))} cannot be read \(Unexpected.* at line 2 col 2\)"
        ):
            read_section(conf, "namelist:nlsizes", [first, second])


class TestOptConfPaths:
    """The optional configurations Rose applies over a file: those of its `opts=`, then those of the keys given."""

    @staticmethod
    def app(directory, head, keys):
        """Writes an app's `rose-app.conf`, `head` above its one section, and an optional configuration per key."""
        (directory / "opt").mkdir()
        for key in keys:
            (directory / f"opt/rose-app-{key}.conf").write_text("[namelist:nlsizes]\nglobal_rows=768\n")
        conf = directory / "rose-app.conf"
        conf.write_text(f"{head}\n[namelist:nlsizes]\nglobal_rows=144\n")
        return conf

    def test_those_of_opts_come_first(self, tmp_path):
        """In the order `opts=` writes them, as Rose splits a command line, and then the keys given, in theirs."""
        conf = self.app(tmp_path, "meta=um-atmos/vn13.8\nopts=b  a\n", ["a", "b", "c"])

        assert opt_conf_paths(conf, ["c"]) == [tmp_path / f"opt/rose-app-{key}.conf" for key in ("b", "a", "c")]

    @pytest.mark.parametrize(
        "head",
        ["", "opts=\n", "!opts=a\n", "!!opts=a\n", "opts=a\n!opts=a\n"],
        ids=["no opts", "empty", "ignored", "ignored by a program", "ignored where written last"],
    )
    def test_an_opts_not_in_use_names_none(self, tmp_path, head):
        conf = self.app(tmp_path, head, ["a"])

        assert opt_conf_paths(conf) == []

    def test_an_opts_of_a_section_is_not_the_file_s(self, tmp_path):
        """Only the settings above the first header are the file's own: a section's setting of that name is another."""
        conf = self.app(tmp_path, "", ["a"])
        conf.write_text(conf.read_text() + "\n[env]\nopts=a\n")

        assert opt_conf_paths(conf) == []

    def test_a_bracket_inside_a_line_starts_no_header(self, tmp_path):
        """A header starts its line, as Rose reads one, so `opts=` below a comment naming a section is the file's."""
        conf = self.app(tmp_path, "# The sizes of [namelist:nlsizes] are those of N96e.\nopts=a\n", ["a"])

        assert opt_conf_paths(conf) == [tmp_path / "opt/rose-app-a.conf"]

    def test_opts_read_from_a_text(self, tmp_path):
        """As the file is to be written: the optional configurations are still those beside it."""
        conf = self.app(tmp_path, "opts=a\n", ["a", "b"])

        assert opt_conf_paths(conf, text="opts=b\n[namelist:nlsizes]\nopts=a\n") == [tmp_path / "opt/rose-app-b.conf"]

    def test_a_key_in_brackets_may_be_missing(self, tmp_path):
        """Whether `opts=` or the caller gives it: Rose leaves out the configuration of `(key)` where there is none."""
        conf = self.app(tmp_path, "opts=(a) (b)\n", ["b", "c"])

        assert opt_conf_paths(conf, ["(c)", "(d)"]) == [
            tmp_path / "opt/rose-app-b.conf",
            tmp_path / "opt/rose-app-c.conf",
        ]

    @pytest.mark.parametrize("key", ["(a", "a)"])
    def test_a_key_bracketed_on_one_side_must_have_one(self, tmp_path, key):
        """Only `(key)` names one that may be missing, as Rose reads it: `(a` names `opt/rose-app-(a.conf`."""
        conf = self.app(tmp_path, f"opts={key}\n", ["a"])

        with pytest.raises(FileNotFoundError, match=rf"There is no .*opt/rose-app-{re.escape(key)}\.conf, the option"):
            opt_conf_paths(conf)

    @pytest.mark.parametrize(("head", "keys"), [("opts=a\n", []), ("", ["a"])], ids=["of opts", "given"])
    def test_a_key_not_in_brackets_must_have_one(self, tmp_path, head, keys):
        """Rose refuses it too, so the suite would not run."""
        conf = self.app(tmp_path, head, [])

        with pytest.raises(FileNotFoundError, match=r"There is no .*opt/rose-app-a.conf.*Write the key as \(a\)"):
            opt_conf_paths(conf, keys)

    def test_an_opts_that_cannot_be_split_is_refused(self, tmp_path):
        """Named with the file, which Rose refuses too, rather than as `shlex.split`'s bare error."""
        conf = self.app(tmp_path, "opts='a\n", ["a"])

        with pytest.raises(
            ValueError,
            match=rf"^{re.escape(str(conf))} states opts as 'a, which cannot be split into keys \(No closing",
        ):
            opt_conf_paths(conf)

    def test_those_of_a_suite_are_named_after_its_file(self, tmp_path):
        """`opt/rose-suite-<key>.conf`, as Rose names them, which `read_section` then reads over the file."""
        (tmp_path / "opt").mkdir()
        (tmp_path / "opt/rose-suite-n512e.conf").write_text("[jinja2:suite.rc]\nEXPT_HORIZ_ATM='n512e'\n")
        conf = write_suite_conf(tmp_path, {"EXPT_HORIZ_ATM": "'n96e'"})
        conf.write_text("opts=n512e\n" + conf.read_text())

        paths = opt_conf_paths(conf)

        assert paths == [tmp_path / "opt/rose-suite-n512e.conf"]
        assert read_section(conf, "jinja2:suite.rc", paths) == {"EXPT_HORIZ_ATM": "'n512e'"}

    def test_settings_it_cannot_read_are_named_with_the_file(self, tmp_path):
        conf = self.app(tmp_path, "opts=a\n=b\n", ["a"])

        with pytest.raises(
            ValueError, match=rf"^{re.escape(str(conf))} cannot be read \(Unexpected.* at line 2 col 1\)"
        ):
            opt_conf_paths(conf)

    def test_a_file_that_is_not_there_is_refused(self, tmp_path):
        with pytest.raises(FileNotFoundError, match="rose-app.conf"):
            opt_conf_paths(tmp_path / "rose-app.conf")


class TestRefuseImport:
    """A file whose `import=` is in use, with its optional configurations over it, is refused, as Rose reads what it
    imports too."""

    @pytest.mark.parametrize(
        ("head", "opt"),
        [
            ("import=base\n", None),
            ("!import=base\nimport=base\n", None),
            ("opts=a\n", "import=base\n"),
            ("opts=a\n!import=base\n", "import=base\n"),
        ],
        ids=["in use", "in use where written last", "set by an optional configuration", "used by one"],
    )
    def test_an_import_in_use_is_refused(self, tmp_path, head, opt):
        """Rose reads the configurations it names too, which are not read here, once the optional ones are applied."""
        conf = TestOptConfPaths.app(tmp_path, head, [] if opt is None else ["a"])
        if opt is not None:
            (tmp_path / "opt/rose-app-a.conf").write_text(opt)
        source = str(conf) if opt is None else f"{conf} with {tmp_path / 'opt/rose-app-a.conf'}"

        with pytest.raises(ValueError, match=rf"^{re.escape(source)} states import as base\. Rose reads the configur"):
            refuse_import(conf, opt_conf_paths(conf))

    @pytest.mark.parametrize(
        ("head", "opt"),
        [
            ("!import=base\n", None),
            ("!!import=base\n", None),
            ("import=\n", None),
            ("import=base\n!import=base\n", None),
            ("opts=a\nimport=base\n", "!import=base\n"),
        ],
        ids=["ignored", "ignored by a program", "empty", "ignored where written last", "ignored by an optional one"],
    )
    def test_an_import_not_in_use_is_not_refused(self, tmp_path, head, opt):
        """Rose follows none of these."""
        conf = TestOptConfPaths.app(tmp_path, head, [] if opt is None else ["a"])
        if opt is not None:
            (tmp_path / "opt/rose-app-a.conf").write_text(opt)

        refuse_import(conf, opt_conf_paths(conf))

    def test_the_text_given_is_read_rather_than_the_file(self, tmp_path):
        """As the file reads with changes made to it, which are not written yet."""
        conf = TestOptConfPaths.app(tmp_path, "", [])

        with pytest.raises(ValueError, match=r"states import as base\."):
            refuse_import(conf, [], text="import=base\n" + conf.read_text())

    def test_settings_of_an_optional_configuration_it_cannot_read_are_named_with_it(self, tmp_path):
        conf = TestOptConfPaths.app(tmp_path, "opts=a\n", ["a"])
        opt = tmp_path / "opt/rose-app-a.conf"
        opt.write_text("=b\n")

        with pytest.raises(
            ValueError, match=rf"^{re.escape(str(opt))} cannot be read \(Unexpected.* at line 1 col 1\)"
        ):
            refuse_import(conf, opt_conf_paths(conf))


class TestRoseProcessGrid:
    """A code decomposing a two-dimensional grid over the process grid the suite's variables state."""

    @pytest.fixture()
    def layout(self):
        """What a search gives the UM on 16 cores with two threads a rank: a 4 by 2 process grid."""
        layouts = searched(RoseSuiteConfiguration(name="atm", model_name="Mock", components=(UM,)), 16, (2, 2))
        return next(
            sub_layout(layout, "UM")
            for layout in layouts
            if tuple(sub_layout(layout, "UM").decomposition.grid) == (4, 2)
        )

    def test_two_variables_are_written_and_read_back(self, layout):
        changes = UM.variable_changes(layout)

        assert changes == {"PROCX": "4", "PROCY": "2", "OMPTHR": "2"}
        assert UM.read_layout(changes, "the file") == layout

    def test_one_variable_holds_both_extents(self, layout):
        nest = RoseProcessGrid(
            name="UM", token="atm", variables=("NPROC",), grid=Domain((12, 8)), threads_variable="OMPTHR"
        )

        changes = nest.variable_changes(layout)

        assert changes == {"NPROC": "4,2", "OMPTHR": "2"}
        assert nest.read_layout(changes, "the file") == layout

    def test_the_io_server_is_counted_and_never_written(self, layout):
        """The I/O server runs beside the process grid, with as many threads a rank, and the search never chooses it."""

        assert "IOS" not in UM.variable_changes(layout)
        assert UM.occupied_cpus({"PROCX": "4", "PROCY": "2", "OMPTHR": "2", "IOS": "3"}, "the file") == (8 + 3) * 2

    def test_a_suite_stating_no_threads_runs_one_a_rank(self):
        """So its leaf runs one, and a layout with more is refused rather than written as if it ran one."""

        plain = RoseProcessGrid(name="UM", token="atm", variables=("NPROC",), grid=Domain((12, 8)))

        assert isinstance(plain.leaf.local_constraints[0], FixedThreadsPerRankConstraint)
        assert UM.leaf.local_constraints == UM.local_constraints, "the search chooses them where the suite states them"
        assert plain.occupied_cpus({"NPROC": "4,2"}, "the file") == 8

    def test_a_layout_with_threads_the_suite_cannot_state_is_refused(self, layout):
        plain = RoseProcessGrid(name="UM", token="atm", variables=("NPROC",), grid=Domain((12, 8)))

        with pytest.raises(ValueError, match="runs 2 threads per rank, but the suite states no threads"):
            plain.variable_changes(layout)

    def test_without_a_grid_it_is_read_but_not_searched(self):
        unknown = RoseProcessGrid(name="UM", token="atm", variables=("PROCX", "PROCY"))

        with pytest.raises(ValueError, match="UM states no grid, so its process grids cannot be searched for"):
            _ = unknown.leaf
        layout = unknown.read_layout({"PROCX": "4", "PROCY": "2"}, "the file")
        assert (layout.n_cores, layout.n_ranks, layout.decomposition) == (8, 8, None)
        with pytest.raises(ValueError, match="states no decomposition"):
            unknown.variable_changes(layout)

    @pytest.mark.parametrize(
        ("variables", "message"),
        [
            ({"PROCX": "4", "OMPTHR": "1"}, "Cannot find the variable PROCY in the file"),
            ({"PROCX": "4", "PROCY": "two", "OMPTHR": "1"}, "PROCY of the file is 'two', which is not 1 whole number"),
            ({"PROCX": "4,2", "PROCY": "2", "OMPTHR": "1"}, "PROCX of the file is '4,2', which is not 1 whole number"),
        ],
        ids=["missing", "not a number", "two numbers"],
    )
    def test_a_variable_that_does_not_say_is_refused(self, variables, message):
        """A configuration naming a variable the file does not hold describes another suite than the one read."""

        with pytest.raises(ValueError, match=message):
            UM.read_layout(variables, "the file")

    def test_one_variable_holds_two_numbers(self):
        nest = RoseProcessGrid(name="UM", token="atm", variables=("NPROC",), grid=Domain((12, 8)))

        with pytest.raises(ValueError, match="NPROC of the file is '8', which is not 2 whole number"):
            nest.read_layout({"NPROC": "8"}, "the file")

    @pytest.mark.parametrize("variables", [(), ("X", "Y", "Z")])
    def test_it_names_one_or_two_variables(self, variables):
        with pytest.raises(ValueError, match="Name two variables, one for each extent, or one variable stating both"):
            RoseProcessGrid(name="UM", token="atm", variables=variables)

    def test_its_grid_is_two_dimensional(self):
        with pytest.raises(ValueError, match="UM is given a 3-dimensional grid"):
            RoseProcessGrid(name="UM", token="atm", variables=("NPROC",), grid=Domain((12, 8, 4)))


class TestRoseRanks:
    """A code given the number of ranks one variable states, and nothing else."""

    def test_its_ranks_are_written_and_read_back(self):
        layout = ComponentLayout(name="ocean", n_cores=6, n_ranks=6, threads_per_rank=1, decomposition=None)

        assert OCEAN.variable_changes(layout) == {"OCN_NPROC": "6"}
        assert OCEAN.read_layout({"OCN_NPROC": "6"}, "the file") == layout
        assert OCEAN.occupied_cpus({"OCN_NPROC": "6"}, "the file") == 6

    def test_no_ranks_is_not_running(self):
        """A layout cannot give a component no cores, so it is left out of the layout, and counts none."""

        assert OCEAN.read_layout({"OCN_NPROC": "0"}, "the file") is None
        assert OCEAN.occupied_cpus({"OCN_NPROC": "0"}, "the file") == 0

    def test_its_leaf_runs_one_thread_a_rank_over_no_grid(self):
        leaf = OCEAN.leaf

        assert leaf.domain is None
        assert leaf.local_constraints == (FixedThreadsPerRankConstraint(n_threads=1),)


class TestRoseSuiteConfiguration:
    """A suite put together from components, which says how the variables of its `rose-suite.conf` are read and
    written."""

    def test_a_configuration_with_no_name_is_refused(self):
        """An unnamed suite cannot be told from another in a working directory holding several."""

        with pytest.raises(ValueError, match="name must be non-empty"):
            RoseSuiteConfiguration(name="", model_name="Mock", components=(UM,))

    def test_a_configuration_running_no_component_is_refused(self):
        with pytest.raises(ValueError, match="Mock configuration 'mock' runs no component"):
            RoseSuiteConfiguration(name="mock", model_name="Mock", components=())

    @pytest.mark.parametrize(
        "components",
        [
            (
                RoseProcessGrid(name="outer", token="rs01", variables=("RS01",), threads_variable="OMPTHR"),
                RoseProcessGrid(name="inner", token="rs02", variables=("RS02",), threads_variable="OMPTHR"),
            ),
            (RoseProcessGrid(name="UM", token="atm", variables=("NPROC",), io_server_variable="NPROC"),),
            (UM, RoseRanks(name="ice", token="ice", variable="OMPTHR")),
        ],
        ids=["two components", "one component", "a process grid and a rank count"],
    )
    def test_a_variable_read_for_two_settings_is_refused(self, components):
        """Two values written into one variable would overwrite each other, and the layout read back would differ.

        Two nests sharing a threads variable, given two and one threads, would both run one.
        """
        with pytest.raises(ValueError, match=r"uses the variables \['\w+'\] for more than one setting"):
            RoseSuiteConfiguration(name="mock", model_name="Mock", components=components)

    def test_the_walltime_variable_is_one_of_the_settings(self):
        """A walltime written into a variable of the layout would overwrite the layout."""
        with pytest.raises(ValueError, match=r"uses the variables \['NPROC'\] for more than one setting"):
            RoseSuiteConfiguration(
                name="mock",
                model_name="Mock",
                components=(RoseProcessGrid(name="UM", token="atm", variables=("NPROC",)),),
                walltime_variable="NPROC",
            )

    @pytest.mark.parametrize("setting", ["run_length_variable", "calendar_variable"])
    def test_the_run_length_and_the_calendar_variables_are_settings_too(self, setting):
        """A cycle length read out of a variable of the layout would be a core count."""
        with pytest.raises(ValueError, match=r"uses the variables \['NPROC'\] for more than one setting"):
            RoseSuiteConfiguration(
                name="mock",
                model_name="Mock",
                components=(RoseProcessGrid(name="UM", token="atm", variables=("NPROC",)),),
                **{setting: "NPROC"},
            )

    @pytest.mark.parametrize("variable", ["NPROC", "MAIN_CLOCK"], ids=["a variable of the layout", "the walltime"])
    def test_a_variable_selecting_an_optional_configuration_is_a_setting_too(self, variable):
        """Generation would write a core count or a walltime into it, and read it back as the key of the optional
        configuration."""
        with pytest.raises(ValueError, match=rf"uses the variables \['{variable}'\] for more than one setting"):
            RoseSuiteConfiguration(
                name="mock",
                model_name="Mock",
                components=(RoseProcessGrid(name="UM", token="atm", variables=("NPROC",)),),
                walltime_variable="MAIN_CLOCK",
                app_opt_conf_variables={"app/um/rose-app.conf": variable},
            )

    def test_two_apps_may_apply_the_optional_configuration_of_one_variable(self):
        """Each reads the key from it, and applies the optional configuration of its own file."""
        variables = {"app/um/rose-app.conf": "RES", "app/recon/rose-app.conf": "RES"}

        configuration = RoseSuiteConfiguration(
            name="mock", model_name="Mock", components=(UM,), app_opt_conf_variables=variables
        )

        assert configuration.app_opt_conf_variables == variables

    def test_the_file_of_an_app_is_kept_in_one_spelling(self):
        """As the manager keys the files that changes name, which a key in another spelling would never match."""
        configuration = RoseSuiteConfiguration(
            name="mock", model_name="Mock", components=(UM,), app_opt_conf_variables={"./app/um/rose-app.conf": "RES"}
        )

        assert configuration.app_opt_conf_variables == {"app/um/rose-app.conf": "RES"}

    @pytest.mark.parametrize(
        "file",
        ["rose-suite.conf", "app/um/opt/rose-app-n512e.conf", "/suite/app/um/rose-app.conf", "../app/rose-app.conf"],
        ids=["the suite's", "an optional configuration", "absolute", "outside the suite"],
    )
    def test_a_file_that_is_not_the_rose_app_conf_of_an_app_is_refused(self, file):
        """Rose applies the optional configuration of a key to the `rose-app.conf` of an app only, and a change can
        name no file outside the suite."""
        with pytest.raises(
            ValueError,
            match=rf"^The app_opt_conf_variables of Mock configuration 'mock' name the file {re.escape(repr(file))}, "
            r"which is not the rose-app.conf of an app of the suite\.",
        ):
            RoseSuiteConfiguration(
                name="mock", model_name="Mock", components=(UM,), app_opt_conf_variables={file: "RES"}
            )

    @pytest.mark.parametrize("variable", ["", ("RES",)], ids=["empty", "not a string"])
    def test_a_file_given_no_variable_s_name_is_refused(self, variable):
        """A variable that is not a string would never be found among those of the suite, and nothing be checked."""
        with pytest.raises(
            ValueError,
            match=rf"^The app_opt_conf_variables of Mock configuration 'mock' give app/um/rose-app.conf the variable "
            rf"{re.escape(repr(variable))}\.",
        ):
            RoseSuiteConfiguration(
                name="mock",
                model_name="Mock",
                components=(UM,),
                app_opt_conf_variables={"app/um/rose-app.conf": variable},
            )

    def test_a_file_named_in_two_ways_is_refused(self):
        """Which of the two variables selects its optional configuration cannot be told."""
        with pytest.raises(ValueError, match=r"name the file app/um/rose-app.conf in two ways"):
            RoseSuiteConfiguration(
                name="mock",
                model_name="Mock",
                components=(UM,),
                app_opt_conf_variables={"app/um/rose-app.conf": "RES", "./app/um/rose-app.conf": "RES"},
            )

    def test_variables_not_in_a_mapping_are_refused(self):
        """Rather than generation failing on them."""
        with pytest.raises(
            ValueError, match=r"The app_opt_conf_variables of Mock configuration 'mock' are not a mapping"
        ):
            RoseSuiteConfiguration(
                name="mock",
                model_name="Mock",
                components=(UM,),
                app_opt_conf_variables=[("app/um/rose-app.conf", "RES")],
            )

    def test_a_rose_suite_declares_no_logs_in_an_output_directory(self, tmp_path):
        """Its logs are one per task per cycle, so they are found by walking the run directory, not named here."""

        configuration = RoseSuiteConfiguration(
            name="am3", model_name="Mock", components=(UM,), parsers={"UM_regions": fake_parser()}
        )
        (tmp_path / "job.out").write_text("")

        assert configuration.logs == ()
        assert configuration.component_logs(tmp_path) == {}, "even with a log file sitting right there"

    def test_the_tree_is_named_after_the_model_and_the_configuration(self):
        shared = RoseSuiteConfiguration(
            name="nests", model_name="Mock", components=(UM,), core_sharing=CoreSharing.SHARED
        )

        assert SUITE.parallel_component.name == "Mock mock"
        assert [component.name for component in SUITE.parallel_component.subcomponents] == ["UM", "ocean"]
        assert SUITE.parallel_component.core_sharing is CoreSharing.PARTITIONED
        assert shared.parallel_component.core_sharing is CoreSharing.SHARED

    def test_a_key_says_what_each_component_was_given(self):
        layout = next(
            layout
            for layout in searched(SUITE, 12, (1, 2))
            if sub_layout(layout, "UM").threads_per_rank == 2
            and sub_layout(layout, "UM").n_ranks == 4
            and sub_layout(layout, "ocean").n_ranks == 4
        )
        um_grid = "x".join(map(str, sub_layout(layout, "UM").decomposition.grid))

        assert SUITE.layout_key(layout) == f"rose-layout_mock_atm_{um_grid}_t2_ocn_4"

    def test_every_layout_has_a_key_of_its_own(self):
        """Over every size, the threads included: a key two layouts shared would make one of them never run."""

        layouts = {
            layout.sub_layouts: SUITE.layout_key(layout)
            for total_cores in range(2, 17)
            for layout in searched(SUITE, total_cores, (1, 2))
        }

        assert len(set(layouts.values())) == len(layouts)

    def test_a_layout_of_another_configuration_is_refused(self):
        other = RoseSuiteConfiguration(name="other", model_name="Mock", components=(UM,))
        (layout, *_) = searched(other, 8)

        with pytest.raises(
            ValueError, match=r"gives cores to \['UM'\], but Mock configuration 'mock' runs \['UM', 'ocean'\]"
        ):
            SUITE.layout_key(layout)
        with pytest.raises(ValueError, match="gives cores to"):
            SUITE.config_changes(layout)

    def test_a_written_layout_is_read_back(self, tmp_path):
        """config_changes and parse_layout are inverses over the same variables, the grids included."""

        for layout in searched(SUITE, 12, (1, 2)):
            if layout.idle_cores:
                continue  # what the root held beyond what it gave is not in the file
            changes = SUITE.config_changes(layout)
            assert list(changes) == ["rose-suite.conf"] and list(changes["rose-suite.conf"]) == ["jinja2:suite.rc"]
            write_suite_conf(tmp_path, {**changes["rose-suite.conf"]["jinja2:suite.rc"], "IOS": "0"})

            assert SUITE.parse_layout(tmp_path) == layout

    def test_components_side_by_side_add_up(self, tmp_path):
        conf = write_suite_conf(tmp_path, {"PROCX": "4", "PROCY": "2", "OMPTHR": "2", "IOS": "1", "OCN_NPROC": "6"})

        assert SUITE.occupied_cpus(conf) == (8 + 1) * 2 + 6
        layout = SUITE.parse_layout(tmp_path)
        assert (layout.n_cores, layout.n_ranks) == (16 + 6, 8 + 6), "the I/O server is not part of the layout"

    @pytest.mark.parametrize("ignored", ["!IOS", "!!IOS"], ids=["by the user", "by a program"])
    def test_an_io_server_the_suite_ignores_runs_on_no_cores(self, tmp_path, ignored):
        """Rose gives the suite no such variable, so it runs no I/O server. Refusing it would refuse the layout of the
        suite too, and counting an ignored one would count 48 ranks that never run."""
        conf = write_suite_conf(tmp_path, {"PROCX": "4", "PROCY": "2", "OMPTHR": "2", ignored: "48", "OCN_NPROC": "6"})

        assert SUITE.occupied_cpus(conf) == 8 * 2 + 6
        assert layout_of(SUITE.parse_layout(tmp_path)).n_cores == 8 * 2 + 6, "its layout is read too"

    @pytest.mark.parametrize("other", ["", "[env]\n!IOS=6\n"], ids=["nowhere", "ignored in another section"])
    def test_an_io_server_the_suite_does_not_write_is_refused(self, tmp_path, other):
        """As any other variable is, by the readers of its layout too, though the layout does not hold the I/O server: a
        configuration naming a variable the file lacks, such as one misspelt, describes another suite, and a count
        without the I/O server would look right. A setting of its name that another section ignores is no variable of
        the suite."""
        conf = write_suite_conf(tmp_path, {"PROCX": "4", "PROCY": "2", "OMPTHR": "2", "OCN_NPROC": "6"})
        conf.write_text(conf.read_text() + other)

        with pytest.raises(ValueError, match="Cannot find the variable IOS in"):
            SUITE.occupied_cpus(conf)
        with pytest.raises(ValueError, match="Cannot find the variable IOS in"):
            SUITE.parse_layout(tmp_path)

    @pytest.mark.parametrize(
        ("text", "cpus"),
        [
            ("[jinja2:suite.rc]\n!IOS=48\n[env]\nZ=1\n[jinja2:suite.rc]\nIOS=1\n", (8 + 1) * 2 + 6),
            ("[jinja2:suite.rc]\nIOS=1\n[!jinja2:suite.rc]\n!IOS=48\n[jinja2:suite.rc]\n", 8 * 2 + 6),
        ],
        ids=["in use where written last", "ignored under a header ignored before"],
    )
    def test_an_io_server_is_read_in_the_state_written_last(self, tmp_path, text, cpus):
        """Under every header of the section, in whatever state the header is written."""
        conf = tmp_path / "rose-suite.conf"
        conf.write_text(text + "PROCX=4\nPROCY=2\nOMPTHR=2\nOCN_NPROC=6\n")

        assert SUITE.occupied_cpus(conf) == cpus

    def test_the_optional_configurations_of_opts_are_read_over_the_file(self, tmp_path):
        """As Rose applies them when it runs the suite, so the layout and the CPUs are those it runs. The copy of the
        file a run records has them applied already, and no `opts=`."""
        conf = write_suite_conf(tmp_path, {"PROCX": "4", "PROCY": "2", "OMPTHR": "1", "IOS": "0", "OCN_NPROC": "6"})
        conf.write_text("opts=hires\n" + conf.read_text())
        (tmp_path / "opt").mkdir()
        (tmp_path / "opt/rose-suite-hires.conf").write_text("[jinja2:suite.rc]\nPROCX=8\nIOS=2\n")

        assert SUITE.occupied_cpus(conf) == 8 * 2 + 2 + 6
        assert grid_of(sub_layout(layout_of(SUITE.parse_layout(tmp_path)), "UM")) == (8, 2)

    def test_a_suite_that_imports_others_is_refused(self, tmp_path):
        """Rose reads their variables too, where the file states none, and they are not read here."""
        conf = write_suite_conf(tmp_path, {"PROCX": "4", "PROCY": "2", "OMPTHR": "1", "IOS": "0", "OCN_NPROC": "6"})
        conf.write_text("import=base\n" + conf.read_text())

        with pytest.raises(ValueError, match=rf"^{re.escape(str(conf))} states import as base\. Rose reads"):
            SUITE.occupied_cpus(conf)

    def test_components_sharing_the_cores_occupy_as_many_as_the_largest(self, tmp_path):
        """As ACCESS-rAM3's nests do, each a job of its own on the same nodes."""

        nests = RoseSuiteConfiguration(
            name="nests",
            model_name="Mock",
            components=(
                RoseProcessGrid(name="outer", token="rs01", variables=("RS01",), grid=Domain((12, 8))),
                RoseProcessGrid(name="inner", token="rs02", variables=("RS02",), grid=Domain((12, 8))),
            ),
            core_sharing=CoreSharing.SHARED,
        )
        conf = write_suite_conf(tmp_path, {"RS01": "6,4", "RS02": "4,4"})

        assert nests.occupied_cpus(conf) == 24
        layout = nests.parse_layout(tmp_path)
        assert (layout.n_cores, layout.n_ranks, layout.core_sharing) == (24, 24, CoreSharing.SHARED)
        assert [sub.n_cores for sub in layout.sub_layouts] == [24, 16]

    def test_a_suite_giving_no_component_cores_states_no_layout(self, tmp_path):
        ranks_only = RoseSuiteConfiguration(name="ranks", model_name="Mock", components=(OCEAN,))
        write_suite_conf(tmp_path, {"OCN_NPROC": "0"})

        assert ranks_only.parse_layout(tmp_path) is None


class TestModelYears:
    """The model years of a cycle are read out of the variables a configuration names, exactly or not at all."""

    CYCLING = RoseSuiteConfiguration(
        name="mock",
        model_name="Mock",
        components=(OCEAN,),
        run_length_variable="RESUB",
        calendar_variable="CALENDAR",
    )

    def test_a_configuration_naming_no_run_length_reads_none(self, tmp_path):
        """Nothing in the suite is then read, so a suite without the file has none either."""
        assert SUITE.read_model_years(tmp_path / SUITE_CONF) is None

    @pytest.mark.parametrize(
        ("duration", "years"),
        [("'P1Y'", 1.0), ('"P1M"', 1 / 12), ("'P1Y6M'", 1.5)],
        ids=["a year", "a month, double-quoted", "years and months"],
    )
    def test_years_and_months_need_no_calendar(self, tmp_path, duration, years):
        """A month is a twelfth of a year in every calendar, so a gregorian suite cycling monthly is read."""
        write_suite_conf(tmp_path, {"OCN_NPROC": "48", "RESUB": duration, "CALENDAR": "'gregorian'"})

        assert self.CYCLING.read_model_years(tmp_path / SUITE_CONF) == pytest.approx(years)

    @pytest.mark.parametrize(
        ("duration", "calendar", "years"),
        [("'P90D'", "'360day'", 0.25), ("'P73D'", "'365day'", 0.2), ("'PT2196H'", "'366day'", 0.25)],
    )
    def test_days_and_hours_count_in_a_calendar_whose_years_have_one_length(self, tmp_path, duration, calendar, years):
        """2196 hours are 91.5 days, a quarter of a 366-day year."""
        write_suite_conf(tmp_path, {"RESUB": duration, "CALENDAR": calendar})

        assert self.CYCLING.read_model_years(tmp_path / SUITE_CONF) == pytest.approx(years)

    def test_minutes_and_seconds_count_too(self, tmp_path):
        """A day written as 1439 minutes and 60 seconds is the same day."""
        write_suite_conf(tmp_path, {"RESUB": "'P0DT1439M60S'", "CALENDAR": "'360day'"})

        assert self.CYCLING.read_model_years(tmp_path / SUITE_CONF) == pytest.approx(1 / 360)

    def test_days_in_the_gregorian_calendar_are_refused(self, tmp_path):
        """How many years 365 days are depends on whether they span a 29 February."""
        write_suite_conf(tmp_path, {"RESUB": "'P365D'", "CALENDAR": "'gregorian'"})

        with pytest.raises(ValueError, match=r"The variable RESUB of .*rose-suite.conf states a run length"):
            self.CYCLING.read_model_years(tmp_path / SUITE_CONF)

    def test_days_without_a_calendar_variable_are_refused(self, tmp_path):
        """A configuration that names no calendar does not know the length of a year."""
        configuration = RoseSuiteConfiguration(
            name="mock", model_name="Mock", components=(OCEAN,), run_length_variable="RESUB"
        )
        write_suite_conf(tmp_path, {"RESUB": "'P30D'"})

        with pytest.raises(ValueError, match="state the run length in whole months or years"):
            configuration.read_model_years(tmp_path / SUITE_CONF)

    def test_a_calendar_it_does_not_know_is_refused(self, tmp_path):
        write_suite_conf(tmp_path, {"RESUB": "'P30D'", "CALENDAR": "'julian'"})

        with pytest.raises(ValueError, match="names the calendar 'julian', which is not one of"):
            self.CYCLING.read_model_years(tmp_path / SUITE_CONF)

    @pytest.mark.parametrize("duration", ["'1M'", "'P'", "'PT'", "'P1W'", "'P0.5Y'"])
    def test_a_length_that_is_no_duration_of_whole_numbers_is_refused(self, tmp_path, duration):
        """A week is no duration a suite states, and half a year is not written in whole numbers."""
        write_suite_conf(tmp_path, {"RESUB": duration})

        with pytest.raises(ValueError, match="which is not an ISO 8601 duration of whole numbers"):
            self.CYCLING.read_model_years(tmp_path / SUITE_CONF)

    def test_a_length_of_no_time_is_refused(self, tmp_path):
        write_suite_conf(tmp_path, {"RESUB": "'P0M'"})

        with pytest.raises(ValueError, match="which simulates no time"):
            self.CYCLING.read_model_years(tmp_path / SUITE_CONF)

    @pytest.mark.parametrize("expression", ["LENGTH", "'P1M' if SHORT else 'P1Y'", "'P' ~ '1M'"])
    def test_a_length_that_is_not_a_quoted_string_is_refused(self, tmp_path, expression):
        """An expression of Jinja2 has a value that cannot be told here, even one that starts and ends with a quote."""
        write_suite_conf(tmp_path, {"RESUB": expression})

        with pytest.raises(
            ValueError, match=f"The variable RESUB of .* is {re.escape(expression)}, which is not a quoted string"
        ):
            self.CYCLING.read_model_years(tmp_path / SUITE_CONF)

    def test_a_calendar_that_is_not_a_quoted_string_is_refused(self, tmp_path):
        expression = "'360day' if IDEALISED else 'gregorian'"
        write_suite_conf(tmp_path, {"RESUB": "'P30D'", "CALENDAR": expression})

        with pytest.raises(
            ValueError, match=f"The variable CALENDAR of .* is {re.escape(expression)}, which is not a quoted string"
        ):
            self.CYCLING.read_model_years(tmp_path / SUITE_CONF)

    def test_a_suite_without_the_variable_is_refused(self, tmp_path):
        """It is a suite other than the one the configuration describes."""
        write_suite_conf(tmp_path, {"OCN_NPROC": "48"})

        with pytest.raises(ValueError, match="Cannot find the variable RESUB in"):
            self.CYCLING.read_model_years(tmp_path / SUITE_CONF)

    def test_the_optional_configurations_of_opts_are_read_over_the_file(self, tmp_path):
        """As Rose applies them: here one that has a suite cycling yearly cycle monthly."""
        conf = write_suite_conf(tmp_path, {"RESUB": "'P1Y'"})
        conf.write_text("opts=monthly\n" + conf.read_text())
        (tmp_path / "opt").mkdir()
        (tmp_path / "opt/rose-suite-monthly.conf").write_text("[jinja2:suite.rc]\nRESUB='P1M'\n")

        assert self.CYCLING.read_model_years(conf) == pytest.approx(1 / 12)

    def test_the_file_a_run_recorded_is_read_as_the_suite_is(self, tmp_path):
        """CylcRoseManager reads the copy of the variables the run recorded, with read_model_years."""
        path = write_suite_conf(tmp_path, {"RESUB": "'P6M'"}, file="log/rose-suite-run.conf")

        assert self.CYCLING.read_model_years(path) == 0.5


class TestAppOptConfKeys:
    """The key of the optional configuration that the task of an app applies is read from the variable the
    configuration names for the app, as ACCESS-AM3 names the UM's resolution in `EXPT_HORIZ_ATM`."""

    APP = "app/um/rose-app.conf"
    NAMING = RoseSuiteConfiguration(
        name="mock", model_name="Mock", components=(OCEAN,), app_opt_conf_variables={APP: "RES"}
    )

    def test_an_app_the_configuration_names_no_variable_for_has_none(self, tmp_path):
        """Nothing in the suite is then read, so a suite without the file has none either."""
        assert SUITE.app_opt_conf_keys(self.APP, tmp_path / SUITE_CONF) == []
        assert self.NAMING.app_opt_conf_keys("app/ocean/rose-app.conf", tmp_path / SUITE_CONF) == []

    @pytest.mark.parametrize("value", ["'n512e'", '"n512e"'], ids=["single quotes", "double quotes"])
    def test_the_key_is_given_in_brackets(self, tmp_path, value):
        """Rose skips the optional configuration of a key in brackets where the app does not have it, as ACCESS-AM3
        applies that of its resolution only where it exists."""
        write_suite_conf(tmp_path, {"RES": value})

        assert self.NAMING.app_opt_conf_keys(self.APP, tmp_path / SUITE_CONF) == ["(n512e)"]

    @pytest.mark.parametrize("variables", [{"OCN_NPROC": "48"}, {"!RES": "'n512e'"}], ids=["not set", "ignored"])
    def test_a_suite_not_setting_the_variable_has_none(self, tmp_path, variables):
        write_suite_conf(tmp_path, variables)

        assert self.NAMING.app_opt_conf_keys(self.APP, tmp_path / SUITE_CONF) == []

    def test_the_text_given_is_read_rather_than_the_file(self, tmp_path):
        """As generation reads `rose-suite.conf` with the changes of an experiment, before writing it."""
        conf = write_suite_conf(tmp_path, {"RES": "'n96e'"})

        keys = self.NAMING.app_opt_conf_keys(self.APP, conf, text="[jinja2:suite.rc]\nRES='n512e'\n")

        assert keys == ["(n512e)"]

    def test_the_optional_configurations_of_the_suite_are_read_over_it(self, tmp_path):
        """Rose applies them over `rose-suite.conf` before it runs the suite, and so before the app's task runs."""
        conf = write_suite_conf(tmp_path, {"RES": "'n96e'"})
        conf.write_text("opts=hires\n" + conf.read_text())
        (tmp_path / "opt").mkdir()
        (tmp_path / "opt/rose-suite-hires.conf").write_text("[jinja2:suite.rc]\nRES='n512e'\n")

        assert self.NAMING.app_opt_conf_keys(self.APP, conf) == ["(n512e)"]

    def test_the_optional_configurations_the_text_given_names_are_read_over_it(self, tmp_path):
        """As where the changes of an experiment add a key to the `opts=` of `rose-suite.conf`."""
        conf = write_suite_conf(tmp_path, {"RES": "'n96e'"})
        (tmp_path / "opt").mkdir()
        (tmp_path / "opt/rose-suite-hires.conf").write_text("[jinja2:suite.rc]\nRES='n512e'\n")

        assert self.NAMING.app_opt_conf_keys(self.APP, conf, text="opts=hires\n" + conf.read_text()) == ["(n512e)"]

    def test_the_text_given_is_read_under_the_optional_configurations_of_the_suite(self, tmp_path):
        """As where the changes set the variable of a suite whose `opts=` names an optional configuration."""
        conf = write_suite_conf(tmp_path, {"RES": "'n96e'"})
        conf.write_text("opts=site\n" + conf.read_text())
        (tmp_path / "opt").mkdir()
        (tmp_path / "opt/rose-suite-site.conf").write_text("[jinja2:suite.rc]\nOTHER=1\n")

        text = conf.read_text().replace("'n96e'", "'n512e'")

        assert self.NAMING.app_opt_conf_keys(self.APP, conf, text=text) == ["(n512e)"]

    def test_an_import_the_text_given_states_is_refused(self, tmp_path):
        """As where the changes add an `import=` to `rose-suite.conf`."""
        conf = write_suite_conf(tmp_path, {"RES": "'n96e'"})

        with pytest.raises(ValueError, match=r"states import as base\."):
            self.NAMING.app_opt_conf_keys(self.APP, conf, text="import=base\n" + conf.read_text())

    def test_an_expression_is_refused(self, tmp_path):
        """Which optional configuration it names cannot be told."""
        write_suite_conf(tmp_path, {"RES": "'n512e' if HIRES else 'n96e'"})

        with pytest.raises(
            ValueError,
            match=r"^The variable RES of .*rose-suite.conf is 'n512e' if HIRES else 'n96e', which is not a quoted "
            r"string\. It names the optional configuration that the task of the app of app/um/rose-app.conf applies, "
            r"which therefore cannot be told\.$",
        ):
            self.NAMING.app_opt_conf_keys(self.APP, tmp_path / SUITE_CONF)
