# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import pytest

from access.profiling import FMSProfilingParser
from access.profiling.fms_parser import grain, pelist_max, pelist_min
from access.profiling.metrics import count, pemax, pemin, tavg, tfrac, tmax, tmin, tstd


@pytest.fixture(scope="module")
def fms_hits_parser():
    """Fixture instantiating the FMS parser where hits column is present."""
    return FMSProfilingParser()


@pytest.fixture(scope="module")
def fms_nohits_parser():
    """Fixture instantiating the FMS parser where hits column is not present."""
    return FMSProfilingParser(has_hits=False)


@pytest.fixture(scope="module")
def fms_nohits_profiling():
    """Fixture returning a dict holding the parsed FMS timing content without hits."""
    return {
        "region": [
            "Total runtime",
            "Ocean",
            "(Ocean initialization)",
            "(Ocean ODA)",
            "(Red Sea/Gulf Bay salinity fix)",
            "OASIS init",
            "oasis_recv",
            "oasis_send",
        ],
        tmin: [16282.797785, 15969.542784, 4.288529, 0.0, 0.024143, 0.231678, 168.797136, 2.468914],
        tmax: [16282.797792, 16000.704550, 4.296586, 0.0, 0.077235, 0.232671, 171.648384, 2.756777],
        tavg: [16282.797789, 15986.765795, 4.291991, 0.0, 0.040902, 0.232397, 170.460762, 2.593809],
        tstd: [0.000001, 8.643639, 0.001470, 0.0, 0.013836, 0.000242, 0.650894, 0.079459],
    }


@pytest.fixture(scope="module")
def fms_nohits_log_text():
    """Fixture returning the FMS timing content without hits column."""
    return """ MPP_DOMAINS_STACK high water mark=      747000

Tabulating mpp_clock statistics across     49 PEs...

                                         tmin          tmax          tavg          tstd  tfrac grain pemin pemax
Total runtime                    16282.797785  16282.797792  16282.797789      0.000001  1.000     0     0    48
Ocean                            15969.542784  16000.704550  15986.765795      8.643639  0.982     1     0    48
(Ocean initialization)               4.288529      4.296586      4.291991      0.001470  0.000    11     0    48
(Ocean ODA)                          0.000000      0.000000      0.000000      0.000000  0.000    11     0    48
(Red Sea/Gulf Bay salinity fix)      0.024143      0.077235      0.040902      0.013836  0.000    31     0    48
OASIS init                           0.231678      0.232671      0.232397      0.000242  0.000     1     0    48
oasis_recv                         168.797136    171.648384    170.460762      0.650894  0.010    31     0    48
oasis_send                           2.468914      2.756777      2.593809      0.079459  0.000    31     0    48
 MPP_STACK high water mark=          0
 MOM5: --- completed ---
"""


@pytest.fixture(scope="module")
def fms_hits_profiling():
    """Fixture returning a dict holding the parsed FMS timing content with hits."""
    return {
        "region": [
            "Total runtime",
            "Initialization",
            "Main loop",
            "Termination",
            "Ocean Initialization",
            "Ocean",
            "Ocean dynamics",
            "Ocean thermodynamics and tracers",
            "Ocean grid generation and remapp",
            "Ocean Other",
            "(Ocean tracer advection)",
        ],
        count: [1, 1, 1, 1, 2, 24, 192, 72, 0, 192, 48],
        tmin: [
            100.641190,
            0.987726,
            98.930085,
            0.718969,
            1.529830,
            98.279247,
            84.799971,
            11.512013,
            0.0,
            1.710326,
            4.427230,
        ],
        tmax: [
            100.641190,
            0.987726,
            98.930085,
            0.718969,
            1.529830,
            98.279247,
            84.799971,
            11.512013,
            0.0,
            1.710326,
            4.427230,
        ],
        tavg: [
            100.641190,
            0.987726,
            98.930085,
            0.718969,
            1.529830,
            98.279247,
            84.799971,
            11.512013,
            0.000000,
            1.710326,
            4.427230,
        ],
        tstd: [0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
    }


@pytest.fixture(scope="module")
def fms_hits_log_text():
    """Fixture returning the FMS timing content with hits."""
    return """ MPP_DOMAINS_STACK high water mark=      380512

Tabulating mpp_clock statistics across      1 PEs...

                                   hits          tmin          tmax          tavg          tstd  tfrac grain pemin pemax
Total runtime                         1    100.641190    100.641190    100.641190      0.000000  1.000     0     0     0
Initialization                        1      0.987726      0.987726      0.987726      0.000000  0.010     0     0     0
Main loop                             1     98.930085     98.930085     98.930085      0.000000  0.983     0     0     0
Termination                           1      0.718969      0.718969      0.718969      0.000000  0.007     0     0     0
Ocean Initialization                  2      1.529830      1.529830      1.529830      0.000000  0.015    11     0     0
Ocean                                24     98.279247     98.279247     98.279247      0.000000  0.977     1     0     0
Ocean dynamics                      192     84.799971     84.799971     84.799971      0.000000  0.843    11     0     0
Ocean thermodynamics and tracers     72     11.512013     11.512013     11.512013      0.000000  0.114    11     0     0
Ocean grid generation and remapp      0      0.000000      0.000000      0.000000      0.000000  0.000    11     0     0
Ocean Other                         192      1.710326      1.710326      1.710326      0.000000  0.017    11     0     0
(Ocean tracer advection)             48      4.427230      4.427230      4.427230      0.000000  0.044    21     0     0
 MPP_STACK high water mark=          0
"""


@pytest.fixture(scope="module")
def fms_incorrect_log_text():
    """Fixture returning an incorrect FMS timing content."""
    return """ MPP_DOMAINS_STACK high water mark=      380512

Tabulating mpp_clock statistics across      1 PEs...

                                   hits                        tmax          tavg          tstd  tfrac grain pemin pemax
Total runtime                         1    100.641190    100.641190    100.641190      0.000000  1.000     0     0     0
high water mark=           0
"""


def test_fms_nohits_profiling(tmp_path, fms_nohits_parser, fms_nohits_log_text, fms_nohits_profiling):
    """Test the correct parsing of FMS timing information without hits column."""
    fms_log_file = tmp_path / "fms.log"
    fms_log_file.write_text(fms_nohits_log_text)
    parsed_log = fms_nohits_parser.parse(fms_log_file)
    for idx, region in enumerate(fms_nohits_profiling["region"]):
        assert region in parsed_log["region"], f"{region} not found in mom5 (FMS without hits) parsed log"
        for metric in (tmin, tmax, tavg, tstd):
            assert fms_nohits_profiling[metric][idx] == parsed_log[metric][idx], (
                f"Incorrect {metric} for region {region} (idx: {idx})."
            )


def test_fms_hits_profiling(tmp_path, fms_hits_parser, fms_hits_log_text, fms_hits_profiling):
    """Test the correct parsing of FMS timing information with hits column."""
    fms_log_file = tmp_path / "fms.log"
    fms_log_file.write_text(fms_hits_log_text)
    parsed_log = fms_hits_parser.parse(fms_log_file)
    for idx, region in enumerate(fms_hits_profiling["region"]):
        assert region in parsed_log["region"], f"{region} not found in mom6 (FMS with hits) parsed log"
        for metric in (count, tmin, tmax, tavg, tstd):
            assert fms_hits_profiling[metric][idx] == parsed_log[metric][idx], (
                f"Incorrect {metric} for region {region} (idx: {idx})."
            )


def test_fms_incorrect_profiling(tmp_path, fms_hits_parser, fms_incorrect_log_text):
    """Test the parsing of incorrect FMS timing information."""
    fms_log_file = tmp_path / "fms.log"
    fms_log_file.write_text(fms_incorrect_log_text)
    with pytest.raises(ValueError):
        fms_hits_parser.parse(fms_log_file)


def write_log(tmp_path, text):
    """Writes text to a log file under tmp_path, and returns its path."""
    log = tmp_path / "fms.log"
    log.write_text(text)
    return log


HEADER = (
    "                                   hits          tmin          tmax          tavg          tstd  tfrac grain "
    "pemin pemax\n"
)
FOOTER = " MPP_STACK high water mark=          0\n"


def fms_row(name, hits=4, times=(1.0, 2.0, 1.5, 0.5), tfrac=0.01, grain=11, pemin=0, pemax=3):
    """A row of the table above, written as FMS writes it, with the format (a32,i10,4f14.6,f7.3,3i6)."""
    columns = f"{hits:10d}" + "".join(f"{time:14.6f}" for time in times) + f"{tfrac:7.3f}{grain:6d}{pemin:6d}{pemax:6d}"
    return f"{name:32s}{columns}\n"


def test_fms_pelist_bounds(tmp_path, fms_hits_parser, fms_nohits_parser, fms_hits_log_text, fms_nohits_log_text):
    """The pemin and pemax columns are the bounds of each clock's PE list, which are not the PEs on which the
    minimum and maximum times were recorded, so they are reported under metrics of their own."""
    for parser, text, last_pe in [
        (fms_nohits_parser, fms_nohits_log_text, 48),
        (fms_hits_parser, fms_hits_log_text, 0),
    ]:
        stats = parser.parse(write_log(tmp_path, text))

        assert set(stats[pelist_min]) == {0}
        assert set(stats[pelist_max]) == {last_pe}
        assert pemin not in stats and pemax not in stats
        assert pemin not in parser.metrics and pemax not in parser.metrics


def test_fms_hits_columns(tmp_path, fms_hits_parser, fms_hits_log_text):
    """Every column of a row is read, the time fraction as a percentage."""
    stats = fms_hits_parser.parse(write_log(tmp_path, fms_hits_log_text))

    row = stats["region"].index("(Ocean tracer advection)")
    assert [stats[metric][row] for metric in (count, grain, pelist_min, pelist_max)] == [48, 21, 0, 0]
    assert stats[tfrac][row] == pytest.approx(4.4)


@pytest.mark.parametrize(
    "name",
    ["MOM6 step 2", "fms_io.write_restart", "Ocean grid generation and remap3", "(Ocean tracer #1) [x]", "42"],
)
def test_fms_any_clock_name(tmp_path, fms_hits_parser, name):
    """A name may hold digits, full stops and anything else, and may end in a number, as long as it fits in the 32
    characters FMS gives it."""
    stats = fms_hits_parser.parse(write_log(tmp_path, HEADER + fms_row(name) + FOOTER))

    assert stats["region"] == [name]
    assert stats[count] == [4]
    assert stats[tmax] == [2.0]
    assert stats[pelist_max] == [3]


@pytest.mark.parametrize(
    "row",
    [
        fms_row("Ocean").rsplit(maxsplit=1)[0] + "\n",
        fms_row("MOM6 step 2").rsplit(maxsplit=1)[0] + "\n",
        fms_row("Ocean").replace("1.000000", "one"),
        "WARNING from PE     3: something else entirely\n",
    ],
    ids=["missing column", "missing column after a name ending in a number", "not a number", "not a row"],
)
def test_fms_unexpected_line(tmp_path, fms_hits_parser, row):
    """A line of the table that is not a row is an error, rather than a clock silently left out."""
    with pytest.raises(ValueError, match="Unexpected line in the FMS timings"):
        fms_hits_parser.parse(write_log(tmp_path, HEADER + row + FOOTER))


def test_fms_table_without_a_row(tmp_path, fms_hits_parser):
    """A table with no clock is not read as a profile without regions."""
    with pytest.raises(ValueError, match="have no clock"):
        fms_hits_parser.parse(write_log(tmp_path, HEADER + FOOTER))


def test_fms_blank_line_between_clocks(tmp_path, fms_hits_parser):
    """A blank line in the table is passed over, and the clocks after it are still read."""
    stats = fms_hits_parser.parse(write_log(tmp_path, HEADER + fms_row("Ocean") + "\n" + fms_row("Ice") + FOOTER))

    assert stats["region"] == ["Ocean", "Ice"]


def test_fms_unfinished_table(tmp_path, fms_hits_parser, fms_hits_log_text):
    """A table that the file ends in the middle of, as when a run is killed while writing it, is an error."""
    truncated = fms_hits_log_text[: fms_hits_log_text.index("Ocean dynamics")]

    with pytest.raises(ValueError, match="end before FMS finished writing them"):
        fms_hits_parser.parse(write_log(tmp_path, truncated))


def test_fms_messages_of_detailed_clocks(tmp_path, fms_hits_parser):
    """The table of the messages of detailed clocks that FMS writes after the timings is not read."""
    messages = (
        "\n"
        "                                       tmin       tmax       tavg       tstd       mmin       mmax       mavg"
        "       mstd  mavg/tavg\n"
        "Ocean SEND                           0.123      0.456      0.234      0.012  1.234E+05  2.345E+05  1.700E+05"
        "  1.000E+03  7.265E+05\n"
    )

    stats = fms_hits_parser.parse(write_log(tmp_path, HEADER + fms_row("Ocean") + messages + FOOTER))

    assert stats["region"] == ["Ocean"]


def test_fms_hits_header_without_hits_parser(tmp_path, fms_nohits_parser, fms_hits_log_text):
    """A table with a hits column is not one without, so a parser for the one finds no table in the other."""
    with pytest.raises(ValueError, match="No FMS profiling data found"):
        fms_nohits_parser.parse(write_log(tmp_path, fms_hits_log_text))
