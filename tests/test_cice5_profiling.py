# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import pytest

from access.profiling import CICE5ProfilingParser
from access.profiling.metrics import tavg, tmax, tmin


@pytest.fixture(scope="module")
def cice5_required_metrics():
    return (tmin, tmax, tavg)


@pytest.fixture(scope="module")
def cice5_parser():
    """Fixture instantiating the CICE5 parser."""
    return CICE5ProfilingParser()


@pytest.fixture(scope="module")
def cice5_profiling():
    """Fixture returning a dict holding the parsed CICE5 timing content."""
    return {
        "region": ["Total", "TimeLoop", "Cat Conv", "Rcv->Snd"],
        tmin: [16197.42, 16197.14, 38.17, 790.02],
        tmax: [16197.47, 16197.19, 41.93, 812.36],
        tavg: [16197.44, 16197.16, 40.05, 801.44],
    }


@pytest.fixture(scope="module")
def cice5_log_text():
    """Fixture returning the CICE5 timing content, with timers whose names hold a space and punctuation."""
    return """ --------------------------------
   CICE model diagnostic output  
 --------------------------------
  
  Document ice_in namelist parameters:
  ==================================== 
  
  runtype                   = continue
 Restart read/written        17520   58159382400.0000     
  0.000000000000000E+000

Timing information:

Timer   1:     Total   16197.47 seconds
  Timer stats (node): min =    16197.42 seconds
                      max =    16197.47 seconds
                      mean=    16197.44 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds
Timer   2:  TimeLoop   16197.19 seconds
  Timer stats (node): min =    16197.14 seconds
                      max =    16197.19 seconds
                      mean=    16197.16 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds
Timer  10:  Cat Conv      41.93 seconds
  Timer stats (node): min =       38.17 seconds
                      max =       41.93 seconds
                      mean=       40.05 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds
Timer  18:  Rcv->Snd     812.36 seconds
  Timer stats (node): min =      790.02 seconds
                      max =      812.36 seconds
                      mean=      801.44 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds
"""


@pytest.fixture(scope="module")
def cice5_incorrect_log_text():
    """Fixture returning an incorrect CICE5 timing content."""
    return """Timer stats (node): min =    16197.42 seconds
                      max =    16197.47 seconds
                      mean=    16197.44 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds"""


@pytest.fixture(scope="module")
def cice5_unreadable_log_text():
    """Fixture returning CICE5 timing content in which a nine-character name runs into a time too wide to leave a
    space between them."""
    return """Timer   1:     Total   16197.47 seconds
  Timer stats (node): min =    16197.42 seconds
                      max =    16197.47 seconds
                      mean=    16197.44 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds
Timer   4: Advection12345678.90 seconds
  Timer stats (node): min = 12345678.90 seconds
                      max = 12345678.90 seconds
                      mean= 12345678.90 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds
"""


def test_cice5_profiling(tmp_path, cice5_required_metrics, cice5_parser, cice5_log_text, cice5_profiling):
    """Test the correct parsing of CICE5 timing information."""
    cice5_log_file = tmp_path / "cice5.log"
    cice5_log_file.write_text(cice5_log_text)
    parsed_log = cice5_parser.parse(cice5_log_file)

    # check metrics are present in parser and parsed output
    for metric in cice5_required_metrics:
        assert metric in cice5_parser.metrics, f"{metric.name} metric not found in CICE5 parser metrics."
        assert metric in parsed_log, f"{metric.name} metric not found in CICE5 parsed log."

    # check the regions are exactly these, in this order, so that a name captured too widely fails
    assert parsed_log["region"] == cice5_profiling["region"]

    # check content for each metric is correct
    for idx, region in enumerate(cice5_profiling["region"]):
        assert region in parsed_log["region"], f"{region} not found in CICE5 parsed log"
        for metric in cice5_required_metrics:
            assert cice5_profiling[metric][idx] == parsed_log[metric][idx], (
                f"Incorrect {metric} for region {region} (idx: {idx})."
            )


def test_cice5_incorrect_profiling(tmp_path, cice5_parser, cice5_incorrect_log_text):
    """Test the parsing of incirrect CICE5 timing information."""
    cice5_log_file = tmp_path / "cice5.log"
    cice5_log_file.write_text(cice5_incorrect_log_text)
    with pytest.raises(ValueError):
        cice5_parser.parse(cice5_log_file)


def test_cice5_unreadable_timer(tmp_path, cice5_parser, cice5_unreadable_log_text):
    """Test that a timer whose block cannot be read is refused, naming it, rather than left out of the result."""
    cice5_log_file = tmp_path / "cice5.log"
    cice5_log_file.write_text(cice5_unreadable_log_text)
    with pytest.raises(
        ValueError, match=r"Cannot read the CICE timers of .*cice5\.log: 'Timer   4: Advection12345678\.90"
    ):
        cice5_parser.parse(cice5_log_file)
