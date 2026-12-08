# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import math

import pytest

from access.profiling import ESMFSummaryProfilingParser
from access.profiling.esmf_parser import pes, pets
from access.profiling.experiment import ProfilingLog
from access.profiling.metrics import count, pemax, pemin, tavg, tmax, tmin


@pytest.fixture(scope="module")
def flat_esmf_summary_parser():
    """Fixture instantiating the ESMF summary parser where parsed results are flat."""
    return ESMFSummaryProfilingParser()


@pytest.fixture(scope="module")
def hierarchical_esmf_summary_parser():
    """Fixture instantiating the ESMF summary parser where parsed results are hierarchical."""
    return ESMFSummaryProfilingParser(hierarchical=True)


@pytest.fixture(scope="module")
def flat_esmf_summary_profiling():
    """Fixture returning a flat dict holding the parsed ESMF summary timing content."""
    return {
        "region": [
            "[ESMF]",
            "[ICE] RunPhase1",
            "cice_run_total",
            "cice_run_import",
            "cice_run_export",
            "[MED-TO-OCN] RunPhase1",
        ],
        count: [1, 960, 960, 960, 960, 960],
        tavg: [
            2558.5684,
            155.8202,
            155.4648,
            3.7565,
            1.1015,
            16.7498,
        ],
        tmin: [
            2555.1450,
            154.7637,
            154.3687,
            3.5426,
            0.8846,
            0.4588,
        ],
        pemin: [279, 94, 94, 218, 361, 256],
        tmax: [
            2559.5801,
            160.2443,
            159.8980,
            8.3892,
            1.3607,
            23.2875,
        ],
        pemax: [817, 0, 0, 1, 194, 1023],
    }


@pytest.fixture(scope="module")
def hierarchical_esmf_summary_profiling():
    """Fixture returning a hierarchical dict holding the parsed ESMF summary timing content."""
    return {
        "[ESMF]": {
            count: 1,
            tavg: 2558.5684,
            tmin: 2555.1450,
            pemin: 279,
            tmax: 2559.5801,
            pemax: 817,
            "[ICE] RunPhase1": {
                count: 960,
                tavg: 155.8202,
                tmin: 154.7637,
                pemin: 94,
                tmax: 160.2443,
                pemax: 0,
                "cice_run_total": {
                    count: 960,
                    tavg: 155.4648,
                    tmin: 154.3687,
                    pemin: 94,
                    tmax: 159.8980,
                    pemax: 0,
                    "cice_run_import": {
                        count: 960,
                        tavg: 3.7565,
                        tmin: 3.5426,
                        pemin: 218,
                        tmax: 8.3892,
                        pemax: 1,
                    },
                    "cice_run_export": {
                        count: 960,
                        tavg: 1.1015,
                        tmin: 0.8846,
                        pemin: 361,
                        tmax: 1.3607,
                        pemax: 194,
                    },
                },
            },
            "[MED-TO-OCN] RunPhase1": {
                count: 960,
                tavg: 16.7498,
                tmin: 0.4588,
                pemin: 256,
                tmax: 23.2875,
                pemax: 1023,
            },
        }
    }


@pytest.fixture(scope="module")
def esmf_log_text():
    """Fixture returning the ESMF summary timing content."""
    return """********
IMPORTANT: Large deviations between Connector times on different PETs
are typically indicators of load imbalance in the system. The following
Connectors in this profile may indicate a load imbalance:
     - [OCN-TO-MED] RunPhase1
********

Region                         PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                       1664   1664   1        2558.5684   2555.1450   279     2559.5801   817    
    [ICE] RunPhase1            364    364    960      155.8202    154.7637    94      160.2443    0      
      cice_run_total           364    364    960      155.4648    154.3687    94      159.8980    0      
        cice_run_import        364    364    960      3.7565      3.5426      218     8.3892      1      
        cice_run_export        364    364    960      1.1015      0.8846      361     1.3607      194    
    [MED-TO-OCN] RunPhase1     1664   1664   960      16.7498     0.4588      256     23.2875     1023   
"""


@pytest.fixture(scope="module")
def incorrect_esmf_log_text():
    """Fixture returning an ESMF summary timing output with missing values."""
    return """
  [ESMF]                      1664   1        2558.5684   2555.1450   279     2559.5801   817    
    [ensemble] RunPhase1      1664   1664   1        1879.7292               376     1905.4939   1      
      [ESM0001] RunPhase1     1664   1664   1.0      1879.7286   1872.5059   858     1905.4937   1      
    """


@pytest.fixture(scope="module")
def duplicate_region_log_text():
    return """
Region                         PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                       1664   1664   1        10.0000     9.0000      0       11.0000     1663    
    [NEST1] region1            364    364    960      4.0000      3.0000      0       5.0000      1663    
    [NEST1] region1            364    364    1920     6.0000      2.0000      1       6.5000      1662    
"""


@pytest.fixture(scope="module")
def duplicate_region_profiling():
    return {
        "region": ["[ESMF]", "[NEST1] region1"],
        count: [1, 2880],
        tavg: [10.0, 4.0 + 6.0],
        tmin: [9.0, 3.0 + 2.0],
        pemin: [0, math.nan],
        tmax: [11.0, 5.0 + 6.5],
        pemax: [1663, math.nan],
    }


@pytest.fixture(
    scope="module",
    params=[("728", "728"), ("364", "728"), ("182", "364")],
    ids=["other-pets-and-pes", "other-pes", "other-pets"],
)
def duplicate_region_with_nonmatching_pets_or_pes_log_text(request):
    """Fixture returning a log reporting a region twice, the second time with other PETs, other PEs, or both.

    Each differs on its own too, since either is enough for the occurrences not to have run on the same PETs: 364
    PETs of two PEs each are 728 PEs, and 182 such PETs are 364.
    """
    n_pets, n_pes = request.param
    return f"""
Region                         PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                       1664   1664   1        10.0000     9.0000      0       11.0000     1663    
    [NEST1] region1            364    364    960      4.0000      3.0000      0       5.0000      1663    
    [NEST1] region1            {n_pets:<6} {n_pes:<6} 1920     6.0000      2.0000      1       6.5000      1662    
"""


def check_nested_dict(
    input_dict: dict,
    correct_dict: dict,
    metric_keys: set | None = None,
    region: str = "[ESMF]",
    depth: int = 1,
):
    """Helper function to check that all key-value pairs of correct_dict are in input_dict.

    Args:
        input_dict (dict): The dict to check.
        correct_dict (dict): The correct dict used to check input_dict.
        metric_keys (set): Expected metrics at each level of the dict (except root).
        region (str): The region currently being checked.
        depth (int): The depth currently being checked.
    """

    # set default metric_keys
    if metric_keys is None:
        metric_keys = {count, tavg, tmin, pemin, tmax, pemax}

    # check that all keys in correct_dict are in input_dict
    if input_dict.keys() < correct_dict.keys():
        raise ValueError(f"Missing keys for {region} (depth: {depth}): {set(correct_dict.keys()) - input_dict.keys()}")
    region_keys = set(correct_dict.keys()) - metric_keys

    # first check metric values
    for k in metric_keys:
        assert input_dict[k] == correct_dict[k], (
            f"Incorrect {k} value at {region} (depth: {depth}): expected {correct_dict[k]}, but got {input_dict[k]}."
        )

    # recursively check children dicts
    for k in region_keys:
        check_nested_dict(input_dict[k], correct_dict[k], metric_keys, k, depth + 1)


def test_flat_esmf_profiling(tmp_path, flat_esmf_summary_parser, esmf_log_text, flat_esmf_summary_profiling):
    """Test the correct parsing of ESMF timing summary information with flat structure."""
    esmf_log_file = tmp_path / "esmf.log"
    esmf_log_file.write_text(esmf_log_text)
    parsed_log = flat_esmf_summary_parser.parse(esmf_log_file)
    for idx, region in enumerate(flat_esmf_summary_profiling["region"]):
        assert region in parsed_log["region"], f"{region} not found in ESMF parsed summary timings."
        for metric in (tavg, tmin, pemin, tmax, pemax):
            assert flat_esmf_summary_profiling[metric][idx] == parsed_log[metric][idx], (
                f"Incorrect {metric.name} for region {region} (idx: {idx}). \
Expected {flat_esmf_summary_profiling[metric][idx]}, got {parsed_log[metric][idx]}."
            )


def test_hierarchical_esmf_profiling(
    tmp_path, hierarchical_esmf_summary_parser, esmf_log_text, hierarchical_esmf_summary_profiling
):
    """Test the correct parsing of ESMF timing summary information with hierarchical structure."""
    esmf_log_file = tmp_path / "esmf.log"
    esmf_log_file.write_text(esmf_log_text)
    parsed_log = hierarchical_esmf_summary_parser.parse(esmf_log_file)
    check_nested_dict(parsed_log["[ESMF]"], hierarchical_esmf_summary_profiling["[ESMF]"])


def test_esmf_missing_values(
    tmp_path, flat_esmf_summary_parser, hierarchical_esmf_summary_parser, incorrect_esmf_log_text
):
    """Tests that row isn't picked up when values are missing."""
    esmf_log_file = tmp_path / "esmf.log"
    esmf_log_file.write_text(incorrect_esmf_log_text)
    # check flat parser
    with pytest.raises(ValueError):
        flat_esmf_summary_parser.parse(esmf_log_file)
    # check hierarchical parser
    with pytest.raises(ValueError):
        hierarchical_esmf_summary_parser.parse(esmf_log_file)


def test_esmf_repeat_region(tmp_path, flat_esmf_summary_parser, duplicate_region_log_text, duplicate_region_profiling):
    """Tests that duplicate regions are aggregated correctly."""
    esmf_log_file = tmp_path / "esmf.log"
    esmf_log_file.write_text(duplicate_region_log_text)
    parsed_log = flat_esmf_summary_parser.parse(esmf_log_file)
    for idx, region in enumerate(duplicate_region_profiling["region"]):
        assert region in parsed_log["region"], f"{region} not found in ESMF parsed summary timings."
        for metric in (count, tavg, tmin, pemin, tmax, pemax):
            assert parsed_log[metric][idx] == pytest.approx(duplicate_region_profiling[metric][idx], nan_ok=True), (
                f"Incorrect {metric.name} for region {region} (idx: {idx}). \
                    {duplicate_region_profiling[metric][idx]}, got {parsed_log[metric][idx]}."
            )


def test_esmf_repeat_region_nonmatching_pets_or_pes(
    tmp_path, flat_esmf_summary_parser, duplicate_region_with_nonmatching_pets_or_pes_log_text
):
    """Occurrences of a region with other numbers of PETs, or of PEs, are refused rather than merged.

    Either says that they did not run on the same PETs, on which alone their totals add up.
    """
    esmf_log_file = tmp_path / "esmf.log"
    esmf_log_file.write_text(duplicate_region_with_nonmatching_pets_or_pes_log_text)
    with pytest.raises(NotImplementedError, match="multiple regions with same name, but different PETs/PEs"):
        flat_esmf_summary_parser.parse(esmf_log_file)


@pytest.fixture(scope="module")
def repeated_region_log_text():
    """Fixture returning a log that reports [ATM-TO-MED] RunPhase1 twice, under two parents, as OM3's summary does.

    On an average PET, the region takes 8 s under [esm] RunPhase1 and 4 s under [ESMF], so 12 s in all.
    """
    return """
Region                         PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                       64     64     1        20.0000     19.0000     0       21.0000     63
    [esm] RunPhase1            64     64     1        15.0000     14.0000     0       16.0000     63
      [ATM-TO-MED] RunPhase1   64     64     300      8.0000      3.0000      42      12.0000     57
    [ATM-TO-MED] RunPhase1     64     64     100      4.0000      1.0000      7       9.0000      11
"""


@pytest.fixture(scope="module", params=["first", "second"])
def repeated_region_with_multiple_count_log_text(request):
    """Fixture returning the log of repeated_region_log_text, but for the Count of one occurrence, which is MULTIPLE.

    MULTIPLE is on the first occurrence read, or on the second, since a merge that starts from a missing count and
    one that adds a missing count to a known one are two cases.
    """
    first, second = ("MULTIPLE", "100     ") if request.param == "first" else ("300     ", "MULTIPLE")
    return f"""
Region                         PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                       64     64     1        20.0000     19.0000     0       21.0000     63
    [esm] RunPhase1            64     64     1        15.0000     14.0000     0       16.0000     63
      [ATM-TO-MED] RunPhase1   64     64     {first} 8.0000      3.0000      42      12.0000     57
    [ATM-TO-MED] RunPhase1     64     64     {second} 4.0000      1.0000      7       9.0000      11
"""


@pytest.fixture(scope="module")
def repeated_region_on_threaded_pets_log_text():
    """Fixture returning the log of repeated_region_log_text, run with two PEs on each PET.

    ESMF's PEs column adds up the PEs of each PET that ran the region, so it is twice the PETs here.
    """
    return """
Region                         PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                       64     128    1        20.0000     19.0000     0       21.0000     63
    [esm] RunPhase1            64     128    1        15.0000     14.0000     0       16.0000     63
      [ATM-TO-MED] RunPhase1   64     128    300      8.0000      3.0000      42      12.0000     57
    [ATM-TO-MED] RunPhase1     64     128    100      4.0000      1.0000      7       9.0000      11
"""


@pytest.fixture(scope="module")
def repeated_region_with_children_log_text():
    """Fixture returning a log where a region is repeated under one parent, with a different child each time.

    ESMF does not write this: it merges the regions of one name under one parent into a single region. The
    hierarchical parser is still given it, to pin down what it does with two occurrences that share a node.
    """
    return """
Region                         PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                       64     64     1        20.0000     19.0000     0       21.0000     63
    [ATM-TO-MED] RunPhase1     64     64     100      4.0000      1.0000      7       9.0000      11
      first_phase              64     64     100      2.0000      0.5000      3       3.0000      5
    [ATM-TO-MED] RunPhase1     64     64     300      8.0000      3.0000      42      12.0000     57
      second_phase             64     64     300      6.0000      2.5000      9       7.0000      13
"""


class TestMergingRepeatedFlatRegions:
    """How the flat parser folds a region that the summary reports more than once into a single row.

    ESMF genuinely lists some regions twice - [ATM-TO-MED] RunPhase1 appears twice in ACCESS-OM3, under two parents.
    Its Mean is the mean across PETs of the total time each PET spent in the region, not a time per call, so on the
    same PETs the means of the occurrences add up, as their totals and their counts do. The minimum and the maximum of
    the sum cannot be read off the summary, so the merged region has bounds of them instead: the sums of the minimums
    and of the maximums of the occurrences, rather than an extreme of either occurrence, which may be neither.
    """

    def test_the_means_and_the_counts_of_the_occurrences_add_up(
        self, tmp_path, flat_esmf_summary_parser, repeated_region_log_text
    ):
        """4 s in one occurrence and 8 s in the other are 12 s in the region on an average PET.

        Weighting the means by the calls, as if each were a time per call, would report 7 s.
        """
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(repeated_region_log_text)

        parsed_log = flat_esmf_summary_parser.parse(esmf_log_file)
        idx = parsed_log["region"].index("[ATM-TO-MED] RunPhase1")

        assert parsed_log["region"].count("[ATM-TO-MED] RunPhase1") == 1, "The two occurrences were not merged."
        assert parsed_log[tavg][idx] == 12.0, "The means of the two occurrences were not added up."
        assert parsed_log[count][idx] == 400, "The calls each PET made in the two occurrences were not added up."
        assert parsed_log[pets][idx] == 64
        assert parsed_log[pes][idx] == 64

    def test_the_minimum_and_the_maximum_are_sums_that_bound_them_and_their_pets_are_missing(
        self, tmp_path, flat_esmf_summary_parser, repeated_region_log_text
    ):
        """The minimum and the maximum are those of the occurrences added up, and no PET is named for either.

        No PET spent less than 3 + 1 = 4 s in the region, nor more than 12 + 9 = 21 s. Keeping an extreme of either
        occurrence instead would report a time below the true one: the smallest minimum, 1 s, is below the 4 s of
        every PET, and the largest maximum, 12 s, below the 12 + 1 = 13 s of the slowest. The PETs that recorded the
        extremes of an occurrence need not be those of the region's.
        """
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(repeated_region_log_text)

        parsed_log = flat_esmf_summary_parser.parse(esmf_log_file)
        idx = parsed_log["region"].index("[ATM-TO-MED] RunPhase1")

        assert parsed_log[tmin][idx] == 4.0, "The minimums of the two occurrences were not added up."
        assert parsed_log[tmax][idx] == 21.0, "The maximums of the two occurrences were not added up."
        for metric in (pemin, pemax):
            assert math.isnan(parsed_log[metric][idx]), f"The merged {metric} is {parsed_log[metric][idx]}, not NaN."

    def test_occurrences_on_pets_of_several_pes_are_merged(
        self, tmp_path, flat_esmf_summary_parser, repeated_region_on_threaded_pets_log_text
    ):
        """Two occurrences with the same PETs and PEs are merged, though each PET holds two PEs.

        Requiring as many PEs as PETs would refuse every repeated region of a threaded run, and with it the whole
        summary, which an optional log such as OM3's would then lose with a warning.
        """
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(repeated_region_on_threaded_pets_log_text)

        parsed_log = flat_esmf_summary_parser.parse(esmf_log_file)
        idx = parsed_log["region"].index("[ATM-TO-MED] RunPhase1")

        assert parsed_log["region"].count("[ATM-TO-MED] RunPhase1") == 1
        assert parsed_log[tavg][idx] == 12.0
        assert parsed_log[pets][idx] == 64
        assert parsed_log[pes][idx] == 128

    def test_a_count_missing_from_one_occurrence_is_missing_from_the_merged_region(
        self, tmp_path, flat_esmf_summary_parser, repeated_region_with_multiple_count_log_text
    ):
        """Where not every PET ran one occurrence the same number of times, the calls of the region are unknown.

        The means still add up, since a mean of totals does not depend on the counts.
        """
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(repeated_region_with_multiple_count_log_text)

        parsed_log = flat_esmf_summary_parser.parse(esmf_log_file)
        idx = parsed_log["region"].index("[ATM-TO-MED] RunPhase1")

        assert math.isnan(parsed_log[count][idx]), "A count missing from one occurrence was given to the merge."
        assert parsed_log[tavg][idx] == 12.0

    @pytest.mark.parametrize(
        ("ncpus", "first", "second"),
        [
            (1, "1 1 1 0.1000 0.1000 0 0.1000 0", "1 1 2 0.1000 0.1000 0 0.1000 0"),
            (64, "64 64 300 0.0007 0.0007 3 0.0009 9", "64 64 100 0.0007 0.0007 5 0.0011 2"),
        ],
        ids=["one-pet", "equal-means-and-minimums"],
    )
    def test_occurrences_whose_statistics_are_equal_pass_the_checks_of_the_profiling_log(
        self, tmp_path, ncpus, first, second
    ):
        """A merged region's minimum, mean and maximum are each a sum, and a sum rounds the same way for each of them.

        So where an occurrence prints its mean equal to its minimum or its maximum, the merged ones are equal too,
        and the region is not refused for its mean being past one of them. A mean averaged by the calls would round
        one way and the extremes another: (0.1 * 1 + 0.1 * 2) / 3 is above 0.1.
        """
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(
            "Region PETs PEs Count Mean (s) Min (s) Min PET Max (s) Max PET\n"
            f"  [ESMF] {first}\n"
            f"    [esm] RunPhase1 {first}\n"
            f"      [ATM-TO-MED] RunPhase1 {first}\n"
            f"    [ATM-TO-MED] RunPhase1 {second}\n"
        )

        dataset = ProfilingLog(esmf_log_file, ESMFSummaryProfilingParser()).parse(ncpus=ncpus)
        region = dataset.sel(region="[ATM-TO-MED] RunPhase1").pint.dequantify()

        assert region[tmin] <= region[tavg] <= region[tmax]


@pytest.fixture(scope="module")
def multiple_count_log_text():
    """Fixture returning a log with a region that not every PET ran the same number of times, and a child of it.

    ESMF writes MULTIPLE in the Count column of such a region, and the rest of its line as on any other.
    """
    return """
Region                           PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                         4      4      1        20.0000     19.9000     0       20.1000     1
    [esm] RunPhase1              4      4      1        15.0000     14.9000     0       15.1000     1
    [MED] RunPhase1              4      4      MULTIPLE 3.0000      2.0000      1       4.0000      2
      med_phases_history_write   4      4      MULTIPLE 1.0000      0.5000      1       1.5000      2
"""


class TestRegionsWhoseCountIsMultiple:
    """How the parser reads a region whose Count is MULTIPLE, as ESMF writes it where the PETs ran it unequally.

    Only the count is unknown: the times and their PETs are read as on any other line. Skipping the line would lose
    the region, and in the hierarchy would hand its children to the region above it.
    """

    def test_the_flat_format_keeps_the_region_with_its_count_missing(
        self, tmp_path, flat_esmf_summary_parser, multiple_count_log_text
    ):
        """The region is read with every statistic of its line, and NaN as its count."""
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(multiple_count_log_text)

        parsed_log = flat_esmf_summary_parser.parse(esmf_log_file)

        assert "[MED] RunPhase1" in parsed_log["region"], "The region whose Count is MULTIPLE was left out."
        idx = parsed_log["region"].index("[MED] RunPhase1")
        assert math.isnan(parsed_log[count][idx])
        assert parsed_log[pets][idx] == 4
        assert parsed_log[pes][idx] == 4
        assert parsed_log[tavg][idx] == 3.0
        assert parsed_log[tmin][idx] == 2.0
        assert parsed_log[pemin][idx] == 1
        assert parsed_log[tmax][idx] == 4.0
        assert parsed_log[pemax][idx] == 2

    def test_the_hierarchy_keeps_the_region_with_its_children_under_it(
        self, tmp_path, hierarchical_esmf_summary_parser, multiple_count_log_text
    ):
        """A child of the region stays its child, rather than becoming a child of the region above it."""
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(multiple_count_log_text)

        parsed_log = hierarchical_esmf_summary_parser.parse(esmf_log_file)
        esmf = parsed_log["[ESMF]"]

        assert {k for k in esmf if isinstance(k, str)} == {"[esm] RunPhase1", "[MED] RunPhase1"}, (
            "The children of [ESMF] are not the regions indented under it."
        )
        med = esmf["[MED] RunPhase1"]
        assert math.isnan(med[count])
        assert med[tavg] == 3.0
        assert {k for k in med if isinstance(k, str)} == {"med_phases_history_write"}
        assert math.isnan(med["med_phases_history_write"][count])

    def test_the_dataset_of_the_log_holds_the_missing_count_as_nan(
        self, tmp_path, flat_esmf_summary_parser, multiple_count_log_text
    ):
        """ProfilingLog builds the dataset from counts that are numbers and NaN alike, keeping the units of count."""
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(multiple_count_log_text)

        dataset = ProfilingLog(esmf_log_file, flat_esmf_summary_parser).parse()

        counts = dataset[count].pint.dequantify()
        assert counts.sel(region="[ESMF]").item() == 1
        assert math.isnan(counts.sel(region="[MED] RunPhase1").item())
        assert dataset[count].pint.units == count.units


class TestRepeatedRegionsInTheHierarchy:
    """How the hierarchical parser treats a region name that appears twice under the same parent.

    ESMF does not write such a summary, since it merges the regions of one name under one parent, but the parser
    reads one anyway, and these tests pin down what it does with it. The hierarchy keys regions by name, so the two
    occurrences share one node, and the children hung off the first occurrence survive the second one being read.
    """

    def test_a_region_repeated_under_one_parent_keeps_the_children_of_both_occurrences(
        self, tmp_path, hierarchical_esmf_summary_parser, repeated_region_with_children_log_text
    ):
        """Re-entering an existing node must extend it, not start it again from scratch.

        If the second occurrence created a fresh dictionary, first_phase would be dropped and the tree
        would claim the connector only ever ran one phase.
        """
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(repeated_region_with_children_log_text)

        parsed_log = hierarchical_esmf_summary_parser.parse(esmf_log_file)
        connector = parsed_log["[ESMF]"]["[ATM-TO-MED] RunPhase1"]

        assert {k for k in parsed_log["[ESMF]"] if isinstance(k, str)} == {"[ATM-TO-MED] RunPhase1"}, (
            "The repeated region was stored as two sibling nodes instead of one."
        )
        assert {k for k in connector if isinstance(k, str)} == {"first_phase", "second_phase"}, (
            "The children of the two occurrences were not gathered under the shared node."
        )
        assert connector["first_phase"][tavg] == 2.0, "The first occurrence's child lost its statistics."
        assert connector["second_phase"][tavg] == 6.0, "The second occurrence's child lost its statistics."

    def test_a_region_repeated_under_one_parent_reports_its_last_occurrence(
        self, tmp_path, hierarchical_esmf_summary_parser, repeated_region_with_children_log_text
    ):
        """The hierarchy overwrites the node's statistics rather than merging them as the flat result does.

        This is worth pinning down because the two modes disagree: the flat result would report 400 calls
        here, while the tree reports the 300 of the last row read. Anyone comparing the two needs to know
        the tree is not an aggregate.
        """
        esmf_log_file = tmp_path / "esmf.log"
        esmf_log_file.write_text(repeated_region_with_children_log_text)

        parsed_log = hierarchical_esmf_summary_parser.parse(esmf_log_file)
        connector = parsed_log["[ESMF]"]["[ATM-TO-MED] RunPhase1"]

        assert connector[count] == 300, "The repeated region's call count was aggregated rather than overwritten."
        assert connector[tavg] == 8.0
        assert connector[tmin] == 3.0
        assert connector[pemin] == 42
        assert connector[tmax] == 12.0
        assert connector[pemax] == 57
