# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""Parser for ESMF profiling text summary data, such as output by nuopc.
The data to be parsed is written in the following form:

```text
Region                                       PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                                     1664   1664   1        2558.5684   2555.1450   279     2559.5801   817
    [ensemble] RunPhase1                     1664   1664   1        1879.7292   1872.5078   376     1905.4939   1
      [ESM0001] RunPhase1                    1664   1664   1        1879.7286   1872.5059   858     1905.4937   1
        [OCN] RunPhase1                      1300   1300   960      1850.4170   1848.3905   1023    1858.6404   364
        [OCN-TO-MED] RunPhase1               1664   1664   960      365.9532    0.1688      405     1673.2255   18
        [ICE] RunPhase1                      364    364    960      155.8202    154.7637    94      160.2443    0
          cice_run_total                     364    364    960      155.4648    154.3687    94      159.8980    0
            cice_run_import                  364    364    960      3.7565      3.5426      218     8.3892      1
              cice_imp_halo                  364    364    1920     2.1386      1.5405      111     6.9782      0
              cice_imp_t2u                   364    364    960      0.9242      0.5578      355     1.5026      111
              cice_imp_atm                   364    364    960      0.0579      0.0399      331     0.0834      18
              cice_imp_ocn                   364    364    960      0.0499      0.0419      50      0.0632      12
            cice_run_export                  364    364    960      1.1015      0.8846      361     1.3607      194
        [MED-TO-OCN] RunPhase1               1664   1664   960      16.7498     0.4588      256     23.2875     1023
        [MED] med_phases_restart_write       364    364    960      31.8234     31.8123     203     33.0513     363
          MED:(med_phases_restart_write)     364    364    960      31.7651     31.7559     203     32.9919     363
...
```

Where indentation depth indicates depth in the call-stack. Usually there is a header like

```text
********
A warning about identifying load-imbalance.
********
```

Count is the number of times each PET ran the region, and Mean, Min and Max are the mean, minimum and maximum across
PETs of the total time each PET spent in it. ESMF writes `MULTIPLE` as the Count of a region that not every PET ran the
same number of times. The rest of its line is read as on any other, so the region is kept, with its count missing.

Note that the profiling summary stats may contain identical region names
e.g. [ATM-TO-MED] RunPhase1 is found twice in OM3. ESMF never repeats a name under one parent, so the hierarchical
format keeps each occurrence under its own parent, while the flat format merges them into one region. It takes
occurrences with the same numbers of PETs and of PEs to have run on the same PETs, on which the totals of the
occurrences add up, and so do their means and their counts. The minimum and the maximum of the sum cannot be worked out
from those of each occurrence. The merged region has the sums of their minimums and of their maximums instead, which
bound them: no PET spent less time in the region than the first, and none spent more than the second. No PET can be
named for either, so their PETs are missing.
"""

import math
import os
from pathlib import Path

from pint import Unit

from access.profiling.metrics import (
    ProfilingMetric,
    count,
    pemax,
    pemin,
    tavg,
    tmax,
    tmin,
)
from access.profiling.parser import ProfilingData, ProfilingParser, _read_text_file

pets = ProfilingMetric("PETs", Unit("dimensionless"), "ESMF Virtual Machine Persistent Execution Threads")
"""Number of ESMF Virtual Machine Persistent Execution Threads, as the `PETs` column of an ESMF summary reports it."""
pes = ProfilingMetric("PEs", Unit("dimensionless"), "Processing Elements")
"""Number of processing elements, as the `PEs` column of an ESMF summary reports it."""


class ESMFSummaryProfilingParser(ProfilingParser):
    """ESMF text summary profiling output parser."""

    hierarchical: bool  # whether the call-stack hierarchy is parsed.

    def __init__(self, hierarchical: bool = False):
        """Instantiate ESMF profiling parser.

        Args:
            hierarchical (bool): Whether call-stack hierarchy is parsed.
        """
        super().__init__()

        self.hierarchical = hierarchical

        # ESMF provides the following metrics
        self._metrics = [pets, pes, count, tavg, tmin, pemin, tmax, pemax]

    def parse(self, file_path: str | Path | os.PathLike) -> dict:
        """Implements "parse" abstract method to parse an ESMF text summary profile.

        Args:
            file_path (str | Path | os.PathLike): file to parse.

        Returns:
            dict: Parsed timing information, in the flat format, or in the hierarchical one if this parser was
                created with hierarchical=True. A count ESMF gives as `MULTIPLE` is NaN. The minimum and maximum times
                of a region the flat format merges are the sums of those of its occurrences, which bound its own, and
                their PETs are NaN.

        Raises:
            ValueError: If no ESMF summary profiling data is found.
            NotImplementedError: If, in the flat format, a region name appears more than once and its PETs and PEs
                are not all the same.
            TypeError: If file_path cannot be converted to a valid Path object.
            FileNotFoundError: If file_path doesn't exist or isn't a file.
        """
        stream = _read_text_file(file_path)

        lines = stream.strip().split("\n")

        result: ProfilingData = {}
        # Only the hierarchical branch walks it, but binding it here keeps it in one place rather than
        # leaving its existence to depend on a flag read again further down.
        stack = [(result, -1)]  # (current_dict, indent_level)
        if not self.hierarchical:
            result = {m: [] for m in self._metrics}
            result["region"] = []

        for line in lines:
            # Split the line into region name and statistics
            parts = line.split()
            if len(parts) < (1 + len(self._metrics)):  # Need at least 1 region + the number of stat columns
                continue

            # Extract region name and statistics
            region = " ".join(parts[:-8])
            stats = parts[-8:]

            # Validate that all statistics can be parsed correctly
            try:
                stats_dict = {
                    pets: int(stats[0]),
                    pes: int(stats[1]),
                    count: math.nan if stats[2] == "MULTIPLE" else int(stats[2]),
                    tavg: float(stats[3]),
                    tmin: float(stats[4]),
                    pemin: int(stats[5]),
                    tmax: float(stats[6]),
                    pemax: int(stats[7]),
                }
            except (ValueError, IndexError):
                # Skip lines that don't match the expected format
                continue

            if self.hierarchical:
                # Calculate indentation level (each level is 2 spaces)
                indent = len(line) - len(line.lstrip())
                indent_level = indent // 2

                # Pop stack until we find the parent level
                while stack and stack[-1][1] >= indent_level:
                    stack.pop()

                # Get parent dictionary
                parent_dict = stack[-1][0]

                # Create entry for this region
                if region not in parent_dict:
                    parent_dict[region] = {}

                # Add statistics to this region
                parent_dict[region].update(stats_dict)

                # Push this level onto stack for potential children
                stack.append((parent_dict[region], indent_level))
            else:
                _update_flat_result(result, stats_dict, region)

        # fewer if statements to pass ruff checks
        if (self.hierarchical and not result) or (not self.hierarchical and len(result["region"]) == 0):
            raise ValueError("No ESMF summary profiling data found")

        return result


def _update_flat_result(result: dict, stats_dict: dict, region: str):
    """Helper function to update flat result.

    Besides appending results, this function also checks whether the region already exists
    and aggregates the metric values in result if possible: the counts, the means, and the minimum and maximum
    times are added, and the PETs of the minimum and maximum are made missing, as the module docstring explains.

    Args:
        result (dict): The flat result dictionary to update.
        stats_dict (dict): The stats to update the result with.
        region (str): The region to append the results to.

    Raises:
        NotImplementedError: If a stats_dict["region"] is already in result["region"],
                             but the PETs or PEs value aren't the same.
    """
    # Flat structure: just use region name as key
    try:
        idx = result["region"].index(region)
        # only update existing region if PETs and PEs are same. PEs is the sum of the PEs of each PET, so it is
        # larger than PETs where a PET holds several.
        if result[pets][idx] == stats_dict[pets] and result[pes][idx] == stats_dict[pes]:
            # Mean is a mean of totals, not a time per call, so it adds up as the totals do. A missing count stays
            # missing, since NaN added to a number is NaN. The sums of the minimums and of the maximums bound those of
            # the region, whose PETs are unknown.
            for metric in (count, tavg, tmin, tmax):
                result[metric][idx] += stats_dict[metric]
            for metric in (pemin, pemax):
                result[metric][idx] = math.nan
        else:
            raise NotImplementedError(
                "I don't know what to do with multiple regions with same name, but different PETs/PEs."
            )
    except ValueError:
        result["region"].append(region)
        for k, v in stats_dict.items():
            result[k].append(v)
