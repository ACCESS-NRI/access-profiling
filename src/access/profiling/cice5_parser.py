# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""Parser for CICE5 profiling data.
The data to be parsed is written in the following form, where block stats are discarded:

```text
Timer   1:     Total    8133.37 seconds
  Timer stats (node): min =     8133.36 seconds
                      max =     8133.37 seconds
                      mean=     8133.36 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds
Timer   2:  TimeLoop    8133.00 seconds
  Timer stats (node): min =     8132.99 seconds
                      max =     8133.00 seconds
                      mean=     8132.99 seconds
  Timer stats(block): min =        0.00 seconds
                      max =        0.00 seconds
                      mean=        0.00 seconds
```

These timers are printed at the end of the CICE5 run and can be an arbitrary number of timers.
For example, ESM1.6 has 17 timers printed at the end of ice_diag.d output log.
"""

import os
import re
from pathlib import Path

from access.profiling.metrics import tavg, tmax, tmin
from access.profiling.parser import ProfilingParser, _read_text_file


class CICE5ProfilingParser(ProfilingParser):
    """CICE5 profiling output parser."""

    _metrics = [tmin, tmax, tavg]

    def parse(self, file_path: str | Path | os.PathLike) -> dict:
        """Implements "parse" abstract method to parse profiling data in CICE5 log output.

        Args:
            file_path (str | Path | os.PathLike): file to parse.

        Returns:
            dict: Parsed timing information.

        Raises:
            ValueError: If matching timings aren't found.
            TypeError: If file_path cannot be converted to a valid Path object.
            FileNotFoundError: If file_path doesn't exist or isn't a file.
        """

        stream = _read_text_file(file_path)

        # Initialize result dictionary
        result = {"region": [], tmin: [], tmax: [], tavg: []}

        # Regex pattern to match timer blocks
        # This captures the region name and the three node timing values. A timer's name can hold a space or
        # punctuation, as `Cat Conv` and `Rcv->Snd` do, so the name is all of its line up to the time.
        pattern = (
            r"Timer\s+\d+:\s+([^\n]+?)\s+[\d.]+\s+seconds\s+Timer stats \(node\): min =\s+([\d.]+) seconds"
            r"\s+max =\s+([\d.]+) seconds\s+mean=\s+([\d.]+) seconds"
        )

        # Find all matches
        matches = re.findall(pattern, stream, re.MULTILINE | re.DOTALL)

        if not matches:
            raise ValueError("No CICE5 profiling data found")

        # Extract data from matches
        for match in matches:
            region, min_time, max_time, mean_time = match
            result["region"].append(region)
            result[tmin].append(float(min_time))
            result[tmax].append(float(max_time))
            result[tavg].append(float(mean_time))

        return result
