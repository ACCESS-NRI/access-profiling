# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""What the queues of NCI's Gadi charge, in service units.

NCI charges a job on Gadi in service units (SU), for the walltime it used rather than the walltime it requested:

```text
SU = charge rate of the queue x max(CPUs requested, memory requested / memory per CPU of the queue's nodes) x hours
```

The charge rate depends on the queue, and the rates here are those NCI's Queue Limits page states,
<https://opus.nci.org.au/spaces/Help/pages/236881198/Queue+Limits>, for the queues of Gadi's CPU nodes. They have to
follow that page if NCI changes them. `ProfilingResults.with_cost` charges for the CPUs alone: the number of CPUs of
the job, which is the number of whole nodes' cores where a job takes more than one node. A job that asked for more
memory than its CPUs' share of a node is charged more by NCI than that.
"""

from collections.abc import Mapping
from types import MappingProxyType

GADI_CHARGE_RATES: Mapping[str, float] = MappingProxyType(
    {
        "normal": 2.0,
        "express": 6.0,
        "hugemem": 3.0,
        "megamem": 5.0,
        "normalsr": 2.0,
        "expresssr": 6.0,
        "normalbw": 1.25,
        "expressbw": 3.75,
        "hugemembw": 1.25,
        "megamembw": 1.25,
        "normalsl": 1.5,
    }
)
"""The service units each queue of Gadi's CPU nodes charges for one CPU for one hour, keyed by the queue's name."""
