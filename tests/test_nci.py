# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import pytest

from access.profiling.nci import GADI_CHARGE_RATES


class TestGadiChargeRates:
    """The charge rates of Gadi's queues, in SU per CPU-hour, which a study names its queue to look up."""

    def test_the_normal_queues_charge_two_su_per_cpu_hour(self):
        """The rate of the queues most studies run in, Cascade Lake's and Sapphire Rapids'."""
        assert GADI_CHARGE_RATES["normal"] == 2.0
        assert GADI_CHARGE_RATES["normalsr"] == 2.0

    def test_an_express_queue_charges_three_times_its_normal_queue(self):
        """NCI's express queues trade a higher rate for a shorter wait."""
        for normal, express in (("normal", "express"), ("normalsr", "expresssr"), ("normalbw", "expressbw")):
            assert GADI_CHARGE_RATES[express] == 3 * GADI_CHARGE_RATES[normal]

    def test_the_rates_cannot_be_changed(self):
        """They are NCI's, shared by every study of the session, so one study cannot change another's cost."""
        with pytest.raises(TypeError, match="does not support item assignment"):
            GADI_CHARGE_RATES["normal"] = 1.0  # type: ignore[index]
