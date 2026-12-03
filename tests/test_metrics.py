# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import re

import pytest
import xarray as xr
from pint import Unit

from access.profiling.metrics import (
    ProfilingMetric,
    model_years_per_day,
    service_units,
    service_units_per_model_year,
    tmax,
)


def test_metric():
    """Test basic initialization of ProfilingMetric class"""
    metric = ProfilingMetric("test_name", Unit("second"), "test_description")
    assert metric.name == "test_name"
    assert metric.units == "second"
    assert metric.description == "test_description"
    assert f"{metric}" == "test_name"


def test_metric_empty_name():
    """Test initialization with empty name"""
    with pytest.raises(ValueError):
        ProfilingMetric("", Unit("second"), "test_description")


def test_metric_empty_description():
    """Test initialization with empty description"""
    with pytest.raises(ValueError):
        ProfilingMetric("test_name", Unit("second"), "")


class TestRepr:
    """A metric is shown by its name and its units, since a dataset is keyed by the metric objects."""

    def test_it_names_the_metric_and_its_units(self):
        """Not as a call: one made from it would be another key, a metric being a key by identity."""
        assert repr(tmax) == "<ProfilingMetric 'maximum time' [second]>"

    def test_a_key_a_dataset_does_not_hold_names_the_metrics_it_does(self):
        """What xarray suggests for a string is then the metric to use, not an address in memory.

        Only the repr is matched, not xarray's wording around it, which is xarray's to change.
        """
        ds = xr.Dataset({tmax: ("region", [1.0])}, coords={"region": ["Total"]})

        with pytest.raises(KeyError, match=re.escape("<ProfilingMetric 'maximum time' [second]>")):
            ds["maximum time"]


class TestComputedMetrics:
    """The metrics with_cost computes are in NCI's service units and in model years, and only the rate says a larger
    value is better."""

    def test_the_service_unit_is_a_unit_of_its_own(self):
        """A charge is neither a time nor a count, so pint converts it to nothing else."""
        assert str(service_units.units) == "SU"
        assert str(service_units_per_model_year.units) == "SU / model_year"
        assert not (1 * Unit("SU")).is_compatible_with("hour")

    def test_a_model_year_is_a_unit_of_its_own(self):
        """A year of the model's calendar is not pint's year of 365.25 days, so it converts to no time."""
        assert str(model_years_per_day.units) == "model_year / day"
        assert not (1 * model_years_per_day.units).is_compatible_with("day / day")
        assert not (1 * service_units_per_model_year.units).is_compatible_with("SU / hour")

    def test_the_rate_says_a_larger_value_is_better(self):
        """The selections and the plots that keep the best of several experiments keep the largest of it."""
        assert model_years_per_day.larger_is_better

    def test_a_time_and_a_cost_say_a_smaller_value_is_better(self):
        """Every metric but a rate is better smaller, which is the default."""
        assert not tmax.larger_is_better
        assert not service_units.larger_is_better
        assert not service_units_per_model_year.larger_is_better
        assert not ProfilingMetric("test_name", Unit("second"), "test_description").larger_is_better
