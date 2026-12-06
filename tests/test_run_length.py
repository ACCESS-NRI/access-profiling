# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import pytest
from pint import Unit

from access.profiling.run_length import run_length_years


class TestModelYear:
    """A model year is a unit of its own."""

    def test_it_converts_to_no_time(self):
        """A year of the model's calendar is not pint's year of 365.25 days, so a rate of it never cancels."""
        assert not (1 * Unit("model_year")).is_compatible_with("year")
        assert not (1 * Unit("model_year / day")).is_compatible_with("day / day")


class TestRunLengthYears:
    """A run length is counted in model years exactly, or refused where its calendar makes that impossible."""

    def test_years_and_months_count_whatever_the_calendar(self):
        """Twelve months are a year in every calendar, so no calendar is needed for them."""
        assert run_length_years(1, 6, days_per_year=None, source="the test") == 1.5
        assert run_length_years(months=3, days_per_year=None, source="the test") == 0.25

    def test_days_count_in_the_years_of_a_calendar_without_leap_years(self):
        """73 days of a 365-day calendar are a fifth of a year, and 90 days of a 360-day one a quarter."""
        assert run_length_years(seconds=73 * 86400, days_per_year=365, source="the test") == pytest.approx(0.2)
        assert run_length_years(seconds=90 * 86400, days_per_year=360, source="the test") == 0.25

    def test_days_are_added_to_years_and_months(self):
        """A run of a year and 73 days in a 365-day calendar is 1.2 years."""
        assert run_length_years(1, 0, 73 * 86400, days_per_year=365, source="the test") == pytest.approx(1.2)

    def test_days_in_a_calendar_with_leap_years_are_refused(self):
        """How many years 365 days are depends on whether they span a 29 February, which no run length says."""
        with pytest.raises(ValueError, match=r"config.yaml states a run length of 31536000 seconds .* whole months"):
            run_length_years(seconds=365 * 86400, days_per_year=None, source="config.yaml")

    def test_a_run_of_no_time_is_refused(self):
        """Nothing could be divided by its model years."""
        with pytest.raises(ValueError, match="config.yaml states a run of 0.0 model years, which simulates no time"):
            run_length_years(days_per_year=365, source="config.yaml")
