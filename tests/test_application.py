# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""The application axis itself: how a log an application declares is found.

The ACCESS models have their own test modules. What is tested here is the machinery their applications are built
out of - the log locators, LogSpec, and the count of model years a run simulates.
"""

import pytest
from conftest import fake_parser

from access.profiling.application import Application, LogSpec, log_at, run_length_years


class TestLogAt:
    """Logs whose place inside an output directory the application simply knows."""

    def test_the_relative_path_is_joined_onto_whichever_directory_the_locator_is_given(self, tmp_path):
        """One locator is declared once and then used for every output directory of every experiment.

        If it closed over a directory instead of over the relative path, every run would be read out of the
        first directory looked at, which would silently plot one cycle's numbers for all of them.
        """
        locate = log_at("ice/ice_diag.d")

        assert locate(tmp_path / "output000") == tmp_path / "output000" / "ice" / "ice_diag.d"
        assert locate(tmp_path / "output001") == tmp_path / "output001" / "ice" / "ice_diag.d"

    def test_a_fixed_path_is_named_whether_or_not_the_file_is_there(self, tmp_path):
        """Whether the log exists is resolve's question.

        A locator that answered it too would make "this run did not write that log" indistinguishable from
        "this application does not say where that log is", and only the second is worth reporting.
        """
        assert log_at("access.out")(tmp_path) == tmp_path / "access.out"


class TestLogSpecResolve:
    """Turning a log an application declares into one that is actually in a given output directory."""

    @pytest.mark.parametrize("optional", [True, False])
    def test_a_log_that_is_there_carries_the_parser_and_the_flag_it_was_declared_with(self, tmp_path, optional):
        """The spec is the only place that knows how to read the log and whether its absence is allowed.

        If resolve dropped either, every log would be read with some default parser, and a missing optional
        log would be reported as a failed run.
        """
        parser = fake_parser()
        (tmp_path / "access.out").write_text("")
        spec = LogSpec("MOM5", log_at("access.out"), parser, component="ocean", optional=optional)

        log = spec.resolve(tmp_path)
        assert log is not None

        assert log.filepath == tmp_path / "access.out"
        assert log.parser is parser
        assert log.optional is optional

    def test_a_log_whose_file_is_not_there_resolves_to_nothing(self, tmp_path):
        """A run that did not write a log is absent rather than present and unreadable."""

        spec = LogSpec("MOM5", log_at("access.out"), fake_parser())

        assert spec.resolve(tmp_path) is None

    def test_a_locator_that_names_no_file_at_all_resolves_to_nothing(self, tmp_path):
        """A locator declines when the run's own configuration files do not say where its log is.

        That is the same answer as a missing file, which is why resolve has to accept a locator returning None
        rather than join it onto the output directory.
        """
        spec = LogSpec("MOM5", lambda _: None, fake_parser())

        assert spec.resolve(tmp_path) is None

    def test_a_directory_where_the_log_should_be_is_not_a_log(self, tmp_path):
        """Handing a directory to a parser would raise, and this one is only a log that was never written."""

        (tmp_path / "access.out").mkdir()
        spec = LogSpec("MOM5", log_at("access.out"), fake_parser())

        assert spec.resolve(tmp_path) is None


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


class TestParseModelYears:
    """An application states no run length unless it overrides parse_model_years."""

    def test_an_application_written_before_it_is_still_made_and_states_none(self, tmp_path):
        """It is not abstract, so an application implementing only the other members is made, and has its cost alone."""

        class Earlier(Application):
            name = "earlier"
            experiment_prefix = "earlier"
            parallel_component = None
            logs = ()

            def layout_key(self, layout):
                return "earlier"

            def config_changes(self, layout):
                return {}

            def parse_layout(self, output_dir):
                return None

        assert Earlier().parse_model_years(tmp_path) is None
