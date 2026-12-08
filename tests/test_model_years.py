# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import logging
from pathlib import Path

import pint
import pytest
import xarray as xr
from conftest import ParsedStudy, make_component_dataset, timed, timed_study, values_of

from access.profiling.metrics import tmax
from access.profiling.model_years import model_years_per_day, with_model_years_per_day
from access.profiling.results import Region

# The region of timed_study's logs that spans the job, and the region with_model_years_per_day puts the speed in.
JOB = Region("payu", "Total")
THROUGHPUT = Region("throughput", "job")


class TestModelYearsPerDay:
    """The metric of how fast a climate model runs."""

    def test_it_is_in_model_years_per_day(self):
        assert str(model_years_per_day.units) == "model_year / day"

    def test_a_larger_value_is_better(self):
        """The selections and the plots that keep the best of several experiments keep the largest of it."""
        assert model_years_per_day.larger_is_better


class TestWithModelYearsPerDay:
    """The model years each experiment simulated per day of its job, in a log of its own."""

    def test_they_are_the_model_years_of_a_run_over_the_days_it_took(self):
        """A year in half an hour is 48 years a day, and three months in an hour 6."""
        fast = with_model_years_per_day(timed_study(slow=0.25), job=JOB)

        assert values_of(fast, "fast", model_years_per_day, "throughput") == [48.0]
        assert values_of(fast, "slow", model_years_per_day, "throughput") == [6.0]

    def test_the_time_of_the_job_is_that_of_the_region_named(self):
        """Whatever its label, since the throughput is the experiment's, not the region's."""
        fast = with_model_years_per_day(timed_study(), job=Region("payu", "Ocean", label="Model run"))

        assert values_of(fast, "fast", tmax, "throughput") == [900.0]
        assert values_of(fast, "fast", model_years_per_day, "throughput") == [96.0]
        assert fast.data["fast"]["throughput"]["region"].values.tolist() == ["job"]

    def test_each_metric_has_its_units(self):
        ds = with_model_years_per_day(timed_study(), job=JOB).data["fast"]["throughput"]

        assert ds[tmax].pint.units == tmax.units
        assert ds[model_years_per_day].pint.units == model_years_per_day.units
        assert set(ds.coords) == {"region"}

    def test_a_registry_made_pints_after_the_import_changes_nothing(self):
        """A notebook may make a registry of its own pint's application registry after importing the package. The
        data parsed after it is quantified in the units of the metrics, made at import, and so is the throughput."""
        previous = pint.get_application_registry().get()
        pint.set_application_registry(pint.UnitRegistry())
        try:
            fast = with_model_years_per_day(timed_study(), job=JOB)
        finally:
            pint.set_application_registry(previous)

        assert values_of(fast, "fast", model_years_per_day, "throughput") == [48.0]

    def test_the_other_logs_are_kept_as_they_were(self):
        study = timed_study()

        fast = with_model_years_per_day(study, job=JOB)

        assert list(fast.data["fast"]) == ["payu", "component", "throughput"]
        for log in ("payu", "component"):
            xr.testing.assert_identical(fast.data["fast"][log], study.data["fast"][log])

    def test_the_readers_take_it_as_a_region(self):
        """The best experiment is the one simulating the most model years a day."""
        fast = with_model_years_per_day(timed_study(slow=0.25), job=JOB)

        table = fast.table(THROUGHPUT, "experiment", metric=model_years_per_day)
        best = fast.select_best_experiments(THROUGHPUT, metric=model_years_per_day)

        assert table["job"].tolist() == [48.0, 6.0]
        assert table.attrs["units"] == model_years_per_day.units
        assert list(best.experiments) == ["fast"]

    def test_the_results_it_is_called_on_are_left_as_they_were(self):
        results = timed_study().results()

        with_model_years_per_day(results, job=JOB)

        assert list(results.data["fast"]) == ["payu", "component"]

    def test_an_experiment_whose_cpus_are_not_known_has_it_too(self):
        """Its CPUs are not needed, unlike for its cost."""
        study = timed_study()
        study.experiments["slow"].ncpus = None
        study.experiments["slow"].ncpus_error = "FileNotFoundError: no job file"

        fast = with_model_years_per_day(study, job=JOB)

        assert values_of(fast, "slow", model_years_per_day, "throughput") == [24.0]

    def test_an_experiment_whose_application_states_no_run_length_has_the_time_alone(self, caplog):
        """ACCESS-rAM3 and ACCESS-CM3 name no variable stating the length of a cycle."""
        with caplog.at_level(logging.WARNING):
            fast = with_model_years_per_day(timed_study(slow=None), job=JOB)

        assert values_of(fast, "slow", tmax, "throughput") == [3600.0]
        assert model_years_per_day not in fast.data["slow"]["throughput"]
        assert model_years_per_day in fast.data["fast"]["throughput"]
        assert "'mock' reads no run length from experiments ['slow'], so they are given no model years per day." in (
            caplog.text
        )

    def test_an_experiment_with_no_attributes_states_no_run_length(self, caplog):
        """As those of an engine reading none, such as one that runs no ACCESS model."""
        study = timed_study()
        study.experiments["slow"].attrs = {}

        with caplog.at_level(logging.WARNING):
            fast = with_model_years_per_day(study, job=JOB)

        assert model_years_per_day not in fast.data["slow"]["throughput"]
        assert "reads no run length from experiments ['slow']" in caplog.text

    def test_an_experiment_whose_model_years_could_not_be_read_has_the_time_alone_and_the_reason(self, caplog):
        study = timed_study()
        study.experiments["slow"].attrs = {}
        study.experiments["slow"].attrs_error = "ValueError: a run of 864000 seconds"

        with caplog.at_level(logging.WARNING):
            fast = with_model_years_per_day(study, job=JOB)

        assert model_years_per_day not in fast.data["slow"]["throughput"]
        assert (
            "The model years of experiment 'slow' could not be read, so it is given no model years per day: "
            "ValueError: a run of 864000 seconds" in caplog.text
        )
        assert "reads no run length" not in caplog.text

    @pytest.mark.parametrize("job", ["Total", [JOB]], ids=["name", "list"])
    def test_a_job_that_is_not_one_region_is_refused(self, job):
        with pytest.raises(TypeError, match=r"The time of a job is that of one region, given as a Region.*Got"):
            with_model_years_per_day(timed_study(), job=job)

    def test_an_experiment_without_the_region_is_refused(self):
        study = timed_study()
        study.data["slow"] = make_component_dataset([1.0, 2.0])

        with pytest.raises(ValueError, match=r"No profiling data found for 'payu' in experiment 'slow'"):
            with_model_years_per_day(study, job=JOB)

    def test_a_region_without_tmax_is_refused(self):
        with pytest.raises(ValueError, match=r"The log 'component' of experiment 'fast' has no metric 'maximum time'"):
            with_model_years_per_day(timed_study(), job=Region("component", "Region 1"))

    def test_a_region_with_a_time_for_each_pe_is_refused(self):
        """A job has one walltime, and each PE's would give a speed for each PE."""
        per_pe = xr.DataArray([[1.0, 2.0, 3.0]], dims=["region", "pe"]).pint.quantify(tmax.units)
        study = ParsedStudy(
            [Path("exp1")],
            ncpus=[4],
            datasets=[{"per_pe": xr.Dataset({tmax: per_pe}, coords={"region": ["Total"], "pe": [0, 1, 2]})}],
        )

        with pytest.raises(ValueError, match=r"'Total' of log 'per_pe' has a maximum time for each of \['pe'\] in exp"):
            with_model_years_per_day(study, job=Region("per_pe", "Total"))

    def test_results_given_it_already_are_refused(self):
        fast = with_model_years_per_day(timed_study(), job=JOB)

        with pytest.raises(ValueError, match=r"Experiments \['fast', 'slow'\] have a log named 'throughput' already"):
            with_model_years_per_day(fast, job=JOB)

    def test_runs_are_refused_until_reduced(self):
        """The minimum of aggregate_runs would otherwise be of the slowest run."""
        runs = xr.concat([timed([1800.0, 900.0])["payu"].expand_dims({"run": [run]}) for run in (0, 1)], dim="run")
        study = ParsedStudy([Path("exp1")], ncpus=[4], datasets=[{"payu": runs}])

        with pytest.raises(ValueError, match="'run' dimension"):
            with_model_years_per_day(study, job=JOB)
