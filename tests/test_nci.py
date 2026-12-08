# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import importlib.util
import logging
from pathlib import Path

import pint
import pytest
import xarray as xr
from conftest import ParsedStudy, make_component_dataset, timed, timed_study, values_of
from pint import Unit

from access.profiling import nci
from access.profiling.metrics import tmax
from access.profiling.model_years import model_years_per_day, with_model_years_per_day
from access.profiling.nci import GADI_CHARGE_RATES, service_units, service_units_per_model_year, with_cost
from access.profiling.results import Region

# The region of timed_study's logs whose time is charged, and the region with_cost puts the cost in.
JOB = Region("payu", "Total")
COST = Region("cost", "job")


class TestGadiChargeRates:
    """The charge rates of Gadi's queues, in SU per CPU-hour, which a study names its queue to look up."""

    def test_the_rates_are_those_of_ncis_queue_limits_page(self):
        """Every queue of Gadi's CPU nodes, at the rate NCI's Queue Limits page stated on 2026-12-08, and no other."""
        assert dict(GADI_CHARGE_RATES) == {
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

    def test_an_express_queue_charges_three_times_its_normal_queue(self):
        """NCI's express queues trade a higher rate for a shorter wait."""
        for normal, express in (("normal", "express"), ("normalsr", "expresssr"), ("normalbw", "expressbw")):
            assert GADI_CHARGE_RATES[express] == 3 * GADI_CHARGE_RATES[normal]

    def test_the_rates_cannot_be_changed(self):
        """They are NCI's, shared by every study of the session, so one study cannot change another's cost."""
        with pytest.raises(TypeError, match="does not support item assignment"):
            GADI_CHARGE_RATES["normal"] = 1.0  # type: ignore[index]


class TestServiceUnits:
    """The cost is in NCI's service units, and a smaller one is better."""

    def test_the_service_unit_is_a_unit_of_its_own(self):
        """A charge is neither a time nor a count, so pint converts it to nothing else."""
        assert str(service_units.units) == "SU"
        assert str(service_units_per_model_year.units) == "SU / model_year"
        assert not (1 * Unit("SU")).is_compatible_with("hour")
        assert not (1 * service_units_per_model_year.units).is_compatible_with("SU / hour")

    def test_the_module_can_be_imported_again(self):
        """As IPython's autoreload does to a module whose file changed, finding SU defined already. It runs in a module
        object of its own, so that the suite's module, and the metrics the tests hold, are left as they were."""
        spec = importlib.util.spec_from_file_location("nci_again", nci.__file__)
        again = importlib.util.module_from_spec(spec)

        spec.loader.exec_module(again)

        assert again.service_units.units == service_units.units

    def test_a_smaller_cost_is_better(self):
        assert not service_units.larger_is_better
        assert not service_units_per_model_year.larger_is_better


class TestWithCost:
    """What the job of each experiment cost on Gadi, in a log of its own."""

    def test_the_cost_is_the_cpus_times_the_hours_times_the_rate_of_the_queue(self):
        """104 CPUs for half an hour in the normal queue, at 2 SU per CPU-hour, cost 104 SU."""
        costed = with_cost(timed_study(), "normal", job=JOB)

        assert values_of(costed, "fast", service_units, "cost") == [104.0]
        assert values_of(costed, "slow", service_units, "cost") == [208.0]
        assert values_of(with_cost(timed_study(), "express", job=JOB), "fast", service_units, "cost") == [312.0]

    def test_a_time_in_other_units_is_charged_in_hours(self):
        """90 minutes on 4 CPUs in the normal queue, at 2 SU per CPU-hour, cost 12 SU."""
        minutes = xr.Dataset(
            {tmax: xr.DataArray([90.0], dims=["region"]).pint.quantify("minute")}, coords={"region": ["Total"]}
        )
        study = ParsedStudy([Path("exp1")], ncpus=[4], datasets=[{"payu": minutes}])

        costed = with_cost(study, "normal", job=JOB)

        assert values_of(costed, "exp1", service_units, "cost") == [12.0]
        assert values_of(costed, "exp1", tmax, "cost") == [5400.0]

    def test_the_time_charged_is_that_of_the_region_named(self):
        """Whatever its label, since the cost is the experiment's, not the region's."""
        costed = with_cost(timed_study(), "normal", job=Region("payu", "Ocean", label="Model run"))

        assert values_of(costed, "fast", tmax, "cost") == [900.0]
        assert values_of(costed, "fast", service_units, "cost") == [52.0]
        assert values_of(costed, "slow", service_units, "cost") == [104.0]
        assert costed.data["fast"]["cost"]["region"].values.tolist() == ["job"]

    def test_the_cost_per_model_year_divides_it_by_the_model_years_of_a_run(self):
        """A run of three months costs four times as much per model year as it costs."""
        costed = with_cost(timed_study(fast=0.25), "normal", job=JOB)

        assert values_of(costed, "fast", service_units_per_model_year, "cost") == [416.0]
        assert values_of(costed, "slow", service_units_per_model_year, "cost") == [208.0]

    def test_each_metric_has_its_units(self):
        """A table names them, and pint keeps them through the readers."""
        ds = with_cost(timed_study(), "normal", job=JOB).data["fast"]["cost"]

        assert ds[tmax].pint.units == tmax.units
        assert ds[service_units].pint.units == service_units.units
        assert ds[service_units_per_model_year].pint.units == service_units_per_model_year.units
        assert set(ds.coords) == {"region"}

    def test_a_registry_made_pints_after_the_import_changes_nothing(self):
        """A notebook may make a registry of its own pint's application registry after importing the package. The
        data parsed after it is quantified in the units of the metrics, made at import, and so is the cost."""
        previous = pint.get_application_registry().get()
        pint.set_application_registry(pint.UnitRegistry())
        try:
            costed = with_cost(timed_study(fast=0.25), "normal", job=JOB)
        finally:
            pint.set_application_registry(previous)

        assert values_of(costed, "fast", service_units, "cost") == [104.0]
        assert values_of(costed, "fast", service_units_per_model_year, "cost") == [416.0]

    def test_the_other_logs_are_kept_as_they_were(self):
        """No region of them is given a cost, since the CPUs of the job are not those of a region."""
        study = timed_study()

        costed = with_cost(study, "normal", job=JOB)

        assert list(costed.data["fast"]) == ["payu", "component", "cost"]
        for log in ("payu", "component"):
            xr.testing.assert_identical(costed.data["fast"][log], study.data["fast"][log])

    def test_the_readers_take_the_cost_as_a_region(self):
        """A table of it against the experiments has a column of its own, which no coordinate is named."""
        costed = with_cost(timed_study(), "normal", job=JOB)

        table = costed.table(COST, "experiment", metric=service_units)
        cheapest = costed.select_best_experiments(COST, metric=service_units)

        assert table["job"].tolist() == [104.0, 208.0]
        assert table.reset_index()["experiment"].tolist() == ["fast", "slow"]
        assert table.attrs["units"] == service_units.units
        assert list(cheapest.experiments) == ["fast"]

    def test_the_throughput_is_added_beside_it(self):
        """Each is a log of its own, so either can be added first."""
        both = with_model_years_per_day(with_cost(timed_study(), "normal", job=JOB), job=JOB)

        assert list(both.data["fast"]) == ["payu", "component", "cost", "throughput"]
        assert values_of(both, "fast", service_units, "cost") == [104.0]
        assert values_of(both, "fast", model_years_per_day, "throughput") == [48.0]

    def test_the_results_it_is_called_on_are_left_as_they_were(self):
        """So the costs of two queues can be compared side by side."""
        results = timed_study().results()

        with_cost(results, "normal", job=JOB)

        assert list(results.data["fast"]) == ["payu", "component"]

    def test_an_experiment_whose_application_states_no_run_length_has_its_cost_alone(self, caplog):
        """ACCESS-rAM3 and ACCESS-CM3 name no variable stating the length of a cycle."""
        with caplog.at_level(logging.WARNING):
            costed = with_cost(timed_study(slow=None), "normal", job=JOB)

        assert values_of(costed, "slow", service_units, "cost") == [208.0]
        assert service_units_per_model_year not in costed.data["slow"]["cost"]
        assert service_units_per_model_year in costed.data["fast"]["cost"]
        assert (
            "'mock' reads no run length from experiments ['slow'], so they are given no service units per model year."
            in caplog.text
        )

    def test_an_experiment_whose_model_years_could_not_be_read_has_its_cost_alone_and_the_reason(self, caplog):
        """Its cost needs no model years, and the warning says why it has no more, which no run length would not."""
        study = timed_study()
        study.experiments["slow"].attrs = {}
        study.experiments["slow"].attrs_error = "ValueError: a run of 864000 seconds"

        with caplog.at_level(logging.WARNING):
            costed = with_cost(study, "normal", job=JOB)

        assert values_of(costed, "slow", service_units, "cost") == [208.0]
        assert service_units_per_model_year not in costed.data["slow"]["cost"]
        assert (
            "The model years of experiment 'slow' could not be read, so it is given no service units per model year: "
            "ValueError: a run of 864000 seconds" in caplog.text
        )
        assert "reads no run length" not in caplog.text

    @pytest.mark.parametrize("job", ["Total", [JOB]], ids=["name", "list"])
    def test_a_job_that_is_not_one_region_is_refused(self, job):
        with pytest.raises(TypeError, match=r"The time of a job is that of one region, given as a Region.*Got"):
            with_cost(timed_study(), "normal", job=job)

    def test_a_queue_without_a_rate_is_refused(self):
        with pytest.raises(ValueError, match=r"no charge rate for the queue 'gpuvolta'. The queues of Gadi with one"):
            with_cost(timed_study(), "gpuvolta", job=JOB)

    def test_an_experiment_without_the_region_is_refused(self):
        study = timed_study()
        study.data["slow"] = make_component_dataset([1.0, 2.0])

        with pytest.raises(ValueError, match=r"No profiling data found for 'payu' in experiment 'slow'"):
            with_cost(study, "normal", job=JOB)
        with pytest.raises(ValueError, match=r"Regions \['Atmosphere'\] not found in 'payu' for experiment 'fast'"):
            with_cost(study, "normal", job=Region("payu", "Atmosphere"))

    def test_a_region_without_tmax_is_refused(self):
        with pytest.raises(ValueError, match=r"The log 'component' of experiment 'fast' has no metric 'maximum time'"):
            with_cost(timed_study(), "normal", job=Region("component", "Region 1"))

    def test_a_region_with_a_time_for_each_pe_is_refused(self):
        """A job has one walltime, and each PE's would give a cost for each PE."""
        per_pe = xr.DataArray([[1.0, 2.0, 3.0]], dims=["region", "pe"]).pint.quantify(tmax.units)
        study = ParsedStudy(
            [Path("exp1")],
            ncpus=[4],
            datasets=[{"per_pe": xr.Dataset({tmax: per_pe}, coords={"region": ["Total"], "pe": [0, 1, 2]})}],
        )

        with pytest.raises(ValueError, match=r"'Total' of log 'per_pe' has a maximum time for each of \['pe'\] in exp"):
            with_cost(study, "normal", job=Region("per_pe", "Total"))

    def test_results_costed_already_are_refused(self):
        """Their log "cost" would be replaced, as would a log of that name that the application writes."""
        costed = with_cost(timed_study(), "normal", job=JOB)

        with pytest.raises(ValueError, match=r"Experiments \['fast', 'slow'\] have a log named 'cost' already"):
            with_cost(costed, "express", job=JOB)

    def test_an_experiment_whose_cpus_are_not_known_is_refused(self):
        study = timed_study()
        study.experiments["slow"].ncpus = None
        study.experiments["slow"].ncpus_error = "FileNotFoundError: no job file"

        with pytest.raises(ValueError, match="The number of CPUs of experiment 'slow' is not known: FileNotFound"):
            with_cost(study, "normal", job=JOB)

    def test_runs_are_refused_until_reduced(self):
        """Each run has a cost of its own."""
        runs = xr.concat([timed([1800.0, 900.0])["payu"].expand_dims({"run": [run]}) for run in (0, 1)], dim="run")
        study = ParsedStudy([Path("exp1")], ncpus=[4], datasets=[{"payu": runs}])

        with pytest.raises(ValueError, match="'run' dimension"):
            with_cost(study, "normal", job=JOB)
