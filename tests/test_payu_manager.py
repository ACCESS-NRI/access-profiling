# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import hashlib
import json
import logging
import os
import re
import subprocess
from collections import UserDict
from pathlib import Path
from unittest import mock

import pandas as pd
import pytest
from access.config import (
    Domain,
    FixedAllocation,
    FixedThreadsPerRankConstraint,
    FreeAllocation,
    ParallelComponent,
    RootAllocation,
)
from conftest import grid_of

from access.profiling.control import GitControlSource
from access.profiling.experiment import RECORD_FILENAME, ConfigurationChoice, ProfilingLog
from access.profiling.manager import STUDY_FILENAME, ProfilingManager
from access.profiling.metrics import pemax
from access.profiling.parser import ProfilingParser
from access.profiling.payu_configuration import PayuConfiguration
from access.profiling.payu_manager import (
    PayuManager,
    ProfilingExperiment,
    ProfilingExperimentStatus,
    _walltime_string,
    clone_control,
)
from access.profiling.run_length import MODEL_YEARS

# A model that has nothing to do with any real one, so that the layout machinery of PayuManager is tested without
# involving the specifics of a particular model. On 4 cores split evenly it has exactly 4 layouts, which differ only
# in the shape of their process grids.
MOCK_COMPONENT = ParallelComponent(
    name="mock-model",
    subcomponents=(
        ParallelComponent("atm", domain=Domain((8, 8)), local_constraints=(FixedThreadsPerRankConstraint(1),)),
        ParallelComponent("ocn", domain=Domain((8, 8)), local_constraints=(FixedThreadsPerRankConstraint(1),)),
    ),
)
MOCK_ALLOCATIONS = RootAllocation(subcomponents={"atm": FixedAllocation(2), "ocn": FixedAllocation(2)})


class MockPayuConfiguration(PayuConfiguration):
    """A configuration of the model above, so that PayuManager is tested without involving a real one."""

    name = "mock"
    model_type = "mock-payu-model"
    model_name = "mock"
    experiment_prefix = "mock"

    @property
    def parallel_component(self) -> ParallelComponent:
        return MOCK_COMPONENT

    @property
    def logs(self):
        return ()

    def component_logs(self, output_dir):
        return {"component": ProfilingLog(output_dir, mock.MagicMock())}

    def layout_key(self, layout):
        atm, ocn = layout.sub_layouts
        atm_nx, atm_ny = grid_of(atm)
        ocn_nx, ocn_ny = grid_of(ocn)
        return f"mock_atm_{atm_nx}x{atm_ny}_ocn_{ocn_nx}x{ocn_ny}"

    def parse_layout(self, output_dir):
        """The layout of a generated experiment is attached to it, so nothing here needs to read one back."""
        return None

    def config_changes(self, layout) -> dict:
        atm, ocn = layout.sub_layouts
        return {"config.yaml": {"submodels": [[{"ncpus": atm.n_cores}, {"ncpus": ocn.n_cores}]]}}


MOCK_CONTROL = GitControlSource("https://example.com/repo", "commit")


@pytest.fixture(scope="function")
def manager(tmp_path):
    """A manager on a working directory of its own, since generating writes the experiments' records into it."""
    return PayuManager(
        tmp_path / "test_path",
        tmp_path / "archive_path",
        MockPayuConfiguration(),
        MOCK_CONTROL,
        lab_dir=tmp_path / "lab",
    )


def test_a_configuration_stating_no_run_length_gives_an_experiment_no_model_years(tmp_path):
    """The default of PayuConfiguration.parse_model_years, which a configuration written before it keeps."""
    manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())

    assert manager._parse_attrs(tmp_path / "work" / "exp-0001", None) == {MODEL_YEARS: None}


def test_generation_without_a_control_is_refused(tmp_path):
    """Every experiment perturbs one, so there is nothing to generate from."""
    manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())

    with pytest.raises(ValueError, match="without a control"):
        manager.generate(manager.plan_scaling_experiments(num_nodes_list=[1.0], cores_per_node=4, walltime=2.0))


def test_creating_experiments_without_a_control_is_refused(tmp_path):
    """Generating refuses it first, but the hook is reachable on its own.

    `control` is a settable property, deliberately, so a manager can be pointed at a second control without
    being rebuilt - which means the hook cannot assume the public entry point checked for it.
    """
    manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())

    with pytest.raises(ValueError, match="without a control"):
        manager._create_experiments([])


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generation_needs_the_control_to_state_a_start_point(mock_experiment_generator, manager):
    """The generator branches every experiment from a particular state of the control.

    It is refused before the study takes a number, as everything the engine can check without writing is.
    """
    from access.profiling.control import ExistingDirectoryControlSource

    manager.control = ExistingDirectoryControlSource(Path("/fake/control"))

    with pytest.raises(ValueError, match="states no start point"):
        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )
        )
    mock_experiment_generator.assert_not_called()
    assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"


@mock.patch("access.profiling.payu_manager.YAMLParser")
def test_ncpus(mock_yaml_parser, manager, tmp_path):
    """Test the parse_ncpus method of PayuManager."""

    # Mock the YAMLParser to return the number of cpus
    mock_yaml_parser().load.return_value = {"ncpus": 4}
    ncpus = manager.parse_ncpus(tmp_path)
    mock_yaml_parser().load.assert_called_with(tmp_path / "config.yaml")
    assert ncpus == 4

    # Mock the YAMLParser to return dictionary of submodels
    mock_yaml_parser().load.return_value = {"submodels": [{"ncpus": 2}, {"ncpus": 3}]}
    ncpus = manager.parse_ncpus(tmp_path)
    assert mock_yaml_parser().load.call_count == 2
    assert ncpus == 5


def write_job_file(path: Path, run: int, job_info: dict, job_id: str = "149764665.gadi-pbs") -> Path:
    """Writes a Payu job file for one attempt at a run of the experiment at path, and returns it.

    Payu names the file after the scheduler job, so a run attempted more than once - a failure resubmitted
    at the same run number - has a file per attempt, which is what naming the job here writes.
    """

    job_file = path / "archive" / "payu_jobs" / str(run) / "run" / f"{job_id}.json"
    job_file.parent.mkdir(parents=True, exist_ok=True)
    job_file.write_text(json.dumps(job_info))
    return job_file


def pbs_job_info(ncpus: int, job_id: str = "149764665.gadi-pbs") -> dict:
    """A Payu job file recording a PBS job of the given size, shaped as `qstat -f -F json` returns it."""

    return {
        "scheduler_job_id": job_id,
        "scheduler_type": "pbs",
        "scheduler_job_info": {"Jobs": {job_id: {"Resource_List": {"ncpus": ncpus, "nodect": 4}}}},
        "timings": {"payu_total_duration_seconds": 6838.225644},
    }


class TestRequestedNcpus:
    """The core count Payu asks the scheduler for, mirroring payu.subcommands.run_cmd."""

    def test_the_submodels_are_summed(self):
        assert PayuManager._requested_ncpus({"submodels": [{"ncpus": 2}, {"ncpus": 3}]}) == 5

    def test_a_top_level_count_wins_over_the_submodels(self):
        # Payu's own precedence: an explicit ncpus suppresses the sum rather than adding to it.
        assert PayuManager._requested_ncpus({"ncpus": 8, "submodels": [{"ncpus": 2}, {"ncpus": 3}]}) == 8

    def test_a_submodel_without_a_count_contributes_nothing(self):
        assert PayuManager._requested_ncpus({"submodels": [{"ncpus": 2}, {"exe": "model.exe"}]}) == 2

    def test_a_configuration_stating_nothing_asks_for_one_core(self):
        assert PayuManager._requested_ncpus({}) == 1

    def test_ncpureq_overrides_the_count_but_not_the_rounding(self):
        # Payu overrides the count the model asks for, then rounds it up like any other: 100 cores on 52 core
        # nodes is two nodes' worth, so the request goes out as 104.
        config = {"ncpureq": 100, "ncpus": 8, "platform": {"nodesize": 52}}
        assert PayuManager._requested_ncpus(config) == 104

    def test_ncpureq_within_one_node_is_left_alone(self):
        assert PayuManager._requested_ncpus({"ncpureq": 40, "platform": {"nodesize": 52}}) == 40

    def test_a_job_within_one_node_is_not_rounded_up(self):
        # Payu leaves these alone, so a 100 core job on 104 core nodes reports the 100 it asked for.
        assert PayuManager._requested_ncpus({"ncpus": 100, "platform": {"nodesize": 104}}) == 100

    def test_a_misaligned_request_fills_whole_nodes(self):
        # The case this whole change is about: 402 cores of work occupy, and cost, four whole nodes.
        config = {"submodels": [{"ncpus": 200}, {"ncpus": 190}, {"ncpus": 12}], "platform": {"nodesize": 104}}
        assert PayuManager._requested_ncpus(config) == 416

    def test_a_request_already_filling_whole_nodes_is_left_alone(self):
        config = {"submodels": [{"ncpus": 208}, {"ncpus": 196}, {"ncpus": 12}], "platform": {"nodesize": 104}}
        assert PayuManager._requested_ncpus(config) == 416

    def test_npernode_below_the_node_size_spreads_over_more_nodes(self):
        # 208 cores at 52 per node is four nodes, and four nodes cost 4 x 104 cores whatever runs on them.
        config = {"ncpus": 208, "npernode": 52, "platform": {"nodesize": 104}}
        assert PayuManager._requested_ncpus(config) == 416
        # Payu requests the cores of a job that fits in one node as they are, whatever npernode says.
        assert PayuManager._requested_ncpus({"queue": "normal", "ncpus": 48, "npernode": 24}) == 48

    def test_the_node_size_defaults_to_payus_own(self):
        # Nothing declares a node size or a queue, so Payu's queue, normal, has nodes of 48 cores, and 100 cores
        # become three nodes' worth.
        assert PayuManager._requested_ncpus({"ncpus": 100}) == 144

    def test_the_node_size_is_that_of_the_queue(self):
        # Payu reads the node size of the queue from PBS: 208 cores are two whole nodes of normalsr, and 56 two of
        # normalbw, so neither is rounded up as nodes of 48 cores would round them.
        assert PayuManager._requested_ncpus({"queue": "normalsr", "ncpus": 208}) == 208
        assert PayuManager._requested_ncpus({"queue": "normalbw", "ncpus": 56}) == 56
        assert PayuManager._requested_ncpus({"queue": "expresssr", "ncpureq": 300}) == 312

    @pytest.mark.parametrize(
        ("queue", "node_size"),
        [
            ("normal", 48),
            ("express", 48),
            ("normalsr", 104),
            ("expresssr", 104),
            ("normalbw", 28),
            ("expressbw", 28),
            ("normalsl", 32),
        ],
    )
    def test_each_queue_has_the_nodes_of_gadi(self, queue, node_size):
        """One core more than a node holds is two whole nodes of the queue, which only nodes of that size come to:
        a larger node would hold them all, and a smaller one would round them up to another multiple of its size."""
        assert PayuManager._requested_ncpus({"queue": queue, "ncpus": node_size + 1}) == 2 * node_size

    def test_a_queue_of_unknown_node_size_is_refused(self):
        with pytest.raises(ValueError, match="The size of a node of the queue 'hugemem' is not known"):
            PayuManager._requested_ncpus({"queue": "hugemem", "ncpus": 100})

    def test_a_stated_node_size_needs_no_known_queue(self):
        assert PayuManager._requested_ncpus({"queue": "hugemem", "ncpus": 100, "platform": {"nodesize": 48}}) == 144


class TestWalltimeString:
    """The HH:MM:SS string a walltime in hours is written to config.yaml as."""

    @pytest.mark.parametrize(
        ("hours", "expected"),
        [
            (2.0, "2:00:00"),
            (1.5, "1:30:00"),
            (0.25, "0:15:00"),
            (0.0, "0:00:00"),
        ],
    )
    def test_whole_seconds(self, hours, expected):
        assert _walltime_string(hours) == expected

    @pytest.mark.parametrize(
        ("hours", "expected"),
        [
            (0.12345, "0:07:24"),  # 444.42 seconds, down to the nearest second
            (2 / 7, "0:17:09"),  # 1028.57 seconds, up to the nearest second
            (1.0001, "1:00:00"),  # 3600.36 seconds
        ],
    )
    def test_an_hour_count_with_a_fraction_of_a_second_is_rounded(self, hours, expected):
        """A timedelta would keep the fraction, leaving something no scheduler reads."""

        assert _walltime_string(hours) == expected

    @pytest.mark.parametrize(("hours", "expected"), [(24.0, "24:00:00"), (25.0, "25:00:00"), (48.5, "48:30:00")])
    def test_a_day_or_more_stays_in_hours(self, hours, expected):
        """A timedelta would write "1 day, 1:00:00" here, which no scheduler reads either."""

        assert _walltime_string(hours) == expected


class TestParseStatus:
    """The state a run reached, read back from what Payu recorded for it."""

    @pytest.mark.parametrize("model_status", [1, 0])
    def test_a_non_zero_run_status_is_failed(self, manager, tmp_path, model_status):
        """Payu's own status covers the whole run, so it fails whether or not the model was what failed."""

        write_job_file(tmp_path, 0, {"stage": "model-run", "payu_run_status": 1, "payu_model_run_status": model_status})
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.FAILED

    @pytest.mark.parametrize("stage", ["queued", "setup", "model-run", "archive"])
    def test_no_run_status_yet_is_still_running(self, manager, tmp_path, stage):
        """Payu writes its status at the end of the run, so until it is there the run is not over.

        Note a run job never reaches the "exited" stage that collate and sync jobs end at, which is why the
        stage cannot be what decides this.
        """

        write_job_file(tmp_path, 0, {"stage": stage})
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.RUNNING

    def test_the_most_recent_run_decides(self, manager, tmp_path):
        # Numerically, not lexicographically: run 10 is the newest, not run 9.
        write_job_file(tmp_path, 9, {"stage": "archive", "payu_run_status": 0})
        write_job_file(tmp_path, 10, {"stage": "model-run", "payu_run_status": 1})
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.FAILED

    def test_nothing_recorded_says_nothing(self, manager, tmp_path):
        assert manager.parse_status(tmp_path) is None

    def test_an_unreadable_job_file_says_nothing(self, manager, tmp_path):
        job_file = write_job_file(tmp_path, 0, {"stage": "archive", "payu_run_status": 0})
        job_file.write_text("{ this is not json")
        assert manager.parse_status(tmp_path) is None

    @pytest.mark.parametrize("content", [b"[]", b'"queued"', b"\xff\xfe\x00{"], ids=["a list", "a string", "not UTF-8"])
    def test_a_job_file_that_is_not_a_json_object_says_nothing(self, manager, tmp_path, caplog, content):
        """parse_status never raises: a job file Payu did not write as an object is not Payu's record of a run."""

        job_file = write_job_file(tmp_path, 0, {"stage": "archive", "payu_run_status": 0})
        job_file.write_bytes(content)
        (tmp_path / "config.yaml").write_text("ncpus: 4\n")

        with caplog.at_level(logging.DEBUG, logger="access.profiling.payu_manager"):
            assert manager.parse_status(tmp_path) is None
        assert str(job_file) in caplog.text
        # The core count falls back to the configuration, as it does for a job file that is not JSON.
        assert manager.parse_ncpus(tmp_path) == 4

    def test_payus_lock_and_temporary_files_are_ignored(self, manager, tmp_path):
        """Payu leaves a lock beside each job file, and a timestamped copy when a lock times out."""

        job_file = write_job_file(tmp_path, 0, {"stage": "archive", "payu_run_status": 0})
        job_file.with_suffix(".json.lock").write_text("")
        job_file.with_suffix(".json.12-00-00.tmp").write_text("{ not json either")
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE


class TestKilledJobs:
    """A run killed before Payu could record a verdict on it, told apart from one still going by asking PBS."""

    JOB = "149764665.gadi-pbs"
    WITHOUT_VERDICT = {"stage": "model-run", "scheduler_job_id": JOB, "scheduler_type": "pbs"}

    @staticmethod
    def reply(stdout="", returncode=0, stderr=""):
        """What qstat answers, as subprocess.run returns it."""
        return subprocess.CompletedProcess(args=["qstat"], returncode=returncode, stdout=stdout, stderr=stderr)

    def job_in_state(self, state):
        return self.reply(json.dumps({"Jobs": {self.JOB: {"job_state": state}}}))

    @pytest.mark.parametrize(
        ("scheduler", "job_id"),
        [("pbs", 149764665), ("pbs", None), ("pbs", ""), ("slurm", JOB)],
        ids=["a number", "none", "empty", "another scheduler"],
    )
    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_a_job_file_naming_no_pbs_job_is_logged(self, mock_run, caplog, scheduler, job_id):
        """Its run reads as running, as the job file alone says, and why PBS was not asked is logged, as for any other
        job that cannot be asked about."""
        with caplog.at_level(logging.DEBUG, logger="access.profiling.payu_manager"):
            assert not PayuManager._job_is_over({"scheduler_type": scheduler, "scheduler_job_id": job_id})

        mock_run.assert_not_called()
        assert (
            f"names no PBS job to ask about: its scheduler_type is {scheduler!r}, and its scheduler_job_id {job_id!r}."
            in caplog.text
        )

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_a_finished_job_without_a_verdict_was_killed(self, mock_run, manager, tmp_path):
        write_job_file(tmp_path, 0, self.WITHOUT_VERDICT)
        mock_run.return_value = self.job_in_state("F")

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.FAILED
        mock_run.assert_called_once_with(
            ["qstat", "-x", "-f", "-F", "json", self.JOB], capture_output=True, text=True, timeout=60
        )

    @pytest.mark.parametrize("state", ["Q", "H", "R", "E"])
    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_a_job_pbs_still_holds_is_running(self, mock_run, manager, tmp_path, state):
        write_job_file(tmp_path, 0, self.WITHOUT_VERDICT)
        mock_run.return_value = self.job_in_state(state)

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.RUNNING

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_a_job_pbs_no_longer_knows_was_killed(self, mock_run, manager, tmp_path):
        """PBS forgets finished jobs once their history expires, and nothing is running them by then."""

        write_job_file(tmp_path, 0, self.WITHOUT_VERDICT)
        mock_run.return_value = self.reply(returncode=153, stderr=f"qstat: Unknown Job Id {self.JOB}\n")

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.FAILED

    @pytest.mark.parametrize(
        "error",
        [
            FileNotFoundError("qstat"),
            subprocess.TimeoutExpired(["qstat"], 60),
            ValueError("embedded null byte"),
            UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte"),
        ],
        ids=["no qstat", "timeout", "a job ID holding a NUL", "a reply that cannot be decoded"],
    )
    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_without_an_answer_the_run_is_taken_to_be_going(self, mock_run, manager, tmp_path, caplog, error):
        """parse_status never raises. subprocess.run raises ValueError for a job ID holding a NUL, which a job file
        can, and UnicodeDecodeError, with text=True, for a reply it cannot decode."""
        write_job_file(tmp_path, 0, self.WITHOUT_VERDICT)
        mock_run.side_effect = error

        with caplog.at_level(logging.DEBUG, logger="access.profiling.payu_manager"):
            assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.RUNNING
        assert f"Could not ask PBS about job {self.JOB}: {error}." in caplog.text

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_another_pbs_error_says_nothing_new(self, mock_run, manager, tmp_path):
        write_job_file(tmp_path, 0, self.WITHOUT_VERDICT)
        mock_run.return_value = self.reply(returncode=1, stderr="qstat: cannot connect to server gadi-pbs\n")

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.RUNNING

    @pytest.mark.parametrize("stdout", ["not json", json.dumps({"Jobs": {"another.gadi-pbs": {"job_state": "F"}}})])
    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_a_reply_that_cannot_be_read_says_nothing_new(self, mock_run, manager, tmp_path, stdout):
        write_job_file(tmp_path, 0, self.WITHOUT_VERDICT)
        mock_run.return_value = self.reply(stdout)

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.RUNNING

    @pytest.mark.parametrize(
        "job_info",
        [
            {"stage": "model-run", "scheduler_job_id": JOB, "scheduler_type": "slurm"},
            {"stage": "model-run"},
            *(
                {"stage": "model-run", "scheduler_job_id": job_id, "scheduler_type": "pbs"}
                for job_id in [149764665, [JOB], {"id": JOB}]
            ),
        ],
    )
    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_only_a_pbs_job_is_asked_about(self, mock_run, manager, tmp_path, job_info):
        """A job file of another scheduler, or naming no job, or naming it with anything but a string, names no PBS
        job, and parse_status never raises."""
        write_job_file(tmp_path, 0, job_info)

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.RUNNING
        mock_run.assert_not_called()

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_a_run_with_a_verdict_needs_no_question(self, mock_run, manager, tmp_path):
        write_job_file(tmp_path, 0, self.WITHOUT_VERDICT | {"payu_run_status": 0})

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE
        mock_run.assert_not_called()


class TestMoreRunsToCome:
    """A run of an experiment submitted for several, which its own job follows with the next once it has a verdict.

    Payu records the runs still to go as payu_n_runs, this one included, when the run starts. The job records its
    verdict, then submits the next run, whose job file only then appears: until the job is over, the run is not the
    last of the experiment.
    """

    JOB = TestKilledJobs.JOB
    SUCCEEDED = {"stage": "archive", "payu_run_status": 0, "scheduler_job_id": JOB, "scheduler_type": "pbs"}

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_a_run_followed_by_another_is_running_while_its_job_is(self, mock_run, manager, tmp_path):
        """Two runs to go when it started, this one and the next: the fewest that follow it with another."""
        write_job_file(tmp_path, 0, self.SUCCEEDED | {"payu_current_run": 0, "payu_n_runs": 2})
        mock_run.return_value = TestKilledJobs().job_in_state("R")

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.RUNNING

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_it_is_done_once_its_job_is_over_without_another(self, mock_run, manager, tmp_path):
        """Payu stopped there: a stop_run file, or a submission that failed. The runs it made are done."""

        write_job_file(tmp_path, 0, self.SUCCEEDED | {"payu_current_run": 0, "payu_n_runs": 3})
        mock_run.return_value = TestKilledJobs().job_in_state("F")

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_the_last_run_needs_no_question(self, mock_run, manager, tmp_path):
        write_job_file(tmp_path, 2, self.SUCCEEDED | {"payu_current_run": 2, "payu_n_runs": 1})

        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE
        mock_run.assert_not_called()

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    @mock.patch("access.profiling.payu_manager.subprocess.run")
    def test_it_is_neither_run_again_nor_archived_meanwhile(self, mock_run, mock_experiment_runner, manager):
        path = manager.work_dir / "exp-0001" / "config"
        write_job_file(path, 0, self.SUCCEEDED | {"payu_current_run": 0, "payu_n_runs": 3})
        manager.experiments["exp-0001"] = ProfilingExperiment(path=path)
        mock_run.return_value = TestKilledJobs().job_in_state("R")

        assert manager.run_experiments(nruns=3)["outcome"].to_dict() == {"exp-0001": "skipped: still running"}
        assert manager.archive_experiments()["outcome"].to_dict() == {"exp-0001": "skipped: still running"}
        mock_experiment_runner.assert_not_called()


class TestLatestAttempt:
    """Which attempt at a run counts, when a failure has been submitted again at the same run number.

    A run that failed archives no output, so Payu's run counter does not move on: the resubmission writes a
    second job file into the same directory rather than replacing the first, named after its own job. Only
    the latest of them says where the experiment now stands.
    """

    FAILED_RUN = {"stage": "model-run", "payu_run_status": 1, "payu_model_run_status": 1}
    FINISHED_RUN = {"stage": "archive", "payu_run_status": 0}
    QUEUED_RUN = {"stage": "queued"}

    def test_the_later_attempt_decides(self, manager, tmp_path):
        write_job_file(tmp_path, 0, self.FAILED_RUN, job_id="149764665.gadi-pbs")
        write_job_file(tmp_path, 0, self.FINISHED_RUN, job_id="149764670.gadi-pbs")
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE

    def test_it_decides_whichever_order_they_were_written_in(self, manager, tmp_path):
        """Written the other way round, so that the order the directory is read in cannot be what chose."""

        write_job_file(tmp_path, 0, self.FINISHED_RUN, job_id="149764670.gadi-pbs")
        write_job_file(tmp_path, 0, self.FAILED_RUN, job_id="149764665.gadi-pbs")
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE

    def test_a_resubmission_not_finished_yet_is_running(self, manager, tmp_path):
        """The case this is all for: an experiment running again should not still read as failed."""

        write_job_file(tmp_path, 0, self.FAILED_RUN, job_id="149764665.gadi-pbs")
        write_job_file(tmp_path, 0, self.QUEUED_RUN, job_id="149764670.gadi-pbs")
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.RUNNING

    def test_the_run_number_outranks_the_job(self, manager, tmp_path):
        """A later run submitted from a scheduler that has since been renumbered is still the later run."""

        write_job_file(tmp_path, 9, self.FAILED_RUN, job_id="149764670.gadi-pbs")
        write_job_file(tmp_path, 10, self.FINISHED_RUN, job_id="149764665.gadi-pbs")
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE

    def test_a_name_that_is_not_a_job_falls_back_to_when_it_was_written(self, manager, tmp_path):
        earlier = write_job_file(tmp_path, 0, self.FAILED_RUN, job_id="not-a-job-id")
        later = write_job_file(tmp_path, 0, self.FINISHED_RUN, job_id="nor-is-this")
        os.utime(earlier, (1_000_000, 1_000_000))
        os.utime(later, (2_000_000, 2_000_000))
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE

    def test_a_named_job_is_preferred_to_an_unnamed_one(self, manager, tmp_path):
        """There is nothing in the other name to order by, so it is no basis for passing over one there is."""

        unnamed = write_job_file(tmp_path, 0, self.FAILED_RUN, job_id="not-a-job-id")
        write_job_file(tmp_path, 0, self.FINISHED_RUN, job_id="149764665.gadi-pbs")
        os.utime(unnamed, (9_000_000, 9_000_000))
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE

    def test_a_job_file_that_has_gone_says_nothing_of_its_own(self, manager, tmp_path):
        """Payu removes the job file of a queued job it finds has exited, so a listing can outlive it."""

        missing = tmp_path / "archive" / "payu_jobs" / "0" / "run" / "gone.json"
        assert PayuManager._attempt_order(missing) == (-1, 0.0)

    def test_the_latest_attempt_is_the_one_counted(self, manager, tmp_path):
        """The core count too: it is read from the same file as the status."""

        write_job_file(tmp_path, 0, pbs_job_info(416), job_id="149764665.gadi-pbs")
        write_job_file(tmp_path, 0, pbs_job_info(832, job_id="149764670.gadi-pbs"), job_id="149764670.gadi-pbs")
        assert PayuManager._recorded_ncpus(tmp_path) == 832

    def test_one_log_per_run_is_returned(self, manager, tmp_path):
        """profiling_logs keys the Payu log by run number, so it has to pick between attempts as well."""

        write_job_file(tmp_path, 0, self.FAILED_RUN, job_id="149764665.gadi-pbs")
        latest = write_job_file(tmp_path, 0, self.FINISHED_RUN, job_id="149764670.gadi-pbs")
        (tmp_path / "archive" / "output000").mkdir(parents=True)

        with mock.patch.object(manager.application, "component_logs", return_value={}):
            logs = manager.profiling_logs(tmp_path)

        assert set(logs["payu"]) == {0}
        assert logs["payu"][0].filepath == latest


class TestAddedVersions:
    """The versions the runs of an added experiment used, which the history reads from Payu's job files."""

    @staticmethod
    def job_info(commit: str, payu_version: str = "1.1.6") -> dict:
        """A job file as Payu writes it with its run log and the experiment's metadata on, which they are by default."""
        return {
            **pbs_job_info(240),
            "payu_version": payu_version,
            "payu_config": {"modules": {"use": ["/g/data/vk83/modules"], "load": ["access-esm1p6/2025.06.001"]}},
            "experiment_metadata": {"url": "https://github.com/ACCESS-NRI/access-esm1.6-configs.git"},
            "payu_run_id": commit,
        }

    @staticmethod
    def engine_of_added(manager) -> dict:
        """Adds `release`, whose job files a test has written, and returns the engine of its history entry."""
        manager.add_experiment_from_directory("release", Path("release"))
        (entry,) = manager._read_study()["history"]
        assert entry["control"] is None, "it was not made from the manager's control"
        return entry["engine"]

    def test_each_run_records_its_repository_commit_modules_and_payu_version(self, manager):
        """In the order of the runs, since the run log commits the configuration again before each of them."""
        release = manager.work_dir / "release"
        write_job_file(release, 1, self.job_info("8c1e2f0", payu_version="1.1.7"))
        write_job_file(release, 0, self.job_info("1f0c3a9"), job_id="20260924120000")

        assert self.engine_of_added(manager) == {
            "runs": [
                {
                    "run": 0,
                    "repository": "https://github.com/ACCESS-NRI/access-esm1.6-configs.git",
                    "commit": "1f0c3a9",
                    "modules": {"use": ["/g/data/vk83/modules"], "load": ["access-esm1p6/2025.06.001"]},
                    "payu_version": "1.1.6",
                },
                {
                    "run": 1,
                    "repository": "https://github.com/ACCESS-NRI/access-esm1.6-configs.git",
                    "commit": "8c1e2f0",
                    "modules": {"use": ["/g/data/vk83/modules"], "load": ["access-esm1p6/2025.06.001"]},
                    "payu_version": "1.1.7",
                },
            ]
        }

    def test_a_run_is_read_from_its_latest_attempt(self, manager):
        """A run submitted again after a failure keeps the job file of each attempt: only the latest one ran it."""
        release = manager.work_dir / "release"
        write_job_file(release, 0, self.job_info("1f0c3a9"), job_id="149764665.gadi-pbs")
        write_job_file(release, 0, self.job_info("8c1e2f0"), job_id="149764670.gadi-pbs")

        assert [run["commit"] for run in self.engine_of_added(manager)["runs"]] == ["8c1e2f0"]

    def test_what_a_job_file_does_not_record_is_null(self, manager):
        """Without the run log, Payu records no commit, and without metadata, no repository: nothing is guessed."""
        write_job_file(manager.work_dir / "release", 0, {**pbs_job_info(240), "payu_run_id": None})

        assert self.engine_of_added(manager) == {
            "runs": [{"run": 0, "repository": None, "commit": None, "modules": None, "payu_version": None}]
        }

    @pytest.mark.parametrize("held", [None, [], "metadata"])
    def test_what_is_held_in_something_other_than_a_json_object_is_null(self, manager, held):
        """The rest of the job file is still read, rather than adding the experiment raising AttributeError."""
        job_info = {**self.job_info("1f0c3a9"), "experiment_metadata": held, "payu_config": held}
        write_job_file(manager.work_dir / "release", 0, job_info)

        assert self.engine_of_added(manager) == {
            "runs": [{"run": 0, "repository": None, "commit": "1f0c3a9", "modules": None, "payu_version": "1.1.6"}]
        }

    def test_a_job_file_that_cannot_be_read_is_left_out(self, manager, caplog):
        """The runs after it are still read."""
        release = manager.work_dir / "release"
        unreadable = write_job_file(release, 0, {})
        unreadable.write_text("{ cut short")
        write_job_file(release, 1, self.job_info("1f0c3a9"))

        with caplog.at_level(logging.DEBUG, logger="access.profiling.payu_manager"):
            engine = self.engine_of_added(manager)

        assert [run["run"] for run in engine["runs"]] == [1]
        assert f"Could not read the Payu job file {unreadable}" in caplog.text

    def test_a_job_file_that_is_not_a_json_object_is_left_out(self, manager, caplog):
        release = manager.work_dir / "release"
        write_job_file(release, 0, self.job_info("1f0c3a9"))
        listed = write_job_file(release, 1, {})
        listed.write_text("[]")

        with caplog.at_level(logging.DEBUG, logger="access.profiling.payu_manager"):
            engine = self.engine_of_added(manager)

        assert [run["run"] for run in engine["runs"]] == [0]
        assert f"The Payu job file {listed} holds list, not a JSON object" in caplog.text


class TestRecordedNcpus:
    """The core count the scheduler recorded, read back from the Payu job files."""

    def test_it_reads_the_pbs_request(self, tmp_path):
        write_job_file(tmp_path, 0, pbs_job_info(416))
        assert PayuManager._recorded_ncpus(tmp_path) == 416

    def test_the_most_recent_run_is_used(self, tmp_path):
        # Numerically, not lexicographically: run 10 is the newest, not run 9.
        write_job_file(tmp_path, 9, pbs_job_info(208))
        write_job_file(tmp_path, 10, pbs_job_info(416))
        assert PayuManager._recorded_ncpus(tmp_path) == 416

    def test_an_archive_without_job_files_records_nothing(self, tmp_path, caplog):
        (tmp_path / "archive" / "output000").mkdir(parents=True)
        with caplog.at_level(logging.DEBUG, logger="access.profiling.payu_manager"):
            assert PayuManager._recorded_ncpus(tmp_path) is None
        assert f"No Payu job file found under {tmp_path / 'archive' / 'payu_jobs'}" in caplog.text

    def test_a_job_file_that_is_not_json_records_nothing(self, tmp_path):
        job_file = write_job_file(tmp_path, 0, pbs_job_info(416))
        job_file.write_text("not json at all")
        assert PayuManager._recorded_ncpus(tmp_path) is None

    def test_another_scheduler_records_nothing(self, tmp_path, caplog):
        """Only PBS reports a Resource_List, so there is nothing to read for anything else. The file is named."""
        job_info = pbs_job_info(416)
        job_info["scheduler_type"] = "slurm"
        job_file = write_job_file(tmp_path, 0, job_info)
        with caplog.at_level(logging.DEBUG, logger="access.profiling.payu_manager"):
            assert PayuManager._recorded_ncpus(tmp_path) is None
        assert f"The Payu job file {job_file} records no PBS job information" in caplog.text

    def test_a_job_file_without_job_information_records_nothing(self, tmp_path):
        # Payu writes the timings but omits the scheduler keys when the scheduler query fails.
        write_job_file(tmp_path, 0, {"timings": {"payu_total_duration_seconds": 1.0}})
        assert PayuManager._recorded_ncpus(tmp_path) is None

    def test_a_job_file_without_a_core_count_records_nothing(self, tmp_path, caplog):
        """The file is named, since parsing a study logs this for every experiment and run."""
        job_info = pbs_job_info(416)
        del job_info["scheduler_job_info"]["Jobs"]["149764665.gadi-pbs"]["Resource_List"]
        job_file = write_job_file(tmp_path, 0, job_info)
        with caplog.at_level(logging.DEBUG, logger="access.profiling.payu_manager"):
            assert PayuManager._recorded_ncpus(tmp_path) is None
        assert f"The Payu job file {job_file} has no usable Resource_List.ncpus" in caplog.text

    def test_a_job_file_naming_another_job_records_nothing(self, tmp_path):
        write_job_file(tmp_path, 0, pbs_job_info(416, job_id="different.gadi-pbs") | {"scheduler_job_id": "149764665"})
        assert PayuManager._recorded_ncpus(tmp_path) is None


class TestParseNcpus:
    """The two mechanisms together: what the scheduler recorded, else what Payu would request."""

    def test_the_record_is_preferred_over_the_configuration(self, manager, tmp_path):
        # The two agree in practice, since one is the result of submitting the other. Made to disagree here so
        # that the answer says which of them was used.
        (tmp_path / "config.yaml").write_text("ncpus: 8")
        write_job_file(tmp_path, 0, pbs_job_info(416))
        assert manager.parse_ncpus(tmp_path) == 416

    def test_the_configuration_is_used_when_nothing_was_recorded(self, manager, tmp_path):
        (tmp_path / "config.yaml").write_text("ncpus: 100\nplatform:\n  nodesize: 104\n")
        assert manager.parse_ncpus(tmp_path) == 100

    def test_layouts_filling_the_same_nodes_report_the_same_size(self, manager, tmp_path):
        """The point of counting occupied cores: these two are the same size, and must compete as one."""

        def experiment(name: str, cores: tuple[int, int, int]) -> Path:
            path = tmp_path / name
            path.mkdir()
            submodels = "".join(f"  - ncpus: {n}\n" for n in cores)
            (path / "config.yaml").write_text(f"platform:\n  nodesize: 104\nsubmodels:\n{submodels}")
            return path

        # 416 cores of work and 402 cores of work, both spread over the same four whole nodes.
        full = experiment("full", (208, 196, 12))
        wasteful = experiment("wasteful", (200, 190, 12))

        assert manager.parse_ncpus(full) == manager.parse_ncpus(wasteful) == 416


class TestArchivedNcpus:
    """What an archived experiment reports, read back from its tarball by a session that never saw it run."""

    @staticmethod
    def _experiment(work_dir: Path, scratch: Path, name: str, used_cores: int, recorded: bool) -> ProfilingExperiment:
        """A finished experiment asking for one 104 core node, of which its submodels use used_cores."""

        path = work_dir / name
        path.mkdir(parents=True)
        # Payu keeps the archive outside the control directory, and links to it.
        archive = scratch / name
        (archive / "output000").mkdir(parents=True)
        (path / "archive").symlink_to(archive)
        (path / "config.yaml").write_text(
            f"ncpureq: 104\nplatform:\n  nodesize: 104\nsubmodels:\n  - ncpus: {used_cores - 2}\n  - ncpus: 2\n"
        )
        if recorded:
            write_job_file(path, 0, {**pbs_job_info(104), "payu_run_status": 0})

        experiment = ProfilingExperiment(path)
        experiment.status = ProfilingExperimentStatus.DONE
        return experiment

    @pytest.mark.parametrize("recorded", [True, False], ids=["job-file", "configuration"])
    def test_layouts_of_one_node_report_the_whole_node(self, tmp_path, recorded):
        work_dir, archive_dir = tmp_path / "work", tmp_path / "archive"
        manager = PayuManager(work_dir, archive_dir, MockPayuConfiguration())
        manager.experiments = {
            name: self._experiment(work_dir, tmp_path / "scratch", name, used_cores, recorded)
            for name, used_cores in (("full", 104), ("idle", 100))
        }
        manager.archive_experiments()

        rediscovered = PayuManager(work_dir, archive_dir, MockPayuConfiguration())
        assert rediscovered.experiments.keys() == {"full", "idle"}
        assert all(exp.status == ProfilingExperimentStatus.ARCHIVED for exp in rediscovered.experiments.values())
        # Archiving worked the counts out, the runs being over, and each archive's record carries its own.
        assert {name: exp.ncpus for name, exp in rediscovered.experiments.items()} == {"full": 104, "idle": 104}


class TestLogsOfRunsOfOtherSizes:
    """The PEs a log names are checked against the CPUs of the experiment, the request of its latest run, only where the
    job file of every run records that request. An experiment added from existing runs may have run earlier ones in
    larger jobs, whose correct logs name PEs beyond it."""

    @staticmethod
    def parse(tmp_path, runs):
        """Adds an experiment whose config.yaml asks for 240 CPUs, from runs given as the job file of each, or None for
        none, and the PE its log names, and parses it."""
        path = tmp_path / "work" / "production"
        path.mkdir(parents=True)
        (path / "config.yaml").write_text("ncpus: 240\n")
        for run, (job_info, pe) in enumerate(runs):
            output = path / "archive" / f"output{run:03d}"
            output.mkdir(parents=True)
            (output / "timers.log").write_text(str(pe))
            if job_info is not None:
                write_job_file(path, run, {**job_info, "payu_run_status": 0})
        parser = mock.Mock(spec=ProfilingParser)
        parser.metrics = [pemax]
        parser.parse.side_effect = lambda log: {"region": ["Region 1"], pemax: [int(log.read_text())]}
        manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())
        manager.add_experiment_from_directory("production", "production")

        with mock.patch.object(
            MockPayuConfiguration,
            "component_logs",
            lambda self, output_dir: {"timers": ProfilingLog(output_dir / "timers.log", parser)},
        ):
            return manager.parse_profiling_data()

    def test_a_log_of_an_earlier_larger_run_is_kept(self, tmp_path):
        """Run 0 was a job of 384 CPUs, and its log names PE 300, beyond the 240 of run 1."""
        results = self.parse(tmp_path, [(pbs_job_info(384), 300), (pbs_job_info(240), 200)])

        assert results.experiments["production"].ncpus == 240, "the request of the latest run, which the study charges"
        assert results.experiments["production"].data["timers"][pemax].pint.magnitude.flatten().tolist() == [300, 200]

    @pytest.mark.parametrize(
        "runs",
        [
            [(None, 300), (pbs_job_info(240), 200)],
            [({"timings": {"payu_total_duration_seconds": 1.0}}, 300)],
        ],
        ids=["no-job-file", "no-request-recorded"],
    )
    def test_a_run_of_no_recorded_size_leaves_the_logs_unchecked(self, tmp_path, runs):
        """It may have been a larger job than the 240 CPUs the experiment is read to have, from the latest job file or
        from config.yaml."""
        results = self.parse(tmp_path, runs)

        assert results.experiments["production"].ncpus == 240
        assert 300 in results.experiments["production"].data["timers"][pemax].pint.magnitude.flatten().tolist()

    @pytest.mark.parametrize("runs", [[300], [100, 300]], ids=["one-run", "two-runs"])
    def test_a_log_naming_a_pe_beyond_runs_of_one_size_is_refused(self, tmp_path, runs):
        """As the runs of a generated experiment are, all running its one layout."""
        with pytest.raises(ValueError, match=r"read a maximum PE that is not one of the 240 CPUs of its job"):
            self.parse(tmp_path, [(pbs_job_info(240), pe) for pe in runs])


def test_select_layouts(manager):
    """Test the select_layouts method of PayuManager."""
    layouts = manager.select_layouts(4, allocations=MOCK_ALLOCATIONS)
    assert len(layouts) == 4
    assert all(layout.idle_cores == 0 for layout in layouts)
    assert all(layout.n_cores == 4 for layout in layouts)

    # Sorted by increasing number of idle cores
    assert [layout.idle_cores for layout in layouts] == sorted(layout.idle_cores for layout in layouts)

    # Enumeration is bounded, and the caller is told about it
    assert len(manager.select_layouts(4, allocations=MOCK_ALLOCATIONS, max_layouts=2)) == 2

    # An allocation that does not fit the budget yields nothing
    too_big = RootAllocation(subcomponents={"atm": FixedAllocation(100), "ocn": FixedAllocation(100)})
    assert manager.select_layouts(4, allocations=too_big) == []


@pytest.mark.parametrize("max_layouts", [2, 4], ids=["fewer", "as-many"])
def test_select_layouts_warns_only_where_it_leaves_layouts_out(manager, caplog, max_layouts):
    """The 4 layouts there are, bounded below that number, leave some out, which the caller is told. Bounded at
    exactly that number, they leave none out."""
    with caplog.at_level(logging.WARNING):
        layouts = manager.select_layouts(4, allocations=MOCK_ALLOCATIONS, max_layouts=max_layouts)

    assert len(layouts) == max_layouts
    warning = f"More than {max_layouts} layouts found for 4 cores. Only the first {max_layouts} enumerated will be used"
    assert (warning in caplog.text) is (max_layouts < 4)


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments(mock_experiment_generator, manager):
    """Test planning and generating a scaling study with PayuManager."""

    manager.control_options = {"some": "option"}
    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[1.0],
            cores_per_node=4,
            walltime=2.0,  # hrs
            allocations=MOCK_ALLOCATIONS,
        )
    )

    mock_experiment_generator.assert_called_once()
    config = mock_experiment_generator.call_args[0][0]
    assert config["model_type"] == "mock-payu-model"
    assert config["repository_url"] == "https://example.com/repo"
    assert config["start_point"] == "commit"
    assert config["test_path"] == str(manager.work_dir)
    assert config["repository_directory"] == "config"
    assert config["control_branch_name"] == "ctrl"
    assert config["Control_Experiment"] == {
        "some": "option",
        "config.yaml": {"laboratory": str(manager.laboratory), "experiment": "ctrl"},
    }

    # One perturbation experiment per layout, numbered sequentially
    perturbations = config["Perturbation_Experiment"]
    assert list(perturbations) == ["Experiment_1", "Experiment_2", "Experiment_3", "Experiment_4"]

    # Every experiment carries its branch, its walltime and the model's configuration changes
    branches = []
    for block in perturbations.values():
        assert len(block["branches"]) == 1
        branches.append(block["branches"][0])
        assert block["config.yaml"]["walltime"] == "2:00:00"
        assert block["config.yaml"]["submodels"] == [[{"ncpus": 2}, {"ncpus": 2}]]
        # Payu names the laboratory's work and archive sub-directories after this. Left to work the name
        # out itself it would give every experiment the control directory's name, which is the same string
        # for all of them, and the runs would share one directory.
        assert block["config.yaml"]["experiment"] == block["branches"][0]

    # Each branch is distinct and registered as a new experiment
    assert len(set(branches)) == len(branches)
    experiment_names = [block["config.yaml"]["experiment"] for block in perturbations.values()]
    assert len(set(experiment_names)) == len(experiment_names), "so no two runs share a work or archive dir"
    for branch in branches:
        assert isinstance(manager.experiments[branch], ProfilingExperiment)
        assert manager.experiments[branch].path == manager.work_dir / branch / "config"


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_for_a_model_changing_nothing_in_config_yaml(mock_experiment_generator, manager):
    """Not every model has something of its own to change there, but the walltime and the name still go in."""

    # A fresh dictionary per layout, since the changes of one experiment are not those of another.
    with mock.patch.object(
        manager.application, "config_changes", side_effect=lambda layout: {"MOM_input": {"DT": 1800.0}}
    ):
        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0],
                cores_per_node=4,
                walltime=2.0,  # hrs
                allocations=MOCK_ALLOCATIONS,
            )
        )

    perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
    assert perturbations
    for block in perturbations.values():
        assert block["MOM_input"] == {"DT": 1800.0}
        assert block["config.yaml"] == {"walltime": "2:00:00", "experiment": block["branches"][0]}


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_callables(mock_experiment_generator, manager):
    """Test that planning a scaling study evaluates its callable arguments with the number of nodes."""

    walltime = mock.MagicMock(return_value=1.5)
    allocations = mock.MagicMock(return_value=MOCK_ALLOCATIONS)

    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[1.0], cores_per_node=4, walltime=walltime, allocations=allocations
        )
    )

    walltime.assert_called_once_with(1.0)
    allocations.assert_called_once_with(1.0)
    config = mock_experiment_generator.call_args[0][0]
    assert config["Perturbation_Experiment"]["Experiment_1"]["config.yaml"]["walltime"] == "1:30:00"


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_attaches_the_layout(mock_experiment_generator, manager):
    """An experiment keeps the layout it was generated from, so nothing has to read it back later."""

    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
        )
    )

    layouts = {branch: exp.layout for branch, exp in manager.experiments.items()}
    assert all(layout is not None for layout in layouts.values())
    # Every branch is a distinct layout, and is numbered rather than named after it.
    assert sorted(layouts) == ["exp-0001", "exp-0002", "exp-0003", "exp-0004"]
    assert len({manager.application.layout_key(layout) for layout in layouts.values()}) == 4
    for layout in layouts.values():
        assert layout.n_cores == 4


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_duplicates(mock_experiment_generator, manager):
    """Test that planning a scaling study skips layouts whose experiment already exists."""

    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
        )
    )
    assert len(manager.experiments) == 4
    mock_experiment_generator.reset_mock()

    # The same layouts are found again, so there is nothing left to generate
    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
        )
    )
    assert len(manager.experiments) == 4
    mock_experiment_generator.assert_not_called()


class TestRegenerateFailed:
    """Generating an experiment again after its run failed, so that a correction reaches its branch."""

    @staticmethod
    def _generate(manager, walltime=2.0, **kwargs) -> None:
        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0], cores_per_node=4, walltime=walltime, allocations=MOCK_ALLOCATIONS, **kwargs
            )
        )

    @staticmethod
    def _fail(manager, branch: str) -> None:
        """Marks one experiment failed. It stays the experiment it was, which its layout is what identifies."""

        manager.experiments[branch].status = ProfilingExperimentStatus.FAILED

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_failed_experiment_is_generated_again(self, mock_experiment_generator, manager):
        self._generate(manager)
        branch = sorted(manager.experiments)[0]
        self._fail(manager, branch)
        mock_experiment_generator.reset_mock()

        self._generate(manager, regenerate_failed=True)

        perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
        assert [block["branches"] for block in perturbations.values()] == [[branch]]

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_it_carries_the_arguments_of_this_call(self, mock_experiment_generator, manager):
        """The point of regenerating: the block is worked out afresh, so a correction is what lands."""

        self._generate(manager, walltime=2.0)
        branch = sorted(manager.experiments)[0]
        self._fail(manager, branch)

        self._generate(manager, walltime=3.5, regenerate_failed=True)

        (block,) = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"].values()
        assert block["config.yaml"]["walltime"] == "3:30:00"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_it_is_not_generated_again_without_being_asked(self, mock_experiment_generator, manager):
        self._generate(manager)
        self._fail(manager, sorted(manager.experiments)[0])
        mock_experiment_generator.reset_mock()

        self._generate(manager)

        mock_experiment_generator.assert_not_called()

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    @pytest.mark.parametrize(
        "status",
        [ProfilingExperimentStatus.NEW, ProfilingExperimentStatus.RUNNING, ProfilingExperimentStatus.DONE],
    )
    def test_only_a_failed_experiment_is_generated_again(self, mock_experiment_generator, manager, status):
        """A running one would have its branch rewritten under a live job, a finished one under its results."""

        self._generate(manager)
        branch = sorted(manager.experiments)[0]
        manager.experiments[branch].status = status
        mock_experiment_generator.reset_mock()

        self._generate(manager, regenerate_failed=True)

        mock_experiment_generator.assert_not_called()

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_it_keeps_the_experiment_it_already_held(self, mock_experiment_generator, manager):
        """Status included: the record of the failed run is still on disk, so a reset would not survive."""

        self._generate(manager)
        branch = sorted(manager.experiments)[0]
        self._fail(manager, branch)
        failed = manager.experiments[branch]

        self._generate(manager, regenerate_failed=True)

        assert manager.experiments[branch] is failed
        assert failed.status == ProfilingExperimentStatus.FAILED
        assert len(manager.experiments) == 4

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_it_is_generated_once_across_node_counts(self, mock_experiment_generator, manager):
        """The same layout is regularly valid at two sizes, and regenerating it twice would be a double edit."""

        self._generate(manager)
        branch = sorted(manager.experiments)[0]
        self._fail(manager, branch)
        mock_experiment_generator.reset_mock()

        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0, 1.0],
                cores_per_node=4,
                walltime=2.0,
                allocations=MOCK_ALLOCATIONS,
                regenerate_failed=True,
            )
        )

        perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
        assert [block["branches"] for block in perturbations.values()] == [[branch]]

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_regenerated_experiment_survives_a_failed_generation(self, mock_experiment_generator, manager, caplog):
        """It was already held, so there is nothing to withhold - only how far the generator got is unknown."""

        self._generate(manager)
        branch = sorted(manager.experiments)[0]
        self._fail(manager, branch)
        mock_experiment_generator.return_value.run.side_effect = RuntimeError("generation failed")

        with caplog.at_level(logging.WARNING), pytest.raises(RuntimeError, match="generation failed"):
            self._generate(manager, regenerate_failed=True)

        assert branch in manager.experiments
        assert branch in caplog.text


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_duplicates_across_node_counts(mock_experiment_generator, manager):
    """Test that a layout valid at two different node counts only generates one experiment.

    A layout does not have to grow with the budget, only to stay within whatever waste the component tree
    tolerates, so the same one can be found at two sizes. The branch name is what says they are the same
    experiment, since it records the process grids and not the number of nodes asked for.
    """

    # The allocation is stated in cores rather than fractions, so both budgets admit the same four-core
    # layouts; the larger one simply leaves two of its six cores idle.
    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[1.0, 1.5], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
        )
    )

    assert len(manager.experiments) == 4
    assert len(mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]) == 4


class TestTheSizesOfAScalingPlan:
    """The number of cores each size of a scaling plan comes to, and the layouts two sizes share."""

    def test_a_fraction_of_a_node_is_its_whole_number_of_cores(self, manager):
        # 60/104 x 104 comes to 59.99999999999999 in floating point, which truncating made 59 cores.
        plan = manager.plan_scaling_experiments(
            num_nodes_list=[60 / 104], cores_per_node=104, walltime=2.0, allocations=MOCK_ALLOCATIONS
        )

        assert plan.table["cores"].tolist() == [60] * 4
        assert [experiment.layout.n_cores for experiment in plan.experiments] == [60] * 4

    def test_a_fraction_of_a_node_making_no_whole_number_of_cores_is_refused(self, manager, caplog):
        with (
            caplog.at_level(logging.INFO),
            pytest.raises(ValueError, match=r"0\.577 nodes of 104 cores are 60\.00\d* cores, which is not a whole"),
        ):
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0, 0.577], cores_per_node=104, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )
        # Refused before any search, that of the first size included.
        assert "layouts for" not in caplog.text
        # Less than a core is refused too, with no layout search for zero cores.
        with pytest.raises(ValueError, match=r"0\.104.* cores, which is not a whole .* such as 1/104"):
            manager.plan_scaling_experiments(
                num_nodes_list=[0.001], cores_per_node=104, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )

    def test_the_layouts_a_size_shares_with_an_earlier_one_are_said(self, manager, caplog):
        """The four layouts of 4 cores fit 6 too, and are planned once, which the plan alone does not show."""
        with caplog.at_level(logging.WARNING):
            plan = manager.plan_scaling_experiments(
                num_nodes_list=[1.0, 1.5], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )

        assert plan.table["cores"].tolist() == [4] * 4
        assert "4 of the 4 layouts found for 1.5 nodes (6 cores) were already planned for 1.0 nodes" in caplog.text

    def test_the_layouts_a_size_does_not_share_with_an_earlier_one_are_planned_for_it(self, manager):
        """Those it shares are passed over, and those after them are still planned.

        An ocean of one or two cores beside an atmosphere of two finds the four layouts of 4 cores at 6 cores, with
        two cores idle, and then two of its own, with three idle.
        """
        plan = manager.plan_scaling_experiments(
            num_nodes_list=[1.0, 1.5],
            cores_per_node=4,
            walltime=2.0,
            allocations=lambda nodes: (
                MOCK_ALLOCATIONS
                if nodes == 1.0
                else RootAllocation(
                    subcomponents={"atm": FixedAllocation(2), "ocn": FreeAllocation(min_cores=1, max_cores=2)}
                )
            ),
        )

        assert plan.table["cores"].tolist() == [4] * 4 + [6] * 2
        assert plan.table["layout"].tolist()[4:] == ["mock_atm_1x2_ocn_1x1", "mock_atm_2x1_ocn_1x1"]

    def test_a_size_with_no_layout_is_passed_over_and_the_next_planned(self, manager, caplog):
        """Two cores cannot hold the four the allocations fix, so only the size after it has experiments."""
        with caplog.at_level(logging.WARNING):
            plan = manager.plan_scaling_experiments(
                num_nodes_list=[0.5, 1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )

        assert plan.table["cores"].tolist() == [4] * 4
        assert "No layouts found for 0.5 nodes (2 cores)" in caplog.text

    def test_a_size_sharing_no_layout_with_an_earlier_one_says_nothing(self, manager, caplog):
        with caplog.at_level(logging.WARNING):
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0, 2.0],
                cores_per_node=4,
                walltime=2.0,
                allocations=lambda nodes: RootAllocation(
                    subcomponents={"atm": FixedAllocation(int(2 * nodes)), "ocn": FixedAllocation(int(2 * nodes))}
                ),
            )

        assert "already planned" not in caplog.text

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_layout_the_study_holds_is_not_said_to_be_planned_for_a_size(
        self, mock_experiment_generator, manager, caplog
    ):
        """The four layouts held from a plan of 6 cores are found for 4 cores first, but are 6-core jobs.

        Counting them as planned for 4 cores would say that 6 cores repeats a size which has no experiment.
        """
        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.5], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )
        )
        assert [experiment.layout.n_cores for experiment in manager.experiments.values()] == [6] * 4

        with caplog.at_level(logging.WARNING):
            plan = manager.plan_scaling_experiments(
                num_nodes_list=[1.0, 1.5], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )

        assert plan.experiments == ()
        assert plan.held == tuple(manager.experiments)
        assert "already planned" not in caplog.text


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_registers_nothing_when_generation_fails(
    mock_experiment_generator, manager, caplog
):
    """Test that a failed generation leaves the manager holding no experiments.

    An experiment this manager holds is one that can be run, archived and deleted, so registering one whose
    branch was never created would have run_experiments() submit it and parse_profiling_data() go looking for
    a directory that is not there.
    """

    mock_experiment_generator.return_value.run.side_effect = RuntimeError("the generator gave up")

    with caplog.at_level(logging.WARNING), pytest.raises(RuntimeError, match="the generator gave up"):
        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )
        )

    assert manager.experiments == {}

    # The whole configuration was built and handed over, so the emptiness is the deferred registration rather
    # than a layout search that found nothing to generate.
    assert len(mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]) == 4

    assert len(caplog.records) == 1
    assert caplog.records[0].levelname == "WARNING"


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_registers_nothing_when_a_later_node_count_is_invalid(
    mock_experiment_generator, manager
):
    """Test that a bad node count late in the list generates nothing at all.

    The sizes are all checked before the first layout search, so the node counts before it are not generated
    and then abandoned.
    """

    with pytest.raises(ValueError, match="Number of nodes must be > 0"):
        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0, -1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )
        )

    assert manager.experiments == {}
    mock_experiment_generator.assert_not_called()


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_retries_after_a_failed_generation(mock_experiment_generator, manager):
    """Test that the experiments of a failed generation are offered to the generator again.

    Nothing was registered, so the duplicate check has no reason to skip them. That is what makes a generation
    that failed for a fixable reason recoverable by calling the method a second time.
    """

    mock_experiment_generator.return_value.run.side_effect = RuntimeError("the generator gave up")
    with pytest.raises(RuntimeError):
        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )
        )

    mock_experiment_generator.return_value.run.side_effect = None
    mock_experiment_generator.reset_mock()

    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
        )
    )

    perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
    assert len(perturbations) == 4
    assert len(manager.experiments) == 4
    for block in perturbations.values():
        branch = block["branches"][0]
        assert manager.experiments[branch].path == manager.work_dir / branch / "config"


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_registers_only_after_generation(mock_experiment_generator, manager):
    """Test that nothing is registered while the generator is still working."""

    seen = {}

    def record_what_the_manager_holds():
        seen["experiments"] = dict(manager.experiments)

    mock_experiment_generator.return_value.run.side_effect = record_what_the_manager_holds

    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
        )
    )

    assert seen["experiments"] == {}, "the experiments are registered only once the generator has returned"
    assert len(manager.experiments) == 4


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_no_layouts(mock_experiment_generator, manager):
    """Test that a scaling study generates nothing when no layout can be found."""

    too_big = RootAllocation(subcomponents={"atm": FixedAllocation(100), "ocn": FixedAllocation(100)})

    manager.generate(
        manager.plan_scaling_experiments(num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=too_big)
    )

    assert manager.experiments == {}
    mock_experiment_generator.assert_not_called()


@mock.patch("access.profiling.payu_manager.ExperimentGenerator")
def test_generate_scaling_experiments_fractional_nodes(mock_experiment_generator, manager):
    """Test that a fractional node count reaches the layout search as its whole number of cores."""

    # Half of an 8 core node is the same 4 core budget as a whole 4 core one
    manager.generate(
        manager.plan_scaling_experiments(
            num_nodes_list=[0.5], cores_per_node=8, walltime=2.0, allocations=MOCK_ALLOCATIONS
        )
    )

    config = mock_experiment_generator.call_args[0][0]
    assert len(config["Perturbation_Experiment"]) == 4


def test_generate_scaling_experiments_invalid_inputs(manager):
    """Test that planning a scaling study rejects node counts and node sizes it cannot use."""

    for cores_per_node in (0, -4, 4.0):
        with pytest.raises(
            ValueError, match=f"Cores per node must be a positive integer. Got {cores_per_node} instead"
        ):
            manager.generate(
                manager.plan_scaling_experiments(
                    num_nodes_list=[1.0], cores_per_node=cores_per_node, walltime=2.0, allocations=MOCK_ALLOCATIONS
                )
            )

    for num_nodes in (0.0, -1.0):
        with pytest.raises(ValueError, match=f"Number of nodes must be > 0. Got {num_nodes} instead"):
            manager.generate(
                manager.plan_scaling_experiments(
                    num_nodes_list=[num_nodes], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
                )
            )


def _experiment(path: Path, status: ProfilingExperimentStatus) -> ProfilingExperiment:
    """A real experiment at a path that does not exist, so parse_status reports nothing about it."""

    experiment = ProfilingExperiment(path=path)
    experiment.status = status
    return experiment


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_run_experiments_skips_one_already_run_in_an_earlier_session(mock_experiment_runner, manager, tmp_path):
    """Test that an experiment only new because the session restarted is not submitted again.

    Its status says NEW, because a status does not outlive the session, but Payu's record of the run says it
    finished. Submitting it again would be pointless work on something already done.
    """

    write_job_file(tmp_path, 0, {"stage": "archive", "payu_run_status": 0})
    with mock.patch.dict(manager.experiments, {"branch1": _experiment(tmp_path, ProfilingExperimentStatus.NEW)}):
        manager.run_experiments()

        assert manager.experiments["branch1"].status == ProfilingExperimentStatus.DONE
        mock_experiment_runner.assert_not_called()


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_run_experiments(mock_experiment_runner, manager):
    """Test the run_experiments method of PayuManager."""

    with mock.patch.dict(
        manager.experiments,
        {
            "branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.NEW),
            "branch2": _experiment(manager.work_dir / "branch2", ProfilingExperimentStatus.NEW),
            "branch3": _experiment(manager.work_dir / "branch3", ProfilingExperimentStatus.DONE),
        },
    ):
        manager.run_experiments()
        expected_call = {
            "test_path": manager.work_dir,
            "repository_directory": "config",
            "running_branches": ["branch1", "branch2"],
            "nruns": [1, 1],
            "startfrom_restart": ["cold", "cold"],
        }
        mock_experiment_runner.assert_called_once_with(expected_call)

    # Rerun again with no NEW experiments
    with mock.patch.dict(
        manager.experiments,
        {
            "branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.DONE),
            "branch2": _experiment(manager.work_dir / "branch2", ProfilingExperimentStatus.DONE),
            "branch3": _experiment(manager.work_dir / "branch3", ProfilingExperimentStatus.RUNNING),
        },
    ):
        mock_experiment_runner.reset_mock()
        manager.run_experiments()
        mock_experiment_runner.assert_not_called()


class TestTheCloneDirectory:
    """Each experiment is cloned into `<work_dir>/<name>/<directory>`, and the runner takes one directory per call."""

    CLONE = GitControlSource("https://example.com/repo", "commit", directory="ctrl-clone")

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_generation_clones_into_the_control_s_directory(self, mock_experiment_generator, manager):
        manager.control = self.CLONE

        manager.generate(manager.plan_experiments([ConfigurationChoice()]))

        assert mock_experiment_generator.call_args[0][0]["repository_directory"] == "ctrl-clone"
        assert manager.experiments["exp-0001"].path == manager.work_dir / "exp-0001" / "ctrl-clone"

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_running_with_a_control_names_the_control_s_directory(self, mock_experiment_runner, manager):
        manager.control = self.CLONE
        experiment = _experiment(manager.work_dir / "x", ProfilingExperimentStatus.NEW)
        with mock.patch.dict(manager.experiments, {"exp-0001": experiment}):
            manager.run_experiments()

        assert mock_experiment_runner.call_args[0][0]["repository_directory"] == "ctrl-clone"

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_running_without_a_control_reads_the_directory_from_the_records(self, mock_experiment_runner, tmp_path):
        """A study can clone its control under any name, so a manager without one does not assume `config`."""
        manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())
        experiments = {
            name: _experiment(manager.work_dir / name / "ctrl-clone", ProfilingExperimentStatus.NEW)
            for name in ("exp-0001", "exp-0002")
        }
        with mock.patch.dict(manager.experiments, experiments):
            manager.run_experiments()

        assert mock_experiment_runner.call_args[0][0]["repository_directory"] == "ctrl-clone"
        assert mock_experiment_runner.call_args[0][0]["running_branches"] == ["exp-0001", "exp-0002"]

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_running_without_a_control_refuses_experiments_in_other_directories(
        self, mock_experiment_runner, mock_run, tmp_path
    ):
        """The runner would run one of them from where it is not, so nothing is swept or submitted."""
        manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())
        failed = manager.work_dir / "exp-0001" / "ctrl-clone"
        (failed / "archive" / "output000").mkdir(parents=True)
        experiments = {
            "exp-0001": _experiment(failed, ProfilingExperimentStatus.FAILED),
            "exp-0002": _experiment(manager.work_dir / "exp-0002" / "config", ProfilingExperimentStatus.NEW),
            "exp-0003": _experiment(tmp_path / "elsewhere" / "ctrl-clone", ProfilingExperimentStatus.NEW),
        }
        with mock.patch.dict(manager.experiments, experiments):
            with pytest.raises(
                ValueError,
                match=r"Experiments \['exp-0002', 'exp-0003'\] are not where experiment-runner would run the "
                r"experiments of this call from, '.*/work/<name>/ctrl-clone', so nothing was submitted",
            ):
                manager.run_experiments(retry_failed=True)

            assert [exp.status for exp in manager.experiments.values()] == [
                ProfilingExperimentStatus.FAILED,
                ProfilingExperimentStatus.NEW,
                ProfilingExperimentStatus.NEW,
            ]
        mock_run.assert_not_called()
        mock_experiment_runner.assert_not_called()

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_running_without_a_control_reads_the_directory_from_a_generated_experiment(
        self, mock_experiment_runner, mock_run, tmp_path
    ):
        """An added experiment can be anywhere, so it is the one named, even where it comes first."""
        manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())
        experiments = {
            "a-added": _experiment(manager.work_dir / "a-added" / "config", ProfilingExperimentStatus.FAILED),
            "exp-0001": _experiment(manager.work_dir / "exp-0001" / "ctrl-clone", ProfilingExperimentStatus.NEW),
        }
        experiments["exp-0001"].changes = {}
        with (
            mock.patch.dict(manager.experiments, experiments),
            pytest.raises(
                ValueError,
                match=r"Experiments \['a-added'\] are not where experiment-runner would run the experiments of this "
                r"call from, '.*/work/<name>/ctrl-clone'",
            ),
        ):
            manager.run_experiments(retry_failed=True)
        mock_run.assert_not_called()
        mock_experiment_runner.assert_not_called()


class TestRunOptions:
    """How many runs each experiment has, and what it starts from, are arguments of the call that runs it."""

    @staticmethod
    def experiments(work_dir):
        return {
            "branch1": _experiment(work_dir / "branch1", ProfilingExperimentStatus.NEW),
            "branch2": _experiment(work_dir / "branch2", ProfilingExperimentStatus.DONE),
        }

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_they_reach_the_runner_for_every_experiment_submitted(self, mock_experiment_runner, manager):
        with mock.patch.dict(manager.experiments, self.experiments(manager.work_dir)):
            manager.run_experiments(nruns=3, startfrom_restart="branch2/restart000")

        config = mock_experiment_runner.call_args[0][0]
        assert (config["nruns"], config["startfrom_restart"]) == ([3], ["branch2/restart000"])

    @pytest.mark.parametrize("nruns", [-1, 0])
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_fewer_than_one_run_submits_nothing(self, mock_experiment_runner, manager, nruns):
        """The runner starts no run for 0, and the experiments would be called running all the same."""
        with (
            mock.patch.dict(manager.experiments, self.experiments(manager.work_dir)),
            pytest.raises(ValueError, match="at least 1"),
        ):
            manager.run_experiments(nruns=nruns)

        mock_experiment_runner.assert_not_called()
        assert manager.experiments == {}

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_every_experiment_is_returned_with_what_became_of_it(self, mock_experiment_runner, manager):
        """As status() shows them, so that the cell that runs them says what it did, and why it left the others."""
        experiments = {
            **self.experiments(manager.work_dir),
            "branch3": _experiment(manager.work_dir / "branch3", ProfilingExperimentStatus.RUNNING),
            "branch4": _experiment(manager.work_dir / "branch4", ProfilingExperimentStatus.FAILED),
            "branch5": _experiment(manager.work_dir / "branch5", ProfilingExperimentStatus.ARCHIVED),
        }
        with mock.patch.dict(manager.experiments, experiments):
            submitted = manager.run_experiments()

            assert submitted["outcome"].to_dict() == {
                "branch1": "submitted",
                "branch2": "skipped: already run",
                "branch3": "skipped: still running",
                "branch4": "skipped: its run failed (retry_failed=False)",
                "branch5": "skipped: already archived",
            }
            assert list(submitted.columns) == ["outcome", "status", "ncpus", "layout"]
            assert submitted.loc["branch1", "status"] == "RUNNING"
            again = manager.run_experiments()
            assert again.loc["branch1", "outcome"] == "skipped: still running", "nothing is left to submit"
            assert len(again) == 5


class TestRetryFailed:
    """Running an experiment again after its run failed."""

    @staticmethod
    def _archived(tmp_path: Path, branch: str, outputs: int = 0) -> ProfilingExperiment:
        """A failed experiment on disk, with as many archived output directories as asked for."""

        path = tmp_path / branch
        for run in range(outputs):
            (path / "archive" / f"output{run:03d}").mkdir(parents=True)
        path.mkdir(parents=True, exist_ok=True)
        return _experiment(path, ProfilingExperimentStatus.FAILED)

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_a_failed_experiment_is_submitted_when_asked(self, mock_experiment_runner, manager):
        experiments = {
            "branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.FAILED),
            "branch2": _experiment(manager.work_dir / "branch2", ProfilingExperimentStatus.NEW),
            "branch3": _experiment(manager.work_dir / "branch3", ProfilingExperimentStatus.DONE),
        }
        with mock.patch.dict(manager.experiments, experiments):
            manager.run_experiments(retry_failed=True)

        assert mock_experiment_runner.call_args[0][0]["running_branches"] == ["branch1", "branch2"]

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_it_is_not_submitted_without_being_asked(self, mock_experiment_runner, manager):
        experiments = {"branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.FAILED)}
        with mock.patch.dict(manager.experiments, experiments):
            manager.run_experiments()

        mock_experiment_runner.assert_not_called()

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_a_retried_experiment_is_marked_running(self, mock_experiment_runner, manager):
        experiments = {"branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.FAILED)}
        with mock.patch.dict(manager.experiments, experiments):
            manager.run_experiments(retry_failed=True)
            assert experiments["branch1"].status == ProfilingExperimentStatus.RUNNING

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_one_that_archived_output_is_swept_first(self, mock_experiment_runner, mock_run, manager, tmp_path):
        """The runner counts what is archived against the runs wanted, so it would submit nothing."""

        experiments = {"branch1": self._archived(tmp_path, "branch1", outputs=1)}
        with mock.patch.dict(manager.experiments, experiments):
            manager.run_experiments(retry_failed=True)

        mock_run.assert_called_once_with(
            ["payu", "sweep", "--hard"],
            cwd=tmp_path / "branch1",
            check=True,
            capture_output=True,
            text=True,
        )
        mock_experiment_runner.assert_called_once()

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_one_that_archived_nothing_is_left_alone(self, mock_experiment_runner, mock_run, manager, tmp_path):
        """There is nothing for the runner to count, so it submits the experiment as it stands."""

        experiments = {"branch1": self._archived(tmp_path, "branch1", outputs=0)}
        with mock.patch.dict(manager.experiments, experiments):
            manager.run_experiments(retry_failed=True)

        mock_run.assert_not_called()
        assert mock_experiment_runner.call_args[0][0]["running_branches"] == ["branch1"]

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_a_new_experiment_is_never_swept(self, mock_experiment_runner, mock_run, manager, tmp_path):
        """Whatever is archived beside it belongs to something else; it has not run."""

        path = tmp_path / "branch1"
        (path / "archive" / "output000").mkdir(parents=True)
        experiments = {"branch1": _experiment(path, ProfilingExperimentStatus.NEW)}
        with mock.patch.dict(manager.experiments, experiments):
            manager.run_experiments(retry_failed=True)

        mock_run.assert_not_called()

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_an_archive_with_entries_the_runner_counts_as_runs_is_refused(
        self, mock_experiment_runner, mock_run, manager, tmp_path
    ):
        """experiment-runner counts every entry named `output` and three digits as a run done. A failed experiment
        that archived output is swept first, which would delete such entries, such as a copy named output000-old, with
        the rest of its archive. Nothing is swept or submitted, not even another experiment."""
        failed = self._archived(tmp_path, "branch1", outputs=1)
        (failed.path / "archive" / "output000-old").mkdir()
        (failed.path / "archive" / "output001.tar").touch()
        (failed.path / "archive" / "output_old").mkdir()  # which the runner does not count
        new = _experiment(tmp_path / "branch2", ProfilingExperimentStatus.NEW)
        with mock.patch.dict(manager.experiments, {"branch1": failed, "branch2": new}):
            with pytest.raises(
                ValueError, match=re.escape("{'branch1': ['output000-old', 'output001.tar']}. It would submit fewer")
            ) as refusal:
                manager.run_experiments(retry_failed=True)
            assert (failed.status, new.status) == (ProfilingExperimentStatus.FAILED, ProfilingExperimentStatus.NEW)

        assert "which would delete these entries with the rest of its archive" in str(refusal.value)
        mock_run.assert_not_called()
        mock_experiment_runner.assert_not_called()

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_a_new_experiment_with_an_entry_the_runner_counts_as_a_run_is_refused(
        self, mock_experiment_runner, mock_run, manager, tmp_path
    ):
        """Where the runner's count matters: nothing sweeps a new experiment first, so the runner would count the copy
        as its one run and submit nothing."""
        new = _experiment(tmp_path / "branch1", ProfilingExperimentStatus.NEW)
        (new.path / "archive" / "output000-old").mkdir(parents=True)
        with mock.patch.dict(manager.experiments, {"branch1": new}):
            with pytest.raises(ValueError, match=re.escape("{'branch1': ['output000-old']}")):
                manager.run_experiments()
            assert new.status == ProfilingExperimentStatus.NEW

        mock_run.assert_not_called()
        mock_experiment_runner.assert_not_called()

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_the_output_directory_of_run_1000_is_payus(self, mock_experiment_runner, mock_run, manager, tmp_path):
        """Payu numbers an output directory in three digits or more, so it names that of run 1000 output1000, which the
        runner counts as the run it is. The experiment is swept and submitted, not refused."""
        failed = self._archived(tmp_path, "branch1")
        for run in (999, 1000):
            (failed.path / "archive" / f"output{run}").mkdir(parents=True)
        with mock.patch.dict(manager.experiments, {"branch1": failed}):
            manager.run_experiments(retry_failed=True)
            assert failed.status == ProfilingExperimentStatus.RUNNING

        mock_run.assert_called_once()
        assert mock_experiment_runner.call_args[0][0]["running_branches"] == ["branch1"]

    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_a_sweep_that_fails_submits_nothing(self, mock_experiment_runner, mock_run, manager, tmp_path):
        """Better to stop than to call an experiment running when the runner was never reached."""

        mock_run.side_effect = subprocess.CalledProcessError(1, ["payu", "sweep", "--hard"])
        experiments = {"branch1": self._archived(tmp_path, "branch1", outputs=1)}
        with mock.patch.dict(manager.experiments, experiments):
            with pytest.raises(subprocess.CalledProcessError):
                manager.run_experiments(retry_failed=True)
            assert experiments["branch1"].status == ProfilingExperimentStatus.FAILED

        mock_experiment_runner.assert_not_called()


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_run_experiments_marks_the_submitted_experiments_running(mock_experiment_runner, manager):
    """Test that the experiments handed to the runner are the ones whose status advances."""

    experiments = {
        "branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.NEW),
        "branch2": _experiment(manager.work_dir / "branch2", ProfilingExperimentStatus.NEW),
        "branch3": _experiment(manager.work_dir / "branch3", ProfilingExperimentStatus.DONE),
    }
    with mock.patch.dict(manager.experiments, experiments):
        manager.run_experiments()

        assert manager.experiments["branch1"].status == ProfilingExperimentStatus.RUNNING
        assert manager.experiments["branch2"].status == ProfilingExperimentStatus.RUNNING
        assert manager.experiments["branch3"].status == ProfilingExperimentStatus.DONE


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_run_experiments_leaves_experiments_new_when_submission_fails(mock_experiment_runner, manager):
    """Test that a failed submission advances no status.

    RUNNING would stick: parse_status reports nothing about an experiment that never ran, so update_statuses
    would leave it be and run_experiments would never offer it to the runner again.
    """

    mock_experiment_runner.return_value.run.side_effect = RuntimeError("the runner gave up")
    experiments = {
        "branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.NEW),
        "branch2": _experiment(manager.work_dir / "branch2", ProfilingExperimentStatus.NEW),
    }
    with (
        mock.patch.dict(manager.experiments, experiments),
        pytest.raises(RuntimeError, match="the runner gave up"),
    ):
        manager.run_experiments()

    assert experiments["branch1"].status == ProfilingExperimentStatus.NEW
    assert experiments["branch2"].status == ProfilingExperimentStatus.NEW


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_run_experiments_retries_after_a_failed_submission(mock_experiment_runner, manager):
    """Test that experiments a failed submission left behind are offered to the runner again.

    Submitting them a second time is safe, which is why they are left NEW: the runner leaves a branch it has
    already cloned alone, refuses to submit an experiment whose job is still live, and tops each one up to
    nruns rather than starting it afresh.
    """

    mock_experiment_runner.return_value.run.side_effect = RuntimeError("the runner gave up")
    experiments = {
        "branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.NEW),
        "branch2": _experiment(manager.work_dir / "branch2", ProfilingExperimentStatus.NEW),
    }
    with mock.patch.dict(manager.experiments, experiments):
        with pytest.raises(RuntimeError):
            manager.run_experiments()

        mock_experiment_runner.return_value.run.side_effect = None
        mock_experiment_runner.reset_mock()

        manager.run_experiments()

        assert mock_experiment_runner.call_args[0][0]["running_branches"] == ["branch1", "branch2"]
        assert manager.experiments["branch1"].status == ProfilingExperimentStatus.RUNNING
        assert manager.experiments["branch2"].status == ProfilingExperimentStatus.RUNNING


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_run_experiments_marks_them_running_only_after_the_runner_returns(mock_experiment_runner, manager):
    """Test that nothing is marked RUNNING while the runner is still submitting."""

    seen = {}

    def record_the_statuses():
        seen["statuses"] = {name: exp.status for name, exp in manager.experiments.items()}

    mock_experiment_runner.return_value.run.side_effect = record_the_statuses

    experiments = {"branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.NEW)}
    with mock.patch.dict(manager.experiments, experiments):
        manager.run_experiments()

        assert seen["statuses"] == {"branch1": ProfilingExperimentStatus.NEW}
        assert manager.experiments["branch1"].status == ProfilingExperimentStatus.RUNNING


@mock.patch.object(ProfilingManager, "archive_experiments")
def test_archive_experiments(mock_archive, manager):
    """Test the archive_experiments method of PayuManager.

    The only thing to test here is that the correct exclude files and dirs are passed to the parent method.
    """

    # No arguments passed
    manager.archive_experiments()
    assert mock_archive.call_count == 1
    mock_archive.assert_called_with(
        exclude_dirs=[".git", "restart*"], exclude_files=["*.nc"], follow_symlinks=True, overwrite=False
    )
    mock_archive.reset_mock()

    # Custom arguments passed
    manager.archive_experiments(exclude_dirs=["dir1"], exclude_files=["file1"])
    assert mock_archive.call_count == 1
    mock_archive.assert_called_with(
        exclude_dirs=["dir1"], exclude_files=["file1"], follow_symlinks=True, overwrite=False
    )


@mock.patch("access.profiling.payu_manager.Path.is_dir")
@mock.patch("access.profiling.payu_manager.Path.glob")
def test_profiling_logs_missing_directories(mock_glob, mock_is_dir, manager):
    """Test the profiling_logs method of PayuManager with missing directories."""

    # Missing archive directory
    mock_is_dir.return_value = False
    with pytest.raises(FileNotFoundError):
        manager.profiling_logs(Path("/fake/path"))
    mock_is_dir.assert_called_once()

    # Missing output directories
    mock_is_dir.return_value = True
    mock_glob.return_value = []
    with pytest.raises(FileNotFoundError):
        manager.profiling_logs(Path("/fake/path"))
    mock_glob.assert_called_with("output*")


def path_glob_side_effect(pattern):
    """Side effect function for Path.glob to simulate different directory contents.

    Run 10 is deliberately present: Payu does not zero-pad the payu_jobs directory names, so keying runs on a
    lexical sort of the paths would order it before run 2.
    """

    if pattern == "archive/payu_jobs/*/run/*.json":
        return [
            Path("payu_jobs/0/run/149764665.gadi-pbs.json"),
            Path("payu_jobs/10/run/149764670.gadi-pbs.json"),
        ]
    elif pattern == "output*":
        return [Path("output000"), Path("output001"), Path("output010")]
    else:
        return []


@mock.patch.object(Path, "is_dir", return_value=True)
@mock.patch.object(Path, "glob", side_effect=path_glob_side_effect)
def test_profiling_logs(mock_glob, mock_is_dir, manager):
    """Test the profiling_logs method of PayuManager."""

    with mock.patch.object(
        manager.application, "component_logs", wraps=manager.application.component_logs
    ) as mock_get_logs:
        logs = manager.profiling_logs(Path("/fake/path"))
        # Check correct path access
        assert mock_is_dir.call_count == 1 + 3  # Called to check the archive directory, and each output directory
        assert mock_glob.call_count == 2  # Called for payu_jobs and output directories

        # Every output directory is visited, not just the first one
        assert mock_get_logs.call_args_list == [
            mock.call(Path("output000")),
            mock.call(Path("output001")),
            mock.call(Path("output010")),
        ]

        # Check returned logs are keyed by the run numbers found in the paths
        assert set(logs["payu"]) == {0, 10}
        assert set(logs["component"]) == {0, 1, 10}
        assert isinstance(logs["payu"][10], ProfilingLog)
        assert isinstance(logs["component"][10], ProfilingLog)


@mock.patch.object(Path, "is_dir", return_value=True)
@mock.patch.object(
    Path,
    "glob",
    side_effect=lambda pattern: {
        "archive/payu_jobs/*/run/*.json": [Path("payu_jobs/7/run/149764665.gadi-pbs.json")],
        "output*": [Path("output007")],
    }.get(pattern, []),
)
def test_profiling_logs_single_run(mock_glob, mock_is_dir, manager):
    """A single run keeps the run number Payu gave it, rather than being renumbered."""

    logs = manager.profiling_logs(Path("/fake/path"))

    assert set(logs["payu"]) == {7}
    assert set(logs["component"]) == {7}


@mock.patch.object(Path, "is_dir", return_value=True)
@mock.patch.object(
    Path,
    "glob",
    side_effect=lambda pattern: {
        "archive/payu_jobs/*/run/*.json": [
            Path("payu_jobs/0/run/149764665.gadi-pbs.json"),
            Path("payu_jobs/1/run/149764670.gadi-pbs.json"),
        ],
        "output*": [Path("output000")],
    }.get(pattern, []),
)
def test_profiling_logs_output_json_mismatch(mock_glob, mock_is_dir, manager):
    """Payu writes its telemetry log at submission, so a run may have a log but no output directory."""

    logs = manager.profiling_logs(Path("/fake/path"))

    assert set(logs["payu"]) == {0, 1}
    assert set(logs["component"]) == {0}


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_delete_experiments_rejects_all_experiments_and_experiments(mock_experiment_runner, manager):
    """delete_experiments raises an error if both all_experiments and experiments are provided."""
    manager.experiments.clear()
    manager.experiments["branch1"] = mock.MagicMock(status=ProfilingExperimentStatus.NEW, path=Path("branch1"))

    with pytest.raises(ValueError, match=r"Pass either experiments=\[\.\.\.\] or all_experiments=True, not both"):
        manager.delete_experiments(experiments=["branch1"], all_experiments=True)

    mock_experiment_runner.assert_not_called()


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_delete_experiments_no_experiments_or_all_experiments(mock_experiment_runner, manager):
    """delete_experiments raises an error if neither experiments nor all_experiments is provided."""
    manager.experiments.clear()
    manager.experiments["branch1"] = mock.MagicMock(status=ProfilingExperimentStatus.NEW, path=Path("branch1"))

    with pytest.raises(ValueError, match="No experiments specified"):
        manager.delete_experiments()

    mock_experiment_runner.assert_not_called()


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_delete_experiments_all_experiments_but_no_experiments(mock_experiment_runner, manager):
    """delete_experiments is a no-op if all_experiments is True but there are no experiments."""
    manager.experiments.clear()

    manager.delete_experiments(all_experiments=True)
    mock_experiment_runner.assert_not_called()


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_delete_experiments_rejects_unmanaged_experiments(mock_experiment_runner, manager):
    """delete_experiments raises an error if experiments are provided that are not in the manager experiments."""
    manager.experiments.clear()
    manager.experiments["branch1"] = mock.MagicMock(status=ProfilingExperimentStatus.NEW, path=Path("branch1"))
    manager.experiments["branch2"] = mock.MagicMock(status=ProfilingExperimentStatus.NEW, path=Path("branch2"))

    with pytest.raises(KeyError):
        manager.delete_experiments(experiments=["branch2", "branch3"])

    mock_experiment_runner.assert_not_called()


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_delete_experiments_valid_experiments(mock_experiment_runner, manager):
    """delete_experiments deletes the selected branches, in the order given, in a single call to ExperimentRunner."""
    manager.experiments.clear()
    manager.experiments["branch1"] = mock.MagicMock(
        status=ProfilingExperimentStatus.NEW, path=manager.work_dir / "branch1" / "config"
    )
    manager.experiments["branch2"] = mock.MagicMock(
        status=ProfilingExperimentStatus.NEW, path=manager.work_dir / "branch2" / "config"
    )
    manager.experiments["branch3"] = mock.MagicMock(
        status=ProfilingExperimentStatus.NEW, path=manager.work_dir / "branch3" / "config"
    )

    runner = mock_experiment_runner.return_value

    manager.delete_experiments(experiments=["branch3", "branch1", "branch3"])

    mock_experiment_runner.assert_called_once_with({"test_path": manager.work_dir, "repository_directory": "config"})
    runner.delete_experiments.assert_called_once_with(
        branches=["branch3", "branch1"], hard=True, dry_run=False, remove_repo_dir=False
    )
    assert set(manager.experiments) == {"branch2"}


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_delete_experiments_dry_run_does_not_modify_state(mock_experiment_runner, manager):
    """delete_experiments with dry_run=True does not modify the manager state."""
    manager.experiments.clear()
    manager.experiments["branch1"] = mock.MagicMock(
        status=ProfilingExperimentStatus.NEW, path=manager.work_dir / "branch1" / "config"
    )
    manager.experiments["branch2"] = mock.MagicMock(
        status=ProfilingExperimentStatus.NEW, path=manager.work_dir / "branch2" / "config"
    )

    manager.delete_experiments(experiments=["branch1"], dry_run=True)

    assert set(manager.experiments.keys()) == {"branch1", "branch2"}
    _, kwargs = mock_experiment_runner.return_value.delete_experiments.call_args
    assert kwargs["dry_run"] is True


@mock.patch("access.profiling.payu_manager.ExperimentRunner")
def test_delete_experiments_non_dry_run_removes_from_state(mock_experiment_runner, manager):
    """delete_experiments with dry_run=False removes deleted branches from the manager state."""
    manager.experiments.clear()
    manager.experiments["branch1"] = mock.MagicMock(
        status=ProfilingExperimentStatus.NEW, path=manager.work_dir / "branch1" / "config"
    )
    manager.experiments["branch2"] = mock.MagicMock(
        status=ProfilingExperimentStatus.NEW, path=manager.work_dir / "branch2" / "config"
    )

    manager.delete_experiments(experiments=["branch1"], dry_run=False)

    assert set(manager.experiments.keys()) == {"branch2"}


class TestDeletingTheControlClone:
    """remove_repo_dir removes the clone of the control only once no experiment left may still be run from it.

    The clone holds the branch of every experiment, and the runner clones the experiments' own directories from it
    and pulls corrections from it on resubmission, so the runner left to itself would have removed it while
    experiments still needed it.
    """

    @staticmethod
    def manager_holding(tmp_path, statuses):
        """A manager under tmp_path holding an experiment of each of the given statuses, keyed by name."""
        manager = PayuManager(tmp_path, tmp_path / "archive", MockPayuConfiguration(), MOCK_CONTROL)
        for name, status in statuses.items():
            manager.experiments[name] = ProfilingExperiment(path=tmp_path / name / "config")
            manager.experiments[name].status = status
        return manager

    @pytest.mark.parametrize(
        "status",
        [ProfilingExperimentStatus.NEW, ProfilingExperimentStatus.RUNNING, ProfilingExperimentStatus.FAILED],
        ids=lambda status: status.name,
    )
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_an_experiment_that_may_still_be_run_keeps_it(self, mock_runner, tmp_path, caplog, status):
        manager = self.manager_holding(tmp_path, {"deleted": ProfilingExperimentStatus.DONE, "left": status})

        with caplog.at_level(logging.INFO, logger="access.profiling.payu_manager"):
            manager.delete_experiments(experiments=["deleted"], remove_repo_dir=True)

        mock_runner.return_value.delete_experiments.assert_called_once_with(
            branches=["deleted"], hard=True, dry_run=False, remove_repo_dir=False
        )
        assert f"Keeping the clone of the control in '{tmp_path / 'config'}'" in caplog.text
        assert f"'left' ({status.name})" in caplog.text

    @pytest.mark.parametrize(
        "left",
        [{}, {"done": ProfilingExperimentStatus.DONE, "archived": ProfilingExperimentStatus.ARCHIVED}],
        ids=["nothing left", "only finished experiments left"],
    )
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_with_none_left_it_goes(self, mock_runner, tmp_path, left):
        """What the deleted experiments were does not matter, only what is left."""
        manager = self.manager_holding(tmp_path, {"deleted": ProfilingExperimentStatus.NEW} | left)

        manager.delete_experiments(experiments=["deleted"], remove_repo_dir=True)

        mock_runner.return_value.delete_experiments.assert_called_once_with(
            branches=["deleted"], hard=True, dry_run=False, remove_repo_dir=True
        )

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_a_run_finished_since_it_was_last_looked_at_does_not_keep_it(self, mock_runner, tmp_path):
        manager = self.manager_holding(
            tmp_path, {"deleted": ProfilingExperimentStatus.DONE, "finished": ProfilingExperimentStatus.RUNNING}
        )
        write_job_file(tmp_path / "finished" / "config", 0, {"stage": "model-run", "payu_run_status": 0})

        manager.delete_experiments(experiments=["deleted"], remove_repo_dir=True)

        assert manager.experiments["finished"].status == ProfilingExperimentStatus.DONE
        _, kwargs = mock_runner.return_value.delete_experiments.call_args
        assert kwargs["remove_repo_dir"] is True

    @mock.patch("experiment_runner.experiment_runner.subprocess.run")
    def test_through_the_runner(self, mock_sweep, tmp_path):
        """The clone outlives the deletion of a finished experiment while a NEW one, which has no directory of its
        own yet, is left, and goes with the last of them. A dry run removes nothing."""
        manager = self.manager_holding(
            tmp_path, {"finished": ProfilingExperimentStatus.DONE, "new": ProfilingExperimentStatus.NEW}
        )
        clone = tmp_path / "config"
        clone.mkdir()
        (tmp_path / "finished" / "config").mkdir(parents=True)

        manager.delete_experiments(all_experiments=True, dry_run=True, remove_repo_dir=True)
        assert clone.is_dir() and (tmp_path / "finished").is_dir()
        mock_sweep.assert_not_called()

        manager.delete_experiments(experiments=["finished"], remove_repo_dir=True)
        assert clone.is_dir()
        assert not (tmp_path / "finished").exists()
        mock_sweep.assert_called_once_with(
            ["payu", "sweep", "--hard"], cwd=tmp_path / "finished" / "config", check=True, text=True
        )

        manager.delete_experiments(experiments=["new"], remove_repo_dir=True)
        assert not clone.exists()
        assert manager.experiments == {}


class TestDeletingWhereTheRecordsSay:
    """The runner deletes `<work_dir>/<name>/<directory>`, the directory being the name the clone of the control has.

    A manager built without a control reads that name from the records, since a study can clone its control under
    any name. An experiment the runner would pass over is refused, rather than forgotten with nothing deleted.
    """

    CONTROL = GitControlSource("https://example.com/repo", "commit", directory="my-control")

    def generated(self, tmp_path):
        """Returns the working directory of a study whose control is cloned as `my-control`, holding one experiment,
        with the clone and the experiment's directory made as the generator and the runner make them."""
        manager = PayuManager(
            tmp_path / "work", tmp_path / "archive", MockPayuConfiguration(), self.CONTROL, lab_dir=tmp_path / "lab"
        )
        with mock.patch("access.profiling.payu_manager.ExperimentGenerator"):
            manager.generate(
                manager.plan_scaling_experiments(
                    num_nodes_list=[1.0], cores_per_node=4, walltime=1.0, allocations=MOCK_ALLOCATIONS, max_layouts=1
                )
            )
        (manager.work_dir / "my-control").mkdir()
        (manager.work_dir / "exp-0001" / "my-control").mkdir()
        return manager.work_dir

    @mock.patch("experiment_runner.experiment_runner.subprocess.run")
    def test_a_manager_without_a_control_deletes_where_the_records_say(self, mock_sweep, tmp_path):
        work_dir = self.generated(tmp_path)
        manager = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration())

        manager.delete_experiments(all_experiments=True, remove_repo_dir=True)

        mock_sweep.assert_called_once_with(
            ["payu", "sweep", "--hard"], cwd=work_dir / "exp-0001" / "my-control", check=True, text=True
        )
        assert not (work_dir / "exp-0001").exists()
        assert not (work_dir / "my-control").exists(), "the clone, which no experiment left needs"
        assert PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration()).experiments == {}

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_an_experiment_added_from_a_directory_of_its_own_is_refused(self, mock_runner, tmp_path):
        """The runner looks for it in `<work_dir>/release/my-control`. Nothing is deleted, the experiment generated
        with it included."""
        work_dir = self.generated(tmp_path)
        (work_dir / "release").mkdir()
        manager = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration())
        manager.add_experiment_from_directory("release", "release")

        with pytest.raises(ValueError, match=r"Experiments \['release'\] are not where experiment-runner deletes"):
            manager.delete_experiments(all_experiments=True)

        mock_runner.assert_not_called()
        assert list(manager.experiments) == ["exp-0001", "release"]
        assert (work_dir / "release" / RECORD_FILENAME).exists()

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_an_experiment_of_a_control_cloned_under_another_name_is_refused(self, mock_runner, tmp_path):
        """The control the manager is given names the clone `config`, where the runner would find nothing."""
        work_dir = self.generated(tmp_path)
        manager = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration(), MOCK_CONTROL)

        with pytest.raises(ValueError, match=r"Experiments \['exp-0001'\] are not where experiment-runner deletes"):
            manager.delete_experiments(experiments=["exp-0001"])

        mock_runner.assert_not_called()
        assert (work_dir / "exp-0001" / "my-control").is_dir()
        assert list(manager.experiments) == ["exp-0001"]

    @mock.patch("experiment_runner.experiment_runner.subprocess.run")
    def test_an_experiment_with_anything_beside_it_is_refused(self, mock_sweep, tmp_path):
        """The runner deletes the whole of `<work_dir>/release` once Payu has swept `release/1deg`, so what else that
        holds would go with it. Nothing is deleted."""
        work_dir = self.generated(tmp_path)
        (work_dir / "release" / "1deg").mkdir(parents=True)
        (work_dir / "release" / "1deg-perturbed").mkdir()
        (work_dir / "release" / "analysis.ipynb").write_text("{}")
        manager = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration())
        manager.add_experiment_from_directory("release", "release/1deg")

        with pytest.raises(ValueError, match=r"Experiments \['release'\] are not where experiment-runner deletes"):
            manager.delete_experiments(experiments=["release"])

        mock_sweep.assert_not_called()
        assert sorted(path.name for path in (work_dir / "release").iterdir()) == [
            "1deg",
            "1deg-perturbed",
            RECORD_FILENAME,
            "analysis.ipynb",
        ]
        assert list(manager.experiments) == ["exp-0001", "release"]

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_without_a_control_the_directory_is_that_of_a_generated_experiment(self, mock_runner, tmp_path):
        """Only the added experiment is refused, whichever is named first, and a manager that has no control is not
        told to use one without a control."""
        work_dir = self.generated(tmp_path)
        (work_dir / "release").mkdir()
        manager = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration())
        manager.add_experiment_from_directory("release", "release")

        with pytest.raises(ValueError, match=r"Experiments \['release'\] are not where .*/<name>/my-control'") as error:
            manager.delete_experiments(experiments=["release", "exp-0001"])

        assert "created without a control" not in str(error.value)
        mock_runner.assert_not_called()

    @mock.patch("experiment_runner.experiment_runner.subprocess.run")
    def test_without_a_control_only_a_generated_experiment_names_the_clone(self, mock_sweep, tmp_path, caplog):
        """The directory named by an added experiment's path need not be a clone of the control: here it is a
        directory of the user's, which remove_repo_dir would otherwise have the runner remove."""
        work_dir = self.generated(tmp_path)
        (work_dir / "release" / "analysis").mkdir(parents=True)
        (work_dir / "analysis").mkdir()
        manager = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration())
        manager.add_experiment_from_directory("release", "release/analysis")

        with caplog.at_level(logging.INFO, logger="access.profiling.payu_manager"):
            manager.delete_experiments(experiments=["release"], remove_repo_dir=True)

        mock_sweep.assert_called_once()
        assert not (work_dir / "release").exists()
        assert (work_dir / "analysis").is_dir()
        assert f"Keeping '{work_dir / 'analysis'}'" in caplog.text

    @pytest.mark.parametrize(
        "names", [["release", "exp-0001"], ["exp-0001", "release"]], ids=["added first", "generated first"]
    )
    @mock.patch("experiment_runner.experiment_runner.subprocess.run")
    def test_without_a_control_a_generated_experiment_of_the_call_names_the_clone(self, mock_sweep, tmp_path, names):
        """An added experiment deleted beside it does not make the clone unknown again, whichever is named first."""
        work_dir = self.generated(tmp_path)
        (work_dir / "release" / "my-control").mkdir(parents=True)
        manager = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration())
        manager.add_experiment_from_directory("release", "release/my-control")

        manager.delete_experiments(experiments=names, remove_repo_dir=True)

        assert mock_sweep.call_count == 2
        assert not (work_dir / "my-control").exists(), "the clone, which no experiment left needs"

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_an_experiment_inside_the_clone_keeps_it(self, mock_runner, tmp_path, caplog):
        """An experiment added from the clone itself has finished, but removing the clone would delete it."""
        manager = PayuManager(tmp_path, tmp_path / "archive", MockPayuConfiguration(), MOCK_CONTROL)
        (tmp_path / "config").mkdir()
        manager.experiments["deleted"] = ProfilingExperiment(path=tmp_path / "deleted" / "config", complete=True)
        manager.add_experiment_from_directory("control", "config")

        with caplog.at_level(logging.INFO, logger="access.profiling.payu_manager"):
            manager.delete_experiments(experiments=["deleted"], remove_repo_dir=True)

        mock_runner.return_value.delete_experiments.assert_called_once_with(
            branches=["deleted"], hard=True, dry_run=False, remove_repo_dir=False
        )
        assert "'control' (DONE)" in caplog.text


class TestOnlyPayusEntriesAreRuns:
    """Payu names the output directory of a run outputNNN, and the directory of its job files after its number, so
    an entry named otherwise is not a run of it, rather than one whose number cannot be read."""

    @mock.patch.object(Path, "is_dir", return_value=True)
    @mock.patch.object(
        Path,
        "glob",
        side_effect=lambda pattern: {
            "archive/payu_jobs/*/run/*.json": [
                Path("payu_jobs/0/run/149764665.gadi-pbs.json"),
                Path("payu_jobs/old/run/149764600.gadi-pbs.json"),
            ],
            "output*": [Path("output000"), Path("output_old"), Path("output001.bak")],
        }.get(pattern, []),
    )
    def test_profiling_logs(self, mock_glob, mock_is_dir, manager):
        logs = manager.profiling_logs(Path("/fake/path"))

        assert set(logs["payu"]) == {0}
        assert set(logs["component"]) == {0}

    def test_archived_output(self, tmp_path):
        (tmp_path / "archive" / "output000.bak").mkdir(parents=True)
        assert not PayuManager._archived_output(tmp_path)

        (tmp_path / "archive" / "output000").mkdir()
        assert PayuManager._archived_output(tmp_path)


class TestOutputDirectoriesAreNamedAsPayuNamesThem:
    """`outputNNN`, a directory, with the number of its run in three ASCII digits or more, as Payu's own pattern
    `^output[0-9][0-9][0-9]+$` reads them. A job directory or a job file is numbered in ASCII digits too."""

    def test_output_directories(self, tmp_path):
        archive = tmp_path / "archive"
        for name in ("output000", "output1000", "output1", "output01", "output\u0663\u0663\u0663"):
            (archive / name).mkdir(parents=True)
        (archive / "output002").touch()

        assert PayuManager._output_dirs(tmp_path) == {0: archive / "output000", 1000: archive / "output1000"}

    def test_a_job_directory_named_with_other_digits_is_not_a_run(self, manager, tmp_path):
        """str.isdigit() takes '\u00b2', which int() does not read, and parse_status never raises."""
        job_file = write_job_file(tmp_path, 0, {"payu_run_status": 0, "payu_n_runs": 0})
        other = tmp_path / "archive/payu_jobs/\u00b2/run/149764600.gadi-pbs.json"
        other.parent.mkdir(parents=True)
        other.write_text(job_file.read_text())

        assert PayuManager._run_job_files(tmp_path) == {0: job_file}
        assert manager.parse_status(tmp_path) == ProfilingExperimentStatus.DONE

    def test_a_job_file_named_with_other_digits_is_ordered_by_its_time(self, tmp_path):
        assert PayuManager._attempt_order(tmp_path / "\u00b2\u00b3.gadi-pbs.json") == (-1, 0.0)


class TestCloneControl:
    """Cloning the control before the manager exists, so that a configuration can be read out of it."""

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_it_clones_the_way_generation_does(self, mock_experiment_generator):
        """The same generator configuration, with nothing to perturb, so that generation finds the clone."""

        control = GitControlSource("https://example.com/repo", "release-1.0", directory="ctrl-clone")

        path = clone_control(Path("/fake/work"), control, "mock-payu-model")

        assert path == Path("/fake/work/ctrl-clone")
        assert mock_experiment_generator.call_args[0][0] == {
            "model_type": "mock-payu-model",
            "repository_url": "https://example.com/repo",
            "start_point": "release-1.0",
            "test_path": "/fake/work",
            "repository_directory": "ctrl-clone",
            "control_branch_name": "ctrl",
            "Control_Experiment": {},
            "Perturbation_Experiment": {},
        }
        mock_experiment_generator.return_value.run.assert_called_once_with()

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_working_directory_given_as_a_string(self, mock_experiment_generator):
        control = GitControlSource("https://example.com/repo", "release-1.0", directory="ctrl-clone")

        assert clone_control("/fake/work", control, "mock-payu-model") == Path("/fake/work/ctrl-clone")
        assert mock_experiment_generator.call_args[0][0]["test_path"] == "/fake/work"

    @mock.patch.dict("os.environ", {"HOME": "/fake/home"})
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_tilde_is_the_home_directory(self, mock_experiment_generator):
        control = GitControlSource("https://example.com/repo", "release-1.0", directory="ctrl-clone")

        assert clone_control("~/work", control, "mock-payu-model") == Path("/fake/home/work/ctrl-clone")

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_it_needs_the_control_to_state_a_start_point(self, mock_experiment_generator):
        from access.profiling.control import ExistingDirectoryControlSource

        with pytest.raises(ValueError, match="states no start point"):
            clone_control(Path("/fake/work"), ExistingDirectoryControlSource(Path("/fake/control")), "mock")
        mock_experiment_generator.assert_not_called()


class TestLaboratory:
    """Each study runs in a Payu laboratory of its own, under the lab_dir the user chose, which the control states."""

    @staticmethod
    def generate(manager, control_options):
        manager.control_options = control_options
        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )
        )

    def test_it_is_named_after_the_model_and_the_working_directory(self, manager, tmp_path):
        """A digest of the working directory, so that one lab_dir can hold the laboratories of many studies."""
        digest = hashlib.sha256(str(manager.work_dir.resolve()).encode()).hexdigest()[:8]

        assert manager.laboratory == (tmp_path / "lab").resolve() / f"mock-payu-model-{digest}"

    def test_it_is_the_same_for_the_same_working_directory_and_absolute(self, tmp_path):
        """A relative working directory or lab_dir names the same laboratory as the absolute one, which Payu needs:
        a relative laboratory would be put under /scratch/<project>/<user> instead."""
        work_dir, lab_dir = tmp_path / "work", tmp_path / "lab"
        absolute = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration(), lab_dir=lab_dir)
        relative = PayuManager(
            Path(os.path.relpath(work_dir)),
            tmp_path / "archive",
            MockPayuConfiguration(),
            lab_dir=Path(os.path.relpath(lab_dir)),
        )

        assert relative.laboratory == absolute.laboratory
        assert absolute.laboratory.is_absolute()

    def test_directories_given_as_strings(self, tmp_path):
        """As a notebook types them, which name the same laboratory as the paths do."""
        work_dir, lab_dir = tmp_path / "work", tmp_path / "lab"
        paths = PayuManager(work_dir, tmp_path / "archive", MockPayuConfiguration(), lab_dir=lab_dir)
        strings = PayuManager(str(work_dir), str(tmp_path / "archive"), MockPayuConfiguration(), lab_dir=str(lab_dir))

        assert strings.lab_dir == lab_dir
        assert strings.laboratory == paths.laboratory

    def test_a_tilde_is_the_home_directory(self, tmp_path):
        """Not a directory named `~` under wherever the notebook happens to run, where Payu would then run."""
        with mock.patch.dict("os.environ", {"HOME": str(tmp_path)}):
            manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration(), lab_dir="~/lab")

        assert manager.lab_dir == tmp_path / "lab"
        assert manager.laboratory is not None and manager.laboratory.parent == tmp_path / "lab"

    def test_another_working_directory_gives_another_laboratory(self, tmp_path):
        """Two studies sharing a lab_dir do not share a laboratory."""
        first, second = (
            PayuManager(tmp_path / name, tmp_path / "archive", MockPayuConfiguration(), lab_dir=tmp_path / "lab")
            for name in ("first", "second")
        )

        assert first.laboratory != second.laboratory
        assert first.laboratory.parent == second.laboratory.parent == (tmp_path / "lab").resolve()

    def test_there_is_none_without_a_lab_dir(self, tmp_path):
        """A manager that only reads, archives or deletes experiments needs no laboratory."""
        manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())

        assert manager.laboratory is None

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_generation_without_a_lab_dir_is_refused(self, mock_experiment_generator, tmp_path):
        """Nothing is generated, and nothing registered, without a laboratory to run in."""
        manager = PayuManager(tmp_path / "test_path", tmp_path / "archive_path", MockPayuConfiguration(), MOCK_CONTROL)

        with pytest.raises(ValueError, match="without a lab_dir"):
            self.generate(manager, {})
        mock_experiment_generator.assert_not_called()
        assert manager.experiments == {}
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @pytest.mark.parametrize(
        "lab_dir, environment, control_options, error, message",
        [
            (None, {}, {}, ValueError, "without a lab_dir"),
            ("lab", {"PAYU_LAB_PATH": "/scratch/tm70/elsewhere"}, {}, RuntimeError, "PAYU_LAB_PATH is set"),
            (
                "lab",
                {},
                {"config.yaml": {"laboratory": "/elsewhere"}},
                ValueError,
                "name a Payu laboratory",
            ),
            ("lab", {}, {"config.yaml": {"experiment": "mine"}}, ValueError, "name a Payu experiment"),
        ],
    )
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_creation_hook_refuses_the_same_on_its_own(
        self, mock_experiment_generator, tmp_path, lab_dir, environment, control_options, error, message
    ):
        """The hook is callable on its own, as its check of the control says, so it does not rely on generation
        having refused these first, nor on an assertion that `python -O` strips."""
        manager = PayuManager(
            tmp_path / "work",
            tmp_path / "archive",
            MockPayuConfiguration(),
            MOCK_CONTROL,
            lab_dir=None if lab_dir is None else tmp_path / lab_dir,
            control_options=control_options,
        )

        with mock.patch.dict(os.environ, environment), pytest.raises(error, match=message):
            manager._create_experiments([])
        mock_experiment_generator.assert_not_called()

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_control_states_it_beside_the_other_options(self, mock_experiment_generator, manager, caplog):
        """Written into config.yaml of the control, which every experiment branches from, without touching the
        other options, or the caller's dictionary, which may be passed again for another study."""
        control_options = {"config.yaml": {"umask": 18}, "MOM_input": {"DT": 1800.0}}

        with caplog.at_level(logging.INFO, logger="access.profiling.payu_manager"):
            self.generate(manager, control_options)

        assert mock_experiment_generator.call_args[0][0]["Control_Experiment"] == {
            "config.yaml": {"umask": 18, "laboratory": str(manager.laboratory), "experiment": "ctrl"},
            "MOM_input": {"DT": 1800.0},
        }
        assert control_options == {"config.yaml": {"umask": 18}, "MOM_input": {"DT": 1800.0}}
        assert str(manager.laboratory) in caplog.text, "the user is told where the runs are"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_control_is_named_an_experiment(self, mock_experiment_generator, manager):
        """Every later call of the generator checks the control out again, and Payu refuses to check out a branch
        it can name only from an archive in its laboratory: the clone made its archive in the laboratory it was
        made in, which is not the study's. A named experiment needs none."""
        self.generate(manager, {})

        assert mock_experiment_generator.call_args[0][0]["Control_Experiment"]["config.yaml"]["experiment"] == "ctrl"

    @pytest.mark.parametrize(
        "control_options, control_changes",
        [({"config.yaml": {"experiment": "mine"}}, {}), ({}, {"config.yaml": {"experiment": "mine"}})],
    )
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_an_experiment_in_the_changes_to_the_control_is_refused(
        self, mock_experiment_generator, manager, control_options, control_changes
    ):
        """The study's or the application's, it would otherwise silently lose to the name the manager gives."""
        with (
            mock.patch.object(
                MockPayuConfiguration, "control_changes", new_callable=mock.PropertyMock, return_value=control_changes
            ),
            pytest.raises(ValueError, match="The changes made to the control name a Payu experiment"),
        ):
            self.generate(manager, control_options)
        mock_experiment_generator.assert_not_called()
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @pytest.mark.parametrize(
        "control_options, control_changes",
        [({"./config.yaml": {"laboratory": "/elsewhere"}}, {}), ({}, {"./config.yaml": {"experiment": "mine"}})],
    )
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_config_yaml_by_another_spelling_in_the_changes_to_the_control_is_refused(
        self, mock_experiment_generator, manager, control_options, control_changes
    ):
        """The generator would drop the change without a word, and the refusals of the laboratory and the experiment,
        which read the changes under 'config.yaml', would not see it."""
        with (
            mock.patch.object(
                MockPayuConfiguration, "control_changes", new_callable=mock.PropertyMock, return_value=control_changes
            ),
            pytest.raises(ValueError, match=r"The changes made to the control name the file '\./config.yaml'"),
        ):
            self.generate(manager, control_options)
        mock_experiment_generator.assert_not_called()
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @pytest.mark.parametrize(
        ("key", "written"),
        [
            ("./input.nml", "input.nml"),
            ("ice//cice_in.nml", "ice/cice_in.nml"),
            ("/control/input.nml", "control/input.nml"),
        ],
    )
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_change_to_the_control_the_generator_would_drop_is_refused(
        self, mock_experiment_generator, manager, key, written
    ):
        """The generator looks each file of the clone up by its exact relative path, so any other key would be dropped
        without a word, and the experiments would run without the change."""
        with pytest.raises(
            ValueError, match=rf"The changes made to the control name the file '{re.escape(key)}'.* such as '{written}'"
        ):
            self.generate(manager, {key: {"grp": {"x": 2}}})
        mock_experiment_generator.assert_not_called()
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @pytest.mark.parametrize(
        ("control_options", "control_changes"),
        [
            ({"config.yaml": ["umask"]}, {}),
            ({"config.yaml": "umask: 0o2"}, {}),
            (
                {"config.yaml": UserDict({"queue": "normalsr"})},
                {"config.yaml": {"env": {"ESMF_RUNTIME_PROFILE": "ON"}}},
            ),
            ({}, {"config.yaml": ["umask"]}),
        ],
        ids=["a list", "text", "another mapping", "a list of the application"],
    )
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_changes_to_config_yaml_that_are_no_dict_are_refused(
        self, mock_experiment_generator, manager, control_options, control_changes
    ):
        """The study's or the application's, before a number is taken. The generator would fail on anything but a
        mapping only once the call had taken its numbers, which are never given again, and the control options giving
        a mapping that is not a dict would replace the application's changes to config.yaml rather than be merged with
        them."""
        with (
            mock.patch.object(
                MockPayuConfiguration, "control_changes", new_callable=mock.PropertyMock, return_value=control_changes
            ),
            pytest.raises(ValueError, match="give config.yaml a (list|str|UserDict), but they are to be a dict of the"),
        ):
            self.generate(manager, control_options)
        mock_experiment_generator.assert_not_called()
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_laboratory_in_the_control_options_is_refused(self, mock_experiment_generator, manager):
        """One place states it: the control options would otherwise silently lose to the manager's laboratory."""
        with pytest.raises(ValueError, match="name a Payu laboratory"):
            self.generate(manager, {"config.yaml": {"laboratory": "/scratch/tm70/elsewhere"}})
        mock_experiment_generator.assert_not_called()
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_laboratory_in_the_control_changes_of_the_application_is_refused(
        self, mock_experiment_generator, manager
    ):
        """What is checked is what the generator would be given: the application's changes and the study's."""
        with (
            mock.patch.object(
                MockPayuConfiguration,
                "control_changes",
                new_callable=mock.PropertyMock,
                return_value={"config.yaml": {"laboratory": "/scratch/tm70/elsewhere"}},
            ),
            pytest.raises(ValueError, match="The control changes of the application 'mock' name a Payu laboratory"),
        ):
            self.generate(manager, {})
        mock_experiment_generator.assert_not_called()

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_control_changes_that_cannot_be_merged_are_refused_before_a_number_is_taken(
        self, mock_experiment_generator, manager
    ):
        """The application and the study both give a list for one key, and only the generator merges lists."""
        with (
            mock.patch.object(
                MockPayuConfiguration,
                "control_changes",
                new_callable=mock.PropertyMock,
                return_value={"config.yaml": {"modules": {"load": ["a"]}}},
            ),
            pytest.raises(ValueError, match="the control options give a list for config.yaml > modules > load"),
        ):
            self.generate(manager, {"config.yaml": {"modules": {"load": ["b"]}}})
        mock_experiment_generator.assert_not_called()
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @mock.patch.dict(os.environ, {"PAYU_LAB_PATH": "/scratch/tm70/elsewhere"})
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_generation_is_refused_with_payu_lab_path_set(self, mock_experiment_generator, manager):
        """Payu would use the variable on the login node, but the PBS job never receives it."""
        with pytest.raises(RuntimeError, match="PAYU_LAB_PATH is set, to '/scratch/tm70/elsewhere'"):
            self.generate(manager, {})
        mock_experiment_generator.assert_not_called()
        assert manager.experiments == {}
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @mock.patch.dict(os.environ, {"PAYU_LAB_PATH": "/scratch/tm70/elsewhere"})
    @mock.patch("access.profiling.payu_manager.subprocess.run")
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_running_is_refused_with_payu_lab_path_set(self, mock_experiment_runner, mock_run, manager, tmp_path):
        """Neither swept nor submitted: the runner's clones would link to one laboratory, and the job run in another."""
        write_job_file(tmp_path, 0, {"stage": "archive", "payu_run_status": 1})
        (tmp_path / "archive" / "output000").mkdir()
        failed = _experiment(tmp_path, ProfilingExperimentStatus.FAILED)
        with mock.patch.dict(manager.experiments, {"branch1": failed}):
            with pytest.raises(RuntimeError, match="PAYU_LAB_PATH is set"):
                manager.run_experiments(retry_failed=True)
            assert failed.status == ProfilingExperimentStatus.FAILED
        mock_run.assert_not_called()
        mock_experiment_runner.assert_not_called()

    @mock.patch.dict(os.environ, {"PAYU_LAB_PATH": "/scratch/tm70/elsewhere"})
    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    def test_deleting_is_refused_with_payu_lab_path_set(self, mock_experiment_runner, manager):
        """A hard sweep would act on the variable's laboratory, which other studies may share."""
        with mock.patch.dict(
            manager.experiments, {"branch1": _experiment(manager.work_dir / "branch1", ProfilingExperimentStatus.DONE)}
        ):
            with pytest.raises(RuntimeError, match="PAYU_LAB_PATH is set"):
                manager.delete_experiments(["branch1"])
            assert "branch1" in manager.experiments
        mock_experiment_runner.assert_not_called()


class TestNumberedExperiments:
    """Generated experiments are numbered, and recognised by their records rather than by their names."""

    NAMES = ["exp-0001", "exp-0002", "exp-0003", "exp-0004"]

    @staticmethod
    def generate(manager, **kwargs):
        options = {"num_nodes_list": [1.0], "cores_per_node": 4, "walltime": 2.0}
        manager.generate(manager.plan_scaling_experiments(allocations=MOCK_ALLOCATIONS, **{**options, **kwargs}))

    @staticmethod
    def branches(mock_experiment_generator):
        """The branches of the last call to the generator, in order."""
        perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
        return [branch for block in perturbations.values() for branch in block["branches"]]

    @staticmethod
    def later(manager):
        """Another manager on the same directories, as a later session builds."""
        return PayuManager(
            manager.work_dir, manager.archive_dir, MockPayuConfiguration(), MOCK_CONTROL, lab_dir=manager.lab_dir
        )

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_they_are_numbered_in_the_order_they_are_created(self, mock_experiment_generator, manager):
        self.generate(manager)

        assert self.branches(mock_experiment_generator) == self.NAMES
        assert list(manager.experiments) == self.NAMES

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_each_gets_a_record_in_its_directory(self, mock_experiment_generator, manager):
        self.generate(manager)

        for name, experiment in manager.experiments.items():
            record = json.loads((manager.work_dir / name / RECORD_FILENAME).read_text())
            assert record == experiment.record(manager.work_dir)
            assert record["path"] == f"{name}/config"
            assert record["layout"]["name"] == "mock-model" and record["layout"]["n_cores"] == 4
            # A scaling study changes nothing beyond the layout, which is what the empty changes say.
            assert (record["changes"], record["labels"], record["complete"]) == ({}, {}, False)

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_later_manager_finds_them_and_generates_nothing(self, mock_experiment_generator, manager):
        """What re-running a notebook comes to: the records say which layouts the study already has."""
        self.generate(manager)
        mock_experiment_generator.reset_mock()

        later = self.later(manager)

        assert list(later.experiments) == self.NAMES
        assert all(experiment.status == ProfilingExperimentStatus.NEW for experiment in later.experiments.values())
        assert {name: experiment.layout for name, experiment in later.experiments.items()} == {
            name: experiment.layout for name, experiment in manager.experiments.items()
        }, "grids included, which reading the configuration back does not give"

        self.generate(later)

        mock_experiment_generator.assert_not_called()

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_an_experiment_is_recognised_by_its_record_not_by_its_name(self, mock_experiment_generator, manager):
        self.generate(manager)
        manager.experiments["renamed"] = manager.experiments.pop("exp-0001")
        mock_experiment_generator.reset_mock()

        self.generate(manager)

        mock_experiment_generator.assert_not_called()

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_one_whose_changes_are_unknown_is_not_taken_for_a_layout(self, mock_experiment_generator, manager):
        """As an experiment added by hand: nothing says it is the layout's own experiment, so one is generated."""
        self.generate(manager)
        manager.experiments["exp-0001"].changes = None

        self.generate(manager)

        assert self.branches(mock_experiment_generator) == ["exp-0005"]

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_layout_read_back_does_not_identify_an_experiment(self, mock_experiment_generator, manager):
        """Only the layout an experiment was given does: one read back from its files says less."""
        self.generate(manager)
        first = manager.experiments["exp-0001"]
        manager.experiments["exp-0001"] = ProfilingExperiment(first.path, changes={})
        manager.experiments["exp-0001"].layout = first.layout  # as parse_profiling_data keeps what _read_layout reads

        self.generate(manager)

        assert self.branches(mock_experiment_generator) == ["exp-0005"]

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_number_is_not_given_again_after_a_deletion(self, mock_experiment_generator, mock_runner, manager):
        """Payu keeps the branch of a deleted experiment, and a new one would be created on top of it."""
        self.generate(manager)
        manager.delete_experiments(experiments=["exp-0004"])

        self.generate(manager)

        assert self.branches(mock_experiment_generator) == ["exp-0005"]
        assert json.loads((manager.work_dir / STUDY_FILENAME).read_text())["last_number"] == 5

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_number_stays_taken_when_generation_fails(self, mock_experiment_generator, manager):
        """How far the generator got is unknown, so what it may have half created is not created over."""
        mock_experiment_generator.return_value.run.side_effect = RuntimeError("generation failed")
        with pytest.raises(RuntimeError, match="generation failed"):
            self.generate(manager)
        assert manager.experiments == {}
        assert not any(manager.work_dir.glob(f"*/{RECORD_FILENAME}")), "nothing is recorded of what was not created"

        mock_experiment_generator.return_value.run.side_effect = None
        self.generate(manager)

        assert self.branches(mock_experiment_generator) == ["exp-0005", "exp-0006", "exp-0007", "exp-0008"]

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_call_refused_before_the_generator_runs_takes_no_number(self, mock_experiment_generator, manager, caplog):
        """Nothing was started, so nothing may be half created: the corrected call numbers from where this one did."""
        manager.control_options = {"config.yaml": {"laboratory": "/scratch/tm70/elsewhere"}}
        with pytest.raises(ValueError, match="name a Payu laboratory"):
            self.generate(manager)
        assert "Some may already exist" not in caplog.text

        manager.control_options = {}
        self.generate(manager)

        assert self.branches(mock_experiment_generator) == self.NAMES

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_call_with_nothing_to_create_needs_no_laboratory(self, mock_experiment_generator, manager, caplog):
        """A session that only reads a study has no lab_dir, and runs the same generation cell again."""
        self.generate(manager)
        mock_experiment_generator.reset_mock()
        reader = PayuManager(manager.work_dir, manager.archive_dir, MockPayuConfiguration(), MOCK_CONTROL)

        self.generate(reader)

        mock_experiment_generator.assert_not_called()
        assert "No new experiments to generate" in caplog.text

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_names_held_count_where_the_study_file_does_not(self, mock_experiment_generator, manager):
        """As for a study whose working directory is gone, and whose archives are what is left of it."""
        manager.experiments["exp-0007"] = ProfilingExperiment(Path("exp-0007"))
        manager.experiments["release"] = ProfilingExperiment(Path("release"))

        self.generate(manager)

        assert self.branches(mock_experiment_generator)[0] == "exp-0008"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_regenerating_keeps_the_number_and_the_record(self, mock_experiment_generator, manager):
        self.generate(manager)
        manager.experiments["exp-0002"].status = ProfilingExperimentStatus.FAILED
        record = (manager.work_dir / "exp-0002" / RECORD_FILENAME).read_text()

        self.generate(manager, regenerate_failed=True)

        assert self.branches(mock_experiment_generator) == ["exp-0002"]
        assert (manager.work_dir / "exp-0002" / RECORD_FILENAME).read_text() == record
        assert manager._read_study()["last_number"] == 4
        assert manager._read_study()["history"][-1]["experiments"] == ["exp-0002"]

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_run_that_failed_in_an_earlier_session_is_regenerated(self, mock_experiment_generator, manager):
        """An experiment found again from its record is NEW until the engine is asked, so its job files are read
        before deciding what to regenerate."""
        self.generate(manager)
        failed = manager.experiments["exp-0002"].path
        write_job_file(failed, 0, {"stage": "archive", "payu_run_status": 1})
        (failed / "archive" / "output000").mkdir()

        later = self.later(manager)
        assert later.experiments["exp-0002"].status == ProfilingExperimentStatus.NEW
        self.generate(later, walltime=4.0, regenerate_failed=True)

        assert self.branches(mock_experiment_generator) == ["exp-0002"]
        assert later.experiments["exp-0002"].status == ProfilingExperimentStatus.FAILED

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_history_says_what_the_experiments_perturb(self, mock_experiment_generator, manager):
        manager.control_options = {"config.yaml": {"queue": "express"}}
        self.generate(manager)

        study = json.loads((manager.work_dir / STUDY_FILENAME).read_text())
        (entry,) = study["history"]

        assert study["last_number"] == 4
        assert entry["call"] == "generate(plan_scaling_experiments)"
        assert entry["manager"] == "PayuManager"
        assert entry["application"] == {"class": "MockPayuConfiguration", "name": "mock"}
        assert entry["control"] == {"repository": "https://example.com/repo", "start_point": "commit"}
        assert entry["engine"] == {
            "laboratory": str(manager.laboratory),
            "control_options": {"config.yaml": {"queue": "express"}},
        }
        assert entry["experiments"] == self.NAMES

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_nothing_new_writes_nothing(self, mock_experiment_generator, manager):
        self.generate(manager)
        study = (manager.work_dir / STUDY_FILENAME).read_text()

        self.generate(manager)

        assert (manager.work_dir / STUDY_FILENAME).read_text() == study

    def test_the_engine_states_no_laboratory_without_a_lab_dir(self, tmp_path):
        manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())

        assert manager._engine_record() == {"laboratory": None}

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_manager_says_which_layout_each_number_is(self, mock_experiment_generator, manager):
        """The name says nothing, so the representation of the manager is where the two are put side by side."""
        self.generate(manager)

        lines = repr(manager).splitlines()

        for name, experiment in manager.experiments.items():
            index = next(index for index, line in enumerate(lines) if line.strip().startswith(f"'{name}':"))
            assert lines[index + 1].strip() == f"Layout: {manager.application.layout_key(experiment.layout)}"
            assert manager.layout_key(name) == manager.application.layout_key(experiment.layout)

    def test_an_experiment_given_no_layout_has_none_to_show(self, manager):
        manager.experiments["release"] = ProfilingExperiment(Path("release"))

        assert "Layout:" not in repr(manager)
        assert manager.layout_key("release") is None

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_layout_of_another_application_is_said_to_be_one(self, mock_experiment_generator, manager):
        """As when a manager is built over the experiments of another configuration. Printing it is how they are
        looked at, so it does not raise, and what does raise says which experiment and why."""
        self.generate(manager)
        mock_experiment_generator.reset_mock()
        refusal = ValueError("The layout 'mock-model' has 2 component(s), but mock configuration 'other' runs 3.")

        with mock.patch.object(MockPayuConfiguration, "layout_key", side_effect=refusal):
            lines = repr(manager).splitlines()
            index = next(index for index, line in enumerate(lines) if line.strip().startswith("'exp-0001':"))
            assert lines[index + 1].strip() == "Layout: not a layout of mock"

            message = (
                r"Experiment 'exp-0001' was given a layout that is not a layout of 'mock', the application of this "
                r"manager\. The layout 'mock-model' has 2 component\(s\), but mock configuration 'other' runs 3\. "
                r"A study has one application"
            )
            with pytest.raises(ValueError, match=message):
                manager.layout_key("exp-0001")
            with pytest.raises(ValueError, match=message):
                self.generate(manager)
            assert set(manager.status()["layout"]) == {"not a layout of mock"}

        mock_experiment_generator.assert_not_called()


class TestPlans:
    """A plan says what generating it creates, and writes nothing; generating it creates each experiment once."""

    @staticmethod
    def plan(manager, **kwargs):
        options = {"num_nodes_list": [1.0], "cores_per_node": 4, "walltime": 2.0, "allocations": MOCK_ALLOCATIONS}
        return manager.plan_scaling_experiments(**{**options, **kwargs})

    def test_planning_writes_nothing_and_needs_no_control_nor_laboratory(self, tmp_path):
        """So that a plan can be looked at anywhere, before anything is created or submitted."""
        manager = PayuManager(tmp_path / "work", tmp_path / "archive", MockPayuConfiguration())

        plan = self.plan(manager, labels={"dt": 900})

        assert not (tmp_path / "work").exists()
        assert [experiment.name for experiment in plan.experiments] == [None] * 4, "numbered when generated"
        assert list(plan.table.columns) == ["nodes", "cores", "layout", "walltime (hours)", "dt"]
        assert list(plan.table["layout"]) == [manager.application.layout_key(e.layout) for e in plan.experiments]
        assert repr(plan).splitlines()[0] == (
            "<StudyPlan of plan_scaling_experiments: 4 new experiments, 0 to regenerate, 0 already held>"
        )

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_generating_a_plan_twice_creates_nothing_twice(self, mock_experiment_generator, manager, caplog):
        plan = self.plan(manager)
        created = manager.generate(plan)

        with caplog.at_level(logging.INFO):
            again = manager.generate(plan)

        mock_experiment_generator.assert_called_once()
        names = ["exp-0001", "exp-0002", "exp-0003", "exp-0004"]
        assert created["outcome"].to_dict() == dict.fromkeys(names, "created")
        assert set(created["status"]) == {"NEW"}
        assert again["outcome"].to_dict() == dict.fromkeys(names, "skipped: already in the study")
        assert "Experiment exp-0001 has been created for this configuration since the plan was made." in caplog.text
        assert repr(self.plan(manager)) == (
            "<StudyPlan of plan_scaling_experiments: 0 new experiments, 0 to regenerate, 4 already held>"
        )

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_changes_and_labels_make_experiments_of_their_own(self, mock_experiment_generator, manager):
        """One plan per value of a setting the study varies across its sizes, each identified by its changes."""
        for dt in (900, 1800):
            manager.generate(self.plan(manager, changes={"MOM_input": {"DT": dt}}, labels={"dt": dt}))

        assert len(manager.experiments) == 8
        perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
        assert {block["MOM_input"]["DT"] for block in perturbations.values()} == {1800}
        assert "submodels" in perturbations["Experiment_1"]["config.yaml"], "beside the changes of the layout"
        status = manager.status()
        assert list(status["dt"]) == [900] * 4 + [1800] * 4
        assert manager.experiments["exp-0005"].changes == {"MOM_input": {"DT": 1800}}
        assert self.plan(manager, changes={"MOM_input": {"DT": 900}}).held == (
            "exp-0001",
            "exp-0002",
            "exp-0003",
            "exp-0004",
        )

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_each_plan_of_a_call_is_its_own(self, mock_experiment_generator, manager):
        """Changing one plan in place, between planning and generating, changes no other plan nor its record.

        Every plan of the call is made from one choice, and a file that the layout does not change, here
        `MOM_input`, is the choice's in each of them unless the plan copies it.
        """
        plan = self.plan(manager, changes={"MOM_input": {"DT": 900}}, labels={"grid": [12, 16]})
        first = plan.experiments[0]

        first.changes["MOM_input"]["DT"] = 1800
        first.stated_changes["MOM_input"]["DT"] = 1800
        first.labels["grid"].append(1)
        manager.generate(plan)

        perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
        assert [block["MOM_input"]["DT"] for block in perturbations.values()] == [1800, 900, 900, 900]
        assert [experiment.changes for experiment in manager.experiments.values()] == [
            {"MOM_input": {"DT": 1800}},
            *[{"MOM_input": {"DT": 900}}] * 3,
        ]
        assert [experiment.labels for experiment in manager.experiments.values()] == [
            {"grid": [12, 16, 1]},
            *[{"grid": [12, 16]}] * 3,
        ]

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_regenerating_plan_can_be_generated_again(self, mock_experiment_generator, manager):
        """The engine is handed the plan's own regenerating plan, so Payu's entries are added to a copy of its changes.

        Regenerating leaves the experiment FAILED, so the plan regenerates it again, and the changes of a plan that
        named an experiment or a walltime in config.yaml would be refused.
        """
        manager.generate(self.plan(manager))
        manager.experiments["exp-0002"].status = ProfilingExperimentStatus.FAILED
        plan = self.plan(manager, regenerate_failed=True)

        manager.generate(plan)
        manager.generate(plan)

        (regenerating,) = plan.experiments
        assert regenerating.changes["config.yaml"].keys() == {"submodels"}
        assert mock_experiment_generator.call_count == 3

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_changes_are_the_same_whatever_the_order_of_their_keys(self, mock_experiment_generator, manager):
        """Neither order is sorted, so that the changes held and those planned each need their keys sorted."""
        manager.generate(self.plan(manager, changes={"input.nml": {"n": 1}, "MOM_input": {"DTBT": 300, "DT": 900}}))

        assert self.plan(manager, changes={"MOM_input": {"DTBT": 300, "DT": 900}, "input.nml": {"n": 1}}).held == (
            "exp-0001",
            "exp-0002",
            "exp-0003",
            "exp-0004",
        )

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_walltime_among_the_changes_of_a_scaling_study_is_refused(self, mock_experiment_generator, manager):
        """The walltime of each size would silently replace it, so it is given once, as the walltime."""
        plan = self.plan(manager, changes={"config.yaml": {"walltime": "1:00:00"}})

        with pytest.raises(ValueError, match="set the walltime in config.yaml"):
            manager.generate(plan)

        mock_experiment_generator.assert_not_called()
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_plan_regenerating_an_experiment_forgotten_since_is_refused(self, mock_experiment_generator, manager):
        manager.generate(self.plan(manager))
        manager.experiments["exp-0002"].status = ProfilingExperimentStatus.FAILED
        plan = self.plan(manager, regenerate_failed=True)
        assert repr(plan).splitlines()[0].endswith("0 new experiments, 1 to regenerate, 3 already held>")
        assert plan.table["regenerates"].tolist() == ["exp-0002"]
        manager.forget_experiment("exp-0002")

        with pytest.raises(ValueError, match="regenerates experiment exp-0002, which this study no longer holds"):
            manager.generate(plan)

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_an_experiment_run_again_since_the_plan_is_not_rewritten(self, mock_experiment_generator, manager, caplog):
        """Its job may be running, so the engine is asked again, and only what is still FAILED is regenerated.

        Without the allocations, the plan has new experiments after it, which are still created.
        """
        manager.generate(self.plan(manager))
        manager.experiments["exp-0002"].status = ProfilingExperimentStatus.FAILED
        plan = self.plan(manager, allocations=None, regenerate_failed=True)
        assert not plan.experiments[-1].regenerating
        mock_experiment_generator.reset_mock()
        failed = manager.experiments["exp-0002"].path
        write_job_file(failed, 0, {"stage": "archive", "payu_run_status": 0})

        with caplog.at_level(logging.INFO):
            created = manager.generate(plan)

        new = [f"exp-{number:04d}" for number in range(5, 4 + len(plan.experiments))]
        perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
        assert [block["branches"][0] for block in perturbations.values()] == new
        assert created["outcome"].to_dict() == {
            "exp-0001": "skipped: already in the study",
            "exp-0002": "skipped: no longer failed",
            "exp-0003": "skipped: already in the study",
            "exp-0004": "skipped: already in the study",
            **dict.fromkeys(new, "created"),
        }
        assert created.loc["exp-0002", "status"] == "DONE"
        assert "Experiment exp-0002 is DONE now, not FAILED, so it is left as it is." in caplog.text

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_generating_says_what_became_of_every_experiment_of_the_plan(
        self, mock_experiment_generator, manager, caplog
    ):
        """In the order of the study, those left as they were included, so that a call that creates nothing says why.

        An experiment the plan found held and that the study has forgotten since is not one of them, since the study
        no longer holds it, but a warning says so. A label named as the column of outcomes has a column of its own.
        """
        manager.generate(self.plan(manager))
        manager.experiments["exp-0002"].status = ProfilingExperimentStatus.FAILED
        plan = self.plan(manager, allocations=None, regenerate_failed=True, labels={"outcome": "mine"})
        manager.forget_experiment("exp-0003")

        table = manager.generate(plan)

        created = [name for name in manager.experiments if name > "exp-0004"]
        assert not plan.experiments[-1].regenerating, "without the allocations, new layouts follow the regenerated one"
        assert len(created) == len(plan.experiments) - 1, "every experiment of the plan but the regenerated one"
        assert table["outcome"].to_dict() == {
            "exp-0001": "skipped: already in the study",
            "exp-0002": "regenerated",
            "exp-0004": "skipped: already in the study",
            **dict.fromkeys(created, "created"),
        }
        assert list(table.index) == list(manager.experiments)
        assert list(table.columns) == ["outcome", "status", "ncpus", "layout", "outcome (label)"]
        assert table.loc[created[0], "outcome (label)"] == "mine"
        assert "Experiment exp-0003, which the study held when the plan was made, is no longer held" in caplog.text

    def test_the_plan_of_another_study_is_refused(self, manager, tmp_path):
        """Its changes are what another application, or another study's, comes to."""
        other = PayuManager(
            tmp_path / "other", tmp_path / "other-archive", MockPayuConfiguration(), MOCK_CONTROL, lab_dir=tmp_path
        )

        with pytest.raises(ValueError, match="The plan was made by the study of MockPayuConfiguration 'mock' in"):
            manager.generate(self.plan(other))

    def test_a_label_named_as_a_column_of_the_plan_has_a_column_of_its_own(self, manager):
        plan = self.plan(manager, labels={"cores": "all of them"})

        assert set(plan.table["cores"]) == {4}
        assert set(plan.table["cores (label)"]) == {"all of them"}

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_an_experiment_found_again_keeps_its_labels_with_a_warning(
        self, mock_experiment_generator, manager, caplog
    ):
        manager.generate(self.plan(manager))

        with caplog.at_level(logging.WARNING):
            plan = self.plan(manager, labels={"dt": 900})

        assert plan.held == ("exp-0001", "exp-0002", "exp-0003", "exp-0004")
        assert "Experiment exp-0001 keeps the labels it has, {}, and not those of the plan" in caplog.text

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_regenerated_experiment_keeps_its_labels_with_a_warning(self, mock_experiment_generator, manager, caplog):
        """Only the experiments created are given the plan's labels, so the plan shows those it keeps."""
        manager.generate(self.plan(manager, labels={"dt": 900}))
        manager.experiments["exp-0002"].status = ProfilingExperimentStatus.FAILED

        with caplog.at_level(logging.WARNING):
            plan = self.plan(manager, regenerate_failed=True, labels={"dt": 1800})

        assert plan.table["regenerates"].tolist() == ["exp-0002"]
        assert plan.table["dt"].tolist() == [900]
        assert (
            "Experiment exp-0002 keeps the labels it has, {'dt': 900}, and not those of the plan it is" in caplog.text
        )

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_label_named_regenerates_is_under_one_column_in_every_row(self, mock_experiment_generator, manager):
        """Only some rows regenerate an experiment, and the label does not take the plan's column in the others.

        A row with nothing in a column has an empty cell there, not NaN.
        """
        manager.generate(self.plan(manager))
        manager.experiments["exp-0002"].status = ProfilingExperimentStatus.FAILED
        manager.forget_experiment("exp-0004")

        plan = self.plan(manager, regenerate_failed=True, labels={"regenerates": "yes"})

        assert plan.table["regenerates"].tolist() == ["exp-0002", ""]
        assert plan.table["regenerates (label)"].tolist() == ["", "yes"]

    def test_an_added_experiment_says_nothing_of_the_managers_control(self, manager):
        """It was not made from that control, nor in the study's laboratory, so the history does not claim either."""
        (manager.work_dir / "release").mkdir(parents=True)

        manager.add_experiment_from_directory("release", Path("release"))

        (entry,) = manager._read_study()["history"]
        assert manager.control is not None and manager.laboratory is not None
        assert (entry["control"], entry["engine"]) == (None, {})


class TestConfigurationChoices:
    """Experiments of configuration choices, as the experiment generator is asked for them."""

    WALLTIME = {"config.yaml": {"walltime": "2:00:00"}}
    ROUNDROBIN = {"ice_in": {"domain_nml": {"distribution_type": "'roundrobin'"}}}

    @staticmethod
    def blocks(mock_experiment_generator):
        """The perturbation blocks of the last call to the generator, keyed by their one branch."""
        perturbations = mock_experiment_generator.call_args[0][0]["Perturbation_Experiment"]
        assert all(len(block["branches"]) == 1 for block in perturbations.values())
        return {block["branches"][0]: block for block in perturbations.values()}

    @staticmethod
    def layouts(manager):
        """The four layouts of the mock model on 4 cores, as a study would find them."""
        return manager.select_layouts(4, allocations=MOCK_ALLOCATIONS)

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_choice_without_a_layout_writes_what_it_states(self, mock_experiment_generator, manager):
        manager.control_options = {"some": "option"}
        manager.generate(
            manager.plan_experiments(
                [ConfigurationChoice(self.WALLTIME), ConfigurationChoice({**self.WALLTIME, **self.ROUNDROBIN})]
            )
        )

        mock_experiment_generator.assert_called_once()
        config = mock_experiment_generator.call_args[0][0]
        assert config["Control_Experiment"] == {
            "some": "option",
            "config.yaml": {"laboratory": str(manager.laboratory), "experiment": "ctrl"},
        }
        assert self.blocks(mock_experiment_generator) == {
            "exp-0001": {"branches": ["exp-0001"], "config.yaml": {"walltime": "2:00:00", "experiment": "exp-0001"}},
            "exp-0002": {
                "branches": ["exp-0002"],
                "config.yaml": {"walltime": "2:00:00", "experiment": "exp-0002"},
                **self.ROUNDROBIN,
            },
        }
        assert manager.experiments["exp-0002"].path == manager.work_dir / "exp-0002" / "config"
        assert manager.experiments["exp-0002"].layout is None

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_choice_stating_no_walltime_keeps_that_of_the_control(self, mock_experiment_generator, manager):
        manager.generate(manager.plan_experiments([ConfigurationChoice(self.ROUNDROBIN)]))

        assert self.blocks(mock_experiment_generator)["exp-0001"]["config.yaml"] == {"experiment": "exp-0001"}

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_changes_of_a_choice_are_left_as_they_were(self, mock_experiment_generator, manager):
        """The name Payu needs is added to what the generator is given, not to what the study stated."""
        changes = {"config.yaml": {"walltime": "2:00:00"}}

        manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        assert changes == {"config.yaml": {"walltime": "2:00:00"}}
        assert manager.experiments["exp-0001"].changes == {"config.yaml": {"walltime": "2:00:00"}}

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_choice_with_a_layout_is_merged_over_what_the_layout_comes_to(self, mock_experiment_generator, manager):
        layout = self.layouts(manager)[0]

        manager.generate(
            manager.plan_experiments([ConfigurationChoice({**self.WALLTIME, **self.ROUNDROBIN}, layout=layout)])
        )

        assert self.blocks(mock_experiment_generator)["exp-0001"] == {
            "branches": ["exp-0001"],
            "config.yaml": {
                "submodels": [[{"ncpus": 2}, {"ncpus": 2}]],
                "walltime": "2:00:00",
                "experiment": "exp-0001",
            },
            **self.ROUNDROBIN,
        }

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_choice_has_the_last_word_and_the_layout_keeps_the_rest(self, mock_experiment_generator, manager):
        """Mappings are merged key by key at every depth, and a value both give is the choice's."""
        layout = self.layouts(manager)[0]
        of_the_layout = {
            "config.yaml": {"ncpus": 4},
            "ice_in": {"domain_nml": {"nprocs": 2, "distribution_type": "'cartesian'"}, "grid_nml": {"ncat": 5}},
        }

        with mock.patch.object(manager.application, "config_changes", return_value=of_the_layout):
            manager.generate(manager.plan_experiments([ConfigurationChoice(self.ROUNDROBIN, layout=layout)]))

        block = self.blocks(mock_experiment_generator)["exp-0001"]
        assert block["ice_in"] == {
            "domain_nml": {"nprocs": 2, "distribution_type": "'roundrobin'"},
            "grid_nml": {"ncat": 5},
        }
        assert block["config.yaml"] == {"ncpus": 4, "experiment": "exp-0001"}
        # What the application returned may be something it holds, so it is not written into.
        assert of_the_layout["ice_in"]["domain_nml"]["distribution_type"] == "'cartesian'"
        assert "experiment" not in of_the_layout["config.yaml"]

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_value_of_another_kind_replaces_what_the_layout_gives(self, mock_experiment_generator, manager):
        """Only two lists are refused: a list may replace a number, and a number a mapping."""
        layout = self.layouts(manager)[0]
        of_the_layout = {"ice_in": {"domain_nml": {"nprocs": 2}, "grid_nml": {"ncat": 5}}}

        with mock.patch.object(manager.application, "config_changes", return_value=of_the_layout):
            manager.generate(
                manager.plan_experiments(
                    [
                        ConfigurationChoice(
                            {"ice_in": {"domain_nml": {"nprocs": [[1, 2]]}, "grid_nml": 7}}, layout=layout
                        )
                    ]
                )
            )

        assert self.blocks(mock_experiment_generator)["exp-0001"]["ice_in"] == {
            "domain_nml": {"nprocs": [[1, 2]]},
            "grid_nml": 7,
        }

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_list_given_by_both_is_refused(self, mock_experiment_generator, manager):
        """The generator merges a list position by position, which is not for this package to reproduce."""
        layout = self.layouts(manager)[0]
        choice = ConfigurationChoice({"config.yaml": {"submodels": [["PRESERVE", {"input": ["forcing"]}]]}}, layout)

        with pytest.raises(ValueError, match="give a list for config.yaml > submodels, and two lists cannot be merged"):
            manager.generate(manager.plan_experiments([choice]))

        mock_experiment_generator.assert_not_called()
        assert manager.experiments == {}
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "so no number was taken"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_record_keeps_the_layout_and_only_what_the_choice_states(self, mock_experiment_generator, manager):
        layout = self.layouts(manager)[0]

        manager.generate(
            manager.plan_experiments(
                [ConfigurationChoice(self.ROUNDROBIN, layout=layout, labels={"distribution": "roundrobin"})]
            )
        )

        record = json.loads((manager.work_dir / "exp-0001" / RECORD_FILENAME).read_text())
        assert record["changes"] == self.ROUNDROBIN, "and not what the layout comes to as well"
        assert record["labels"] == {"distribution": "roundrobin"}
        assert record["layout"]["n_cores"] == 4
        assert manager.layout_key("exp-0001") == manager.application.layout_key(layout)

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_one_layout_with_other_changes_is_another_experiment(self, mock_experiment_generator, manager):
        layout = self.layouts(manager)[0]

        manager.generate(
            manager.plan_experiments(
                [ConfigurationChoice(layout=layout), ConfigurationChoice(self.ROUNDROBIN, layout=layout)]
            )
        )

        assert list(manager.experiments) == ["exp-0001", "exp-0002"]
        assert manager.layout_key("exp-0001") == manager.layout_key("exp-0002")

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_same_changes_on_another_layout_are_another_experiment(self, mock_experiment_generator, manager):
        first, second, *_ = self.layouts(manager)

        manager.generate(
            manager.plan_experiments(
                [
                    ConfigurationChoice(self.ROUNDROBIN, layout=first),
                    ConfigurationChoice(self.ROUNDROBIN, layout=second),
                ]
            )
        )
        mock_experiment_generator.reset_mock()
        manager.generate(
            manager.plan_experiments(
                [ConfigurationChoice(self.ROUNDROBIN, layout=second), ConfigurationChoice(self.ROUNDROBIN)]
            )
        )

        assert list(self.blocks(mock_experiment_generator)) == ["exp-0003"], "the choice with no layout"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_an_experiment_of_a_scaling_study_is_its_layout_with_no_changes(self, mock_experiment_generator, manager):
        """The two generating methods add to one study, and neither creates what the other has."""
        first, second, *_ = self.layouts(manager)
        manager.generate(manager.plan_experiments([ConfigurationChoice(layout=first)]))

        manager.generate(
            manager.plan_scaling_experiments(
                num_nodes_list=[1.0], cores_per_node=4, walltime=2.0, allocations=MOCK_ALLOCATIONS
            )
        )
        assert list(manager.experiments) == ["exp-0001", "exp-0002", "exp-0003", "exp-0004"]
        mock_experiment_generator.reset_mock()

        manager.generate(manager.plan_experiments([ConfigurationChoice(layout=second)]))
        mock_experiment_generator.assert_not_called()

    @pytest.mark.parametrize("key", ["laboratory", "experiment"])
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_a_choice_naming_what_the_manager_sets_is_refused(self, mock_experiment_generator, manager, key):
        choice = ConfigurationChoice({"config.yaml": {"walltime": "2:00:00", key: "mine"}})

        with pytest.raises(ValueError, match=rf"set \['{key}'\] in config.yaml, which the manager sets itself"):
            manager.generate(manager.plan_experiments([choice]))

        mock_experiment_generator.assert_not_called()
        assert manager.experiments == {}
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @pytest.mark.parametrize("key", ["./config.yaml", "config.yaml/", "ice/../config.yaml"])
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_config_yaml_by_another_spelling_is_refused(self, mock_experiment_generator, manager, key):
        """The refusals of the laboratory and the experiment read the changes under 'config.yaml' alone, so these would
        escape them: the generator writes './config.yaml' beside the changes keyed 'config.yaml', and drops
        'config.yaml/'."""
        choice = ConfigurationChoice({key: {"laboratory": "/scratch/tm70/elsewhere"}})

        with pytest.raises(ValueError, match=rf"The changes of an experiment name config.yaml as '{re.escape(key)}'"):
            manager.generate(manager.plan_experiments([choice]))

        mock_experiment_generator.assert_not_called()
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "nor is a number taken"

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_same_key_in_another_file_is_none_of_payus(self, mock_experiment_generator, manager):
        manager.generate(manager.plan_experiments([ConfigurationChoice({"ice_in": {"experiment": "mine"}})]))

        assert self.blocks(mock_experiment_generator)["exp-0001"]["ice_in"] == {"experiment": "mine"}

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_engine_options_are_in_the_history(self, mock_experiment_generator, manager):
        manager.control_options = {"some": "option"}
        manager.generate(manager.plan_experiments([ConfigurationChoice(self.WALLTIME)]))

        (entry,) = manager._read_study()["history"]
        assert entry["call"] == "generate(plan_experiments)"
        assert entry["engine"] == {"laboratory": str(manager.laboratory), "control_options": {"some": "option"}}


class TestMissingValues:
    """A table shows neither NaN nor None where an experiment has no value, and its numbers can still be sorted.

    A number is missing as the `<NA>` of a nullable type, so that the numbers known stay integers, and text is empty.

    The study is one of block sizes with a spin-up, as a notebook makes it: two experiments with a layout and a label of
    their own, and a spin-up that keeps the layout of the control and has another label.
    """

    SPIN_UP = ConfigurationChoice({"config.yaml": {"walltime": "2:00:00"}}, labels={"stage": "spin-up"})

    @classmethod
    def study(cls, manager):
        """Generates the study, and returns the table that generating the spin-up returned."""
        layouts = manager.select_layouts(4, allocations=MOCK_ALLOCATIONS)[:2]
        choices = [
            ConfigurationChoice(layout=layout, labels={"blocks per rank": blocks})
            for blocks, layout in zip((5, 8), layouts, strict=True)
        ]
        manager.generate(manager.plan_experiments(choices))
        spin_up = manager.generate(manager.plan_experiments([cls.SPIN_UP]))
        manager.experiments["exp-0001"].ncpus = 312
        return spin_up

    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_status_of_the_study(self, mock_experiment_generator, manager):
        self.study(manager)

        status = manager.status()

        assert status.loc["exp-0003", ["layout", "stage"]].tolist() == ["keeps the layout of the control", "spin-up"]
        assert status.loc["exp-0003", ["ncpus", "blocks per rank"]].isna().all()
        assert status.loc["exp-0001", ["ncpus", "blocks per rank", "stage"]].tolist() == [312, 5, ""]
        assert {status[name].dtype for name in ("ncpus", "blocks per rank")} == {pd.Int64Dtype()}, "integers stay so"
        assert list(status.index[status["stage"] == "spin-up"]) == ["exp-0003"], "as a notebook picks it out"
        assert status.sort_values("blocks per rank").index[-1] == "exp-0003", "a missing number sorts last"
        assert list(status.index[status["ncpus"] > 0]) == ["exp-0001"], "a missing number compares as False"
        assert status["blocks per rank"].max() == 8

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_tables_of_the_calls(self, mock_experiment_generator, mock_experiment_runner, manager):
        spin_up = self.study(manager)

        assert spin_up.loc["exp-0003", "layout"] == "keeps the layout of the control", "alone in its column too"
        for table in (manager.run_experiments(), manager.archive_experiments()):
            assert table.loc["exp-0003", "blocks per rank"] is pd.NA
            assert table.loc["exp-0002", "stage"] == ""
            assert table["blocks per rank"].dtype == pd.Int64Dtype()

    def test_a_plan_of_a_choice_without_a_layout(self, manager):
        """Says that the experiment keeps the layout of the control, whose number of cores it does not know."""
        layout = manager.select_layouts(4, allocations=MOCK_ALLOCATIONS)[0]

        plan = manager.plan_experiments([self.SPIN_UP, ConfigurationChoice(layout=layout)])

        assert plan.table["layout"].tolist() == [
            "keeps the layout of the control",
            manager.application.layout_key(layout),
        ]
        assert plan.table["cores"].tolist() == [pd.NA, 4]
        assert plan.table["cores"].dtype == pd.Int64Dtype()
        assert plan.table["stage"].tolist() == ["spin-up", ""]
