# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from unittest import mock

import pytest
import xarray as xr
from access.config import Domain, FixedAllocation, RootAllocation
from conftest import write_suite_conf

from access.profiling.control import ExistingDirectoryControlSource, GitControlSource
from access.profiling.cylc_manager import CylcRoseManager, _suite_name, _walltime_duration
from access.profiling.cylc_parser import CylcDBReader, CylcProfilingParser
from access.profiling.experiment import (
    RECORD_FILENAME,
    ConfigurationChoice,
    ExperimentPlan,
    ProfilingExperiment,
    ProfilingExperimentStatus,
    ProfilingLog,
    component_cores,
)
from access.profiling.manager import STUDY_FILENAME, ProfilingManager
from access.profiling.metrics import pemax, tmax
from access.profiling.results import Region
from access.profiling.rose_configuration import RoseProcessGrid, RoseSuiteConfiguration, read_section
from access.profiling.run_length import MODEL_YEARS


def mock_configuration(**kwargs) -> RoseSuiteConfiguration:
    """Returns a rose suite configuration for these tests, overridden by whatever a test needs.

    Args:
        **kwargs: Fields to set, the rest those of a suite running one UM, its process grid over an 8 by 8 grid
            stated in one variable, `um_layout`.

    Returns:
        RoseSuiteConfiguration: The configuration.
    """
    fields = {
        "name": "mock",
        "model_name": "Mock",
        "components": (RoseProcessGrid(name="UM", token="atm", variables=("um_layout",), grid=Domain((8, 8))),),
        "parsers": {"fake-parser": mock.MagicMock()},
    }
    fields.update(kwargs)
    return RoseSuiteConfiguration(**fields)


def mock_manager(work_dir: Path, archive_dir: Path, **kwargs) -> CylcRoseManager:
    """Returns a Cylc Rose manager over mock_configuration(**kwargs)."""
    return CylcRoseManager(work_dir, archive_dir, mock_configuration(**kwargs))


@pytest.fixture()
def manager(tmp_path):
    return mock_manager(tmp_path / "work", tmp_path / "archive")


class TestParseStatus:
    """The state a suite reached, read back from the states and the run statuses Cylc records per task."""

    @staticmethod
    def _suite_db(run_path, tasks, states=None, pending=None, removed=None):
        """Writes a cylc-suite.db recording the attempts at each task, `task<i>`, and the state Cylc left it in.

        Args:
            run_path (Path): The run directory.
            tasks (list): The run status of each task's one attempt, or the list of the run statuses of its attempts.
            states (dict[str, str] | None): The state of a task, by name, where it is not the one its latest attempt
                leaves it in: `succeeded` for 0, `running` for None and `failed` for any other run status.
            pending (dict[str, str] | None): The state of each task that has no attempt, by name, as one not yet
                submitted has. Such a task is in the task pool.
            removed (dict[str, str] | None): The state of each task that has no attempt and that Cylc removed from
                the task pool, by name, as a suicide trigger removes one. Its last state stays in task_states.

        The tasks with attempts stay in the task pool in the state they finished in, as Cylc 7 keeps them.
        """
        run_path.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(run_path / "cylc-suite.db")) as connection, connection:
            connection.execute("CREATE TABLE task_jobs (cycle TEXT, name TEXT, submit_num INTEGER, run_status INTEGER)")
            connection.execute("CREATE TABLE task_states (name TEXT, cycle TEXT, status TEXT)")
            connection.execute("CREATE TABLE task_pool (cycle TEXT, name TEXT, status TEXT)")
            for i, attempts in enumerate(tasks):
                name = f"task{i}"
                attempts = attempts if isinstance(attempts, list) else [attempts]
                connection.executemany(
                    "INSERT INTO task_jobs VALUES ('1', ?, ?, ?)",
                    [(name, number, status) for number, status in enumerate(attempts, start=1)],
                )
                state = {0: "succeeded", None: "running"}.get(attempts[-1], "failed")
                state = (states or {}).get(name, state)
                connection.execute("INSERT INTO task_states VALUES (?, '1', ?)", (name, state))
                connection.execute("INSERT INTO task_pool VALUES ('1', ?, ?)", (name, state))
            connection.executemany("INSERT INTO task_states VALUES (?, '1', ?)", (pending or {}).items())
            connection.executemany("INSERT INTO task_pool VALUES ('1', ?, ?)", (pending or {}).items())
            connection.executemany("INSERT INTO task_states VALUES (?, '1', ?)", (removed or {}).items())

    def test_every_task_succeeded_is_done(self, manager, tmp_path):
        self._suite_db(tmp_path, [0, 0, 0])
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.DONE

    def test_any_task_failed_is_failed(self, manager, tmp_path):
        """Even with others still going: one failed task is enough to say the suite did not succeed."""

        self._suite_db(tmp_path, [0, 1, None])
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.FAILED

    def test_a_task_with_no_status_yet_is_still_running(self, manager, tmp_path):
        self._suite_db(tmp_path, [0, None])
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.RUNNING

    def test_a_task_cylc_runs_again_is_still_running(self, manager, tmp_path):
        """Its attempt failed, but the suite retries it, as ACCESS-AM3's suites retry atmos_main once."""
        self._suite_db(tmp_path, [0, 1], states={"task1": "retrying"})
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.RUNNING

    def test_a_task_that_succeeded_when_run_again_is_done(self, manager, tmp_path):
        """Only its latest attempt counts, so the attempt that failed before does not fail the suite for good."""
        self._suite_db(tmp_path, [0, [1, 0]])
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.DONE

    def test_an_attempt_that_never_ran_does_not_keep_the_suite_running(self, manager, tmp_path):
        """Its job could not be submitted, so it has no run status, but the attempt after it succeeded."""
        self._suite_db(tmp_path, [[None, 0]])
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.DONE

    def test_a_task_whose_job_could_not_be_submitted_is_failed(self, manager, tmp_path):
        """Its attempt has no run status, as one still going has none, but Cylc has given up on it."""
        self._suite_db(tmp_path, [0, None], states={"task1": "submit-failed"})
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.FAILED

    @pytest.mark.parametrize("state", ["waiting", "runahead", "queued", "ready", "held"])
    def test_a_task_still_to_run_keeps_the_suite_running(self, manager, tmp_path, state):
        """As between two tasks, or in a suite stopped before its last one: every job submitted so far succeeded, but
        a task has not been submitted. Read as done, the suite would be archived, and never looked at again."""
        self._suite_db(tmp_path, [0, 0], pending={"task2": state})
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.RUNNING

    def test_a_task_removed_while_waiting_does_not_keep_the_suite_running(self, manager, tmp_path):
        """A suicide trigger removes a task from the pool, and task_states keeps the state it was removed in, which
        the suite, finished, never changes."""
        self._suite_db(tmp_path, [0, 0], removed={"task2": "waiting"})
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.DONE

    def test_an_expired_task_does_not_keep_the_suite_running(self, manager, tmp_path):
        """Cylc expires a task that is too late to run, and the suite finishes without it."""
        self._suite_db(tmp_path, [0], pending={"task1": "expired"})
        assert manager.parse_status(Path("/fake/expt"), tmp_path) == ProfilingExperimentStatus.DONE

    @pytest.mark.parametrize("name", ["run#2", "what?", "a%20b"])
    def test_a_run_directory_named_with_what_a_uri_reads_is_read(self, manager, tmp_path, name):
        """The database is opened by a URI, in which '#' starts a fragment, '?' a query and '%20' is a blank. Unescaped,
        another file is opened, created empty where it does not exist, and the status is lost."""
        self._suite_db(tmp_path / name, [0])

        assert manager.parse_status(Path("/fake/expt"), tmp_path / name) == ProfilingExperimentStatus.DONE
        assert sorted(path.name for path in tmp_path.iterdir()) == [name], "nothing is created beside it"

    def test_a_run_directory_named_relative_to_the_working_directory_is_read(self, manager, tmp_path):
        """As `add_rose_experiment` keeps a relative `run_path`: a file URI names an absolute path."""
        self._suite_db(tmp_path / "run#2", [0])

        run_path = Path(os.path.relpath(tmp_path / "run#2"))
        assert manager.parse_status(Path("/fake/expt"), run_path) == ProfilingExperimentStatus.DONE

    def test_no_task_recorded_yet_says_nothing(self, manager, tmp_path):
        self._suite_db(tmp_path, [])
        assert manager.parse_status(Path("/fake/expt"), tmp_path) is None

    def test_an_unreadable_database_says_nothing(self, manager, tmp_path):
        """A file that is there but is not a database, as an interrupted suite can leave behind."""

        (tmp_path / "cylc-suite.db").write_text("this is not a database")
        assert manager.parse_status(Path("/fake/expt"), tmp_path) is None

    def test_no_database_says_nothing(self, manager, tmp_path):
        assert manager.parse_status(Path("/fake/expt"), tmp_path) is None

    def test_no_run_directory_says_nothing(self, manager):
        assert manager.parse_status(Path("/fake/expt"), None) is None


@mock.patch("access.profiling.cylc_manager.Path.glob")
def test_parse_profiling_logs(mock_path_glob, manager):
    """Test the parse_profiling_logs method of CylcRoseManager with missing directories."""

    run_path = Path("/fake/run_path")

    # no component log files
    mock_path_glob.return_value = []
    with pytest.raises(RuntimeError):
        manager.profiling_logs(Path("/fake/path"), run_path)
    mock_path_glob.assert_called_once()

    # component log files are present
    mock_path_glob.reset_mock()
    mock_path_glob.return_value = [Path("/fake/run_path/cycle1/task1/NN/job.out")]
    # return something "valid" for the cylc loc and db, but fail to read the component log.
    logs = manager.profiling_logs(Path("/fake/path"), run_path)
    mock_path_glob.assert_called_once()
    assert "cylc_suite_log" in logs
    assert isinstance(logs["cylc_suite_log"][0].parser, CylcProfilingParser)
    assert "cylc_tasks" in logs
    assert isinstance(logs["cylc_tasks"][0].parser, CylcDBReader)
    assert "task1_cyclecycle1_fake-parser" in logs
    assert isinstance(logs["task1_cyclecycle1_fake-parser"][0].parser, mock.MagicMock)


def test_profiling_logs_requires_run_path(manager):
    """Cylc profiling logs live in the run directory, so run_path is required."""

    with pytest.raises(ValueError, match="Cylc run_path is required"):
        manager.profiling_logs(Path("/fake/path"))


def test_profiling_logs_uses_run_path(tmp_path, manager):
    """Cylc runtime logs should be resolved from run_path when it is provided."""

    exp_path = tmp_path / "experiment"
    run_path = tmp_path / "runs"
    job_out = run_path / "log/job/cycle1/task1/NN/job.out"
    job_out.parent.mkdir(parents=True)
    job_out.touch()

    logs = manager.profiling_logs(exp_path, run_path)

    assert logs["cylc_suite_log"][0].filepath == run_path / "log/suite/log"
    assert logs["cylc_tasks"][0].filepath == run_path / "cylc-suite.db"
    assert logs["task1_cyclecycle1_fake-parser"][0].filepath == job_out

    # Cylc has no concept of repeated runs, so every log is the single run 0
    assert all(set(runs) == {0} for runs in logs.values())


def test_a_task_log_no_parser_reads_stops_nothing(tmp_path, manager):
    """A suite runs tasks whose logs no parser reads, such as one installing the inputs, and every parser is tried on
    every task, so each task log is optional. The suite's own log and its database are not."""

    run_path = tmp_path / "runs"
    for task in ("install", "atmos"):
        job_out = run_path / f"log/job/cycle1/{task}/NN/job.out"
        job_out.parent.mkdir(parents=True)
        job_out.touch()

    logs = manager.profiling_logs(tmp_path / "experiment", run_path)

    assert {name: runs[0].optional for name, runs in logs.items()} == {
        "cylc_suite_log": False,
        "cylc_tasks": False,
        "install_cyclecycle1_fake-parser": True,
        "atmos_cyclecycle1_fake-parser": True,
    }


def test_parse_ncpus(tmp_path, manager):
    """The layout's CPUs, read from the variables of the suite's rose-suite.conf."""

    with pytest.raises(FileNotFoundError, match="Could not find suitable config file"):
        manager.parse_ncpus(tmp_path)

    (tmp_path / "rose-suite.conf").write_text("[env]\num_layout = 2,3\n")
    with pytest.raises(ValueError, match=r"has no section \[jinja2:suite.rc\] in use"):
        manager.parse_ncpus(tmp_path)

    write_suite_conf(tmp_path, {"another_var": "another_value"})
    with pytest.raises(ValueError, match="Cannot find the variable um_layout"):
        manager.parse_ncpus(tmp_path)

    write_suite_conf(tmp_path, {"um_layout": "2,3"})
    assert manager.parse_ncpus(tmp_path) == 6


def test_parse_ncpus_uses_run_path(tmp_path, manager):
    """The separate Cylc run directory is the source of truth when both configs exist."""

    exp_path = tmp_path / "experiment"
    run_path = tmp_path / "runs"
    write_suite_conf(exp_path, {"um_layout": "9,9"})
    write_suite_conf(run_path, {"um_layout": "2,3"}, "log/rose-suite-run.conf")

    assert manager.parse_ncpus(exp_path, run_path) == 6


class TestRequestedNcpus:
    """The CPUs a suite occupied are those its job asked PBS for, which may be more than its layout puts to work."""

    @staticmethod
    def job_script(run_path, task, *directives, cycle="19820101T0000Z", attempt="01"):
        """Writes the job script of a task's latest attempt, with the given PBS directives, as Cylc 7 writes it."""
        attempt_dir = run_path / "log/job" / cycle / task / attempt
        attempt_dir.mkdir(parents=True)
        (attempt_dir.parent / "NN").symlink_to(attempt)
        lines = [
            "#!/bin/bash -l",
            "#",
            "# ++++ THIS IS A CYLC TASK JOB SCRIPT ++++",
            f"# Task: {task}.{cycle}",
            "# Job submit method: pbs",
            "",
            "# DIRECTIVES:",
            f"#PBS -N {task}.{cycle}.u-aa123",
            "#PBS -l walltime=3600",
            "#PBS -q normal",
            *(f"#PBS {directive}" for directive in directives),
            "#PBS -P tm70",
            "export CYLC_DIR='/g/data/hr22/apps/cylc7/cylc_7.9.9'",
        ]
        (attempt_dir / "job").write_text("\n".join(lines) + "\n")

    @pytest.fixture()
    def paths(self, tmp_path):
        """An experiment whose layout puts 6 CPUs to work, and its run directory."""
        exp_path = tmp_path / "experiment"
        write_suite_conf(exp_path, {"um_layout": "2,3"})
        run_path = tmp_path / "runs"
        run_path.mkdir()
        return exp_path, run_path

    def test_the_job_of_the_layout_fills_a_node(self, manager, paths):
        exp_path, run_path = paths
        self.job_script(run_path, "atmos_main", "-l ncpus=48", "-l mem=192GB")

        assert manager.parse_ncpus(exp_path, run_path) == 48

    def test_the_smallest_request_covering_the_layout_is_that_of_its_job(self, manager, paths):
        """Smaller jobs are other tasks, and so are larger ones, the layout's own job being what rounds it up."""
        exp_path, run_path = paths
        self.job_script(run_path, "install_cold", "-l ncpus=1")
        self.job_script(run_path, "atmos_main", "-l ncpus=48")
        self.job_script(run_path, "atmos_main", "-l ncpus=48", cycle="19820201T0000Z")
        self.job_script(run_path, "big_postproc", "-l ncpus=96")

        assert manager.parse_ncpus(exp_path, run_path) == 48

    def test_only_the_latest_attempt_counts(self, manager, paths):
        exp_path, run_path = paths
        self.job_script(run_path, "atmos_main", "-l ncpus=48", attempt="02")
        (run_path / "log/job/19820101T0000Z/atmos_main/01").mkdir()
        (run_path / "log/job/19820101T0000Z/atmos_main/01/job").write_text("#PBS -l ncpus=24\n")

        assert manager.parse_ncpus(exp_path, run_path) == 48

    def test_a_request_among_other_resources(self, manager, paths):
        exp_path, run_path = paths
        self.job_script(run_path, "atmos_main", "-l mem=192GB,ncpus=48,jobfs=10GB")

        assert manager.parse_ncpus(exp_path, run_path) == 48

    @pytest.mark.parametrize(
        "directives",
        [(), ("-l ncpus=1",), ("-l select=1:ncpus=48",)],
        ids=["no request", "no request covering the layout", "chunks"],
    )
    def test_without_a_request_covering_the_layout(self, manager, paths, caplog, directives):
        """The layout's own count is reported then, as it is without a run directory."""
        exp_path, run_path = paths
        self.job_script(run_path, "atmos_main", *directives)

        with caplog.at_level(logging.DEBUG, logger="access.profiling.cylc_manager"):
            assert manager.parse_ncpus(exp_path, run_path) == 6
        assert "asked PBS for the 6 CPUs of the layout" in caplog.text

    def test_without_a_run_directory(self, manager, paths):
        exp_path, _ = paths

        assert manager.parse_ncpus(exp_path) == 6


class TestLogsOfTasksInLargerJobs:
    """The logs of a suite are not checked against its CPUs, since a task can run in a larger job than the layout."""

    def test_a_log_naming_a_pe_beyond_the_job_of_the_layout_is_kept(self, tmp_path):
        """The layout runs in a job of 48 CPUs, and the log of a task in a job of 96 names PE 60."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        write_suite_conf(manager.work_dir / "u-aa123", {"um_layout": "2,3"})
        manager.add_rose_experiment("u-aa123")
        manager.experiments["u-aa123"].status = ProfilingExperimentStatus.DONE
        parser = mock.Mock(spec=CylcProfilingParser)
        parser.metrics = [pemax]
        parser.parse.return_value = {"region": ["glm_um_fcst"], pemax: [60]}
        log = ProfilingLog(tmp_path / "job.out", parser, optional=True)

        with (
            mock.patch.object(manager, "parse_ncpus", return_value=48),
            mock.patch.object(manager, "profiling_logs", return_value={"um": {0: log}}),
        ):
            results = manager.parse_profiling_data()

        assert results.experiments["u-aa123"].ncpus == 48
        assert list(results.experiments["u-aa123"].data["um"][pemax].pint.dequantify().values) == [60]


class TestAddRoseExperiment:
    """A suite is added with the status its run directory records, or as NEW where there is no run of it."""

    ROSE = "u-aa123"

    @pytest.fixture()
    def manager(self, tmp_path):
        manager = mock_manager(tmp_path / "roses", tmp_path / "archive")
        (manager.work_dir / self.ROSE).mkdir(parents=True)
        return manager

    @pytest.mark.parametrize(
        ("statuses", "expected"),
        [
            ([0, 0], ProfilingExperimentStatus.DONE),
            ([0, 1], ProfilingExperimentStatus.FAILED),
            ([0, None], ProfilingExperimentStatus.RUNNING),
        ],
        ids=["succeeded", "failed", "running"],
    )
    def test_a_suite_that_has_run(self, manager, tmp_path, statuses, expected):
        run_path = tmp_path / "cylc-run" / self.ROSE
        TestParseStatus._suite_db(run_path, statuses)

        manager.add_rose_experiment(self.ROSE, run_path=run_path)

        experiment = manager.experiments[self.ROSE]
        assert experiment.path == manager.work_dir / self.ROSE
        assert experiment.run_path == run_path
        assert experiment.status == expected

    @mock.patch("access.profiling.cylc_manager.subprocess.run")
    def test_a_suite_still_to_run_is_new_and_runs(self, mock_subprocess, manager, tmp_path):
        """Its run directory is where Cylc will run it, so it is kept, for its status to be read from once it does."""
        run_path = tmp_path / "cylc-run" / self.ROSE

        manager.add_rose_experiment(self.ROSE, run_path=run_path)

        assert manager.experiments[self.ROSE].status == ProfilingExperimentStatus.NEW
        assert manager.experiments[self.ROSE].run_path == run_path

        manager.run_experiments()

        mock_subprocess.assert_called_once_with(
            ["rose", "suite-run"], cwd=manager.work_dir / self.ROSE, check=True, capture_output=True, text=True
        )
        assert manager.experiments[self.ROSE].status == ProfilingExperimentStatus.RUNNING

        TestParseStatus._suite_db(run_path, [0])
        manager.update_statuses()
        assert manager.experiments[self.ROSE].status == ProfilingExperimentStatus.DONE

    def test_a_run_directory_given_as_a_string(self, manager, tmp_path):
        """As a notebook types it, which is read as the path it names."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        TestParseStatus._suite_db(run_path, [0])

        manager.add_rose_experiment(self.ROSE, run_path=str(run_path))

        assert manager.experiments[self.ROSE].run_path == run_path
        assert manager.experiments[self.ROSE].status == ProfilingExperimentStatus.DONE

    def test_a_tilde_in_the_run_directory_is_the_home_directory(self, manager, tmp_path):
        """As the run directory is described, `~/cylc-run/<suite>`. Read as a relative path, the suite stays NEW."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        TestParseStatus._suite_db(run_path, [0])

        with mock.patch.dict("os.environ", {"HOME": str(tmp_path)}):
            manager.add_rose_experiment(self.ROSE, run_path=f"~/cylc-run/{self.ROSE}")

        assert manager.experiments[self.ROSE].run_path == run_path
        assert manager.experiments[self.ROSE].status == ProfilingExperimentStatus.DONE

    def test_a_relative_run_directory_is_recorded_absolute(self, manager, tmp_path):
        """Taken from the current directory, so that a manager built later in another one finds the suite DONE, rather
        than NEW and to be run again. It is kept as named: a run directory Rose makes a link to its root-dir is deleted
        through the link."""
        notebooks = tmp_path / "notebooks"
        TestParseStatus._suite_db(tmp_path / "scratch" / self.ROSE, [0])
        (notebooks / "cylc-run").mkdir(parents=True)
        (notebooks / "cylc-run" / self.ROSE).symlink_to(tmp_path / "scratch" / self.ROSE)

        with mock.patch("os.getcwd", return_value=str(notebooks)):
            manager.add_rose_experiment(self.ROSE, run_path=f"cylc-run/{self.ROSE}")

        found = mock_manager(manager.work_dir, manager.archive_dir)
        found.update_statuses()
        assert found.experiments[self.ROSE].run_path == notebooks / "cylc-run" / self.ROSE
        assert found.experiments[self.ROSE].status == ProfilingExperimentStatus.DONE

    @pytest.mark.parametrize("run_path", ["cylc-run/u-aa123/..", "~/..", ".", "", "/"])
    def test_a_run_directory_not_ending_in_a_name_is_refused(self, manager, run_path):
        """Deleting the suite would delete the directory it leads to, such as every suite's run for one ending in
        `..`. Nothing is added."""
        with pytest.raises(ValueError, match=r"does not end in the name of a directory"):
            manager.add_rose_experiment(self.ROSE, run_path=run_path)

        assert self.ROSE not in manager.experiments
        assert not (manager.work_dir / self.ROSE / RECORD_FILENAME).exists()

    @pytest.mark.parametrize(
        "run_path",
        ["cylc-run/u-aa123", "cylc-run/latest", "cylc-run/u-aa123/share", "cylc-run"],
        ids=["the same", "a link to it", "in it", "holding it"],
    )
    def test_the_run_directory_of_an_experiment_held_is_refused(self, manager, tmp_path, run_path):
        """Cylc runs each suite in a run directory of its own, so this one would not be the suite's: the two
        experiments would read one run, or deleting either would delete some of the other's. Nothing is added."""
        held = tmp_path / "cylc-run" / self.ROSE
        TestParseStatus._suite_db(held, [0])
        (held.parent / "latest").symlink_to(held)
        manager.add_rose_experiment(self.ROSE, run_path=held)
        (manager.work_dir / "u-bb456").mkdir()

        with pytest.raises(
            ValueError, match=rf"is in a directory of the runs of the experiments \['{self.ROSE}'\], which"
        ):
            manager.add_rose_experiment("u-bb456", run_path=tmp_path / run_path)

        assert "u-bb456" not in manager.experiments
        assert not (manager.work_dir / "u-bb456" / RECORD_FILENAME).exists()

    def test_a_run_directory_beside_that_of_an_experiment_held_is_added(self, manager, tmp_path):
        """One whose name begins with the name of the other is not in it."""
        manager.add_rose_experiment(self.ROSE, run_path=tmp_path / "cylc-run" / self.ROSE)
        (manager.work_dir / "u-aa1234").mkdir()

        manager.add_rose_experiment("u-aa1234", run_path=tmp_path / "cylc-run" / "u-aa1234")

        assert manager.experiments["u-aa1234"].run_path == tmp_path / "cylc-run" / "u-aa1234"

    def test_a_suite_held_without_a_run_directory_is_not_compared(self, manager, tmp_path):
        """It has no run to share a directory with."""
        manager.add_rose_experiment(self.ROSE)
        (manager.work_dir / "u-bb456").mkdir()

        manager.add_rose_experiment("u-bb456", run_path=tmp_path / "cylc-run" / "u-bb456")

        assert manager.experiments["u-bb456"].run_path == tmp_path / "cylc-run" / "u-bb456"

    @pytest.mark.parametrize(
        "run_path",
        [f"cylc-run/{ROSE}/share", f"scratch/cylc-run/{ROSE}/share"],
        ids=["the link of the held run", "where the link leads"],
    )
    def test_a_directory_of_a_held_run_that_rose_put_elsewhere_is_refused(self, manager, tmp_path, run_path):
        """Where root-dir{share} is set, share is a link, and deleting the held suite deletes what it leads to."""
        held = tmp_path / "cylc-run" / self.ROSE
        TestParseStatus._suite_db(held, [0])
        share = tmp_path / "scratch" / "cylc-run" / self.ROSE / "share"
        share.mkdir(parents=True)
        (held / "share").symlink_to(share)
        manager.add_rose_experiment(self.ROSE, run_path=held)
        (manager.work_dir / "u-bb456").mkdir()

        with pytest.raises(ValueError, match=rf"is in a directory of the runs of the experiments \['{self.ROSE}'\]"):
            manager.add_rose_experiment("u-bb456", run_path=tmp_path / run_path)

        assert "u-bb456" not in manager.experiments

    def test_without_a_run_directory(self, manager):
        manager.add_rose_experiment(self.ROSE)

        assert manager.experiments[self.ROSE].run_path is None
        assert manager.experiments[self.ROSE].status == ProfilingExperimentStatus.NEW

    def test_a_rose_the_study_holds_is_refused(self, manager, tmp_path):
        """Added again, it would replace the suite held, its run directory and its labels with it. Nothing is
        written."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        TestParseStatus._suite_db(run_path, [0])
        manager.add_rose_experiment(self.ROSE, run_path=run_path, labels={"compiler": "intel"})

        with pytest.raises(ValueError, match=rf"already holds an experiment named '{self.ROSE}' \(DONE\)"):
            manager.add_rose_experiment(self.ROSE)

        assert manager.experiments[self.ROSE].run_path == run_path
        assert manager.experiments[self.ROSE].labels == {"compiler": "intel"}
        record = json.loads((manager.work_dir / self.ROSE / RECORD_FILENAME).read_text())
        assert (record["run_path"], record["labels"]) == (str(run_path), {"compiler": "intel"})


def test_add_rose_experiment_rejects_missing_experiment_path(manager):
    """The Rose experiment directory must exist before it can be managed."""

    with (
        mock.patch("access.profiling.cylc_manager.Path.is_dir", return_value=False),
        pytest.raises(ValueError, match="does not exist or is not a directory"),
    ):
        manager.add_rose_experiment("u-aa123", run_path=Path("/scratch/proj/fake-user/cylc-run/u-aa123"))


def test_delete_experiments_removes_path_and_run_path(tmp_path):
    """delete_experiments should use ProfilingExperiment.path and run_path."""

    manager = mock_manager(tmp_path / "work", tmp_path / "archive")
    exp_path = tmp_path / "work/u-aa123"
    run_path = tmp_path / "runs/u-aa123"
    exp_path.mkdir(parents=True)
    run_path.mkdir(parents=True)
    manager.experiments["u-aa123"] = ProfilingExperiment(path=exp_path, run_path=run_path)

    manager.delete_experiments(experiments=["u-aa123"])

    assert "u-aa123" not in manager.experiments
    assert not exp_path.exists()
    assert not run_path.exists()


def test_deleting_an_archived_suite_is_refused(tmp_path, caplog):
    """Its archive is not deleted, so a later manager would find it again. Its copy and its run directory are left as
    they are, without a warning that its directory, which is its tarball once archived, does not exist."""
    manager = mock_manager(tmp_path / "work", tmp_path / "archive")
    write_suite_conf(manager.work_dir / "u-aa123", {"um_layout": "2,3"})
    run_path = tmp_path / "cylc-run" / "u-aa123"
    TestParseStatus._suite_db(run_path, [0])
    manager.add_rose_experiment("u-aa123", run_path=run_path)
    manager.archive_experiments()

    with caplog.at_level(logging.INFO), pytest.raises(ValueError, match=r"Experiments \['u-aa123'\] are archived"):
        manager.delete_experiments(experiments=["u-aa123"])

    assert "Deleting" not in caplog.text and "does not exist" not in caplog.text
    assert (manager.work_dir / "u-aa123").is_dir() and run_path.is_dir()
    found = mock_manager(manager.work_dir, manager.archive_dir).experiments["u-aa123"]
    assert found.status == ProfilingExperimentStatus.ARCHIVED


def test_delete_experiments_rejects_invalid_selection(manager):
    """delete_experiments requires exactly one selection mode."""

    with pytest.raises(ValueError, match="Pass either experiments=\\[\\.\\.\\.\\] or all_experiments=True"):
        manager.delete_experiments(experiments=["u-aa123"], all_experiments=True)

    with pytest.raises(ValueError, match="No experiments specified"):
        manager.delete_experiments()


def test_delete_experiments_rejects_unmanaged_experiment(manager):
    """Only experiments tracked by this manager can be deleted."""

    with pytest.raises(KeyError, match="not managed by this manager"):
        manager.delete_experiments(experiments=["u-aa123"])


def test_delete_experiments_warns_for_missing_directories(tmp_path, caplog):
    """Missing experiment and run directories should warn but still remove manager state."""

    manager = mock_manager(tmp_path / "work", tmp_path / "archive")
    exp_path = tmp_path / "work/u-aa123"
    run_path = tmp_path / "runs/u-aa123"
    manager.experiments["u-aa123"] = ProfilingExperiment(path=exp_path, run_path=run_path)

    with caplog.at_level(logging.WARNING):
        manager.delete_experiments(experiments=["u-aa123"])

    assert "u-aa123" not in manager.experiments
    assert f"Experiment directory '{exp_path}' does not exist. Skipping deletion." in caplog.text
    assert f"Run directory '{run_path}' does not exist. Skipping deletion." in caplog.text


def test_delete_experiments_dry_run_keeps_directories_and_manager_state(tmp_path, caplog):
    """Dry runs should report actions without deleting directories or manager entries, for every experiment named."""

    manager = mock_manager(tmp_path / "work", tmp_path / "archive")
    paths = {name: (tmp_path / "work" / name, tmp_path / "runs" / name) for name in ("u-aa123", "u-bb456")}
    for name, (exp_path, run_path) in paths.items():
        exp_path.mkdir(parents=True)
        run_path.mkdir(parents=True)
        manager.experiments[name] = ProfilingExperiment(path=exp_path, run_path=run_path)

    with caplog.at_level(logging.INFO):
        manager.delete_experiments(experiments=list(paths), dry_run=True)

    for name, (exp_path, run_path) in paths.items():
        assert name in manager.experiments
        assert exp_path.is_dir()
        assert run_path.is_dir()
        assert f"Dry run: would delete experiment directory '{exp_path}' and run directory '{run_path}'." in caplog.text


def test_a_dry_run_of_a_suite_without_a_run_directory(tmp_path, caplog):
    """As a suite added without one has, rather than naming a run directory 'None'."""
    manager = mock_manager(tmp_path / "work", tmp_path / "archive")
    exp_path = tmp_path / "work/u-aa123"
    exp_path.mkdir(parents=True)
    manager.experiments["u-aa123"] = ProfilingExperiment(path=exp_path, run_path=None)

    with caplog.at_level(logging.INFO):
        manager.delete_experiments(experiments=["u-aa123"], dry_run=True)

    assert f"would delete experiment directory '{exp_path}' and no run directory, since it has none." in caplog.text


class TestRunDirectoriesOfOtherExperiments:
    """A run that shares a directory with the run of an experiment that is kept, or a run directory that names no
    directory of its own. Deleting the experiment leaves such a run directory, with a warning, and deletes the rest."""

    @staticmethod
    def study(tmp_path, run_paths):
        """Returns a manager holding a suite, u-bb456, that has run, and suites with the given run directories."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        TestParseStatus._suite_db(tmp_path / "cylc-run" / "u-bb456", [0])
        for name, run_path in {**run_paths, "u-bb456": tmp_path / "cylc-run" / "u-bb456"}.items():
            (manager.work_dir / name).mkdir(parents=True)
            manager.experiments[name] = ProfilingExperiment(path=manager.work_dir / name, run_path=run_path)
        return manager

    @pytest.mark.parametrize(
        "run_path",
        ["cylc-run/u-bb456", "cylc-run/latest", "cylc-run", "cylc-run/u-bb456/share"],
        ids=["the same", "a link to it", "holding it", "in it"],
    )
    def test_a_run_directory_another_experiment_uses_is_left(self, tmp_path, caplog, run_path):
        """The other suite keeps its run, and with it its status."""
        manager = self.study(tmp_path, {"u-aa123": tmp_path / run_path})
        (tmp_path / "cylc-run" / "latest").symlink_to(tmp_path / "cylc-run" / "u-bb456")
        (tmp_path / "cylc-run" / "u-bb456" / "share").mkdir()

        with caplog.at_level(logging.WARNING):
            manager.delete_experiments(experiments=["u-aa123"])

        assert not (manager.work_dir / "u-aa123").exists() and "u-aa123" not in manager.experiments
        assert (tmp_path / run_path).exists() and (tmp_path / "cylc-run/u-bb456/cylc-suite.db").is_file()
        assert (
            f"Leaving run directory '{tmp_path / run_path}' of experiment 'u-aa123', since a directory of its run is, "
            "holds or is in a directory of the runs of the experiments ['u-bb456'], which are not deleted with it."
            in caplog.text
        )
        manager.update_statuses()
        assert manager.experiments["u-bb456"].status == ProfilingExperimentStatus.DONE

    def test_experiments_deleted_together_delete_their_run(self, tmp_path):
        """None of them is left to use it."""
        manager = self.study(tmp_path, {"u-aa123": tmp_path / "cylc-run" / "u-bb456"})

        manager.delete_experiments(experiments=["u-aa123", "u-bb456"])

        assert not (tmp_path / "cylc-run" / "u-bb456").exists()
        assert not manager.experiments

    def test_a_run_directory_ending_in_dotdot_is_left(self, tmp_path, caplog):
        """It names the directory of every suite's run, those of other studies included."""
        (tmp_path / "cylc-run" / "u-aa123").mkdir(parents=True)
        manager = self.study(tmp_path, {"u-aa123": tmp_path / "cylc-run" / "u-aa123" / ".."})
        del manager.experiments["u-bb456"]

        with caplog.at_level(logging.WARNING):
            manager.delete_experiments(experiments=["u-aa123"])

        assert (tmp_path / "cylc-run" / "u-bb456" / "cylc-suite.db").is_file()
        assert "since it does not end in the name of a directory, and deleting it would delete" in caplog.text

    def test_a_dry_run_says_the_run_directory_would_be_left(self, tmp_path, caplog):
        """And names nothing in it, not even a directory of the run that Rose put elsewhere and links to."""
        run = tmp_path / "cylc-run" / "u-bb456"
        manager = self.study(tmp_path, {"u-aa123": run})
        share = tmp_path / "scratch" / "cylc-run" / "u-bb456" / "share"
        share.mkdir(parents=True)
        (run / "share").symlink_to(share)

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["u-aa123"], dry_run=True)

        assert (
            f"Dry run: would delete experiment directory '{manager.work_dir / 'u-aa123'}' and leave run directory "
            f"'{run}', since a directory of its run is, holds or is in a directory of the runs of the experiments "
            "['u-bb456']" in caplog.text
        )
        assert f"which '{run / 'share'}' links to" not in caplog.text

    def test_a_kept_run_directory_that_rose_put_a_directory_of_the_deleted_run_in_is_left(self, tmp_path):
        """Deleting u-aa123 deletes what its share leads to, which here is the run directory of u-cc789."""
        run = tmp_path / "cylc-run" / "u-aa123"
        share = tmp_path / "scratch" / "cylc-run" / "u-aa123" / "share"
        TestParseStatus._suite_db(share, [0])
        run.mkdir(parents=True)
        (run / "share").symlink_to(share)
        manager = self.study(tmp_path, {"u-aa123": run, "u-cc789": share})

        manager.delete_experiments(experiments=["u-aa123"])

        assert (share / "cylc-suite.db").is_file(), "the run of u-cc789, which is kept"

    def test_a_kept_run_directory_that_is_a_link_in_a_deleted_one_is_left(self, tmp_path):
        """The link is the run directory of u-cc789, as named, and deleting u-aa123 would delete it."""
        a, b = tmp_path / "cylc-run" / "u-aa123", tmp_path / "cylc-run" / "u-bb456"
        TestParseStatus._suite_db(a, [0])
        (a / "lnk").symlink_to(b)
        manager = self.study(tmp_path, {"u-aa123": a, "u-cc789": a / "lnk"})

        manager.delete_experiments(experiments=["u-aa123", "u-bb456"])

        assert (a / "lnk").is_symlink(), "the run directory of u-cc789, which is kept"
        assert (b / "cylc-suite.db").is_file(), "the run of u-cc789, which is kept"

    @pytest.mark.parametrize("names", [["u-aa123", "u-dd000"], ["u-dd000", "u-aa123"]], ids=["after", "before"])
    def test_what_is_left_does_not_depend_on_what_was_deleted_before_it(self, tmp_path, caplog, names):
        """The run directory of u-dd000 is a link in that of u-aa123, to the run of u-bb456, which is kept. Deleting
        u-aa123 first deletes the link, after which it would lead nowhere. The dry run says the same."""
        a = tmp_path / "cylc-run" / "u-aa123"
        a.mkdir(parents=True)
        (a / "lnk").symlink_to(tmp_path / "cylc-run" / "u-bb456")
        manager = self.study(tmp_path, {"u-aa123": a, "u-dd000": a / "lnk"})
        since = "since a directory of its run is, holds or is in a directory of the runs of the experiments ['u-bb456']"

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=names, dry_run=True)
            assert f"and leave run directory '{a / 'lnk'}', {since}" in caplog.text
            manager.delete_experiments(experiments=names)

        assert f"Leaving run directory '{a / 'lnk'}' of experiment 'u-dd000', {since}" in caplog.text
        assert not a.exists() and (tmp_path / "cylc-run" / "u-bb456" / "cylc-suite.db").is_file()

    def test_a_kept_suite_without_a_run_directory_is_not_compared(self, tmp_path):
        """Such as one added without its run directory."""
        manager = self.study(tmp_path, {"u-aa123": tmp_path / "cylc-run" / "u-aa123", "u-cc789": None})
        (tmp_path / "cylc-run" / "u-aa123").mkdir()

        manager.delete_experiments(experiments=["u-aa123"])

        assert not (tmp_path / "cylc-run" / "u-aa123").exists()

    def test_a_run_directory_naming_no_directory_would_be_left(self, tmp_path, caplog):
        """Such as `/`. A dry run, so that nothing is deleted whatever is decided."""
        manager = self.study(tmp_path, {"u-aa123": Path("/")})
        del manager.experiments["u-bb456"]

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["u-aa123"], dry_run=True)

        assert "and leave run directory '/', since it does not end in the name of a directory" in caplog.text


@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_run_experiments_skips_when_no_new_experiments(mock_subprocess, caplog, manager):
    """run_experiments should do nothing when there are no NEW experiments, and say why in what it returns."""

    manager.experiments["u-aa123"] = ProfilingExperiment(path=Path("/fake/path"))
    manager.experiments["u-aa123"].status = ProfilingExperimentStatus.DONE

    with caplog.at_level(logging.INFO):
        table = manager.run_experiments()

    mock_subprocess.assert_not_called()
    assert "No new experiments to run" in caplog.text
    assert table["outcome"].to_dict() == {"u-aa123": "skipped: already run"}


@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_run_experiments_calls_rose_suite_run(mock_subprocess, manager):
    """run_experiments should call rose suite-run in each NEW experiment's path."""

    exp_path = Path("/fake/u-aa123")
    manager.experiments["u-aa123"] = ProfilingExperiment(path=exp_path)
    manager.experiments["u-aa123"].status = ProfilingExperimentStatus.NEW

    manager.run_experiments()

    mock_subprocess.assert_called_once_with(
        ["rose", "suite-run"], cwd=exp_path, check=True, capture_output=True, text=True
    )


@mock.patch.dict(os.environ, {"ROSE_SUITE_OPT_CONF_KEYS": "hires (amip)"})
@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_running_is_refused_with_rose_suite_opt_conf_keys_set(mock_subprocess, manager, tmp_path):
    """rose suite-run would apply their optional configurations over every suite, which generation never checked, so
    the suites would not run as their experiments record. Nothing is run."""
    manager.experiments["u-aa123"] = ProfilingExperiment(path=tmp_path / "u-aa123")

    with pytest.raises(RuntimeError, match=r"^ROSE_SUITE_OPT_CONF_KEYS is set, to 'hires \(amip\)'\. rose suite-run"):
        manager.run_experiments()

    mock_subprocess.assert_not_called()
    assert manager.experiments["u-aa123"].status == ProfilingExperimentStatus.NEW


@mock.patch.dict(os.environ, {"ROSE_APP_OPT_CONF_KEYS": "n512e"})
@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_running_is_refused_with_rose_app_opt_conf_keys_set(mock_subprocess, manager, tmp_path):
    """rose task-run would apply their optional configurations over the rose-app.conf of the app of each task the
    variable reaches, which generation never checked. Nothing is run."""
    manager.experiments["u-aa123"] = ProfilingExperiment(path=tmp_path / "u-aa123")

    with pytest.raises(
        RuntimeError,
        match=r"^ROSE_APP_OPT_CONF_KEYS is set, to 'n512e'\. rose task-run would apply the optional configurations of "
        r"these keys over the rose-app.conf of the app of each task it reaches, .* `del "
        r"os.environ\['ROSE_APP_OPT_CONF_KEYS'\]` .* add them to the opts= of the app's rose-app.conf,",
    ):
        manager.run_experiments()

    mock_subprocess.assert_not_called()
    assert manager.experiments["u-aa123"].status == ProfilingExperimentStatus.NEW


@pytest.mark.parametrize("variable", ["ROSE_SUITE_OPT_CONF_KEYS", "ROSE_APP_OPT_CONF_KEYS"])
@pytest.mark.parametrize("keys", ["", "  "], ids=["empty", "blank"])
@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_running_is_not_refused_with_opt_conf_keys_naming_none(mock_subprocess, manager, tmp_path, keys, variable):
    """Rose applies no optional configuration for such a value."""
    manager.experiments["u-aa123"] = ProfilingExperiment(path=tmp_path / "u-aa123")

    with mock.patch.dict(os.environ, {variable: keys}):
        manager.run_experiments()

    mock_subprocess.assert_called_once()


@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_run_experiments_only_runs_new_experiments(mock_subprocess, manager):
    """run_experiments should only submit experiments with NEW status."""

    manager.experiments["new"] = ProfilingExperiment(path=Path("/fake/new"))
    manager.experiments["new"].status = ProfilingExperimentStatus.NEW
    manager.experiments["done"] = ProfilingExperiment(path=Path("/fake/done"))
    manager.experiments["done"].status = ProfilingExperimentStatus.DONE

    manager.run_experiments()

    assert mock_subprocess.call_count == 1
    mock_subprocess.assert_called_once_with(
        ["rose", "suite-run"], cwd=Path("/fake/new"), check=True, capture_output=True, text=True
    )


@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_run_experiments_asks_the_suites_first(mock_subprocess, manager, tmp_path):
    """An experiment is NEW only as far as this manager knows: one run in an earlier session comes back NEW, and only
    the database of its suite says that it has run."""

    TestParseStatus._suite_db(tmp_path / "run", [0, 0])
    manager.experiments["u-aa123"] = ProfilingExperiment(path=tmp_path / "u-aa123", run_path=tmp_path / "run")

    table = manager.run_experiments()

    mock_subprocess.assert_not_called()
    assert table["outcome"].to_dict() == {"u-aa123": "skipped: already run"}


@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_run_experiments_retries_failed_when_asked(mock_subprocess, manager):
    """A suite whose run failed is run anew where retry_failed asks for it, and a new one as usual.

    `--new` removes the run directory first: the database of the failed run records the task that failed, and a run
    over it would still read as failed.
    """

    manager.experiments["failed"] = ProfilingExperiment(path=Path("/fake/failed"))
    manager.experiments["failed"].status = ProfilingExperimentStatus.FAILED
    manager.experiments["new"] = ProfilingExperiment(path=Path("/fake/new"))
    manager.experiments["done"] = ProfilingExperiment(path=Path("/fake/done"))
    manager.experiments["done"].status = ProfilingExperimentStatus.DONE

    table = manager.run_experiments(retry_failed=True)

    assert mock_subprocess.call_args_list == [
        mock.call(["rose", "suite-run", "--new"], cwd=Path("/fake/failed"), check=True, capture_output=True, text=True),
        mock.call(["rose", "suite-run"], cwd=Path("/fake/new"), check=True, capture_output=True, text=True),
    ]
    assert manager.experiments["failed"].status == ProfilingExperimentStatus.RUNNING
    assert table["outcome"].to_dict() == {"failed": "submitted", "new": "submitted", "done": "skipped: already run"}
    assert list(table["status"]) == ["RUNNING", "RUNNING", "DONE"]


@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_run_experiments_leaves_failed_alone_by_default(mock_subprocess, manager):
    manager.experiments["failed"] = ProfilingExperiment(path=Path("/fake/failed"))
    manager.experiments["failed"].status = ProfilingExperimentStatus.FAILED

    table = manager.run_experiments()

    mock_subprocess.assert_not_called()
    assert manager.experiments["failed"].status == ProfilingExperimentStatus.FAILED
    assert table.loc["failed", "outcome"] == "skipped: its run failed (retry_failed=False)"


@mock.patch("access.profiling.cylc_manager.subprocess.run")
def test_run_experiments_forwards_output_with_prefix(mock_subprocess, caplog, manager):
    """stdout and stderr lines should be logged with the experiment name as prefix."""

    stdout = (
        "[INFO] export CYLC_VERSION=7.9.9\n"
        "[INFO] export ROSE_ORIG_HOST=gadi-login-03.gadi.nci.org.au\n"
        "[INFO] export ROSE_SITE=nci\n"
        "[INFO] export ROSE_VERSION=2019.01.8\n"
    )
    mock_subprocess.return_value = mock.MagicMock(stdout=stdout, stderr="warning: low disk\n")
    manager.experiments["u-aa123"] = ProfilingExperiment(path=Path("/fake/path"))
    manager.experiments["u-aa123"].status = ProfilingExperimentStatus.NEW

    with caplog.at_level(logging.INFO):
        manager.run_experiments()

    assert "[u-aa123] [INFO] export CYLC_VERSION=7.9.9" in caplog.text
    assert "[u-aa123] [INFO] export ROSE_ORIG_HOST=gadi-login-03.gadi.nci.org.au" in caplog.text
    assert "[u-aa123] [INFO] export ROSE_SITE=nci" in caplog.text
    assert "[u-aa123] [INFO] export ROSE_VERSION=2019.01.8" in caplog.text
    assert "[u-aa123] warning: low disk" in caplog.text


def test_run_experiments_logs_stderr_on_failure(caplog, manager):
    """stderr should be logged at ERROR level before the CalledProcessError propagates."""

    error = subprocess.CalledProcessError(1, "rose suite-run", output="partial output\n", stderr="fatal: bad config\n")
    with mock.patch("access.profiling.cylc_manager.subprocess.run", side_effect=error):
        manager.experiments["u-aa123"] = ProfilingExperiment(path=Path("/fake/path"))
        manager.experiments["u-aa123"].status = ProfilingExperimentStatus.NEW

        with caplog.at_level(logging.INFO), pytest.raises(subprocess.CalledProcessError):
            manager.run_experiments()

    assert "[u-aa123] partial output" in caplog.text
    assert "[u-aa123] fatal: bad config" in caplog.text


@mock.patch.object(ProfilingManager, "archive_experiments")
def test_archive_experiments_defaults(mock_archive, manager):
    """Cylc archive defaults should be applied before calling the base manager."""

    manager.archive_experiments()
    mock_archive.assert_called_once_with(
        exclude_dirs=[".svn", "share"], exclude_files=["*.nc"], follow_symlinks=False, overwrite=False
    )
    mock_archive.reset_mock()

    manager.archive_experiments(exclude_dirs=["dir1"], exclude_files=["file1"], follow_symlinks=True, overwrite=True)
    mock_archive.assert_called_once_with(
        exclude_dirs=["dir1"], exclude_files=["file1"], follow_symlinks=True, overwrite=True
    )


CONTROL_SUITE_CONF = """\
# The control suite.

[jinja2:suite.rc]
CLOCK='PT1H'
!!IOS_NPROC=0
PROJECT='${PROJECT}'
um_layout=8,8
"""

CONTROL_UM_APP_CONF = """\
[namelist:prnt_param]
ltimer=.false.

[!namelist:off]
lflag=.true.
"""

CONTROL_SITE_RC = """\
    [[atmos]]
        -l walltime = 3600
{% macro pbs_mem(x,y,per_cpu=2) -%}
"""

# An allocation that gives the UM every core of the budget: at 4 cores, the process grids 1x4, 2x2 and 4x1.
WHOLE_BUDGET = RootAllocation(subcomponents={"UM": FixedAllocation(core_fraction=1.0)})


def write_control(directory: Path) -> Path:
    """Writes a control suite: a rose-suite.conf, a UM app, a site file, a script, links and version control."""
    for subdirectory in ("app/um", "site", "bin", ".git", ".svn"):
        (directory / subdirectory).mkdir(parents=True)
    (directory / "rose-suite.conf").write_text(CONTROL_SUITE_CONF)
    (directory / "app/um/rose-app.conf").write_text(CONTROL_UM_APP_CONF)
    (directory / "site/gadi.rc").write_text(CONTROL_SITE_RC)
    (directory / "bin/run.sh").write_text("#!/bin/bash\n")
    (directory / "bin/run.sh").chmod(0o755)
    (directory / "site.rc").symlink_to("site/gadi.rc")
    (directory / "sites").symlink_to("site")
    (directory / ".git/HEAD").write_text("ref: refs/heads/main\n")
    return directory


@pytest.fixture()
def home(tmp_path):
    """The user's home directory, under which Cylc runs every suite, in `~/cylc-run`."""
    home = tmp_path / "home"
    with mock.patch("access.profiling.cylc_manager.Path.home", return_value=home):
        yield home


def generating_manager(tmp_path, **kwargs) -> CylcRoseManager:
    """Returns a manager whose control suite is checked out in its working directory, as `config`.

    Args:
        tmp_path (Path): Where the study is.
        **kwargs: Fields of the configuration, which states its walltime in `CLOCK` unless told otherwise.

    Returns:
        CylcRoseManager: The manager.
    """
    work_dir = tmp_path / "work"
    write_control(work_dir / "config")
    return CylcRoseManager(
        work_dir,
        tmp_path / "archive",
        mock_configuration(**{"walltime_variable": "CLOCK", **kwargs}),
        control=GitControlSource("git@github.com:ACCESS-NRI/mock-configs.git", "release-1.0"),
    )


def suite_of(manager, name) -> str:
    """Returns the name of the suite an experiment of the manager's study runs as."""
    return _suite_name(manager.application.name, manager.work_dir, name)


class TestSuiteName:
    """A generated suite is named after the application, the study and the experiment."""

    def test_its_parts(self, tmp_path):
        digest = hashlib.sha256(str(tmp_path.resolve()).encode()).hexdigest()[:8]

        assert _suite_name("n96e", tmp_path, "exp-0001") == f"n96e-{digest}-exp-0001"

    def test_another_study_runs_its_suites_under_other_names(self, tmp_path):
        """Every study numbers its experiments from exp-0001, and Cylc runs a user's suites in one directory."""
        assert _suite_name("n96e", tmp_path / "a", "exp-0001") != _suite_name("n96e", tmp_path / "b", "exp-0001")

    def test_the_same_study_reached_through_a_link_names_them_alike(self, tmp_path):
        (tmp_path / "study").mkdir()
        (tmp_path / "link").symlink_to(tmp_path / "study")

        assert _suite_name("n96e", tmp_path / "link", "exp-0001") == _suite_name("n96e", tmp_path / "study", "exp-0001")


@pytest.mark.parametrize(
    ("hours", "expected"),
    [(24, "'PT24H00M'"), (1.5, "'PT1H30M'"), (30, "'PT30H00M'"), (0.12345, "'PT0H07M24S'")],
)
def test_a_walltime_is_a_quoted_iso_8601_duration(hours, expected):
    """A Jinja2 string, as `MAIN_CLOCK='PT1H10M'` is, its seconds rounded and written only where there are some."""
    assert _walltime_duration(hours) == expected


class TestGeneratingSuites:
    """A generated experiment is a copy of the control suite, with its changes written into its files."""

    def test_a_scaling_study_makes_one_copy_per_layout(self, tmp_path, home):
        """Each copy states its layout and the walltime, and runs in `~/cylc-run` under its own name."""
        manager = generating_manager(tmp_path)

        manager.generate(
            manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
        )

        assert list(manager.experiments) == ["exp-0001", "exp-0002", "exp-0003"]
        grids = []
        for name, experiment in manager.experiments.items():
            suite = suite_of(manager, name)
            assert (experiment.path, experiment.run_path) == (
                manager.work_dir / name / suite,
                home / "cylc-run" / suite,
            )
            variables = read_section(experiment.path / "rose-suite.conf", "jinja2:suite.rc")
            assert variables["CLOCK"] == "'PT2H00M'"
            grids.append(variables["um_layout"])
            read_back = manager.application.parse_layout(experiment.path)
            assert manager.application.layout_key(read_back) == manager.layout_key(name), "the layout it was given"
        assert grids == ["1,4", "2,2", "4,1"]

    def test_a_copy_has_the_control_s_files_but_its_version_control(self, tmp_path, home):
        """Its scripts keep their permissions and its links stay links, while the control is left as it was."""
        manager = generating_manager(tmp_path)
        control = manager.work_dir / "config"

        manager.generate(
            manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
        )

        suite = manager.experiments["exp-0001"].path
        assert sorted(path.name for path in suite.iterdir()) == [
            "app",
            "bin",
            "rose-suite.conf",
            "site",
            "site.rc",
            "sites",
        ]
        assert (suite / "bin/run.sh").stat().st_mode & 0o777 == 0o755
        assert (suite / "site.rc").readlink() == Path("site/gadi.rc")
        assert (suite / "sites").readlink() == Path("site")
        assert (suite / "app/um/rose-app.conf").read_text() == CONTROL_UM_APP_CONF
        assert (control / "rose-suite.conf").read_text() == CONTROL_SUITE_CONF

    def test_the_records_and_the_history(self, tmp_path, home):
        """The record states where the copy and its runs are, and the history the control options of the call."""
        manager = generating_manager(tmp_path)
        options = {"rose-suite.conf": {"jinja2:suite.rc": {"PROJECT": "'tm70'"}}}

        manager.control_options = options
        manager.generate(
            manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
        )

        record = json.loads((manager.work_dir / "exp-0001" / RECORD_FILENAME).read_text())
        suite = suite_of(manager, "exp-0001")
        assert (record["path"], record["run_path"]) == (f"exp-0001/{suite}", str(home / "cylc-run" / suite))
        assert (record["changes"], record["layout"] is not None) == ({}, True)
        (entry,) = json.loads((manager.work_dir / STUDY_FILENAME).read_text())["history"]
        assert entry["engine"] == {"control_options": options}
        assert entry["control"] == {
            "repository": "git@github.com:ACCESS-NRI/mock-configs.git",
            "start_point": "release-1.0",
        }

    def test_the_control_changes_of_the_application_are_made_under_the_control_options(self, tmp_path, home):
        """The control options win where both set a variable."""
        manager = generating_manager(tmp_path)
        manager.control_options = {"rose-suite.conf": {"jinja2:suite.rc": {"PROJECT": "'tm70'"}}}
        needed = {"rose-suite.conf": {"jinja2:suite.rc": {"PROJECT": "'xx00'", "IOS_NPROC": "2"}}}

        with mock.patch.object(
            RoseSuiteConfiguration, "control_changes", new_callable=mock.PropertyMock, return_value=needed
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice()]))

        settings = read_section(manager.experiments["exp-0001"].path / "rose-suite.conf", "jinja2:suite.rc")
        assert (settings["PROJECT"], settings["IOS_NPROC"]) == ("'tm70'", "2")

    def test_a_later_manager_generates_nothing_twice(self, tmp_path, home, caplog):
        manager = generating_manager(tmp_path)
        manager.generate(
            manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
        )

        later = CylcRoseManager(manager.work_dir, manager.archive_dir, manager.application, control=manager.control)
        with caplog.at_level(logging.WARNING):
            later.generate(
                later.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
            )

        assert list(later.experiments) == ["exp-0001", "exp-0002", "exp-0003"]
        assert "No new experiments to generate" in caplog.text

    def test_the_changes_of_each_file_in_layers(self, tmp_path, home):
        """The control options, then the choice's, over its layout, in both shapes of change.

        The choice wins where both set a variable. An ignored setting is enabled where it stands, and a setting of no
        section goes above the first section, below the comment opening the file.
        """
        manager = generating_manager(tmp_path)
        layout = manager.select_layouts(4, allocations=WHOLE_BUDGET)[0]
        options = {
            "rose-suite.conf": {
                "": {"root-dir": "*=/scratch/tm70/model_scaling"},
                "jinja2:suite.rc": {"CLOCK": "'PT24H00M'", "IOS_NPROC": "2", "PROJECT": "'tm70'"},
            },
            "app/um/rose-app.conf": {"namelist:prnt_param": {"ltimer": ".true."}},
            "site/gadi.rc": {"per_cpu=2": "per_cpu=4"},
        }
        choice = ConfigurationChoice(
            {"rose-suite.conf": {"jinja2:suite.rc": {"CLOCK": "'PT2H'"}}, "site/gadi.rc": {"3600": "7200"}},
            layout=layout,
        )

        manager.control_options = options
        manager.generate(manager.plan_experiments([choice]))

        suite = manager.experiments["exp-0001"].path
        assert (suite / "rose-suite.conf").read_text() == (
            "# The control suite.\n"
            "root-dir=*=/scratch/tm70/model_scaling\n"
            "\n"
            "[jinja2:suite.rc]\n"
            "CLOCK='PT2H'\n"
            "IOS_NPROC=2\n"
            "PROJECT='tm70'\n"
            "um_layout=1,4\n"
        )
        assert (suite / "app/um/rose-app.conf").read_text() == CONTROL_UM_APP_CONF.replace(".false.", ".true.")
        assert (suite / "site/gadi.rc").read_text() == CONTROL_SITE_RC.replace("3600", "7200").replace("=2", "=4")
        assert manager.experiments["exp-0001"].changes == choice.changes, "what the study stated, not the options"

    def test_a_file_named_in_another_way_is_changed_in_layers_too(self, tmp_path, home):
        """`./rose-suite.conf` and `site//gadi.rc` are the files the layout and the choice change. Edited apart, from
        the control's text each, the text written last would replace the other, and the layout would be lost."""
        manager = generating_manager(tmp_path)
        layout = manager.select_layouts(4, allocations=WHOLE_BUDGET)[0]
        manager.control_options = {
            "./rose-suite.conf": {"jinja2:suite.rc": {"PROJECT": "'tm70'"}},
            "site//gadi.rc": {"3600": "7200"},
        }

        choice = ConfigurationChoice({"site/gadi.rc": {"per_cpu=2": "per_cpu=4"}}, layout=layout)
        manager.generate(manager.plan_experiments([choice]))

        suite = manager.experiments["exp-0001"].path
        settings = read_section(suite / "rose-suite.conf", "jinja2:suite.rc")
        assert (settings["PROJECT"], settings["um_layout"]) == ("'tm70'", "1,4")
        assert (suite / "site/gadi.rc").read_text() == CONTROL_SITE_RC.replace("3600", "7200").replace("=2", "=4")

    def test_a_setting_with_no_value_is_given_one(self, tmp_path, home):
        """In its own line, where it stands."""
        manager = generating_manager(tmp_path)
        conf = manager.work_dir / "config/rose-suite.conf"
        conf.write_text(conf.read_text().replace("[jinja2:suite.rc]\n", "[jinja2:suite.rc]\nEMPTY=\n"))

        manager.generate(
            manager.plan_experiments([ConfigurationChoice({"rose-suite.conf": {"jinja2:suite.rc": {"EMPTY": "1"}}})])
        )

        text = (manager.experiments["exp-0001"].path / "rose-suite.conf").read_text()
        assert "[jinja2:suite.rc]\nEMPTY=1\nCLOCK=" in text
        assert text.count("EMPTY") == 1

    def test_a_setting_written_under_several_headers_is_set_where_it_is_written_last(self, tmp_path, home):
        """Where Rose reads it, so that the copy is read back with the value it was given. Setting it under the first
        header would leave the I/O server ignored under a later one, and the layout written would not be the one run.
        """
        manager = generating_manager(tmp_path)
        (manager.work_dir / "config/rose-suite.conf").write_text(
            "[jinja2:suite.rc]\nPROCX=6\nIOS=48\n[!jinja2:suite.rc]\n!!IOS=0\n[jinja2:suite.rc]\nPROCY=4\n"
        )

        manager.generate(
            manager.plan_experiments([ConfigurationChoice({"rose-suite.conf": {"jinja2:suite.rc": {"IOS": "16"}}})])
        )

        conf = manager.experiments["exp-0001"].path / "rose-suite.conf"
        assert read_section(conf, "jinja2:suite.rc") == {"PROCX": "6", "IOS": "16", "PROCY": "4"}

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            (
                "[jinja2:suite.rc]\nPROCX=6\n!IOS=0\n[env]\nZ=1\n[jinja2:suite.rc]\nPROCY=4\n",
                {"PROCX": "6", "IOS": "16", "PROCY": "4"},
            ),
            (
                "[jinja2:suite.rc]\nPROCX=6\n[!jinja2:suite.rc]\nIOS=0\n[jinja2:suite.rc]\nPROCY=4\n",
                {"PROCX": "6", "IOS": "16", "PROCY": "4"},
            ),
            (
                "[jinja2:suite.rc]\n# copied from [jinja2:suite.rc] of another suite\nPROCX=6\n",
                {"PROCX": "6", "IOS": "16"},
            ),
        ],
        ids=["written ignored", "written under a header ignored", "a header named in a comment"],
    )
    def test_a_setting_the_section_has_is_set_whatever_its_headers(self, tmp_path, home, text, expected):
        """A setting written ignored, or under a header written ignored, is one the section has, and a header must
        start its line: none of these is a setting added to a section written under several headers."""
        manager = generating_manager(tmp_path)
        (manager.work_dir / "config/rose-suite.conf").write_text(text)

        manager.generate(
            manager.plan_experiments([ConfigurationChoice({"rose-suite.conf": {"jinja2:suite.rc": {"IOS": "16"}}})])
        )

        assert read_section(manager.experiments["exp-0001"].path / "rose-suite.conf", "jinja2:suite.rc") == expected

    def test_a_setting_is_added_to_a_section_written_under_one_header_in_use(self, tmp_path, home):
        """The header the file ignores does not count: the setting goes at the end of the section, under the other."""
        manager = generating_manager(tmp_path)
        (manager.work_dir / "config/rose-suite.conf").write_text(
            "[!jinja2:suite.rc]\nPROCX=6\n[env]\nZ=1\n[jinja2:suite.rc]\nPROCY=4\n"
        )

        manager.generate(
            manager.plan_experiments([ConfigurationChoice({"rose-suite.conf": {"jinja2:suite.rc": {"IOS": "16"}}})])
        )

        conf = manager.experiments["exp-0001"].path / "rose-suite.conf"
        assert conf.read_text().endswith("[jinja2:suite.rc]\nPROCY=4\nIOS=16\n")

    def test_a_control_on_disk_is_copied_from_where_it_is(self, tmp_path, home):
        control = write_control(tmp_path / "roses" / "u-by395")
        manager = CylcRoseManager(
            tmp_path / "work",
            tmp_path / "archive",
            mock_configuration(),
            control=ExistingDirectoryControlSource(control),
        )

        manager.generate(manager.plan_experiments([ConfigurationChoice({"site/gadi.rc": {"3600": "7200"}})]))

        suite = manager.experiments["exp-0001"].path
        assert suite.parent == manager.work_dir / "exp-0001"
        assert (suite / "rose-suite.conf").read_text() == CONTROL_SUITE_CONF


class TestGeneratedRunsShareNoDirectory:
    """A generated experiment would share no directory of its run with the run of an experiment the study holds, as
    an added suite would not, since deleting either would leave its run directory."""

    @staticmethod
    def study(tmp_path):
        """Returns a manager whose study holds u-bb456, which runs elsewhere, with the suite u-aa123 to add."""
        manager = generating_manager(tmp_path)
        for name in ("u-aa123", "u-bb456"):
            (manager.work_dir / name).mkdir()
            (manager.work_dir / name / "suite.rc").touch()
        manager.add_rose_experiment("u-bb456", run_path=tmp_path / "elsewhere" / "u-bb456")
        return manager

    @staticmethod
    def plan(manager):
        """Returns the scaling plan of three experiments, exp-0001 to exp-0003."""
        return manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)

    @pytest.mark.parametrize(
        ("run_path", "refused"),
        [
            (lambda manager, home: home / "cylc-run", ["exp-0001", "exp-0002", "exp-0003"]),
            (lambda manager, home: home / "cylc-run" / suite_of(manager, "exp-0001"), ["exp-0001"]),
            (lambda manager, home: home / "cylc-run" / suite_of(manager, "exp-0002") / "share", ["exp-0002"]),
            (lambda manager, home: home.parent / "scratch", ["exp-0001", "exp-0002", "exp-0003"]),
            (lambda manager, home: home.parent / "runs", ["exp-0001", "exp-0002", "exp-0003"]),
        ],
        ids=["holding them", "one of them", "in one", "holding where ~/cylc-run leads", "a link to ~/cylc-run"],
    )
    def test_a_run_directory_of_a_suite_held_is_refused(self, tmp_path, home, run_path, refused):
        """Nothing is generated, and no number is taken. `~/cylc-run` is a link to `/scratch`, as it often is."""
        (home.parent / "scratch" / "cylc-run").mkdir(parents=True)
        home.mkdir()
        (home / "cylc-run").symlink_to(home.parent / "scratch" / "cylc-run")
        (home.parent / "runs").symlink_to(home / "cylc-run")
        manager = self.study(tmp_path)
        manager.add_rose_experiment("u-aa123", run_path=run_path(manager, home))

        with pytest.raises(
            ValueError,
            match=rf"^The runs of the experiments {re.escape(str(refused))}, in '{re.escape(str(home))}/cylc-run/"
            r"<suite name>', would share a directory with the runs of the experiments \['u-aa123'\], which the study "
            r"holds: .* Nothing was generated\. Forget the experiments \['u-aa123'\] with forget_experiment",
        ):
            manager.generate(self.plan(manager))

        assert list(manager.experiments) == ["u-bb456", "u-aa123"]
        assert not (manager.work_dir / "exp-0001").exists()
        assert json.loads((manager.work_dir / STUDY_FILENAME).read_text())["last_number"] == 0

    def test_the_suite_added_again_with_its_own_run_directory_lets_the_study_be_generated(self, tmp_path, home):
        """As the message says, and the experiments take the numbers the refused call did not."""
        manager = self.study(tmp_path)
        manager.add_rose_experiment("u-aa123", run_path=home / "cylc-run")
        with pytest.raises(ValueError, match=r"would share a directory"):
            manager.generate(self.plan(manager))

        manager.forget_experiment("u-aa123")
        manager.add_rose_experiment("u-aa123", run_path=home / "cylc-run" / "u-aa123")
        manager.generate(self.plan(manager))

        assert list(manager.experiments) == ["u-bb456", "u-aa123", "exp-0001", "exp-0002", "exp-0003"]

    def test_a_suite_held_without_a_run_directory_is_not_compared(self, tmp_path, home):
        """It has no run to share a directory with."""
        manager = self.study(tmp_path)
        manager.add_rose_experiment("u-aa123")

        manager.generate(self.plan(manager))

        assert list(manager.experiments) == ["u-bb456", "u-aa123", "exp-0001", "exp-0002", "exp-0003"]

    def test_where_a_root_dir_puts_the_runs_is_not_foreseen(self, tmp_path, home, caplog):
        """Rose makes `~/cylc-run/<suite>` a link to `<root-dir>/cylc-run/<suite>` only when the suite runs, after it
        was generated, so `<root-dir>/cylc-run` is not seen to hold the new runs. Deleting one leaves its run then."""
        root_runs = tmp_path / "scratch" / "ab12" / "user" / "cylc-run"
        root_runs.mkdir(parents=True)
        (home / "cylc-run").mkdir(parents=True)
        manager = self.study(tmp_path)
        manager.add_rose_experiment("u-aa123", run_path=root_runs)

        manager.generate(self.plan(manager))
        suite = suite_of(manager, "exp-0001")
        (root_runs / suite / "log").mkdir(parents=True)
        (home / "cylc-run" / suite).symlink_to(root_runs / suite)
        with caplog.at_level(logging.WARNING):
            manager.delete_experiments(experiments=["exp-0001"])

        assert list(manager.experiments) == ["u-bb456", "u-aa123", "exp-0002", "exp-0003"]
        assert (root_runs / suite / "log").is_dir()
        assert f"Leaving run directory '{home / 'cylc-run' / suite}' of experiment 'exp-0001'" in caplog.text

    def test_the_run_directories_are_refused_before_the_edits_are_worked_out(self, tmp_path, home):
        """A study refused for both reasons is told of its run directories, without the files being read."""
        manager = self.study(tmp_path)
        manager.add_rose_experiment("u-aa123", run_path=home / "cylc-run")
        manager.control_options = {"site/gadi.rc": {"no such text": "x"}}

        with pytest.raises(ValueError, match=r"would share a directory"):
            manager.generate(self.plan(manager))

    def failed_study(self, tmp_path, home):
        """A study whose suite u-aa123 has come to hold every generated run, as a study generated before the check
        could, and whose exp-0001 failed."""
        manager = self.study(tmp_path)
        manager.add_rose_experiment("u-aa123", run_path=tmp_path / "later")
        manager.generate(self.plan(manager))
        TestParseStatus._suite_db(manager.experiments["exp-0001"].run_path, [0, 1])
        (tmp_path / "later").symlink_to(home / "cylc-run")
        return manager

    def test_a_failed_experiment_whose_run_a_held_run_holds_is_regenerated(self, tmp_path, home):
        """It keeps the run directory it has, so it is not compared."""
        manager = self.failed_study(tmp_path, home)

        outcomes = manager.generate(
            manager.plan_scaling_experiments(
                [1.0], cores_per_node=4, walltime=3.0, allocations=WHOLE_BUDGET, regenerate_failed=True
            )
        )

        assert outcomes.loc["exp-0001", "outcome"] == "regenerated"
        conf = manager.experiments["exp-0001"].path / "rose-suite.conf"
        assert read_section(conf, "jinja2:suite.rc")["CLOCK"] == "'PT3H00M'"

    def test_new_experiments_planned_after_one_regenerated_are_still_refused(self, tmp_path, home):
        """The plan regenerates exp-0001 first, at 1 node, and plans new experiments at 2 nodes after it."""
        manager = self.failed_study(tmp_path, home)
        conf = manager.experiments["exp-0001"].path / "rose-suite.conf"
        before = conf.read_text()

        with pytest.raises(
            ValueError,
            match=r"^The runs of the experiments \['exp-0004', 'exp-0005', 'exp-0006', 'exp-0007'\], in .* would "
            r"share a directory with the runs of the experiments \['u-aa123'\]",
        ):
            manager.generate(
                manager.plan_scaling_experiments(
                    [1.0, 2.0], cores_per_node=4, walltime=3.0, allocations=WHOLE_BUDGET, regenerate_failed=True
                )
            )

        assert conf.read_text() == before
        assert json.loads((manager.work_dir / STUDY_FILENAME).read_text())["last_number"] == 3


class TestChangingAFileNamedByALink:
    """A file named by a symbolic link is read through it, and the copy has the changed file in place of the link."""

    def test_a_link_to_a_file_of_the_suite(self, tmp_path, home):
        """As rose-suite.conf is a link to rose-suite.conf_nci_gadi in ACCESS-AM3's suites.

        The file the link leads to is left as it was, in the copy and in the control: another name for the file does
        not see the change.
        """
        manager = generating_manager(tmp_path)
        control = manager.work_dir / "config"
        (control / "rose-suite.conf").rename(control / "rose-suite.conf_nci_gadi")
        (control / "rose-suite.conf").symlink_to("rose-suite.conf_nci_gadi")

        manager.generate(
            manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
        )

        for experiment in manager.experiments.values():
            assert not (experiment.path / "rose-suite.conf").is_symlink()
            assert read_section(experiment.path / "rose-suite.conf", "jinja2:suite.rc")["CLOCK"] == "'PT2H00M'"
            assert (experiment.path / "rose-suite.conf_nci_gadi").read_text() == CONTROL_SUITE_CONF
        assert (control / "rose-suite.conf").readlink() == Path("rose-suite.conf_nci_gadi")
        assert (control / "rose-suite.conf_nci_gadi").read_text() == CONTROL_SUITE_CONF

    @pytest.mark.parametrize("relative", [False, True], ids=["an absolute link", "a relative link"])
    def test_a_link_out_of_the_suite_is_not_written_through(self, tmp_path, home, relative):
        """The file it leads to is left as it was, and the copy's file has its permissions.

        A copy of an absolute link leads to the very file the control's does. A relative one leads elsewhere from the
        copy, so the permissions are those of the file the control's link leads to.
        """
        manager = generating_manager(tmp_path)
        shared = tmp_path / "shared/gadi.rc"
        shared.parent.mkdir()
        shared.write_text(CONTROL_SITE_RC)
        shared.chmod(0o755)
        link = manager.work_dir / "config/site.rc"
        link.unlink()
        link.symlink_to(Path("../../shared/gadi.rc") if relative else shared)

        manager.generate(manager.plan_experiments([ConfigurationChoice({"site.rc": {"3600": "7200"}})]))

        copy = manager.experiments["exp-0001"].path / "site.rc"
        assert not copy.is_symlink()
        assert copy.read_text() == CONTROL_SITE_RC.replace("3600", "7200")
        assert copy.stat().st_mode & 0o777 == 0o755
        assert shared.read_text() == CONTROL_SITE_RC


class TestTheEditsAreWorkedOutOnce:
    """What `_refuse_plans` works out is what `_create_experiments` writes, since a large Rose configuration takes
    seconds to read, as long as it is of the same call."""

    @staticmethod
    def plans(changes):
        return [ExperimentPlan(name="exp-0001", layout=None, changes=changes, walltime_hours=None)]

    def test_once_for_a_call(self, tmp_path, home):
        manager = generating_manager(tmp_path)

        with mock.patch.object(CylcRoseManager, "_edits", autospec=True, side_effect=CylcRoseManager._edits) as edits:
            manager.generate(
                manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
            )

        assert edits.call_count == 1
        for experiment in manager.experiments.values():
            assert read_section(experiment.path / "rose-suite.conf", "jinja2:suite.rc")["CLOCK"] == "'PT2H00M'"

    @pytest.mark.parametrize(
        ("differs", "expected"),
        [
            ("plans", ["walltime = 1800", "per_cpu=4"]),
            ("control options", ["walltime = 7200", "per_cpu=2"]),
            ("control", ["walltime = 7200", "per_cpu=4", "# another control"]),
        ],
    )
    def test_again_for_anything_else(self, tmp_path, home, differs, expected):
        """The hook can be called on its own, with what `_refuse_plans` did not check."""
        manager = generating_manager(tmp_path)
        plans = self.plans({"site/gadi.rc": {"3600": "7200"}})
        manager.control_options = {"site/gadi.rc": {"per_cpu=2": "per_cpu=4"}}
        manager._refuse_plans(plans)
        if differs == "plans":
            plans = self.plans({"site/gadi.rc": {"3600": "1800"}})
        elif differs == "control options":
            manager.control_options = {}
        else:
            other = write_control(tmp_path / "other")
            (other / "site/gadi.rc").write_text(CONTROL_SITE_RC + "# another control\n")
            manager.control = ExistingDirectoryControlSource(other)

        created = manager._create_experiments(plans)

        site = (created["exp-0001"].path / "site/gadi.rc").read_text()
        assert all(text in site for text in expected), site

    def test_again_for_a_second_call_with_the_same_plans(self, tmp_path, home):
        """From the files as they are by then."""
        manager = generating_manager(tmp_path)
        plans = self.plans({"site/gadi.rc": {"3600": "7200"}})
        manager._refuse_plans(plans)
        suite = manager._create_experiments(plans)["exp-0001"].path
        shutil.rmtree(suite)
        control_site = manager.work_dir / "config/site/gadi.rc"
        control_site.write_text(control_site.read_text() + "# 3600 seconds\n")

        manager._create_experiments(plans)

        assert (suite / "site/gadi.rc").read_text().endswith("# 7200 seconds\n")


class TestRefusedBeforeANumberIsTaken:
    """What cannot be written into a copy of the control is refused before anything is written."""

    @staticmethod
    def assert_nothing_was_written(manager):
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "no number was taken"
        assert not (manager.work_dir / "exp-0001").exists()
        assert manager.experiments == {}

    @pytest.mark.parametrize(
        ("changes", "match"),
        [
            ({"rose-suite.conf": {"env": {"A": "1"}}}, r"rose-suite.conf has no section \[env\] in use"),
            ({"app/um/rose-app.conf": {"namelist:off": {"lflag": ".false."}}}, r"no section \[namelist:off\] in use"),
            ({"rose-suite.conf": {"um_layout": "4,4"}}, r"give '4,4' for 'um_layout'"),
            ({"rose-suite.conf": {"jinja2:suite.rc": {"um_layout": 4}}}, r"to 4, which is not a string"),
            (
                {"rose-suite.conf": {"jinja2:suite.rc": {"PROJECT": "'a'\n'b'"}}},
                r"Cannot set PROJECT in \[jinja2:suite.rc\] of rose-suite.conf",
            ),
            ({"rose-suite.conf": {"": {"jinja2:suite.rc": "x"}}}, r"Cannot set jinja2:suite.rc in rose-suite.conf"),
            (
                {"rose-suite.conf": {"jinja2:suite.rc": {"!IOS_NPROC": "0"}}},
                r"set !IOS_NPROC in \[jinja2:suite.rc\] of rose-suite.conf, a setting named with its ignore marks",
            ),
            ({"rose-suite.conf": {"": {"!root-dir": "x"}}}, r"set !root-dir in rose-suite.conf, a setting named with"),
            ({"site/gadi.rc": {"walltime = 7200": "x"}}, r"replace 'walltime = 7200', which does not occur in it"),
            ({"site/gadi.rc": {"": "x"}}, r"replace an empty text"),
            ({"site/gadi.rc": {"3600": 7200}}, r"by 7200, which is not a string"),
            ({"site/gadi.rc": "walltime = 7200"}, r"The changes to site/gadi.rc are not a mapping"),
            ({"../gadi.rc": {"3600": "7200"}}, r"'../gadi.rc', which is not inside the suite"),
            ({"/etc/gadi.rc": {"3600": "7200"}}, r"'/etc/gadi.rc', which is not inside the suite"),
            (
                {"sites/gadi.rc": {"3600": "7200"}},
                r"'sites/gadi.rc', which is reached through the symbolic link .*/config/sites to a directory\.",
            ),
            ({"suite.rc": {"3600": "7200"}}, r"'suite.rc', which the suite .* does not have"),
            (
                {"rose-suite.conf": {"": {"opts": "a"}}, "./rose-suite.conf": {"": {"opts": "b"}}},
                r"name the file rose-suite.conf in two ways, 'rose-suite.conf' and './rose-suite.conf', so which",
            ),
            (
                {"site/gadi.rc": {"3600": "7200"}, "site//gadi.rc": {"=2": "=4"}},
                r"name the file site/gadi.rc in two ways, 'site/gadi.rc' and 'site//gadi.rc'",
            ),
        ],
        ids=[
            "a section the file lacks",
            "a section the file ignores",
            "a section given a value",
            "a value that is not a string",
            "a value of two lines",
            "a section given a value as a setting",
            "a setting named with its ignore marks",
            "a setting of no section named with its ignore marks",
            "a text that does not occur",
            "an empty text",
            "a replacement that is not a string",
            "changes that are not a mapping",
            "a file outside the suite",
            "an absolute path",
            "a file reached through a link to a directory",
            "a file the suite lacks",
            "a file named in two ways",
            "a file of a directory named in two ways",
        ],
    )
    def test_a_change_that_cannot_be_made(self, tmp_path, home, changes, match):
        manager = generating_manager(tmp_path)

        with pytest.raises(ValueError, match=match):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        self.assert_nothing_was_written(manager)

    def test_a_section_ignored_where_it_is_written_last_is_refused(self, tmp_path, home):
        """Rose reads a section written both in use and ignored in the state written last: here, ignored."""
        manager = generating_manager(tmp_path)
        conf = manager.work_dir / "config/app/um/rose-app.conf"
        conf.write_text(conf.read_text() + "\n[!namelist:prnt_param]\nltimer=.false.\n")
        changes = {"app/um/rose-app.conf": {"namelist:prnt_param": {"ltimer": ".true."}}}

        with pytest.raises(ValueError, match=r"rose-app.conf has no section \[namelist:prnt_param\] in use"):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        self.assert_nothing_was_written(manager)

    def test_a_rose_configuration_the_parser_cannot_read_is_refused(self, tmp_path, home):
        """Rose reads an empty header, which returns to the settings of no section, but the parser cannot: the file
        is named, with the line, as an optional configuration is, rather than the parser's own error raised alone."""
        manager = generating_manager(tmp_path)
        conf = manager.work_dir / "config/rose-suite.conf"
        conf.write_text(conf.read_text() + "\n[]\nroot-dir=*=/scratch/tm70\n")
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"CLOCK": "'PT2H'"}}}

        with pytest.raises(
            ValueError, match=r"^rose-suite.conf cannot be read \(UnexpectedCharacters: .* at line 9 col 2\)\. Rose"
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        self.assert_nothing_was_written(manager)

    def test_a_control_option_that_cannot_be_made(self, tmp_path, home):
        manager = generating_manager(tmp_path)

        with pytest.raises(ValueError, match="replace 'walltime = 7200', which does not occur"):
            manager.control_options = {"site/gadi.rc": {"walltime = 7200": "x"}}
            manager.generate(manager.plan_experiments([ConfigurationChoice({})]))

        self.assert_nothing_was_written(manager)

    def test_a_setting_added_to_a_section_written_under_several_headers(self, tmp_path, home):
        """`RoseConfig` adds a setting to none, so the refusal says why, and how to set it all the same. Another
        section that has the setting does not give it to this one."""
        manager = generating_manager(tmp_path)
        (manager.work_dir / "config/rose-suite.conf").write_text(
            "[jinja2:suite.rc]\nPROCX=6\n[env]\nIOS=1\n[jinja2:suite.rc]\nPROCY=4\n"
        )
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"IOS": "16"}}}

        with pytest.raises(
            ValueError,
            match=r"Cannot add IOS to \[jinja2:suite.rc\] of rose-suite.conf, which writes the section under 2 "
            r"headers: .* Write the setting in the control under one of its headers",
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        self.assert_nothing_was_written(manager)

    def test_a_setting_named_with_its_ignore_marks_in_a_section_written_under_several_headers(self, tmp_path, home):
        """It is refused for its marks, as in a section written under one header, not as a setting added."""
        manager = generating_manager(tmp_path)
        (manager.work_dir / "config/rose-suite.conf").write_text(
            "[jinja2:suite.rc]\nPROCX=6\n[env]\nZ=1\n[jinja2:suite.rc]\nPROCY=4\n"
        )
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"!IOS": "0"}}}

        with pytest.raises(
            ValueError, match=r"set !IOS in \[jinja2:suite.rc\] of rose-suite.conf, a setting named with"
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        self.assert_nothing_was_written(manager)

    def test_a_setting_not_named_by_a_string_in_a_section_written_under_several_headers(self, tmp_path, home):
        """Refused as in a section written under one header, rather than failing on the name with an AttributeError.
        It is a control option, since a configuration choice refuses a key its record would give back as a string."""
        manager = generating_manager(tmp_path)
        (manager.work_dir / "config/rose-suite.conf").write_text(
            "[jinja2:suite.rc]\nPROCX=6\n[env]\nZ=1\n[jinja2:suite.rc]\nPROCY=4\n"
        )

        with pytest.raises(ValueError, match=r"set 5 in \[jinja2:suite.rc\] of rose-suite.conf, which is not a string"):
            manager.control_options = {"rose-suite.conf": {"jinja2:suite.rc": {5: "2"}}}
            manager.generate(manager.plan_experiments([ConfigurationChoice({})]))

        self.assert_nothing_was_written(manager)

    @pytest.mark.parametrize(
        ("options", "match"),
        [
            ({5: {"x": "2"}}, r"name the file 5, which is not a string"),
            ({"site/gadi.rc": {3600: "7200"}}, r"The changes to site/gadi.rc replace 3600, which is not a string"),
            (
                {"rose-suite.conf": {"jinja2:suite.rc": {5: "2"}}},
                r"set 5 in \[jinja2:suite.rc\] of rose-suite.conf, which is not a string",
            ),
        ],
        ids=["a file", "a text to replace", "a setting"],
    )
    def test_a_control_option_named_by_other_than_a_string(self, tmp_path, home, options, match):
        """A configuration choice refuses them, since its record would give them back as strings, but nothing else
        does: without the check, they fail inside the package, with a TypeError or an AttributeError."""
        manager = generating_manager(tmp_path)

        with pytest.raises(ValueError, match=match):
            manager.control_options = options
            manager.generate(manager.plan_experiments([ConfigurationChoice({})]))

        self.assert_nothing_was_written(manager)

    def test_a_text_the_control_options_replaced(self, tmp_path, home):
        """The choice's changes are made in the text the control options left, where the text is no longer."""
        manager = generating_manager(tmp_path)

        with pytest.raises(ValueError, match="replace '3600', which does not occur"):
            manager.control_options = {"site/gadi.rc": {"3600": "1800"}}
            manager.generate(manager.plan_experiments([ConfigurationChoice({"site/gadi.rc": {"3600": "7200"}})]))

        self.assert_nothing_was_written(manager)

    def test_a_control_suite_that_is_not_checked_out(self, tmp_path, home):
        """Nothing fetches it, so the message says where to check it out, and from where."""
        manager = generating_manager(tmp_path)
        (manager.work_dir / "config/rose-suite.conf").unlink()

        with pytest.raises(
            ValueError,
            match=r"The control suite is not in .*/work/config: there is no rose-suite.conf there\. Nothing here "
            r"fetches a suite, so check out git@github.com:ACCESS-NRI/mock-configs.git at release-1.0 into",
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice({})]))

        self.assert_nothing_was_written(manager)

    def test_a_walltime_the_suite_states_in_no_variable(self, tmp_path, home):
        """As rAM3 does not: its walltime is a change of the study's own, given with plan_experiments."""
        manager = generating_manager(tmp_path, walltime_variable=None)

        with pytest.raises(ValueError, match="states its walltime in no variable of rose-suite.conf"):
            manager.generate(
                manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
            )

        self.assert_nothing_was_written(manager)

    def test_a_control_change_of_the_application_that_cannot_be_made(self, tmp_path, home):
        """It is checked with the control options, before a number is taken."""
        manager = generating_manager(tmp_path)
        needed = {"site/gadi.rc": {"walltime = 7200": "x"}}

        with (
            mock.patch.object(
                RoseSuiteConfiguration, "control_changes", new_callable=mock.PropertyMock, return_value=needed
            ),
            pytest.raises(ValueError, match="replace 'walltime = 7200', which does not occur in it"),
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice({})]))

        self.assert_nothing_was_written(manager)

    def test_a_walltime_among_the_changes_of_a_scaling_study(self, tmp_path, home):
        """The walltime of each size would silently replace it, so it is given once, as the walltime."""
        manager = generating_manager(tmp_path)
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"CLOCK": "'PT1H'"}}}

        with pytest.raises(ValueError, match="The changes of a scaling study set CLOCK in rose-suite.conf"):
            manager.generate(
                manager.plan_scaling_experiments(
                    [1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET, changes=changes
                )
            )

        self.assert_nothing_was_written(manager)

    @pytest.mark.parametrize(
        ("changes", "match"),
        [
            (
                {"./rose-suite.conf": {"jinja2:suite.rc": {"CLOCK": "'PT1H'"}}},
                r"name the file rose-suite.conf in two ways, 'rose-suite.conf' and './rose-suite.conf'",
            ),
            ({"rose-suite.conf": "CLOCK='PT1H'"}, r"The changes to rose-suite.conf are not a mapping"),
            ({"rose-suite.conf": {"jinja2:suite.rc": None}}, r"give None for 'jinja2:suite.rc'"),
        ],
        ids=["the walltime in a file named in another way", "a file given a text", "a section given nothing"],
    )
    def test_the_changes_of_a_scaling_study_are_read_for_the_walltime_in_any_shape(
        self, tmp_path, home, changes, match
    ):
        """The walltime is looked for before the changes are made, so each file is named in one way first: the
        layout's changes name it `rose-suite.conf`, and a walltime under `./rose-suite.conf` would pass unseen.
        Changes of another shape are refused as any others are, rather than failing inside the package."""
        manager = generating_manager(tmp_path)

        with pytest.raises(ValueError, match=match):
            manager.generate(
                manager.plan_scaling_experiments(
                    [1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET, changes=changes
                )
            )

        self.assert_nothing_was_written(manager)

    def test_an_application_name_that_cannot_begin_a_suite_name(self, tmp_path, home):
        manager = generating_manager(tmp_path, name="n96e test")

        with pytest.raises(ValueError, match="The name of the application, 'n96e test', cannot begin the name"):
            manager.generate(manager.plan_experiments([ConfigurationChoice({})]))

        self.assert_nothing_was_written(manager)

    def test_creating_without_a_control(self, tmp_path):
        """The hook is callable on its own, and the control is settable, so the hook checks it again."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        plan = ExperimentPlan(name="exp-0001", layout=None, changes={}, walltime_hours=None)

        with pytest.raises(ValueError, match="Cannot create experiments without a control"):
            manager._create_experiments([plan])


class TestChangesAnOptionalConfigurationWouldUndo:
    """A change that the optional configurations named by `opts=` would undo is refused, as Rose applies them."""

    @staticmethod
    def with_opts(directory, file, texts, opts=None):
        """Writes the optional configurations of a file of a suite, `{key: text}`, and names them in its `opts=`.

        Returns:
            dict: The path of each optional configuration, by its key.
        """
        conf = directory / file
        conf.write_text(f"opts={' '.join(texts) if opts is None else opts}\n" + conf.read_text())
        (conf.parent / "opt").mkdir(exist_ok=True)
        paths = {key: conf.parent / f"opt/{conf.stem}-{key}.conf" for key in texts}
        for key, text in texts.items():
            paths[key].write_text(text)
        return paths

    WRITES = "[jinja2:suite.rc]um_layout, which {} writes ignored or with another value"
    IGNORES = (
        "[jinja2:suite.rc]PROJECT, whose section {0} ignores; [jinja2:suite.rc]um_layout, whose section {0} ignores"
    )

    @pytest.mark.parametrize(
        ("texts", "undone", "by"),
        [
            ({"a": "[jinja2:suite.rc]\num_layout=4,4\n"}, WRITES, "a"),
            ({"a": "[jinja2:suite.rc]\n!um_layout=2,2\n"}, WRITES, "a"),
            ({"a": "[jinja2:suite.rc]\n!!um_layout=2,2\n"}, WRITES, "a"),
            ({"a": "[jinja2:suite.rc]\num_layout=2,2\n!um_layout=2,2\n"}, WRITES, "a"),
            ({"a": "[!jinja2:suite.rc]\nCLOCK='PT2H'\n"}, IGNORES, "a"),
            ({"a": "[jinja2:suite.rc]\nCLOCK='PT2H'\n[!jinja2:suite.rc]\n"}, IGNORES, "a"),
            ({"a": "[!jinja2:suite.rc]\num_layout=4,4\n[jinja2:suite.rc]\n"}, WRITES, "a"),
            ({"a": "[jinja2:suite.rc]\num_layout=4,4\n", "b": "[jinja2:suite.rc]\num_layout=8,8\n"}, WRITES, "b"),
            ({"a": "[jinja2:suite.rc]\num_layout=2,2\n", "b": "[jinja2:suite.rc]\n!um_layout=1\n"}, WRITES, "b"),
            ({"a": "[jinja2:suite.rc]\num_layout=4,4\n", "b": "[!jinja2:suite.rc]\n"}, IGNORES, "b"),
            (
                {"a": "[jinja2:suite.rc]\n!um_layout=4,4\n", "b": "[!jinja2:suite.rc]\n", "c": "[jinja2:suite.rc]\n"},
                WRITES,
                "a",
            ),
        ],
        ids=[
            "written in use",
            "written ignored, with the value of the change",
            "written ignored by a program",
            "written in use, then ignored",
            "its section ignored",
            "its section ignored by the header written last",
            "written under an ignored header before one in use",
            "written by two, the last named",
            "written ignored by the last to write it",
            "its section ignored by the last to write its header",
            "written ignored, its section ignored and brought back by others",
        ],
    )
    def test_a_setting_they_undo_is_refused(self, tmp_path, home, texts, undone, by):
        """The last of them to write a setting, or the header of its section, says what the suite runs with.

        A setting written ignored leaves the suite without one. A section written both in use and ignored is in the
        state of the header written last, with the settings of every header.
        """
        manager = generating_manager(tmp_path)
        paths = self.with_opts(manager.work_dir / "config", "rose-suite.conf", texts)
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"PROJECT": "'tm70'", "um_layout": "2,2"}}}

        with pytest.raises(
            ValueError,
            match=rf"^The changes to rose-suite.conf set {re.escape(undone.format(paths[by]))}\. Rose applies the "
            r"optional configurations that the opts= of the file names over it, in that order,",
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        TestRefusedBeforeANumberIsTaken.assert_nothing_was_written(manager)

    @pytest.mark.parametrize(
        "opt",
        [
            "root-dir=*=/scratch/a\n",
            "!root-dir=*=/scratch/a\n",
            "root-dir=*=/scratch/tm70\n!root-dir=*=/scratch/tm70\n",
        ],
        ids=["in use", "ignored", "written in use, then ignored, with the value of the change"],
    )
    def test_a_setting_of_no_section(self, tmp_path, home, opt):
        manager = generating_manager(tmp_path)
        paths = self.with_opts(manager.work_dir / "config", "rose-suite.conf", {"hires": opt})
        changes = {"rose-suite.conf": {"": {"root-dir": "*=/scratch/tm70"}}}

        with pytest.raises(ValueError, match=rf"set root-dir, which {re.escape(str(paths['hires']))} writes ignored"):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

    def test_a_setting_of_no_section_with_the_value_of_the_change(self, tmp_path, home):
        """An optional configuration that writes the setting in use, with the value of the change, does not undo it."""
        manager = generating_manager(tmp_path)
        self.with_opts(manager.work_dir / "config", "rose-suite.conf", {"hires": "root-dir=*=/scratch/tm70\n"})
        changes = {"rose-suite.conf": {"": {"root-dir": "*=/scratch/tm70"}}}

        manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        assert "\nroot-dir=*=/scratch/tm70\n" in (manager.experiments["exp-0001"].path / "rose-suite.conf").read_text()

    def test_the_walltime_and_the_layout_of_a_scaling_study(self, tmp_path, home):
        """Its walltime and its layout are changes too, made after the plan's."""
        manager = generating_manager(tmp_path)
        opt = "[jinja2:suite.rc]\nCLOCK='PT6H'\num_layout=8,8\n"
        self.with_opts(manager.work_dir / "config", "rose-suite.conf", {"hires": opt})

        with pytest.raises(
            ValueError, match=r"set \[jinja2:suite.rc\]um_layout, which .*; \[jinja2:suite.rc\]CLOCK, which"
        ):
            manager.generate(
                manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
            )

        TestRefusedBeforeANumberIsTaken.assert_nothing_was_written(manager)

    def test_a_control_option_and_another_file(self, tmp_path, home):
        """The control options are changes too, and an app's `opts=` is applied over its rose-app.conf too."""
        manager = generating_manager(tmp_path)
        opt = "[namelist:prnt_param]\nltimer=.false.\n"
        self.with_opts(manager.work_dir / "config", "app/um/rose-app.conf", {"hires": opt})
        manager.control_options = {"app/um/rose-app.conf": {"namelist:prnt_param": {"ltimer": ".true."}}}

        with pytest.raises(ValueError, match=r"The changes to app/um/rose-app.conf set \[namelist:prnt_param\]ltimer"):
            manager.generate(manager.plan_experiments([ConfigurationChoice({})]))

    def test_a_file_named_by_a_link(self, tmp_path, home):
        """As rose-suite.conf is a link to rose-suite.conf_nci_gadi in ACCESS-AM3's suites.

        Rose looks for the optional configurations of the file by the name the suite gives it, beside the link, not by
        the name of the file the link leads to.
        """
        manager = generating_manager(tmp_path)
        control = manager.work_dir / "config"
        (control / "rose-suite.conf").rename(control / "rose-suite.conf_nci_gadi")
        (control / "rose-suite.conf").symlink_to("rose-suite.conf_nci_gadi")
        self.with_opts(control, "rose-suite.conf", {"hires": "[jinja2:suite.rc]\num_layout=8,8\n"})

        with pytest.raises(ValueError, match=r"which .*/config/opt/rose-suite-hires.conf writes"):
            manager.generate(
                manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
            )

    @pytest.mark.parametrize(
        ("texts", "opts"),
        [
            ({"hires": "[jinja2:suite.rc]\nCLOCK='PT6H'\n"}, None),
            ({"hires": "[env]\num_layout=4,4\n"}, None),
            ({"hires": "um_layout=4,4\n"}, None),
            ({"hires": "[jinja2:suite.rc]\num_layout=4,4\n"}, ""),
            ({"lores": "[jinja2:suite.rc]\num_layout=4,4\n"}, "(hires)"),
            ({"hires": "[!jinja2:suite.rc]\n[jinja2:suite.rc]\nCLOCK='PT6H'\n"}, None),
            ({"hires": "[jinja2:suite.rc]\num_layout=2,2\n"}, None),
            ({"hires": "[jinja2:suite.rc]\n!um_layout=2,2\num_layout=2,2\n"}, None),
            ({"a": "[jinja2:suite.rc]\num_layout=4,4\n", "b": "[jinja2:suite.rc]\num_layout=2,2\n"}, None),
            ({"a": "[!jinja2:suite.rc]\n", "b": "[jinja2:suite.rc]\n"}, None),
        ],
        ids=[
            "another setting",
            "the setting of another section",
            "a setting of no section",
            "one opts= does not name",
            "a key in brackets without its file",
            "a section ignored by a header before one in use",
            "the value of the change",
            "the value of the change, written in use last",
            "the value of the change, written by the last to write it",
            "a section ignored, and brought back by another",
        ],
    )
    def test_what_they_do_not_undo_is_written(self, tmp_path, home, texts, opts):
        manager = generating_manager(tmp_path)
        self.with_opts(manager.work_dir / "config", "rose-suite.conf", texts, opts)
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"um_layout": "2,2"}}}

        manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        suite = manager.experiments["exp-0001"].path
        assert read_section(suite / "rose-suite.conf", "jinja2:suite.rc")["um_layout"] == "2,2"

    def test_a_key_that_the_changes_add_to_opts(self, tmp_path, home):
        """`opts=` is read as the changes leave it, as Rose reads it."""
        manager = generating_manager(tmp_path)
        opt = "[jinja2:suite.rc]\num_layout=4,4\n"
        paths = self.with_opts(manager.work_dir / "config", "rose-suite.conf", {"hires": opt}, opts="")
        manager.control_options = {"rose-suite.conf": {"": {"opts": "hires"}}}
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"um_layout": "2,2"}}}

        with pytest.raises(ValueError, match=rf"um_layout, which {re.escape(str(paths['hires']))} writes ignored"):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

    def test_a_key_that_the_changes_take_out_of_opts(self, tmp_path, home):
        manager = generating_manager(tmp_path)
        texts = {"hires": "[jinja2:suite.rc]\num_layout=4,4\n", "lores": "[jinja2:suite.rc]\nCLOCK='PT6H'\n"}
        self.with_opts(manager.work_dir / "config", "rose-suite.conf", texts, opts="hires")
        changes = {"rose-suite.conf": {"": {"opts": "lores"}, "jinja2:suite.rc": {"um_layout": "2,2"}}}

        manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        suite = manager.experiments["exp-0001"].path
        assert read_section(suite / "rose-suite.conf", "jinja2:suite.rc")["um_layout"] == "2,2"

    def test_the_value_of_the_last_change_to_set_it(self, tmp_path, home):
        """The plan's changes are made over the control options, so its value is the one the suite runs with."""
        manager = generating_manager(tmp_path)
        self.with_opts(manager.work_dir / "config", "rose-suite.conf", {"hires": "[jinja2:suite.rc]\num_layout=2,2\n"})
        manager.control_options = {"rose-suite.conf": {"jinja2:suite.rc": {"um_layout": "4,4"}}}
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"um_layout": "2,2"}}}

        manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        suite = manager.experiments["exp-0001"].path
        assert read_section(suite / "rose-suite.conf", "jinja2:suite.rc")["um_layout"] == "2,2"

    @pytest.mark.parametrize(
        "text",
        [
            "[jinja2:suite.rc]\nCLOCK='PT6H'\n[]\nroot-dir=x\n",
            " [jinja2:suite.rc]\n",
            "[ jinja2:suite.rc ]\n",
            "[jinja2:suite.rc]\n[a]=1\n",
        ],
        ids=[
            "an empty header",
            "a header with blanks before it",
            "a header with blanks inside its brackets",
            "a setting whose name starts with a bracket",
        ],
    )
    def test_one_that_cannot_be_read_is_refused(self, tmp_path, home, text):
        """Rose reads it, but whether it undoes a change cannot be told."""
        manager = generating_manager(tmp_path)
        paths = self.with_opts(manager.work_dir / "config", "rose-suite.conf", {"hires": text})
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"um_layout": "2,2"}}}

        with pytest.raises(
            ValueError,
            match=rf"^{re.escape(str(paths['hires']))} cannot be read \(UnexpectedCharacters: .*\)\. Rose reads .* "
            r"It is an optional configuration that the opts= of rose-suite.conf names, so whether it undoes the "
            r"changes to rose-suite.conf cannot be checked\. Or remove its key",
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        TestRefusedBeforeANumberIsTaken.assert_nothing_was_written(manager)

    def test_a_key_of_opts_without_its_file_is_refused(self, tmp_path, home):
        """Rose refuses to run the suite too."""
        manager = generating_manager(tmp_path)
        conf = manager.work_dir / "config/rose-suite.conf"
        conf.write_text("opts=hires\n" + conf.read_text())
        changes = {"rose-suite.conf": {"jinja2:suite.rc": {"um_layout": "2,2"}}}

        with pytest.raises(FileNotFoundError, match=r"There is no .*/config/opt/rose-suite-hires.conf"):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

        TestRefusedBeforeANumberIsTaken.assert_nothing_was_written(manager)


class TestChangesTheOptionalConfigurationOfAnAppWouldUndo:
    """A change to the file of an app that the optional configuration its task applies would undo is refused, where
    the configuration names the variable of the suite that names it, as ACCESS-AM3 names the UM's resolution."""

    APP = "app/um/rose-app.conf"
    # The control's own value is .false., so that the change is one: the optional configuration of n512e writes it back.
    CHANGES = {APP: {"namelist:prnt_param": {"ltimer": ".true."}}}

    @staticmethod
    def manager(tmp_path, resolution, **kwargs):
        """Returns a manager whose configuration names `RES` for the UM's app, and whose control states the resolution
        in it, where it is not None. The UM's app has the optional configuration of n512e, which writes ltimer back.
        """
        manager = generating_manager(tmp_path, **{"app_opt_conf_variables": {"app/um/rose-app.conf": "RES"}, **kwargs})
        control = manager.work_dir / "config"
        if resolution is not None:
            conf = control / "rose-suite.conf"
            conf.write_text(conf.read_text() + f"RES={resolution}\n")
        (control / "app/um/opt").mkdir()
        (control / "app/um/opt/rose-app-n512e.conf").write_text("[namelist:prnt_param]\nltimer=.false.\n")
        return manager

    @staticmethod
    def with_resolution(changes, resolution):
        return {**changes, "rose-suite.conf": {"jinja2:suite.rc": {"RES": resolution}}}

    def test_a_change_it_undoes_is_refused(self, tmp_path, home):
        manager = self.manager(tmp_path, "'n512e'")
        opt = manager.work_dir / "config/app/um/opt/rose-app-n512e.conf"

        with pytest.raises(
            ValueError,
            match=rf"^The changes to app/um/rose-app.conf set \[namelist:prnt_param\]ltimer, which "
            rf"{re.escape(str(opt))} \(selected by RES\) writes ignored or with another value\. Rose applies the "
            r"optional configurations that the opts= of the file names over it, in that order, and then any that the "
            r"task of its app applies, so the experiment would not run with the values written\. Make each "
            r"change in the optional configuration named, the last to write the setting or the header of its section, "
            r"instead, in the control\.$",
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(self.CHANGES)]))

        TestRefusedBeforeANumberIsTaken.assert_nothing_was_written(manager)

    def test_a_key_of_opts_is_offered_for_removal_only_where_opts_names_what_undoes_the_change(self, tmp_path, home):
        """The key of the optional configuration that the variable selects is not in `opts=`, so it cannot be removed
        from there. Here the app's own `opts=` names the one that undoes the change, and that of n512e writes none."""
        manager = self.manager(tmp_path, "'n512e'")
        app = manager.work_dir / "config/app/um"
        (app / "rose-app.conf").write_text("opts=site\n" + (app / "rose-app.conf").read_text())
        (app / "opt/rose-app-site.conf").write_text("[namelist:prnt_param]\nprnt_writers=2\n")
        changes = {self.APP: {"namelist:prnt_param": {"prnt_writers": "1"}}}

        with pytest.raises(
            ValueError,
            match=r"^The changes to app/um/rose-app.conf set \[namelist:prnt_param\]prnt_writers, which "
            rf"{re.escape(str(app / 'opt/rose-app-site.conf'))} writes ignored .* instead, or remove its key from the "
            r"opts= of the file, in the control\.$",
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(changes)]))

    @pytest.mark.parametrize(
        ("key", "said"),
        [
            (
                "n512e",
                r"It is the optional configuration of app/um/rose-app.conf that the variable RES of the suite selects, "
                r"so whether it undoes the changes to app/um/rose-app.conf cannot be checked\.$",
            ),
            (
                "site",
                r"It is an optional configuration that the opts= of app/um/rose-app.conf names, so whether it undoes "
                r"the changes to app/um/rose-app.conf cannot be checked\. Or remove its key from the opts= of "
                r"app/um/rose-app.conf, in the control\.$",
            ),
        ],
        ids=["the one the variable selects", "one that opts= names"],
    )
    def test_one_that_cannot_be_read_is_refused(self, tmp_path, home, key, said):
        """Whether it undoes the change cannot be told. Only the key of one that `opts=` names can be removed from
        there."""
        manager = self.manager(tmp_path, "'n512e'")
        app = manager.work_dir / "config/app/um"
        (app / "rose-app.conf").write_text("opts=site\n" + (app / "rose-app.conf").read_text())
        (app / "opt/rose-app-site.conf").write_text("[namelist:prnt_param]\nprnt_writers=2\n")
        opt = app / f"opt/rose-app-{key}.conf"
        opt.write_text("[]\n" + opt.read_text())

        with pytest.raises(
            ValueError,
            match=rf"^{re.escape(str(opt))} cannot be read \(.*\)\. Rose reads .* Write the file without them\. {said}",
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(self.CHANGES)]))

    @pytest.mark.parametrize(
        ("resolution", "kwargs"),
        [("'n96e'", {}), (None, {}), ("'n512e'", {"app_opt_conf_variables": {}})],
        ids=["a resolution without one", "no resolution", "a configuration naming no variable"],
    )
    def test_where_it_applies_none_the_change_is_written(self, tmp_path, home, resolution, kwargs):
        manager = self.manager(tmp_path, resolution, **kwargs)

        manager.generate(manager.plan_experiments([ConfigurationChoice(self.CHANGES)]))

        suite = manager.experiments["exp-0001"].path
        assert read_section(suite / self.APP, "namelist:prnt_param")["ltimer"] == ".true."

    @pytest.mark.parametrize(
        ("control", "changed", "refused"),
        [("'n96e'", "'n512e'", True), ("'n512e'", "'n96e'", False)],
        ids=["to one with it", "to one without it"],
    )
    def test_the_resolution_is_read_as_the_changes_leave_it(self, tmp_path, home, control, changed, refused):
        """The task runs with the variables of rose-suite.conf as the experiment has them."""
        manager = self.manager(tmp_path, control)
        plan = manager.plan_experiments([ConfigurationChoice(self.with_resolution(self.CHANGES, changed))])

        if refused:
            with pytest.raises(ValueError, match=r"set \[namelist:prnt_param\]ltimer, which .*rose-app-n512e.conf"):
                manager.generate(plan)
        else:
            manager.generate(plan)
            assert "exp-0001" in manager.experiments

    def test_each_experiment_is_checked_with_its_own_resolution(self, tmp_path, home):
        """Two experiments changing the UM's app alike, but at different resolutions, are not checked as one."""
        manager = self.manager(tmp_path, "'n96e'")
        choices = [
            ConfigurationChoice(self.with_resolution(self.CHANGES, "'n96e'")),
            ConfigurationChoice(self.with_resolution(self.CHANGES, "'n512e'")),
        ]

        with pytest.raises(ValueError, match=r"set \[namelist:prnt_param\]ltimer, which .*rose-app-n512e.conf"):
            manager.generate(manager.plan_experiments(choices))

        TestRefusedBeforeANumberIsTaken.assert_nothing_was_written(manager)

    def test_a_resolution_that_is_an_expression_is_refused(self, tmp_path, home):
        """Which optional configuration it names cannot be told, so whether it undoes the change cannot either."""
        manager = self.manager(tmp_path, "'n512e' if HIRES else 'n96e'")

        with pytest.raises(ValueError, match=r"which is not a quoted string\. It names the optional configuration"):
            manager.generate(manager.plan_experiments([ConfigurationChoice(self.CHANGES)]))


class TestRegeneratingSuites:
    """A failed suite generated again has the correction written into its copy."""

    @staticmethod
    def failed_study(tmp_path):
        """A study of three suites, the first of which failed after its rose-suite.conf was corrected by hand."""
        manager = generating_manager(tmp_path)
        options = {"site/gadi.rc": {"3600": "36000"}}
        manager.control_options = options
        manager.generate(
            manager.plan_scaling_experiments([1.0], cores_per_node=4, walltime=2.0, allocations=WHOLE_BUDGET)
        )
        TestParseStatus._suite_db(manager.experiments["exp-0001"].run_path, [0, 1])
        conf = manager.experiments["exp-0001"].path / "rose-suite.conf"
        conf.write_text(conf.read_text().replace("${PROJECT}", "tm70"))
        return manager, options

    def test_the_correction_reaches_the_failed_suite_only(self, tmp_path, home):
        manager, options = self.failed_study(tmp_path)

        manager.control_options = options
        manager.generate(
            manager.plan_scaling_experiments(
                [1.0], cores_per_node=4, walltime=3.0, allocations=WHOLE_BUDGET, regenerate_failed=True
            )
        )

        assert list(manager.experiments) == ["exp-0001", "exp-0002", "exp-0003"]
        clocks = [
            read_section(experiment.path / "rose-suite.conf", "jinja2:suite.rc")["CLOCK"]
            for experiment in manager.experiments.values()
        ]
        assert clocks == ["'PT3H00M'", "'PT2H00M'", "'PT2H00M'"]
        assert manager.experiments["exp-0001"].status == ProfilingExperimentStatus.FAILED, "until it runs again"
        history = json.loads((manager.work_dir / STUDY_FILENAME).read_text())["history"]
        assert [entry["experiments"] for entry in history] == [["exp-0001", "exp-0002", "exp-0003"], ["exp-0001"]]

    def test_a_rose_file_is_edited_in_the_copy_and_another_taken_from_the_control(self, tmp_path, home):
        """A correction made by hand in the copy's rose-suite.conf is kept, and a text is not replaced twice."""
        manager, options = self.failed_study(tmp_path)

        manager.control_options = options
        manager.generate(
            manager.plan_scaling_experiments(
                [1.0], cores_per_node=4, walltime=3.0, allocations=WHOLE_BUDGET, regenerate_failed=True
            )
        )

        suite = manager.experiments["exp-0001"].path
        assert read_section(suite / "rose-suite.conf", "jinja2:suite.rc")["PROJECT"] == "'tm70'"
        assert "-l walltime = 36000\n" in (suite / "site/gadi.rc").read_text(), "not 360000"

    def test_the_optional_configurations_of_the_copy_are_those_checked(self, tmp_path, home):
        """As its rose-suite.conf is edited in the copy, where Rose applies them over it."""
        manager, options = self.failed_study(tmp_path)
        suite = manager.experiments["exp-0001"].path
        TestChangesAnOptionalConfigurationWouldUndo.with_opts(
            suite, "rose-suite.conf", {"hires": "[jinja2:suite.rc]\nCLOCK='PT6H'\n"}
        )

        manager.control_options = options
        with pytest.raises(
            ValueError, match=r"set \[jinja2:suite.rc\]CLOCK, which .*/exp-0001/[^/]+/opt/rose-suite-hires.conf writes"
        ):
            manager.generate(
                manager.plan_scaling_experiments(
                    [1.0], cores_per_node=4, walltime=3.0, allocations=WHOLE_BUDGET, regenerate_failed=True
                )
            )


class TestDeletingThroughALink:
    """Where the run directory is a link, as Rose makes it for a `root-dir`, the run and the link both go. A link that
    Rose did not make goes alone."""

    def test_the_run_the_link_leads_to_and_the_link(self, tmp_path, home):
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        run = tmp_path / "scratch/cylc-run" / run_path.name
        (run / "log").mkdir(parents=True)
        run_path.parent.mkdir(parents=True)
        run_path.symlink_to(run)

        manager.delete_experiments(experiments=["exp-0001"])

        assert not run.exists()
        assert not run_path.is_symlink()
        assert not (manager.work_dir / "exp-0001").exists(), "the copy, and the record with its directory"
        assert (manager.work_dir / "config/rose-suite.conf").is_file(), "the control is left alone"

    def test_a_link_leading_to_no_directory(self, tmp_path, home, caplog):
        """As where the run on /scratch has been purged. The dry run says that the link alone would go, as it does."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        gone = tmp_path / "scratch/cylc-run" / run_path.name
        run_path.parent.mkdir(parents=True)
        run_path.symlink_to(gone)

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["exp-0001"], dry_run=True)
            assert f"and the link '{run_path}', but not '{gone}', which it leads to." in caplog.text
            manager.delete_experiments(experiments=["exp-0001"])

        assert not run_path.is_symlink()
        assert f"Deleting the link '{run_path}', which leads to no directory." in caplog.text
        assert "Deleting run directory" not in caplog.text

    def test_a_link_rose_did_not_make_leaves_what_it_leads_to(self, tmp_path, home, caplog):
        """Rose links the run directory to `<root-dir>/cylc-run/<suite name>`, so one that leads anywhere else, such as
        to the home directory that holds it, is not the run's. Nothing in it is deleted, not even a link of its own."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        run_path.parent.mkdir(parents=True)
        run_path.symlink_to(home)
        inputs = tmp_path / "inputs"
        inputs.mkdir()
        (home / "work").symlink_to(inputs)

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["exp-0001"], dry_run=True)
            assert f"and the link '{run_path}', but not '{home}', which it leads to." in caplog.text
            manager.delete_experiments(experiments=["exp-0001"])

        assert (home / "work").is_symlink() and inputs.is_dir()
        assert not run_path.is_symlink() and run_path.parent.is_dir()
        assert "exp-0001" not in manager.experiments
        assert (
            f"Leaving '{home}', which '{run_path}' links to, since it is not in 'cylc-run/{run_path.name}'"
            in caplog.text
        )

    def test_a_dry_run_names_where_the_link_leads(self, tmp_path, home, caplog):
        """What the deletion would remove, on /scratch where Rose put the run, and not only the link in ~/cylc-run."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        run = tmp_path / "scratch/cylc-run" / run_path.name
        run.mkdir(parents=True)
        run_path.parent.mkdir(parents=True)
        run_path.symlink_to(run)

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["exp-0001"], dry_run=True)

        assert f"and run directory '{run.resolve()}', which '{run_path}' links to, and then the link." in caplog.text
        assert run.is_dir()
        assert run_path.is_symlink()


class TestDeletingWhatRosePutElsewhere:
    """Where a root-dir is set for the share, share/cycle or work directory of its runs, Rose puts each at
    `<root-dir>/cylc-run/<suite name>/<directory>` and links to it from the run directory. Deleting the run deletes
    them too, as they hold its output."""

    @staticmethod
    def run_with_links(tmp_path, home):
        """A generated experiment whose run directory links to its share, share/cycle and work on scratch disks."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        (run_path / "log").mkdir(parents=True)
        targets = {}
        for directory, disk in (("share", "scratch"), ("work", "scratch"), ("share/cycle", "gdata")):
            targets[directory] = tmp_path / disk / "cylc-run" / run_path.name / directory
            (targets[directory] / "output").mkdir(parents=True)
            (run_path / directory).symlink_to(targets[directory])
        return manager, run_path, targets

    def test_they_are_deleted_with_the_run(self, tmp_path, home, caplog):
        manager, run_path, targets = self.run_with_links(tmp_path, home)

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["exp-0001"])

        assert not any(target.exists() for target in targets.values())
        assert not run_path.exists()
        for directory, target in targets.items():
            assert f"Deleting '{target}', which '{run_path / directory}' links to, and then the link." in caplog.text

    def test_a_dry_run_names_them(self, tmp_path, home, caplog):
        manager, run_path, targets = self.run_with_links(tmp_path, home)

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["exp-0001"], dry_run=True)

        for directory, target in targets.items():
            link = run_path / directory
            assert f"Dry run: would delete '{target}', which '{link}' links to, and then the link." in caplog.text
        assert all(target.is_dir() for target in targets.values())

    def test_a_link_rose_did_not_make_is_deleted_alone(self, tmp_path, home, caplog):
        """Such as one to inputs that the user shares between runs, or to the directory of a relative root-dir, which
        Rose uses as it is: what it leads to may not be the run's alone."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        inputs = tmp_path / "inputs" / "work"
        inputs.mkdir(parents=True)
        run_path.mkdir(parents=True)
        (run_path / "work").symlink_to(inputs)

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["exp-0001"], dry_run=True)
            assert f"would delete the link '{run_path / 'work'}', but not '{inputs}', which it leads to." in caplog.text
            manager.delete_experiments(experiments=["exp-0001"])

        assert inputs.is_dir() and not run_path.exists()
        assert f"Leaving '{inputs}', which '{run_path / 'work'}' links to" in caplog.text
        assert "and may not be the run's alone. Deleting the link." in caplog.text

    def test_a_link_leading_to_no_directory_is_deleted_alone(self, tmp_path, home, caplog):
        """As where /scratch has purged the share of the run. The dry run says that the link alone would go, as it
        does."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        run_path.mkdir(parents=True)
        gone = tmp_path / "scratch" / "cylc-run" / run_path.name / "share"
        (run_path / "share").symlink_to(gone)

        with caplog.at_level(logging.INFO):
            manager.delete_experiments(experiments=["exp-0001"], dry_run=True)
            assert f"would delete the link '{run_path / 'share'}', but not '{gone}', which it leads to." in caplog.text
            manager.delete_experiments(experiments=["exp-0001"])

        assert not run_path.exists()
        assert f"Deleting the link '{run_path / 'share'}', which leads to no directory." in caplog.text

    def test_a_relative_link_as_rose_makes_it_is_followed(self, tmp_path, home):
        """Rose links to the directory with a relative path where that is the shorter, and the directory is the run's
        all the same."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        run_path.mkdir(parents=True)
        share = home / "share-root" / "cylc-run" / run_path.name / "share"
        (share / "output").mkdir(parents=True)
        (run_path / "share").symlink_to(Path("../../share-root/cylc-run") / run_path.name / "share")

        manager.delete_experiments(experiments=["exp-0001"])

        assert not share.exists() and not run_path.exists()

    def test_a_link_to_a_directory_named_as_the_suite_outside_cylc_run_is_deleted_alone(self, tmp_path, home):
        """Rose puts the directories of a run in cylc-run, so one named after the suite elsewhere is not the run's."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        run_path = manager.experiments["exp-0001"].run_path
        run_path.mkdir(parents=True)
        inputs = tmp_path / "inputs" / run_path.name / "share"
        inputs.mkdir(parents=True)
        (run_path / "share").symlink_to(inputs)

        manager.delete_experiments(experiments=["exp-0001"])

        assert inputs.is_dir() and not run_path.exists()

    def test_a_link_in_a_loop_is_deleted_alone(self, tmp_path, home):
        """Python 3.11 and 3.12 refuse to resolve it, and the suite named before it would have lost its directories
        and kept its record."""
        manager = generating_manager(tmp_path)
        other = {"rose-suite.conf": {"jinja2:suite.rc": {"PROJECT": "'yy00'"}}}
        manager.generate(manager.plan_experiments([ConfigurationChoice({}), ConfigurationChoice(other)]))
        for experiment in manager.experiments.values():
            experiment.run_path.mkdir(parents=True)
        loop = manager.experiments["exp-0002"].run_path / "share"
        loop.symlink_to(loop)

        manager.delete_experiments(experiments=["exp-0001", "exp-0002"])

        assert not manager.experiments
        assert not (manager.work_dir / "exp-0001").exists()

    def test_a_suite_whose_directory_is_a_link_is_refused(self, tmp_path, home):
        """Deleting it would delete the suite it leads to, which is the user's own. Nothing is deleted, not even the
        experiments named before it, which would otherwise lose their directories and keep their records."""
        manager = generating_manager(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice({})]))
        suite = tmp_path / "roses" / "u-aa123"
        write_suite_conf(suite, {"um_layout": "2,3"})
        (manager.work_dir / "u-aa123").symlink_to(suite)
        manager.add_rose_experiment("u-aa123")

        with pytest.raises(ValueError, match=r"experiments \['u-aa123'\] in the working directory are links"):
            manager.delete_experiments(experiments=["exp-0001", "u-aa123"])

        assert manager.experiments["exp-0001"].path.is_dir(), "the suite named before it keeps its directory"
        assert (manager.work_dir / "exp-0001" / RECORD_FILENAME).is_file()
        assert (suite / "rose-suite.conf").is_file()
        assert set(manager.experiments) == {"exp-0001", "u-aa123"}


def test_a_generated_suite_is_archived_and_found_again(tmp_path, home):
    """With the layout it was given, and the CPUs its rose-suite.conf states."""
    manager = generating_manager(tmp_path)
    layout = manager.select_layouts(4, allocations=WHOLE_BUDGET)[1]
    manager.generate(manager.plan_experiments([ConfigurationChoice(layout=layout)]))
    TestParseStatus._suite_db(manager.experiments["exp-0001"].run_path, [0])

    manager.archive_experiments()

    later = CylcRoseManager(manager.work_dir, manager.archive_dir, manager.application)
    experiment = later.experiments["exp-0001"]
    assert experiment.status == ProfilingExperimentStatus.ARCHIVED
    assert (later.layout_key("exp-0001"), experiment.ncpus) == ("rose-layout_mock_atm_2x2", 4)


class TestLayoutsOfAddedSuites:
    """A suite added by hand has the layout its variables state, read back when it is parsed."""

    @staticmethod
    def parsed(manager, seconds):
        """Parses the suites of a manager as finished, each with a time for its `atmos` task.

        Args:
            manager (CylcRoseManager): The manager, holding the suites.
            seconds (dict[str, float]): The time of each suite's task, keyed by its name.

        Returns:
            ProfilingResults: What parsing returns.
        """

        def logs(path, run_path=None):
            log = mock.Mock(spec=ProfilingLog, optional=False, filepath=path / "atmos.log")
            log.parse.return_value = xr.Dataset(
                {tmax: xr.DataArray([seconds[path.name]], dims=["region"]).pint.quantify(tmax.units)},
                coords={"region": ["atmos"]},
            )
            return {"cylc_tasks": {0: log}}

        for name in seconds:
            manager.experiments[name].status = ProfilingExperimentStatus.DONE
        with mock.patch.object(manager, "profiling_logs", side_effect=logs):
            return manager.parse_profiling_data()

    @classmethod
    def added(cls, tmp_path, layouts):
        """Adds and parses one suite per process grid, each stating it in `um_layout`."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        for nx, ny in layouts:
            write_suite_conf(manager.work_dir / f"u-{nx}x{ny}", {"um_layout": f"{nx},{ny}"})
            manager.add_rose_experiment(f"u-{nx}x{ny}")
        return manager, cls.parsed(manager, {f"u-{nx}x{ny}": seconds for (nx, ny), seconds in layouts.items()})

    def test_the_layout_is_read_from_the_suite_s_variables(self, tmp_path):
        """With its process grid, since the configuration states the grid it decomposes."""

        manager, results = self.added(tmp_path, {(4, 2): 10.0})

        layout = results.experiments["u-4x2"].layout

        assert [(sub.name, sub.n_cores, tuple(sub.decomposition.grid)) for sub in layout.sub_layouts] == [
            ("UM", 8, (4, 2))
        ]
        assert manager.layout_key("u-4x2") is None, "a layout read back identifies nothing"

    def test_the_layout_and_the_cpus_are_read_from_the_same_file(self, tmp_path):
        """That of the run, where it recorded one, since it says what the run used: here a 2 by 2 grid.

        The suite's own file states a 4 by 2 grid, which the run did not use.
        """
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        write_suite_conf(manager.work_dir / "u-aa123", {"um_layout": "4,2"})
        run_path = tmp_path / "cylc-run" / "u-aa123"
        write_suite_conf(run_path, {"um_layout": "2,2"}, "log/rose-suite-run.conf")
        manager.add_rose_experiment("u-aa123", run_path=run_path)

        results = self.parsed(manager, {"u-aa123": 10.0})

        assert results.experiments["u-aa123"].layout.n_cores == 4
        assert results.experiments["u-aa123"].ncpus == 4

    def test_the_model_years_are_read_from_the_same_file(self, tmp_path):
        """A cycle of one month, as the run recorded it, rather than the year the suite's own file states."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive", run_length_variable="RESUB")
        write_suite_conf(manager.work_dir / "u-aa123", {"um_layout": "2,2", "RESUB": "'P1Y'"})
        run_path = tmp_path / "cylc-run" / "u-aa123"
        write_suite_conf(run_path, {"um_layout": "2,2", "RESUB": "'P1M'"}, "log/rose-suite-run.conf")
        manager.add_rose_experiment("u-aa123", run_path=run_path)

        results = self.parsed(manager, {"u-aa123": 10.0})

        assert results.experiments["u-aa123"].attrs[MODEL_YEARS] == pytest.approx(1 / 12)

    def test_a_configuration_naming_no_run_length_reads_no_file_for_the_model_years(self, tmp_path):
        """So a suite without its file has none, as an rAM3 or a CM3 suite has, rather than an error saying that they
        could not be read."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        (manager.work_dir / "u-aa123").mkdir(parents=True)
        manager.add_rose_experiment("u-aa123")

        parsed = self.parsed(manager, {"u-aa123": 10.0}).experiments["u-aa123"]

        assert (dict(parsed.attrs), parsed.attrs_error) == ({MODEL_YEARS: None}, None)

    def test_the_suite_s_own_file_is_read_with_its_optional_configurations(self, tmp_path):
        """Where the run recorded no file, as for a suite not run yet: Rose runs it with those that its `opts=` names,
        here a 4 by 2 grid rather than the 2 by 2 of the file."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        conf = write_suite_conf(manager.work_dir / "u-aa123", {"um_layout": "2,2"})
        conf.write_text("opts=hires\n" + conf.read_text())
        (conf.parent / "opt").mkdir()
        (conf.parent / "opt/rose-suite-hires.conf").write_text("[jinja2:suite.rc]\num_layout=4,2\n")
        manager.add_rose_experiment("u-aa123", run_path=tmp_path / "cylc-run" / "u-aa123")

        results = self.parsed(manager, {"u-aa123": 10.0})

        assert results.experiments["u-aa123"].layout.n_cores == 8
        assert results.experiments["u-aa123"].ncpus == 8

    def test_its_cores_are_a_coordinate(self, tmp_path):
        _, results = self.added(tmp_path, {(4, 2): 10.0, (2, 2): 18.0})

        gathered = results.gather(Region("cylc_tasks", "atmos"), [component_cores("UM")])

        assert list(gathered["UM cores"].values) == [8, 4]

    @mock.patch("access.profiling.results.plot_component_scaling")
    def test_the_component_scaling_plot_reads_each_suite_against_its_cores(self, mock_plot, tmp_path):
        """A group of a Rose suite's regions names its component, since no log of a suite declares one."""

        _, results = self.added(tmp_path, {(4, 2): 10.0, (2, 2): 18.0})

        results.plot_component_scaling_data([Region("cylc_tasks", "atmos", component="UM")], metric=tmax)

        (stat,) = mock_plot.call_args.args[0]
        seconds = stat[tmax].pint.dequantify().squeeze("region")
        assert {int(cores): float(seconds.sel(ncpus=cores)) for cores in stat["ncpus"].values} == {8: 10.0, 4: 18.0}


def test_delete_experiments_without_a_run_directory(tmp_path, caplog):
    """An experiment added without a Cylc run directory still has its own directory deleted.

    That is the state add_rose_experiment leaves behind whenever the run directory was not given, so deletion has
    to cope with it rather than fail on a run path that was never there.
    """

    manager = mock_manager(tmp_path / "work", tmp_path / "archive")
    exp_path = tmp_path / "work/u-aa123"
    write_suite_conf(exp_path, {"um_layout": "2,3"})
    manager.experiments["u-aa123"] = ProfilingExperiment(path=exp_path)

    with caplog.at_level(logging.WARNING):
        manager.delete_experiments(experiments=["u-aa123"])

    assert "u-aa123" not in manager.experiments
    assert not exp_path.exists()
    assert "Run directory" not in caplog.text


class TestSuiteRecords:
    """The record a suite gets when it is added, from which a manager built later finds it again."""

    ROSE = "u-aa123"

    @staticmethod
    def added(tmp_path, **kwargs):
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        (manager.work_dir / TestSuiteRecords.ROSE).mkdir(parents=True)
        manager.add_rose_experiment(TestSuiteRecords.ROSE, **kwargs)
        return manager

    def test_it_states_where_the_suite_and_its_runs_are(self, tmp_path):
        run_path = tmp_path / "cylc-run" / self.ROSE
        manager = self.added(tmp_path, run_path=run_path, labels={"resolution": "n96e"})

        record = json.loads((manager.work_dir / self.ROSE / RECORD_FILENAME).read_text())

        assert record == {
            "version": 1,
            "path": self.ROSE,
            "run_path": str(run_path),
            "complete": False,
            "layout": None,
            "changes": None,
            "labels": {"resolution": "n96e"},
            "ncpus": None,
        }

    def test_a_later_manager_finds_the_suite_and_asks_how_it_went(self, tmp_path):
        """A suite is not added as complete, so its status is what its own records say, once they are read."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        manager = self.added(tmp_path, run_path=run_path)
        TestParseStatus._suite_db(run_path, [0])

        later = mock_manager(manager.work_dir, manager.archive_dir)

        experiment = later.experiments[self.ROSE]
        assert (experiment.path, experiment.run_path) == (manager.work_dir / self.ROSE, run_path)
        assert experiment.status == ProfilingExperimentStatus.NEW
        later.update_statuses()
        assert experiment.status == ProfilingExperimentStatus.DONE

    def test_the_call_is_written_into_the_history(self, tmp_path):
        manager = self.added(tmp_path)

        (entry,) = json.loads((manager.work_dir / STUDY_FILENAME).read_text())["history"]

        assert (entry["call"], entry["experiments"]) == ("add_rose_experiment", [self.ROSE])
        assert (entry["manager"], entry["control"], entry["engine"]) == ("CylcRoseManager", None, {})

    def test_a_suite_on_a_study_that_cannot_be_written_is_added_for_the_session(self, tmp_path, caplog):
        """As a colleague's suite is: it is added here, with a warning, and a later manager does not find it."""
        with (
            mock.patch("access.profiling.manager._write_whole", side_effect=PermissionError("read-only")),
            caplog.at_level(logging.WARNING),
        ):
            manager = self.added(tmp_path)

        assert list(manager.experiments) == [self.ROSE]
        assert f"so experiment '{self.ROSE}' is added in this session only" in caplog.text
        assert mock_manager(manager.work_dir, manager.archive_dir).experiments == {}

    def test_a_rose_named_as_generated_experiments_are_is_refused(self, tmp_path):
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        (manager.work_dir / "exp-0001").mkdir(parents=True)

        with pytest.raises(ValueError, match="of the form this manager gives"):
            manager.add_rose_experiment("exp-0001")
        assert manager.experiments == {}

    def test_a_rose_that_is_not_one_directory_is_refused(self, tmp_path):
        """Its record would be kept where a later manager does not look for one."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        (manager.work_dir / "suites" / "u-aa123").mkdir(parents=True)

        with pytest.raises(ValueError, match="Experiment name 'suites/u-aa123' is not the name of a single directory"):
            manager.add_rose_experiment("suites/u-aa123")
        assert manager.experiments == {}

    @pytest.mark.parametrize("labels", [{"grid": (4, 4)}, {"where": Path("/some/input")}])
    def test_labels_the_record_could_not_give_back_are_refused(self, tmp_path, labels):
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        (manager.work_dir / self.ROSE).mkdir(parents=True)

        with pytest.raises(ValueError, match="The labels of an experiment must be JSON values"):
            manager.add_rose_experiment(self.ROSE, labels=labels)

        assert manager.experiments == {}, "nothing is held that a later manager would not find"
        assert not (manager.work_dir / self.ROSE / RECORD_FILENAME).exists()
        assert not (manager.work_dir / STUDY_FILENAME).exists()


class TestAddedSuiteVersions:
    """The version of an added suite, which the history reads from what `rose suite-run` wrote in its run directory."""

    ROSE = "u-aa123"
    SOURCE = "/home/user/roses/u-aa123"
    SVN_INFO = (
        "svn info --non-interactive",
        "Path: .\n"
        "Working Copy Root Path: /home/user/roses/u-aa123\n"
        "URL: https://code.metoffice.gov.uk/svn/roses-u/a/a/1/2/3/trunk\n"
        "Relative URL: ^/a/a/1/2/3/trunk\n"
        "Repository Root: https://code.metoffice.gov.uk/svn/roses-u\n"
        "Revision: 245\n"
        "Node Kind: directory\n"
        "Last Changed Rev: 241\n"
        "\n",
    )
    SVN_STATUS = ("svn status --non-interactive", "M       rose-suite.conf\n")
    SVN_DIFF = (
        "svn diff --internal-diff --non-interactive",
        "Index: rose-suite.conf\n"
        "===================================================================\n"
        "--- rose-suite.conf\t(revision 245)\n"
        "+++ rose-suite.conf\t(working copy)\n"
        "@@ -1 +1 @@\n"
        "-UM_ATM_NPROCX=16\n"
        "+UM_ATM_NPROCX=24\n",
    )
    SVN_UNVERSIONED = ("svn status --non-interactive", "?       opt/rose-suite-n96e.conf\n")
    GIT_DESCRIBE = ("git describe", "v1.2-3-g0a1b2c3\n")
    GIT_CLEAN = ("git status", "On branch main\nnothing to commit, working tree clean\n")
    GIT_STAGED = (
        "git status",
        "On branch main\n"
        "Changes to be committed:\n"
        '  (use "git restore --staged <file>..." to unstage)\n'
        "\tmodified:   rose-suite.conf\n"
        "\n",
    )
    GIT_UNTRACKED = (
        "git status",
        "On branch main\n"
        "Untracked files:\n"
        '  (use "git add <file>..." to include in what will be committed)\n'
        "\topt/rose-suite-n96e.conf\n"
        "\n"
        'nothing added to commit but untracked files present (use "git add" to track)\n',
    )
    GIT_UNSTAGED = (
        "git status",
        "On branch main\n"
        "Changes not staged for commit:\n"
        '  (use "git add <file>..." to update what will be committed)\n'
        "\tmodified:   rose-suite.conf\n"
        "\n"
        'no changes added to commit (use "git add" and/or "git commit -a")\n',
    )
    GIT_DIFF = ("git diff", "diff --git a/rose-suite.conf b/rose-suite.conf\n")
    GIT_CLEAN_IN_GERMAN = ("git status", "Auf Branch main\nnichts zu committen, Arbeitsverzeichnis unverändert\n")

    @classmethod
    def write_version(cls, run_path: Path, *printed: tuple[str, str]) -> None:
        """Writes the version file as `rose suite-run` does: under log/rose-conf, with log/rose-suite-run.version
        linking to it, the suite's directory on the first line and a banner above what each command printed."""
        banner = "#" * 80
        text = cls.SOURCE + "\n" + "".join(f"{banner}\n# {command}\n{banner}\n{out}" for command, out in printed)
        (run_path / "log" / "rose-conf").mkdir(parents=True)
        (run_path / "log" / "rose-conf" / "20261203T101112-run.version").write_text(text)
        (run_path / "log" / "rose-suite-run.version").symlink_to("rose-conf/20261203T101112-run.version")

    @classmethod
    def engine_of_added(cls, tmp_path, run_path: Path) -> dict:
        """Adds the suite with its run directory, and returns the engine of its history entry."""
        manager = mock_manager(tmp_path / "work", tmp_path / "archive")
        (manager.work_dir / cls.ROSE).mkdir(parents=True)
        manager.add_rose_experiment(cls.ROSE, run_path=run_path)
        (entry,) = json.loads((manager.work_dir / STUDY_FILENAME).read_text())["history"]
        assert entry["control"] is None, "it was not made from a control of the study"
        return entry["engine"]

    def test_a_subversion_working_copy_records_its_url_and_revision(self, tmp_path):
        """Rose writes nothing of `svn status` and `svn diff` where they print nothing, as for a clean working copy."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        self.write_version(run_path, self.SVN_INFO)

        assert self.engine_of_added(tmp_path, run_path) == {
            "suite": {
                "source": self.SOURCE,
                "url": "https://code.metoffice.gov.uk/svn/roses-u/a/a/1/2/3/trunk",
                "revision": "245",
                "uncommitted_changes": False,
            }
        }

    @pytest.mark.parametrize("status", [(SVN_STATUS, SVN_DIFF), (SVN_UNVERSIONED,)], ids=["modified", "unversioned"])
    def test_what_svn_status_lists_is_an_uncommitted_change(self, tmp_path, status):
        """An unversioned file, such as a new optional configuration, is used by the run but is in no diff."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        self.write_version(run_path, self.SVN_INFO, *status)

        suite = self.engine_of_added(tmp_path, run_path)["suite"]

        assert (suite["revision"], suite["uncommitted_changes"]) == ("245", True)

    def test_a_git_repository_records_what_git_describe_printed(self, tmp_path):
        run_path = tmp_path / "cylc-run" / self.ROSE
        self.write_version(run_path, self.GIT_DESCRIBE, self.GIT_CLEAN)

        assert self.engine_of_added(tmp_path, run_path) == {
            "suite": {"source": self.SOURCE, "describe": "v1.2-3-g0a1b2c3", "uncommitted_changes": False}
        }

    @pytest.mark.parametrize(
        "status",
        [(GIT_STAGED,), (GIT_UNTRACKED,), (GIT_UNSTAGED, GIT_DIFF)],
        ids=["staged", "untracked", "unstaged"],
    )
    def test_what_git_status_lists_is_an_uncommitted_change(self, tmp_path, status):
        """`git diff` prints nothing for a staged change or an untracked file, which `git status` lists."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        self.write_version(run_path, self.GIT_DESCRIBE, *status)

        assert self.engine_of_added(tmp_path, run_path)["suite"]["uncommitted_changes"] is True

    @pytest.mark.parametrize("status", [(GIT_CLEAN_IN_GERMAN,), ()], ids=["in-german", "short-format"])
    def test_a_git_status_that_does_not_say_the_suite_is_clean_is_an_uncommitted_change(self, tmp_path, status):
        """A `git status` in another language than the English Rose asks for is not read, so as never to miss a
        change, and neither is the short format `status.short` asks for, which prints nothing for a clean suite."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        self.write_version(run_path, self.GIT_DESCRIBE, *status)

        assert self.engine_of_added(tmp_path, run_path)["suite"]["uncommitted_changes"] is True

    def test_a_git_repository_without_an_annotated_tag_records_only_its_directory(self, tmp_path):
        """`git describe` fails without an annotated tag, and Rose runs no other git command after a failed one."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        self.write_version(run_path)

        assert self.engine_of_added(tmp_path, run_path) == {"suite": {"source": self.SOURCE}}

    def test_a_diff_that_is_not_utf8_is_read(self, tmp_path):
        """A diff holds whatever the suite's files do, and a record to keep is no reason to refuse the suite."""
        run_path = tmp_path / "cylc-run" / self.ROSE
        self.write_version(run_path, self.SVN_INFO, self.SVN_STATUS, self.SVN_DIFF)
        version_file = run_path / "log" / "rose-suite-run.version"
        version_file.write_bytes(version_file.read_bytes() + b"+caf\xe9\n")

        assert self.engine_of_added(tmp_path, run_path)["suite"]["uncommitted_changes"] is True

    def test_a_suite_not_yet_run_records_nothing(self, tmp_path, caplog):
        run_path = tmp_path / "cylc-run" / self.ROSE

        with caplog.at_level(logging.DEBUG, logger="access.profiling.cylc_manager"):
            assert self.engine_of_added(tmp_path, run_path) == {}

        assert f"Could not read the version of the suite from {run_path / 'log/rose-suite-run.version'}" in caplog.text
