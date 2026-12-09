# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import errno
import io
import json
import logging
import os
import re
import shutil
import tarfile
import tempfile
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from unittest import mock

import pandas as pd
import pytest
import xarray as xr
from conftest import MockApplication, layout_of, layout_with

from access.profiling.control import GitControlSource
from access.profiling.experiment import RECORD_FILENAME, ConfigurationChoice, component_cores
from access.profiling.manager import (
    STUDY_FILENAME,
    ProfilingExperiment,
    ProfilingExperimentStatus,
    ProfilingLog,
    ProfilingManager,
    _frame,
)
from access.profiling.metrics import count, pemax, tavg
from access.profiling.parser import ProfilingParser
from access.profiling.results import Region
from access.profiling.versions import _installed_version


class MockProfilingManager(ProfilingManager[MockApplication]):
    """Test class inheriting from ProfilingManager to test its methods.

    This class will simulate parsing of some profiling data.

    Note that this mock class assumes that experiments are named after the last part of their path and all experiments
    will be marked as DONE.

    Args:
        paths (list[Path]): List of paths to simulate different configurations.
        ncpus (list[int]): List of number of CPUs corresponding to each path. An experiment without one has a
            count that cannot be read, which parse_ncpus raises as a ValueError, as an engine does.
        datasets (list[dict[str, xr.Dataset]]): What each experiment's logs parse to, keyed by log name, for each
            path. A test that needs logs of another kind patches profiling_logs instead.
        work_dir (Path | None): The working directory. A test that generates, adds or deletes experiments gives one
            under tmp_path, to read back what the manager writes there. None (the default) is an empty directory of
            the manager's own, since a manager reads the study file and the records of its working directory as it
            is built, and a fixed path could hold another study's.
        archive_dir (Path | None): The archive directory, whose archives the manager reads as it is built. None (the
            default) is an empty directory of the manager's own.
        control_options (dict | None): The study's own changes to the control.
    """

    def __init__(
        self,
        paths: list[Path],
        ncpus: list[int] | None = None,
        datasets: list[dict[str, xr.Dataset]] | None = None,
        work_dir: Path | None = None,
        archive_dir: Path | None = None,
        control_options: dict | None = None,
    ):
        if work_dir is None or archive_dir is None:
            # Removed with the manager.
            self._own_directories = tempfile.TemporaryDirectory()
            own = Path(self._own_directories.name)
            work_dir = own / "work" if work_dir is None else work_dir
            archive_dir = own / "archive" if archive_dir is None else archive_dir
        super().__init__(work_dir, archive_dir, MockApplication(), control_options=control_options)

        # Pre-generate experiments
        for path in paths:
            self.experiments[path.name] = ProfilingExperiment(path=path)
            self.experiments[path.name].status = ProfilingExperimentStatus.DONE

        if ncpus is not None:
            self._mock_ncpus = dict(zip([path.name for path in paths], ncpus, strict=True))
        else:
            self._mock_ncpus = {}
        self._parse_ncpus_calls = []
        self._deleted_experiments = []
        self._created_plans = []
        # What parse_status reports, keyed by experiment name; anything absent reports None, meaning the state
        # could not be determined. Only consulted for experiments this manager thinks are running.
        self._mock_status: dict[str, ProfilingExperimentStatus] = {}
        self._parse_status_calls: list[Path] = []
        self._mock_datasets = dict(zip([path.name for path in paths], datasets, strict=True)) if datasets else {}

    def parse_status(self, path, run_path=None):
        self._parse_status_calls.append(path)
        return self._mock_status.get(path.name)

    def parse_ncpus(self, path, run_path=None):
        """Simulate parsing number of CPUs for a given path."""
        self._parse_ncpus_calls.append((path, run_path))
        if path.name not in self._mock_ncpus:
            raise ValueError(f"No job file says how many CPUs {path.name} occupied.")
        return self._mock_ncpus[path.name]

    def profiling_logs(self, path, run_path=None):
        """One run of each log the test gave the experiment, parsing to the dataset it gave."""
        logs = {}
        for name, dataset in self._mock_datasets.get(path.name, {}).items():
            log = mock.MagicMock(spec=ProfilingLog)
            log.filepath = path / f"{name}.log"
            log.optional = False
            log.parse.return_value = dataset
            logs[name] = {0: log}
        return logs

    def _delete_experiments(self, names, dry_run, **kwargs):
        """Record requested deletions instead of touching the filesystem."""
        self._deleted_experiments.append((names, dry_run))

    def run_experiments(self, retry_failed=False):
        """Nothing to run: these tests drive the experiments' statuses themselves."""

    def _create_experiments(self, plans):
        """Record what generation decided, and register everything new."""
        self._created_plans.append(plans)
        return {
            plan.name: ProfilingExperiment(path=self.work_dir / plan.name, layout=plan.layout)
            for plan in plans
            if not plan.regenerating
        }


def make_component_dataset(tavg_values: list[float]) -> dict[str, xr.Dataset]:
    """Builds mock parsed profiling data for a single component with two regions.

    Args:
        tavg_values (list[float]): Values of the tavg metric for "Region 1" and "Region 2".

    Returns:
        dict[str, xr.Dataset]: Mock data for a single component, named "component".
    """
    regions = ["Region 1", "Region 2"]
    count_array = xr.DataArray([1, 2], dims=["region"]).pint.quantify(count.units)
    tavg_array = xr.DataArray(list(tavg_values), dims=["region"]).pint.quantify(tavg.units)
    return {"component": xr.Dataset(data_vars={count: count_array, tavg: tavg_array}, coords={"region": regions})}


def make_profiling_log(filepath, optional, error=None):
    """Helper function creating a mock profiling log with an explicitly configured boolean 'optional' attribute.

    Args:
        filepath (str): Path reported by the log, as it appears in the log messages.
        optional (bool): Whether the log is optional. Set explicitly, as a bare mock attribute would be truthy.
        error (BaseException | None): Exception raised by parse(). If None, parse() returns an empty dataset.

    Returns:
        mock.MagicMock: Mock log built with a ProfilingLog spec, so that reads of attributes the real class does
        not define are caught.
    """

    log = mock.MagicMock(spec=ProfilingLog)
    log.filepath = Path(filepath)
    log.optional = optional
    if error is not None:
        log.parse.side_effect = error
    else:
        log.parse.return_value = xr.Dataset()
    return log


@pytest.fixture()
def single_exp_manager():
    """Fixture instantiating a manager with a single completed experiment named 'exp1'."""

    manager = MockProfilingManager(paths=[Path("/fake/work_dir/exp1")])
    manager.experiments["exp1"].run_path = Path("/fake/runs/exp1")
    return manager


def test_repr(tmp_path):
    """Test the __repr__ method of ProfilingManager.

    It holds no parsed data, which the results of parse_profiling_data hold. Parsing keeps only the count of CPUs on
    each experiment, which this manager cannot read, so its repr is the same before and after.
    """

    manager = MockProfilingManager(
        paths=[Path("/fake/work_dir")],
        datasets=[make_component_dataset([1.0, 2.0])],
        work_dir=tmp_path / "work",
        archive_dir=tmp_path / "archive",
    )
    expected = f"""<MockProfilingManager>
    Application: mock
    Working directory: {tmp_path / "work"!r}
    Archive directory: {tmp_path / "archive"!r}
    Experiments:
        'work_dir': ProfilingExperiment(path=PosixPath('/fake/work_dir'), status=DONE)
"""
    assert repr(manager) == expected

    manager.parse_profiling_data()

    assert repr(manager) == expected


def test_repr_names_the_control_the_study_perturbs(tmp_path):
    """A manager profiling the same application against two releases in turn must be able to say which one.

    The control line is printed only when there is one - test_repr covers the manager that has none - so a repr
    that dropped it would still look entirely plausible, while two studies of 'mock' became indistinguishable.
    The label is what is shown, not the repository, because that is the short identifier a control exists to give.
    """

    manager = MockProfilingManager(
        paths=[Path("/fake/work_dir")], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive"
    )
    manager.control = GitControlSource("https://example.com/configurations.git", "release-2025.01.000")

    expected = f"""<MockProfilingManager>
    Application: mock
    Control: release-2025.01.000
    Working directory: {tmp_path / "work"!r}
    Archive directory: {tmp_path / "archive"!r}
    Experiments:
        'work_dir': ProfilingExperiment(path=PosixPath('/fake/work_dir'), status=DONE)
"""
    assert repr(manager) == expected


class TestControlChanges:
    """What the application needs changed in the control, with the study's own options merged over it."""

    NEEDED = {"config.yaml": {"env": {"PROFILE": "on", "OUTPUT": "SUMMARY"}, "queue": "normal"}}

    @pytest.fixture
    def needing(self):
        with mock.patch.object(
            MockApplication, "control_changes", new_callable=mock.PropertyMock, return_value=self.NEEDED
        ):
            yield

    def test_the_study_wins_where_both_change_a_setting(self, needing, tmp_path):
        options = {"config.yaml": {"env": {"OUTPUT": "BINARY"}, "umask": 18}}
        manager = MockProfilingManager([], work_dir=tmp_path, control_options=options)

        assert manager._control_options() == {
            "config.yaml": {"env": {"PROFILE": "on", "OUTPUT": "BINARY"}, "queue": "normal", "umask": 18}
        }
        assert manager._engine_record() == {"control_options": manager._control_options()}
        assert options == {"config.yaml": {"env": {"OUTPUT": "BINARY"}, "umask": 18}}, "and changes neither"
        assert self.NEEDED["config.yaml"]["env"] == {"PROFILE": "on", "OUTPUT": "SUMMARY"}

    def test_the_changes_it_returns_are_copies(self, needing, tmp_path):
        """Changing them in place changes neither the control options nor the control changes of the application.

        Each file here is changed by one side only, which merging would otherwise give as it is.
        """
        manager = MockProfilingManager([], work_dir=tmp_path, control_options={"input.nml": {"n": 1}})

        options = manager._control_options()
        options["config.yaml"]["env"]["PROFILE"] = "off"
        options["input.nml"]["n"] = 2

        assert manager.control_options == {"input.nml": {"n": 1}}
        assert self.NEEDED["config.yaml"]["env"] == {"PROFILE": "on", "OUTPUT": "SUMMARY"}

    def test_two_lists_for_one_setting_are_refused(self, tmp_path):
        manager = MockProfilingManager([], work_dir=tmp_path, control_options={"config.yaml": {"modules": [["load"]]}})

        with (
            mock.patch.object(
                MockApplication,
                "control_changes",
                new_callable=mock.PropertyMock,
                return_value={"config.yaml": {"modules": [["use"]]}},
            ),
            pytest.raises(ValueError, match="the control changes of the application and the control options"),
        ):
            manager._control_options()

    def test_the_manager_keeps_a_copy_of_the_options_it_is_given(self, tmp_path):
        """A notebook may go on editing the dictionary, which then does not change what the study generates."""
        options = {"config.yaml": {"umask": 18}}
        manager = MockProfilingManager([], work_dir=tmp_path, control_options=options)

        options["config.yaml"]["umask"] = 0

        assert manager.control_options == {"config.yaml": {"umask": 18}}

    def test_the_manager_says_both(self, needing):
        """What the application adds is not in the notebook that made the manager, so the manager says it."""
        manager = MockProfilingManager([], control_options={"config.yaml": {"umask": 18}})

        lines = repr(manager).splitlines()

        assert f"    Control changes of the application: {self.NEEDED}" in lines
        assert "    Control options: {'config.yaml': {'umask': 18}}" in lines


def test_a_label_named_as_a_column_of_the_status_has_a_column_of_its_own():
    manager = MockProfilingManager([Path("/fake/work_dir/a")])
    manager.experiments["a"].labels = {"status": "baseline"}

    status = manager.status()

    assert (status.loc["a", "status"], status.loc["a", "status (label)"]) == ("DONE", "baseline")


def test_labels_named_as_a_column_and_as_its_label_keep_columns_of_their_own():
    """A label `status (label)` is renamed as well, so that the label `status` does not take its column, and each
    label is under the same column in every row, whatever labels the row has beside it."""
    manager = MockProfilingManager([Path("/fake/work_dir/a"), Path("/fake/work_dir/b")])
    manager.experiments["a"].labels = {
        "status": "baseline",
        "status (label)": "second",
        "status (label) (label)": "third",
    }
    manager.experiments["b"].labels = {"status": "perturbed"}

    status = manager.status()

    assert status["status (label)"].to_dict() == {"a": "baseline", "b": "perturbed"}
    assert status["status (label) (label)"].to_dict() == {"a": "second", "b": ""}
    assert status["status (label) (label) (label)"].to_dict() == {"a": "third", "b": ""}


def test_a_label_an_older_record_gives_a_reserved_key_keeps_its_column():
    """`from_record` reads an older record's label `ncpus` as `ncpus (label)`, which no other label can take the column
    of, so the table shows it under that name, as the warning says."""
    manager = MockProfilingManager([Path("/fake/work_dir/a")])
    manager.experiments["a"].labels = {"ncpus (label)": 8}

    status = manager.status()

    assert list(status.columns) == ["status", "ncpus", "layout", "ncpus (label)"]
    assert status.loc["a", "ncpus (label)"] == 8


def test_status_asks_the_engine_and_shows_the_labels():
    """A status does not outlive the session, so the table of them is read afresh, and says what the names do not."""
    manager = MockProfilingManager([Path("/fake/work_dir/a"), Path("/fake/work_dir/b")], ncpus=[4, 8])
    manager.experiments["a"].status = ProfilingExperimentStatus.RUNNING
    manager.experiments["b"].labels = {"dt": 900}
    manager._mock_status = {"a": ProfilingExperimentStatus.DONE}

    status = manager.status()

    assert list(status.index) == ["a", "b"]
    assert list(status["status"]) == ["DONE", "DONE"]
    assert status.loc["b", "dt"] == 900
    assert list(status.columns) == ["status", "ncpus", "layout", "dt"]
    assert MockProfilingManager([]).status().empty


def test_a_table_types_each_column_by_its_values():
    """A label can be any JSON value, so the values decide the type, and a missing one is neither NaN nor None.

    Numbers and booleans take a nullable type, whose missing value sorts last and compares as False, and the rest is
    text or a mix, left empty where a row has no value.
    """
    rows = [
        {"experiment": "a", "blocks": 5, "dt": 900.0, "spin-up": True, "stage": "x", "grid": [12, 16]},
        {"experiment": "b"},
        {"experiment": "c", "blocks": 8, "dt": 1800, "spin-up": False, "stage": 3},
    ]

    table = _frame(rows, []).set_index("experiment")

    assert table.dtypes.to_dict() == {
        "blocks": pd.Int64Dtype(),
        "dt": pd.Float64Dtype(),
        "spin-up": pd.BooleanDtype(),
        "stage": object,
        "grid": object,
    }
    assert [table.loc["b", name] is pd.NA for name in ("blocks", "dt", "spin-up")] == [True, True, True]
    assert [table.loc["b", "stage"], table.loc["c", "grid"]] == ["", ""]
    assert list(table.sort_values("blocks", ascending=False).index) == ["c", "a", "b"]
    assert list(table.index[table["spin-up"] == True]) == ["a"]  # noqa: E712


def test_an_integer_too_large_for_a_nullable_integer_is_kept_as_it_is():
    """`Int64` cannot hold an integer of more than 64 bits, and `Float64` would round it, so its column is one of
    objects, rather than the table raising. A row without a value holds `<NA>`, so that the column still sorts and
    compares, where an empty string beside the numbers would raise."""
    manager = MockProfilingManager([Path(f"/fake/work_dir/{name}") for name in "abc"])
    manager.experiments["a"].labels = {"seed": 2**70}
    manager.experiments["c"].labels = {"seed": 3}

    status = manager.status()

    assert status["seed"].dtype == object
    assert status["seed"].tolist() == [2**70, pd.NA, 3]
    assert list(status.sort_values("seed").index) == ["c", "a", "b"]
    assert list(status.index[status["seed"] > 5]) == ["a"]


def test_an_integer_float64_would_round_is_kept_as_it_is():
    """`Float64` holds an integer of up to 53 bits exactly, so a larger one beside a float leaves the column one of
    objects, which keeps both as they are."""
    rows = [{"experiment": "a", "seed": 2**60 + 1}, {"experiment": "b", "seed": 1.5}, {"experiment": "c"}]

    table = _frame(rows, []).set_index("experiment")

    assert table["seed"].dtype == object
    assert table["seed"].tolist() == [2**60 + 1, 1.5, pd.NA]


@pytest.mark.parametrize(
    ("values", "dtype"),
    [
        ([-(2**63), 2**63 - 1], pd.Int64Dtype()),
        ([-(2**63) - 1], object),
        ([2**63], object),
        ([2**53, 0.5], pd.Float64Dtype()),
        ([2**53 + 1, 0.5], object),
        ([-(2**53) - 1, 0.5], object),
        ([True, 3], object),
    ],
    ids=[
        "the bounds of Int64",
        "below Int64",
        "above Int64",
        "the bound of Float64",
        "above Float64",
        "below Float64",
        "a boolean beside a number",
    ],
)
def test_a_column_takes_a_nullable_type_only_where_it_holds_every_value_exactly(values, dtype):
    """`Int64` holds the integers from `-(2**63)` to `2**63 - 1`, and `Float64` those from `-(2**53)` to `2**53` beside
    a float, so one past any of those bounds leaves the column one of objects. A boolean beside a number does too,
    since `Int64` would make True 1 and `boolean` refuses the number."""
    table = _frame([{"seed": value} for value in values], [])

    assert table["seed"].dtype == dtype
    assert table["seed"].tolist() == values


def test_status_says_which_layout_an_experiment_keeps_where_it_knows(tmp_path):
    """One generated without a layout keeps that of the control, and the layout of one added by hand is not known.

    Neither cell is the None that layout_key returns for both.
    """
    manager = choosing(tmp_path)
    manager.generate(manager.plan_experiments([ConfigurationChoice(ROUNDROBIN)]))
    (manager.work_dir / "by-hand").mkdir()
    manager.add_experiment_from_directory("by-hand", "by-hand")

    status = manager.status()

    assert status["layout"].to_dict() == {"exp-0001": "keeps the layout of the control", "by-hand": ""}
    assert status["ncpus"].isna().all()
    assert status["ncpus"].dtype == pd.Int64Dtype(), "a column of integers, even before any job has run"


def test_archive_discovery(tmp_path):
    """Test that ProfilingManager discovers archived experiments correctly."""

    archive_dir = tmp_path / "archive_dir"

    # Test when archive directory does not exist
    manager = MockProfilingManager(paths=[], archive_dir=archive_dir)
    assert manager.experiments == {}, "No experiments should be discovered if archive dir does not exist."

    # Test when archive directory exists, but what is named as an archive is not a file
    (archive_dir / "exp0.tar.gz").mkdir(parents=True)
    manager = MockProfilingManager(paths=[], archive_dir=archive_dir)
    assert manager.experiments == {}, "No experiments should be discovered if no archive files are present."

    # Test when archive directory exists and files are present. These archives hold no record, as those made
    # before experiments had one do not, so nothing is known of them but where they are.
    for name in ("exp1", "exp2"):
        tarfile.open(archive_dir / f"{name}.tar.gz", "w:gz").close()
    manager = MockProfilingManager(paths=[], archive_dir=archive_dir)
    assert set(manager.experiments.keys()) == {"exp1", "exp2"}
    for name, experiment in manager.experiments.items():
        assert experiment.path == archive_dir / f"{name}.tar.gz"
        assert experiment.status == ProfilingExperimentStatus.ARCHIVED
        assert experiment.changes is None and experiment.labels == {} and experiment.layout is None


class TestUnreadableArchives:
    """An archive that cannot be read is skipped with a warning, rather than stopping the manager being built."""

    @staticmethod
    def truncated(archive):
        """Cuts a tarball short, as an earlier version of the package left one whose archiving was stopped part way."""
        archive.write_bytes(archive.read_bytes()[:40])

    @pytest.mark.parametrize("damage", ["empty", "truncated", "not gzip"])
    def test_it_is_skipped_and_the_experiment_of_the_working_directory_kept(self, tmp_path, caplog, damage):
        """The experiment found from its record is kept, so that it can be archived again over the broken file."""
        manager = added(tmp_path)
        manager.archive_experiments()
        archive = manager.archive_dir / "release.tar.gz"
        if damage == "empty":
            archive.write_bytes(b"")
        elif damage == "truncated":
            self.truncated(archive)
        else:
            archive.write_text("not an archive")

        with caplog.at_level(logging.WARNING):
            found = later(manager)

        assert f"Skipping the archive '{archive}', which cannot be read" in caplog.text
        assert "overwrite=True" in caplog.text
        assert found.experiments["release"].path == manager.work_dir / "release"
        assert found.experiments["release"].status == ProfilingExperimentStatus.DONE

    def test_the_others_are_still_found(self, tmp_path):
        """Those read before it and those after it."""
        archive_dir = tmp_path / "archive_dir"
        archive_dir.mkdir()
        tarfile.open(archive_dir / "exp-0001.tar.gz", "w:gz").close()
        (archive_dir / "exp-0002.tar.gz").write_bytes(b"")
        tarfile.open(archive_dir / "exp-0003.tar.gz", "w:gz").close()

        manager = MockProfilingManager(paths=[], archive_dir=archive_dir)

        assert list(manager.experiments) == ["exp-0001", "exp-0003"]

    def test_a_record_in_another_format_is_still_refused(self, tmp_path):
        """A record that can be read and is not in this version's format is not damage, and is not skipped."""
        manager = added(tmp_path)
        manager.archive_experiments()
        shutil.rmtree(manager.work_dir)

        with (
            mock.patch("access.profiling.experiment.RECORD_VERSION", 2),
            pytest.raises(ValueError, match="The record in the archive .* states the format version 1"),
        ):
            later(manager)


def test_archived_experiments_are_found_in_the_order_of_their_names(tmp_path):
    """Whatever order the file system lists the archives in, as the records of the working directory are found."""

    archive_dir = tmp_path / "archive_dir"
    archive_dir.mkdir()
    for name in ("exp-0002", "exp-0010", "exp-0001"):
        tarfile.open(archive_dir / f"{name}.tar.gz", "w:gz").close()

    listed = Path.glob
    with mock.patch.object(
        Path, "glob", autospec=True, side_effect=lambda path, pattern: sorted(listed(path, pattern), reverse=True)
    ):
        manager = MockProfilingManager(paths=[], archive_dir=archive_dir)

    assert list(manager.experiments) == ["exp-0001", "exp-0002", "exp-0010"]


class TestUpdateStatuses:
    """Bringing statuses up to date with the state the runs actually reached."""

    def test_only_archived_experiments_are_left_alone(self):
        """Every other state can still move, so every other state is asked about."""

        # The archived experiment is not the last, so that those after it are seen to be asked too.
        paths = [Path("/a/new"), Path("/a/archived"), Path("/a/running"), Path("/a/done"), Path("/a/failed")]
        manager = MockProfilingManager(paths)
        for name in manager.experiments:
            manager.experiments[name].status = ProfilingExperimentStatus[name.upper()]
        manager._mock_status = dict.fromkeys(manager.experiments, ProfilingExperimentStatus.RUNNING)

        manager.update_statuses()

        assert sorted(path.name for path in manager._parse_status_calls) == ["done", "failed", "new", "running"]
        assert manager.experiments["archived"].status == ProfilingExperimentStatus.ARCHIVED, (
            "an archive does not change, and asking would mean extracting it to be told so"
        )

    def test_a_new_experiment_run_in_an_earlier_session_is_recognised(self):
        """The case this is all for: a status does not outlive the session, but the run's record does."""

        manager = MockProfilingManager([Path("/a/expt")])
        manager.experiments["expt"].status = ProfilingExperimentStatus.NEW
        manager._mock_status = {"expt": ProfilingExperimentStatus.DONE}

        manager.update_statuses()

        assert manager.experiments["expt"].status == ProfilingExperimentStatus.DONE

    def test_a_failed_experiment_rerun_by_hand_is_recognised(self):
        manager = MockProfilingManager([Path("/a/expt")])
        manager.experiments["expt"].status = ProfilingExperimentStatus.FAILED
        manager._mock_status = {"expt": ProfilingExperimentStatus.DONE}

        manager.update_statuses()

        assert manager.experiments["expt"].status == ProfilingExperimentStatus.DONE

    def test_a_done_experiment_being_rerun_goes_back_to_running(self):
        """Which is what keeps its half-written output from being parsed or archived mid-run."""

        manager = MockProfilingManager([Path("/a/expt")])
        manager.experiments["expt"].status = ProfilingExperimentStatus.DONE
        manager._mock_status = {"expt": ProfilingExperimentStatus.RUNNING}

        manager.update_statuses()

        assert manager.experiments["expt"].status == ProfilingExperimentStatus.RUNNING

    def test_an_undetermined_state_leaves_the_status_alone(self):
        manager = MockProfilingManager([Path("/a/expt")])
        manager.experiments["expt"].status = ProfilingExperimentStatus.RUNNING
        manager._mock_status = {}  # parse_status returns None

        manager.update_statuses()

        assert manager.experiments["expt"].status == ProfilingExperimentStatus.RUNNING

    def test_it_is_asked_again_each_time(self):
        """A status changes while a run is queued, so unlike the CPU count it must not be cached."""

        manager = MockProfilingManager([Path("/a/expt")])
        manager.experiments["expt"].status = ProfilingExperimentStatus.RUNNING

        manager.update_statuses()
        manager.update_statuses()

        assert len(manager._parse_status_calls) == 2


def test_archive_experiments_picks_up_a_run_that_has_since_finished(tmp_path):
    """Test that archiving asks the run how it went rather than trusting a stale status.

    Without this the experiment is still RUNNING as far as the manager knows, and archive() skips it.
    """

    manager = MockProfilingManager([tmp_path / "expt"], ncpus=[4])
    manager.archive_dir = tmp_path / "archive_dir"
    manager.experiments["expt"].status = ProfilingExperimentStatus.RUNNING
    manager._mock_status = {"expt": ProfilingExperimentStatus.DONE}

    with mock.patch.object(ProfilingExperiment, "archive") as mock_archive:
        manager.archive_experiments()

    assert manager.experiments["expt"].status == ProfilingExperimentStatus.DONE
    mock_archive.assert_called_once()


def test_parse_profiling_data_picks_up_a_run_that_has_since_finished():
    """Test that parsing asks the run how it went, so freshly finished data is not skipped."""

    manager = MockProfilingManager([Path("/a/expt")])
    manager.experiments["expt"].status = ProfilingExperimentStatus.RUNNING
    manager._mock_status = {"expt": ProfilingExperimentStatus.DONE}

    with mock.patch.object(MockProfilingManager, "profiling_logs", return_value={}):
        results = manager.parse_profiling_data()

    assert manager.experiments["expt"].status == ProfilingExperimentStatus.DONE
    assert "expt" in results.data, "so its data is parsed rather than passed over as still running"


def test_parse_profiling_data_skips_a_run_that_failed(caplog):
    """Test that a crashed run is reported as FAILED rather than left looking like it is still going.

    The experiment after it is still parsed.
    """

    manager = MockProfilingManager([Path("/a/expt"), Path("/a/done")])
    manager.experiments["expt"].status = ProfilingExperimentStatus.RUNNING
    manager._mock_status = {"expt": ProfilingExperimentStatus.FAILED}

    with caplog.at_level(logging.WARNING):
        results = manager.parse_profiling_data()

    assert manager.experiments["expt"].status == ProfilingExperimentStatus.FAILED
    assert list(results.data) == ["done"]
    assert results.skipped == {"expt": "its status is FAILED"}, "the results say why it is not among them"
    assert "FAILED" in caplog.text


@mock.patch("access.profiling.manager.Path.mkdir")
@mock.patch("access.profiling.manager.ProfilingExperiment.archive")
def test_archive_experiments(mock_archive, mock_mkdir, tmp_path):
    """Test the archive_experiments method of ProfilingManager."""

    # Setup mock experiments, in the working directory, which their records state their paths relative to
    work_dir = tmp_path / "work"
    exp_paths = [work_dir / "exp1", work_dir / "exp2", work_dir / "exp3"]
    manager = MockProfilingManager(exp_paths, ncpus=[4, 8, 16], work_dir=work_dir, archive_dir=tmp_path / "archive")
    manager.experiments["exp2"].status = ProfilingExperimentStatus.RUNNING
    manager.experiments["exp3"].status = ProfilingExperimentStatus.NEW

    # Archive experiments
    manager.archive_experiments()

    # Check calls
    mock_mkdir.assert_called_with(parents=True, exist_ok=True)  # Check archive directory creation
    assert mock_archive.call_count == 3, "Should attempt to archive all experiments."
    for name in ("exp1", "exp2", "exp3"):
        mock_archive.assert_any_call(
            manager.archive_dir / name,
            exclude_files=None,
            exclude_dirs=None,
            follow_symlinks=False,
            overwrite=False,
            record=manager.experiments[name].record(manager.work_dir),
        )

    # Only the finished experiment has a count worth keeping: its run is over, so the count cannot change.
    assert manager._parse_ncpus_calls == [(work_dir / "exp1", None)]
    assert manager.experiments["exp1"].record(manager.work_dir)["ncpus"] == 4


def test_archive_experiments_says_what_became_of_every_experiment(tmp_path):
    """In the order of the study, those it left as they were included, so that a call that archives nothing says why."""
    statuses = {
        "done": ProfilingExperimentStatus.DONE,
        "new": ProfilingExperimentStatus.NEW,
        "running": ProfilingExperimentStatus.RUNNING,
        "failed": ProfilingExperimentStatus.FAILED,
        "archived": ProfilingExperimentStatus.ARCHIVED,
    }
    paths = [tmp_path / name for name in statuses]
    manager = MockProfilingManager(paths, ncpus=[4] * len(paths), work_dir=tmp_path, archive_dir=tmp_path / "archive")
    for path, status in zip(paths, statuses.values(), strict=True):
        path.mkdir()
        manager.experiments[path.name].status = status

    table = manager.archive_experiments()

    assert table["outcome"].to_dict() == {
        "done": "archived",
        "new": "skipped: not yet run",
        "running": "skipped: still running",
        "failed": "skipped: its run failed",
        "archived": "skipped: already archived",
    }
    assert list(table.index) == list(statuses)
    assert list(table["status"]) == ["ARCHIVED", "NEW", "RUNNING", "FAILED", "ARCHIVED"]
    assert (tmp_path / "archive" / "done.tar.gz").is_file()
    empty = MockProfilingManager([], work_dir=tmp_path / "empty", archive_dir=tmp_path / "empty-archive")
    assert list(empty.archive_experiments().columns) == ["outcome", "status", "ncpus", "layout"]


def test_an_archive_directory_that_is_the_working_directory_is_refused_before_anything_is_archived(tmp_path):
    """The study file is copied into the archive directory, which cannot be done onto itself, so archiving would
    otherwise stop with every experiment archived and a shutil.SameFileError. A link to it is the same directory."""
    manager = added(tmp_path)
    (tmp_path / "link").symlink_to(manager.work_dir)
    manager = MockProfilingManager([], work_dir=manager.work_dir, archive_dir=tmp_path / "link")
    manager._mock_ncpus = {"release": 4}

    with pytest.raises(ValueError, match="The archive directory .* is the working directory .* must be different"):
        manager.archive_experiments()

    assert manager.experiments["release"].status == ProfilingExperimentStatus.DONE
    assert not list(manager.work_dir.glob("*.tar.gz"))


@pytest.mark.parametrize("call", ["run", "archive"])
def test_a_status_neither_submitted_nor_skipped_is_refused(tmp_path, call):
    """Every member of the enum is accounted for, so this guards one added later without deciding what becomes of it.

    run_experiments submits only NEW experiments, and FAILED ones on request, rather than every one it has no reason
    to skip, so a new status is not submitted by default.
    """
    manager = MockProfilingManager([tmp_path / "exp"], work_dir=tmp_path, archive_dir=tmp_path / "archive")
    manager.experiments["exp"].status = "not a status"  # pyright: ignore[reportAttributeAccessIssue]

    with pytest.raises(ValueError, match="Experiment exp has an unknown status not a status"):
        manager._not_submitted(retry_failed=True) if call == "run" else manager.archive_experiments()


def test_add_experiment_from_directory(tmp_path):
    """Test the add_experiment_from_directory method of ProfilingManager."""

    work_dir = tmp_path / "work_dir"
    for directory in ("existing_experiment", "relative_experiment"):
        (work_dir / directory).mkdir(parents=True)
    (tmp_path / "outside_work_dir" / "outside_experiment").mkdir(parents=True)
    manager = MockProfilingManager(paths=[], work_dir=work_dir)

    # Test adding a valid experiment
    manager.add_experiment_from_directory("existing_experiment", work_dir / "existing_experiment")
    assert "existing_experiment" in manager.experiments, "Experiment should be added."
    assert manager.experiments["existing_experiment"].status == ProfilingExperimentStatus.DONE, (
        "Experiment status should be set to DONE."
    )

    # Test adding a valid experiment with relative path
    manager.add_experiment_from_directory("relative_experiment", Path("relative_experiment"))
    assert "relative_experiment" in manager.experiments, "Experiment with relative path should be added."
    assert manager.experiments["relative_experiment"].status == ProfilingExperimentStatus.DONE, (
        "Experiment status should be set to DONE."
    )
    assert manager.experiments["relative_experiment"].path == work_dir / "relative_experiment", (
        "Experiment path should be correctly resolved to absolute path."
    )

    # Test adding an experiment with a non-existing path
    with pytest.raises(ValueError, match="does not exist or is not a directory"):
        manager.add_experiment_from_directory("non_existing_experiment", work_dir / "non_existing_experiment")

    # Test adding an experiment outside the working directory
    with pytest.raises(ValueError, match="is not inside the working directory"):
        manager.add_experiment_from_directory("outside_experiment", tmp_path / "outside_work_dir/outside_experiment")


class TestDirectoriesGivenAsStrings:
    """A notebook types a directory as a string, which is taken as the path it names."""

    def test_the_directories_of_a_manager(self, tmp_path):
        manager = MockProfilingManager(paths=[], work_dir=str(tmp_path / "work"), archive_dir=str(tmp_path / "archive"))

        assert manager.work_dir == tmp_path / "work"
        assert manager.archive_dir == tmp_path / "archive"

    def test_the_directory_of_an_added_experiment(self, tmp_path):
        """Relative to the working directory, as a path is, and found again by a manager built from strings."""

        (tmp_path / "work" / "added").mkdir(parents=True)
        manager = MockProfilingManager(paths=[], work_dir=str(tmp_path / "work"))

        manager.add_experiment_from_directory("added", "added")

        assert manager.experiments["added"].path == tmp_path / "work" / "added"
        found = MockProfilingManager(paths=[], work_dir=str(tmp_path / "work"))
        assert found.experiments["added"].path == tmp_path / "work" / "added"

    @mock.patch.dict("os.environ")
    def test_a_tilde_is_the_home_directory(self, tmp_path):
        """Not a directory named `~` under wherever the notebook happens to run."""
        os.environ["HOME"] = str(tmp_path)
        (tmp_path / "work" / "added").mkdir(parents=True)
        manager = MockProfilingManager(paths=[], work_dir="~/work", archive_dir="~/archive")

        manager.add_experiment_from_directory("added", "~/work/added")

        assert manager.work_dir == tmp_path / "work"
        assert manager.archive_dir == tmp_path / "archive"
        assert manager.experiments["added"].path == tmp_path / "work" / "added"


def test_forget_experiment(caplog, tmp_path):
    """Test the forget_experiment method of ProfilingManager."""

    # Setup mock experiments
    exp_paths = [tmp_path / "exp1", tmp_path / "exp2"]
    manager = MockProfilingManager(exp_paths, work_dir=tmp_path)

    # Delete an existing experiment
    manager.forget_experiment("exp1")
    assert "exp1" not in manager.experiments, "Experiment 'exp1' should be deleted."

    # Attempt to delete a non-existing experiment
    with caplog.at_level(logging.WARNING):
        manager.forget_experiment("non_existing_exp")
    assert len(caplog.records) == 1
    assert caplog.records[0].levelname == "WARNING"
    assert len(manager.experiments) == 1 and "exp2" in manager.experiments, (
        "Only 'exp2' should remain after attempting to delete a non-existing experiment."
    )


def test_parse_profiling_data(caplog):
    """Test the parse_profiling_data method of ProfilingManager, which returns the logs each experiment holds."""

    exp_name = "exp1"
    manager = MockProfilingManager(paths=[Path("/fake/work_dir/" + exp_name)])
    manager.experiments[exp_name].run_path = Path("/fake/runs/exp1")

    with mock.patch.object(manager, "profiling_logs") as mock_profiling_logs:
        # Setup mock profiling logs
        mock_log = mock.MagicMock()
        type(mock_log).optional = mock.PropertyMock(side_effect=[False, False, True])
        mock_log.parse.side_effect = (xr.Dataset(), xr.Dataset(), FileNotFoundError("Mocked missing file."))
        mock_profiling_logs.return_value = {
            "log": {0: mock_log},
            "optional_log": {0: mock_log},
            "missing_log": {0: mock_log},
        }

        # Parse profiling data for each experiment
        results = manager.parse_profiling_data()
        assert "log" in results.data[exp_name], "Parsed datasets should contain 'log' key."
        assert "optional_log" in results.data[exp_name], "Parsed datasets should contain 'optional_log' key."
        assert "missing_log" not in results.data[exp_name], (
            "Parsed datasets should not contain 'missing_log' key as the file is missing."
        )
        assert mock_log.parse.call_count == 3, "Parse method should be called three times."
        assert "run" not in results.data[exp_name]["log"].dims, "A single run should not add a 'run' dimension."
        mock_profiling_logs.assert_called_once_with(Path("/fake/work_dir/exp1"), Path("/fake/runs/exp1"))
        assert manager._parse_ncpus_calls == [(Path("/fake/work_dir/exp1"), Path("/fake/runs/exp1"))], (
            "the count is read from the same directories as the logs"
        )

    manager.experiments[exp_name].status = ProfilingExperimentStatus.RUNNING
    with caplog.at_level(logging.WARNING):
        manager.parse_profiling_data()
    assert len(caplog.records) == 1
    assert caplog.records[0].levelname == "WARNING"
    assert "is not completed" in caplog.records[0].message


def test_parse_profiling_data_optional_log_failures_are_skipped_and_logged(single_exp_manager, caplog):
    """Test that optional logs failing to parse are skipped and logged at INFO level, regardless of exception type.

    Missing logs are handled by a dedicated FileNotFoundError branch preceding the general one, so this also pins the
    order of the two except clauses and the fact that other OSError failures are not treated as missing files. The
    healthy log is deliberately placed last, so that parsing is checked to resume with the logs left to handle.
    """

    class MissingLogError(FileNotFoundError):
        """Subclass of FileNotFoundError, as raised by some of the standard library helpers."""

    class CustomParsingError(Exception):
        """Parser failure outside the standard exception hierarchy.

        Optional logs are generated by cross-producting task logs with all known parsers, so parsers are routinely
        handed logs they do not understand and may fail with arbitrary exception types.
        """

    errors = {
        "bad_log": ValueError("boom"),
        "denied_log": PermissionError("denied"),
        "custom_log": CustomParsingError("nope"),
        "missing_log": FileNotFoundError("Mocked missing file."),
        "subclass_missing_log": MissingLogError("Mocked missing file."),
    }
    manager = single_exp_manager
    with mock.patch.object(manager, "profiling_logs") as mock_profiling_logs:
        mock_profiling_logs.return_value = {
            name: {0: make_profiling_log(f"/fake/{name}.out", optional=True, error=error)}
            for name, error in errors.items()
        } | {"good_log": {0: make_profiling_log("/fake/good_log.out", optional=True)}}

        # Parsing should return normally, without propagating any of the parsing errors. Capturing at INFO keeps
        # the records of a missing log as well as those of a log that cannot be read.
        with caplog.at_level(logging.INFO):
            results = manager.parse_profiling_data()

    failed = [record for record in caplog.records if "Failed to parse optional profiling log" in record.message]
    not_found = [record for record in caplog.records if "not found. Skipping." in record.message]
    other_format = [record for record in caplog.records if "could not be read by its parser" in record.message]
    assert (len(failed), len(not_found), len(other_format)) == (2, 2, 1), (
        "The FileNotFoundError branch should catch exactly the missing-log errors, including subclasses, and the "
        "ValueError branch a log its parser cannot read; every other exception type, including other OSErrors, should "
        "fall through to the general branch."
    )
    assert {record.levelname for record in failed} == {"WARNING"}, (
        "A parser that fails in a way it does not mean to is reported as a warning."
    )
    assert {record.levelname for record in not_found + other_format} == {"INFO"}, (
        "A run need not write an optional log, and a Rose suite hands every parser the log of every task."
    )

    by_name = {"bad_log": other_format[0], "denied_log": failed[0], "custom_log": failed[1]}
    by_name |= {"missing_log": not_found[0], "subclass_missing_log": not_found[1]}
    for name, record in by_name.items():
        assert f"/fake/{name}.out" in record.message, f"The record reported for '{name}' should carry its own path."
    assert failed[0].message == (
        "Failed to parse optional profiling log '/fake/denied_log.out' with exception:\n    denied\nSkipping."
    ), "The warning should report the log path and the exception message, each on its own line."
    assert other_format[0].message == (
        "Optional profiling log '/fake/bad_log.out' could not be read by its parser (boom). Skipping."
    )
    assert [record.message for record in caplog.records].count(" Done.") == 1, (
        "' Done.' should only be logged for the log which was parsed successfully."
    )
    assert list(results.data["exp1"]) == ["good_log"], (
        "Only the healthy log, handled after the failing ones, should be stored."
    )


@pytest.mark.parametrize(
    ("optional", "error"),
    [(False, ValueError("boom")), (True, KeyboardInterrupt()), (True, SystemExit())],
    ids=["non_optional_log", "keyboard_interrupt", "system_exit"],
)
def test_parse_profiling_data_errors_outside_the_swallowed_set_propagate(single_exp_manager, caplog, optional, error):
    """Test that the failures the optional log handler is not meant to swallow still propagate.

    Namely failures of non-optional logs, which never reach the handler, and BaseExceptions such as an interrupt,
    which the 'except Exception' clause is not supposed to catch.
    """

    manager = single_exp_manager
    with mock.patch.object(manager, "profiling_logs") as mock_profiling_logs:
        mock_profiling_logs.return_value = {
            "log": {0: make_profiling_log("/fake/log.out", optional=optional, error=error)}
        }

        with caplog.at_level(logging.INFO), pytest.raises(type(error)):
            manager.parse_profiling_data()

    failed = [record for record in caplog.records if "Failed to parse optional profiling log" in record.message]
    assert failed == [], f"{type(error).__name__} should not be caught and logged as a swallowed failure."


class GrammarError(Exception):
    """An error of a parser's own, as a YAML parser raises on a file it cannot read."""


class TestParsingReadsWhatTellsTheExperimentsApart:
    """Parsing reads the CPUs and the layout of each experiment while its directory is open, once, and its attributes
    at every parse."""

    @staticmethod
    def three_experiments(**kwargs):
        paths = [Path("2cpu_slow"), Path("1cpu"), Path("2cpu_fast")]
        datasets = [make_component_dataset([400.0, 4.0]), make_component_dataset([800.0, 8.0])] + [
            make_component_dataset([300.0, 3.0])
        ]
        return MockProfilingManager(paths, datasets=datasets, **kwargs)

    def test_the_cpus_are_read_once_and_kept_on_the_experiment(self):
        manager = self.three_experiments(ncpus=[2, 1, 2])
        assert manager.experiments["1cpu"].ncpus is None  # Nothing has needed it yet

        manager.parse_profiling_data()
        results = manager.parse_profiling_data()

        assert len(manager._parse_ncpus_calls) == 3  # One per experiment, not one per parse
        assert manager.experiments["1cpu"].ncpus == 1
        assert [experiment.ncpus for experiment in results.experiments.values()] == [2, 1, 2]

    def test_a_count_that_cannot_be_read_stops_nothing(self):
        """It is kept with its reason, for a selection or a plot that needs it to raise."""

        manager = self.three_experiments(ncpus=None)

        results = manager.parse_profiling_data()

        assert results.experiments["1cpu"].ncpus is None
        assert results.experiments["1cpu"].ncpus_error == "ValueError: No job file says how many CPUs 1cpu occupied."
        with pytest.raises(ValueError, match="The number of CPUs of experiment '2cpu_slow' is not known: ValueError"):
            results.select_best_experiments(Region("component", "Region 1"), metric=tavg)

    @pytest.mark.parametrize("optional", [False, True], ids=["required_log", "optional_log"])
    def test_each_log_is_checked_against_the_cpus_of_its_experiment(self, optional):
        """The CPUs are read before the logs, so that a log naming a PE outside its job is refused."""
        manager = MockProfilingManager([Path("expt")], ncpus=[8])
        log = make_profiling_log("/fake/log.out", optional=optional)

        with mock.patch.object(manager, "profiling_logs", return_value={"log": {0: log}}):
            manager.parse_profiling_data()

        log.parse.assert_called_once_with(ncpus=8)

    def test_a_log_is_checked_without_the_cpus_where_they_cannot_be_read(self):
        manager = MockProfilingManager([Path("expt")], ncpus=None)
        log = make_profiling_log("/fake/log.out", optional=False)

        with mock.patch.object(manager, "profiling_logs", return_value={"log": {0: log}}):
            manager.parse_profiling_data()

        log.parse.assert_called_once_with(ncpus=None)

    def test_a_log_naming_a_pe_outside_its_job_stops_the_parsing(self):
        """A log that is not optional is refused as one its parser cannot read, with the reason."""
        manager = MockProfilingManager([Path("expt")], ncpus=[8])
        parser = mock.Mock(spec=ProfilingParser)
        parser.metrics = [pemax]
        parser.parse.return_value = {"region": ["Region 1"], pemax: [9]}
        log = ProfilingLog(Path("/fake/timers.log"), parser)

        with (
            mock.patch.object(manager, "profiling_logs", return_value={"log": {0: log}}),
            pytest.raises(ValueError, match=r"read a maximum PE that is not one of the 8 CPUs of its job") as raised,
        ):
            manager.parse_profiling_data()

        assert raised.value.__notes__ == ["While parsing the logs of experiment 'expt'."], (
            "The error does not name the experiment, whose log may be in an archive extracted to a directory now gone."
        )

    def test_the_layout_is_read_back_once_and_kept(self):
        """An experiment this manager did not generate has its layout read off its configuration."""

        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])
        manager.application.layouts["expt"] = layout_with(component=4)

        manager.parse_profiling_data()
        results = manager.parse_profiling_data()

        assert layout_of(results.experiments["expt"].layout).n_cores == 4
        assert len(manager.application.parse_layout_calls) == 1
        assert manager.experiments["expt"].layout is not None

    def test_a_layout_the_files_do_not_state_stays_unknown(self):
        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])

        results = manager.parse_profiling_data()

        assert results.experiments["expt"].layout is None
        assert results.experiments["expt"].layout_error is None
        assert manager.experiments["expt"].layout is None

    @pytest.mark.parametrize(
        "error", [FileNotFoundError("no config.yaml"), GrammarError("unexpected character"), KeyError("ncpus")]
    )
    def test_whatever_the_readers_raise_stops_nothing(self, error):
        """A missing configuration file, one a parser of its own cannot read, or a bug in a reader, is kept as the
        reason, with the type of the error: a KeyError's message is only the quoted key."""
        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])

        with (
            mock.patch.object(manager, "parse_ncpus", side_effect=error),
            mock.patch.object(manager.application, "parse_layout", side_effect=error),
        ):
            results = manager.parse_profiling_data()

        reason = f"{type(error).__name__}: {error}"
        assert (results.experiments["expt"].ncpus_error, results.experiments["expt"].layout_error) == (reason, reason)

    def test_a_layout_that_cannot_be_read_stops_nothing(self):
        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])

        with mock.patch.object(manager.application, "parse_layout", side_effect=ValueError("no variables")):
            results = manager.parse_profiling_data()

        assert results.experiments["expt"].layout_error == "ValueError: no variables"
        with pytest.raises(ValueError, match="The layout of experiment 'expt' could not be read: ValueError: no var"):
            results.gather(Region("component", "Region 1"), [component_cores("component")])

    def test_an_engine_reading_no_attributes_gives_none_and_no_error(self):
        """The default of _parse_attrs, which reads nothing."""
        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])

        results = manager.parse_profiling_data()

        assert (dict(results.experiments["expt"].attrs), results.experiments["expt"].attrs_error) == ({}, None)

    def test_the_attributes_are_read_at_every_parse_and_kept_on_the_results(self):
        """They are not on the record, so each parse reads them while the directory is open."""
        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])

        with mock.patch.object(MockProfilingManager, "_parse_attrs", return_value={"steps": 10}) as parse_attrs:
            manager.parse_profiling_data()
            results = manager.parse_profiling_data()

        assert parse_attrs.call_count == 2
        assert parse_attrs.call_args.args == (Path("expt"), None)
        assert (results.experiments["expt"].attrs, results.experiments["expt"].attrs_error) == ({"steps": 10}, None)

    def test_attributes_that_cannot_be_read_stop_nothing(self):
        """Only what computes from them needs them, and it says why; the CPUs and the layout are still read."""
        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])

        with mock.patch.object(MockProfilingManager, "_parse_attrs", side_effect=ValueError("a run of 864000 seconds")):
            results = manager.parse_profiling_data()

        assert dict(results.experiments["expt"].attrs) == {}
        assert results.experiments["expt"].attrs_error == "ValueError: a run of 864000 seconds"
        assert results.experiments["expt"].ncpus == 8

    def test_a_layout_given_when_it_was_generated_is_not_read_again(self):
        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])
        manager.experiments["expt"].layout = layout_with(component=4)

        results = manager.parse_profiling_data()

        assert results.experiments["expt"].layout == layout_with(component=4)
        assert manager.application.parse_layout_calls == []

    def test_parsing_again_leaves_earlier_results_as_they_were(self):
        """Each call reads the logs afresh, so a notebook can compare what two parses returned."""

        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])
        before = manager.parse_profiling_data()

        manager._mock_datasets["expt"] = make_component_dataset([3.0, 4.0])
        after = manager.parse_profiling_data()

        assert before.data["expt"]["component"][tavg].pint.dequantify().values.tolist() == [1.0, 2.0]
        assert after.data["expt"]["component"][tavg].pint.dequantify().values.tolist() == [3.0, 4.0]

    def test_the_labels_go_with_the_data(self):
        manager = MockProfilingManager([Path("expt")], ncpus=[8], datasets=[make_component_dataset([1.0, 2.0])])
        manager.experiments["expt"].labels = {"blocks": 4}

        assert manager.parse_profiling_data().experiments["expt"].labels == {"blocks": 4}


def test_a_replacement_experiment_does_not_inherit_a_deleted_count(tmp_path):
    """Test that an experiment added under the name of a deleted one is parsed afresh.

    The count used to be held by the manager, keyed by name, and nothing removed it when an experiment was
    deleted, so a later experiment reusing that name was handed the deleted one's number of CPUs.
    """

    manager = MockProfilingManager([Path("2cpu"), Path("1cpu")], ncpus=[2, 1], work_dir=tmp_path)
    assert manager._ncpus("1cpu") == 1

    manager.forget_experiment("1cpu")

    # A different experiment that happens to reuse the name, and that ran on more CPUs.
    manager._mock_ncpus["1cpu"] = 8
    manager.experiments["1cpu"] = ProfilingExperiment(path=Path("1cpu"))
    manager.experiments["1cpu"].status = ProfilingExperimentStatus.DONE

    assert manager._ncpus("1cpu") == 8


def make_run_log(datasets: list[xr.Dataset]) -> dict[int, mock.MagicMock]:
    """Builds mock profiling logs for several runs of the same component.

    Args:
        datasets (list[xr.Dataset]): Dataset each run parses to.

    Returns:
        dict[int, mock.MagicMock]: Mock logs keyed by run number. Run numbers are 0, 3, 7, ... so that tests
            distinguish a run number from its position along the run dimension.
    """
    run_logs = {}
    for run, dataset in zip([0, 3, 7, 11], datasets, strict=False):
        log = mock.MagicMock()
        log.optional = False
        log.parse.return_value = dataset
        run_logs[run] = log
    return run_logs


@pytest.fixture()
def run_data():
    """Fixture parsing the logs of an experiment that was run three times.

    Both components hold the same three runs, numbered 0, 3 and 7. Run 7 is the fastest on "Region 1" while run 0
    is the fastest on "Region 2", so tests can tell a whole-experiment selection from a per-region reduction.
    """
    manager = MockProfilingManager(paths=[Path("/fake/work_dir/exp1")])
    logs = {
        "component": make_run_log(
            [
                make_component_dataset([400.0, 1.0])["component"],
                make_component_dataset([600.0, 5.0])["component"],
                make_component_dataset([200.0, 9.0])["component"],
            ]
        ),
        "other": make_run_log(
            [
                make_component_dataset([40.0, 10.0])["component"],
                make_component_dataset([60.0, 50.0])["component"],
                make_component_dataset([20.0, 90.0])["component"],
            ]
        ),
    }
    with mock.patch.object(manager, "profiling_logs", return_value=logs):
        return manager.parse_profiling_data()


def test_parse_profiling_data_multiple_runs(run_data):
    """Several runs of the same log are concatenated along a 'run' dimension."""

    ds = run_data.data["exp1"]["component"]
    assert ds.sizes["run"] == 3
    assert ds.run.values.tolist() == [0, 3, 7]  # Run numbers, not positions
    assert ds[tavg].sel(region="Region 1").pint.dequantify().values.tolist() == [400.0, 600.0, 200.0]


def test_parse_profiling_data_runs_sorted():
    """Runs are ordered by run number, whatever order the logs are reported in."""

    manager = MockProfilingManager(paths=[Path("/fake/work_dir/exp1")])
    logs = {"component": {}}
    for run, tavg_value in ((3, 600.0), (0, 100.0)):  # Deliberately out of order
        log = mock.MagicMock()
        log.optional = False
        log.parse.return_value = make_component_dataset([tavg_value, 1.0])["component"]
        logs["component"][run] = log

    with mock.patch.object(manager, "profiling_logs", return_value=logs):
        results = manager.parse_profiling_data()

    ds = results.data["exp1"]["component"]
    assert ds.run.values.tolist() == [0, 3]
    assert ds[tavg].sel(region="Region 1").pint.dequantify().values.tolist() == [100.0, 600.0]


def test_parse_profiling_data_missing_run_log():
    """If all but one run fail to produce a log, the result has no 'run' dimension.

    The run that produced none comes first, so that the run after it is seen to be read.
    """

    manager = MockProfilingManager(paths=[Path("/fake/work_dir/exp1")])
    present = mock.MagicMock()
    present.optional = True
    present.parse.return_value = make_component_dataset([400.0, 4.0])["component"]
    missing = mock.MagicMock()
    missing.optional = True
    missing.parse.side_effect = FileNotFoundError("Mocked missing file.")

    with mock.patch.object(manager, "profiling_logs", return_value={"component": {0: missing, 1: present}}):
        results = manager.parse_profiling_data()

    ds = results.data["exp1"]["component"]
    assert "run" not in ds.dims
    assert ds[tavg].sel(region="Region 1").pint.dequantify().item() == pytest.approx(400.0)


def test_a_manager_states_how_it_runs_experiments():
    """Every engine runs the experiments its own way, so a manager that does not say how cannot be created."""

    class WithoutRunExperiments(MockProfilingManager):
        run_experiments = ProfilingManager.run_experiments

    with pytest.raises(TypeError, match="run_experiments"):
        WithoutRunExperiments(paths=[Path("/fake/work_dir")])


def added(tmp_path, name="release", **kwargs):
    """A manager on a working directory of its own, holding one experiment added from a directory in it."""

    work_dir = tmp_path / "work"
    (work_dir / name).mkdir(parents=True)
    (work_dir / name / "config.yaml").write_text("ncpus: 4\n")
    manager = MockProfilingManager([], work_dir=work_dir, archive_dir=tmp_path / "archive")
    manager._mock_ncpus = {name: 4}
    manager.add_experiment_from_directory(name, Path(name), **kwargs)
    return manager


def later(manager):
    """Another manager on the same directories, as a later session builds."""

    return MockProfilingManager([], work_dir=manager.work_dir, archive_dir=manager.archive_dir)


def archive_in_another_format(archive_dir, name="release"):
    """Writes an archive whose record states a format version that this version of the package does not read."""

    archive_dir.mkdir(parents=True, exist_ok=True)
    data = json.dumps({"version": 99}).encode()
    info = tarfile.TarInfo(RECORD_FILENAME)
    info.size = len(data)
    with tarfile.open(archive_dir / f"{name}.tar.gz", "w:gz") as tar:
        tar.addfile(info, io.BytesIO(data))


class TestRecords:
    """Each experiment's record in its directory, from which a manager built later finds the experiment again."""

    def test_an_added_experiment_gets_one(self, tmp_path):
        manager = added(tmp_path, labels={"version": "1.0"})

        record = json.loads((manager.work_dir / "release" / RECORD_FILENAME).read_text())
        assert record == {
            "version": 1,
            "path": "release",
            "run_path": None,
            "complete": True,
            "layout": None,
            "changes": None,
            "labels": {"version": "1.0"},
            "ncpus": None,
        }

    def test_a_later_manager_finds_the_experiment_again(self, tmp_path):
        manager = added(tmp_path, labels={"version": "1.0"})

        (found,) = later(manager).experiments.items()

        assert found[0] == "release"
        assert found[1].path == manager.work_dir / "release"
        assert found[1].status == ProfilingExperimentStatus.DONE, "it was added as complete, which its record says"
        assert found[1].labels == {"version": "1.0"}
        assert found[1].changes is None, "nothing says what an added experiment changes"

    def test_a_record_in_another_format_is_refused_with_its_name(self, tmp_path):
        """A later version of the package may have written it, and the keys alone would not say so."""
        manager = added(tmp_path)
        record_file = manager.work_dir / "release" / RECORD_FILENAME
        record_file.write_text(json.dumps({**json.loads(record_file.read_text()), "version": 2}))

        with pytest.raises(ValueError, match=rf"The record '{record_file}' states the format version 2"):
            later(manager)

    def test_a_record_cut_short_is_refused_with_its_name(self, tmp_path):
        manager = added(tmp_path)
        record_file = manager.work_dir / "release" / RECORD_FILENAME
        record_file.write_text(record_file.read_text()[:20])

        with pytest.raises(ValueError, match=rf"The record '{record_file}' cannot be read, since it is not JSON"):
            later(manager)

    def test_the_format_a_record_is_held_to_is_the_records(self, tmp_path):
        manager = added(tmp_path)

        with (
            mock.patch("access.profiling.experiment.RECORD_VERSION", 2),
            pytest.raises(ValueError, match="The record .* states the format version 1, and .* reads version 2"),
        ):
            later(manager)

    def test_the_record_is_under_the_name_wherever_the_experiment_is(self, tmp_path):
        work_dir = tmp_path / "work"
        (work_dir / "runs" / "release-1.0").mkdir(parents=True)
        manager = MockProfilingManager([], work_dir=work_dir)

        manager.add_experiment_from_directory("release", Path("runs/release-1.0"))

        assert json.loads((work_dir / "release" / RECORD_FILENAME).read_text())["path"] == "runs/release-1.0"
        assert later(manager).experiments["release"].path == work_dir / "runs" / "release-1.0"

    def test_paths_outside_the_working_directory_are_read_as_they_are(self, tmp_path):
        """As a suite's run directory is, and the path of an experiment a relative working directory was given."""
        work_dir = tmp_path / "work"
        (work_dir / "suite").mkdir(parents=True)
        record = ProfilingExperiment(tmp_path / "elsewhere", run_path=tmp_path / "cylc-run").record(work_dir)
        (work_dir / "suite" / RECORD_FILENAME).write_text(json.dumps(record))

        experiment = MockProfilingManager([], work_dir=work_dir).experiments["suite"]

        assert (experiment.path, experiment.run_path) == (tmp_path / "elsewhere", tmp_path / "cylc-run")
        assert experiment.status == ProfilingExperimentStatus.NEW

    def test_a_name_generated_experiments_are_given_is_refused(self, tmp_path):
        manager = MockProfilingManager([], work_dir=tmp_path)
        (tmp_path / "exp-0003").mkdir()

        with pytest.raises(ValueError, match="of the form this manager gives"):
            manager.add_experiment_from_directory("exp-0003", Path("exp-0003"))
        assert manager.experiments == {}
        assert not (tmp_path / "exp-0003" / RECORD_FILENAME).exists()

    @pytest.mark.parametrize("name", ["by-hand/run1", "/abs", "release/", "..", ".", ""])
    def test_a_name_that_is_not_one_directory_is_refused(self, tmp_path, name):
        """The record is kept in `<work_dir>/<name>`, and only the directories directly in the working directory are
        searched for records, so a later manager would not find it under any other name."""
        manager = MockProfilingManager([], work_dir=tmp_path)
        (tmp_path / "by-hand" / "run1").mkdir(parents=True)

        with pytest.raises(ValueError, match=rf"Experiment name '{re.escape(name)}' is not the name of a single"):
            manager.add_experiment_from_directory(name, Path("by-hand/run1"))
        assert manager.experiments == {}
        assert not list(tmp_path.rglob(RECORD_FILENAME))

    def test_the_name_of_an_experiment_held_is_refused(self, tmp_path):
        """Adding over it would replace it in this session only, while a later manager finds the one recorded first.
        Nothing is written."""
        manager = added(tmp_path, labels={"version": "1.0"})
        (manager.work_dir / "other").mkdir()

        with pytest.raises(ValueError, match=r"already holds an experiment named 'release' \(DONE\)"):
            manager.add_experiment_from_directory("release", Path("other"), labels={"version": "2.0"})

        assert manager.experiments["release"].path == manager.work_dir / "release"
        assert manager.experiments["release"].labels == {"version": "1.0"}
        assert not (manager.work_dir / "other" / RECORD_FILENAME).exists()
        assert [entry["call"] for entry in manager._read_study()["history"]] == ["add_experiment_from_directory"]

    def test_the_name_of_an_archived_experiment_is_refused(self, tmp_path):
        """A later manager finds the experiment from its archive. Held over, it could not be archived again."""
        manager = added(tmp_path)
        manager.archive_experiments()
        resumed = later(manager)

        with pytest.raises(ValueError, match=r"already holds an experiment named 'release' \(ARCHIVED\)"):
            resumed.add_experiment_from_directory("release", Path("release"))

        assert resumed.experiments["release"].status == ProfilingExperimentStatus.ARCHIVED
        assert resumed.experiments["release"].path == manager.archive_dir / "release.tar.gz"

    def test_a_record_lacking_an_entry_stops_the_manager_with_its_name(self, tmp_path):
        """Rather than with a bare KeyError from whatever reads the entry first."""
        manager = added(tmp_path)
        record_file = manager.work_dir / "release" / RECORD_FILENAME
        record = json.loads(record_file.read_text())
        del record["labels"]
        record_file.write_text(json.dumps(record))

        with pytest.raises(ValueError, match=rf"The record '{record_file}' cannot be read, since it lacks .*'labels'"):
            later(manager)

    @pytest.mark.parametrize("labels", [{"grid": (4, 4)}, {"where": Path("/some/input")}])
    def test_labels_the_record_could_not_give_back_are_refused(self, tmp_path, labels):
        """A tuple would come back as a list in a later session, and a path could not be written at all."""
        manager = MockProfilingManager([], work_dir=tmp_path)
        (tmp_path / "release").mkdir()

        with pytest.raises(ValueError, match="The labels of an experiment must be JSON values"):
            manager.add_experiment_from_directory("release", Path("release"), labels=labels)

        assert manager.experiments == {}, "nothing is held that a later manager would not find"
        assert not (tmp_path / "release" / RECORD_FILENAME).exists()
        assert not (tmp_path / STUDY_FILENAME).exists()

    def test_forgetting_an_experiment_removes_its_record_and_nothing_else(self, tmp_path):
        manager = added(tmp_path)

        manager.forget_experiment("release")

        assert not (manager.work_dir / "release" / RECORD_FILENAME).exists()
        assert (manager.work_dir / "release" / "config.yaml").exists(), "the experiment's own files are not touched"
        assert later(manager).experiments == {}

    def test_forgetting_on_a_study_that_cannot_be_written_holds_for_the_session(self, tmp_path, caplog):
        """As on a colleague's study: the experiment is forgotten here, and a later manager finds it again."""
        manager = added(tmp_path)

        with (
            mock.patch.object(Path, "unlink", side_effect=PermissionError("read-only")),
            caplog.at_level(logging.WARNING),
        ):
            manager.forget_experiment("release")

        assert "release" not in manager.experiments
        assert f"Could not update the working directory '{manager.work_dir}' (read-only)" in caplog.text
        assert "forgotten in this session only: a manager built later finds it again" in caplog.text
        assert list(later(manager).experiments) == ["release"]
        history = [entry["call"] for entry in manager._read_study()["history"]]
        assert history == ["add_experiment_from_directory", "forget_experiment"], "the history is written first"

    def test_forgetting_when_the_history_cannot_be_written_holds_for_the_session(self, tmp_path, caplog):
        """The history is written first, so that the record is still there for a later manager to find."""
        manager = added(tmp_path)

        with (
            mock.patch("access.profiling.manager._write_whole", side_effect=PermissionError("read-only")),
            caplog.at_level(logging.WARNING),
        ):
            manager.forget_experiment("release")

        assert "release" not in manager.experiments
        assert "(read-only), so experiment 'release' is forgotten in this session only" in caplog.text
        assert list(later(manager).experiments) == ["release"]

    def test_forgetting_raises_an_error_other_than_the_study_not_being_writable(self, tmp_path, caplog):
        """A full disk is to be fixed in a study that can be written, rather than worked around, and the experiment is
        still held."""
        manager = added(tmp_path)

        with (
            mock.patch("access.profiling.manager._write_whole", side_effect=OSError(errno.ENOSPC, "No space left")),
            pytest.raises(OSError, match="No space left"),
        ):
            manager.forget_experiment("release")

        assert list(manager.experiments) == ["release"]
        assert (manager.work_dir / "release" / RECORD_FILENAME).is_file()
        assert "session only" not in caplog.text

    def test_forgetting_an_experiment_added_for_the_session_only_says_a_later_manager_does_not_find_it(
        self, tmp_path, caplog
    ):
        """It has no record, so a later manager does not find it again, whatever writing the history did."""
        with mock.patch("access.profiling.manager._write_whole", side_effect=PermissionError("read-only")):
            manager = added(tmp_path)
            caplog.clear()
            with caplog.at_level(logging.WARNING):
                manager.forget_experiment("release")

        assert "release" not in manager.experiments
        assert "(read-only), so the history does not say that experiment 'release' was forgotten" in caplog.text
        assert "finds it again" not in caplog.text
        assert later(manager).experiments == {}

    def test_forgetting_over_an_archive_in_another_format_says_a_later_manager_does_not_find_it(self, tmp_path, caplog):
        """A manager refuses a study holding such an archive, so it finds the experiment in neither."""
        with mock.patch("access.profiling.manager._write_whole", side_effect=PermissionError("read-only")):
            manager = added(tmp_path)
            archive_in_another_format(manager.archive_dir)
            caplog.clear()
            with caplog.at_level(logging.WARNING):
                manager.forget_experiment("release")

        assert "release" not in manager.experiments
        assert "since it has neither a record nor an archive that can be read" in caplog.text

    def test_forgetting_an_archived_experiment_says_a_later_manager_finds_it_in_its_archive(self, tmp_path, caplog):
        """As where an experiment added for the session only was archived into an archive directory of one's own."""
        with mock.patch("access.profiling.manager._write_whole", side_effect=PermissionError("read-only")):
            manager = added(tmp_path)
            manager.archive_experiments()
            caplog.clear()
            with caplog.at_level(logging.WARNING):
                manager.forget_experiment("release")

        assert "forgotten in this session only: a manager built later finds it again" in caplog.text
        assert later(manager).experiments["release"].status == ProfilingExperimentStatus.ARCHIVED

    @pytest.mark.parametrize(
        "error", [PermissionError("read-only"), OSError(errno.EROFS, "Read-only file system")], ids=["denied", "erofs"]
    )
    def test_adding_on_a_study_that_cannot_be_written_holds_for_the_session(self, tmp_path, caplog, error):
        """As on a colleague's study: the experiment is added here, with a warning, and a later manager does not find
        it."""
        with (
            mock.patch("access.profiling.manager._write_whole", side_effect=error),
            caplog.at_level(logging.WARNING),
        ):
            manager = added(tmp_path)

        assert manager.experiments["release"].status == ProfilingExperimentStatus.DONE
        assert f"Could not update the working directory '{manager.work_dir}' ({error})" in caplog.text
        assert "added in this session only: a manager built later does not find it" in caplog.text
        assert "add it again in each session until you archive it" in caplog.text
        assert not (manager.work_dir / "release" / RECORD_FILENAME).exists()
        assert not (manager.work_dir / STUDY_FILENAME).exists()
        assert later(manager).experiments == {}

    def test_adding_when_the_history_cannot_be_written_leaves_no_record(self, tmp_path, caplog):
        """The history is written first, so that a later manager does not find the experiment, as the warning says."""
        with (
            mock.patch.object(ProfilingManager, "_write_study", side_effect=PermissionError("read-only")),
            caplog.at_level(logging.WARNING),
        ):
            manager = added(tmp_path)

        assert "(read-only), so experiment 'release' is added in this session only" in caplog.text
        assert not (manager.work_dir / "release" / RECORD_FILENAME).exists()
        assert later(manager).experiments == {}

    @pytest.mark.parametrize(
        ("method", "error"),
        [
            ("_write_study", OSError(errno.EDQUOT, "Quota exceeded")),
            ("_write_record", OSError(errno.EDQUOT, "Quota exceeded")),
            ("_read_study", ValueError("The study file cannot be read")),
        ],
        ids=["history", "record", "not-an-os-error"],
    )
    def test_adding_raises_an_error_other_than_the_study_not_being_writable(self, tmp_path, caplog, method, error):
        """An exceeded quota is to be fixed in a study that can be written, rather than worked around. The experiment
        is not held, whatever failed, so that it is added once the error is fixed, as a later manager finds it."""
        manager = MockProfilingManager([], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive")
        (manager.work_dir / "release").mkdir(parents=True)
        with (
            mock.patch.object(ProfilingManager, method, side_effect=error),
            pytest.raises(type(error), match=re.escape(str(error))),
        ):
            manager.add_experiment_from_directory("release", Path("release"))

        assert "session only" not in caplog.text
        assert manager.experiments == {}

        manager.add_experiment_from_directory("release", Path("release"))

        assert list(later(manager).experiments) == ["release"]

    def test_adding_over_a_record_says_a_later_manager_finds_what_was_recorded_before(self, tmp_path, caplog):
        """Where a record of the name is on disk, as another session wrote it since this manager was built, it is left
        as it was, and a later manager finds the experiment as it states it."""
        manager = MockProfilingManager([], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive")
        added(tmp_path, labels={"version": "1.0"})

        with (
            mock.patch("access.profiling.manager._write_whole", side_effect=PermissionError("read-only")),
            caplog.at_level(logging.WARNING),
        ):
            manager.add_experiment_from_directory("release", Path("release"), labels={"version": "2.0"})

        assert manager.experiments["release"].labels == {"version": "2.0"}
        assert "added in this session only: a manager built later finds it as it was recorded before" in caplog.text
        assert later(manager).experiments["release"].labels == {"version": "1.0"}

    def test_adding_over_an_archive_that_cannot_be_read_says_a_later_manager_does_not_find_it(self, tmp_path, caplog):
        """A manager skips an archive it cannot read when it is built, so it does not find the experiment there."""
        manager = MockProfilingManager([], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive")
        (manager.work_dir / "release").mkdir(parents=True)
        manager.archive_dir.mkdir()
        (manager.archive_dir / "release.tar.gz").write_text("not an archive")

        with (
            mock.patch("access.profiling.manager._write_whole", side_effect=PermissionError("read-only")),
            caplog.at_level(logging.WARNING),
        ):
            manager.add_experiment_from_directory("release", Path("release"))

        assert "added in this session only: a manager built later does not find it" in caplog.text
        assert later(manager).experiments == {}

    def test_adding_over_an_archive_in_another_format_says_a_later_manager_does_not_find_it(self, tmp_path, caplog):
        """A manager refuses a study holding such an archive, so it does not find the experiment there either. This
        one was built before the archive appeared, and holds the experiment for the session."""
        manager = MockProfilingManager([], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive")
        (manager.work_dir / "release").mkdir(parents=True)
        archive_in_another_format(manager.archive_dir)

        with (
            mock.patch("access.profiling.manager._write_whole", side_effect=PermissionError("read-only")),
            caplog.at_level(logging.WARNING),
        ):
            manager.add_experiment_from_directory("release", Path("release"))

        assert list(manager.experiments) == ["release"]
        assert "added in this session only: a manager built later does not find it" in caplog.text
        with pytest.raises(ValueError, match="states the format version 99"):
            later(manager)

    def test_adding_when_the_record_cannot_be_written_holds_for_the_session(self, tmp_path, caplog):
        """As where the directory of the record is a colleague's: the call is in the history all the same."""
        with (
            mock.patch.object(ProfilingManager, "_write_record", side_effect=PermissionError("read-only")),
            caplog.at_level(logging.WARNING),
        ):
            manager = added(tmp_path)

        assert list(manager.experiments) == ["release"]
        assert "added in this session only" in caplog.text
        assert [entry["call"] for entry in manager._read_study()["history"]] == ["add_experiment_from_directory"]

    def test_a_directory_that_held_only_the_record_goes_with_it(self, tmp_path):
        work_dir = tmp_path / "work"
        (work_dir / "runs" / "release-1.0").mkdir(parents=True)
        manager = MockProfilingManager([], work_dir=work_dir)
        manager.add_experiment_from_directory("release", Path("runs/release-1.0"))

        manager.forget_experiment("release")

        assert not (work_dir / "release").exists()
        assert (work_dir / "runs" / "release-1.0").is_dir()

    def test_deleting_experiments_removes_their_records(self, tmp_path):
        manager = added(tmp_path)

        manager.delete_experiments(experiments=["release"], dry_run=True)
        assert (manager.work_dir / "release" / RECORD_FILENAME).exists(), "a dry run changes nothing"

        manager.delete_experiments(experiments=["release"])
        assert not (manager.work_dir / "release" / RECORD_FILENAME).exists()
        assert later(manager).experiments == {}

    @pytest.mark.parametrize("dry_run", [False, True], ids=["deleting", "a dry run"])
    def test_an_archived_experiment_is_refused_and_nothing_is_deleted(self, tmp_path, dry_run):
        """Its archive is not deleted, and a later manager would find it again from there, so the call is refused
        before anything is deleted, the experiments that are not archived included."""
        manager = added(tmp_path)
        manager.archive_experiments()
        (manager.work_dir / "second").mkdir()
        manager.add_experiment_from_directory("second", Path("second"))

        with pytest.raises(ValueError, match=r"Experiments \['release'\] are archived, and delete_experiments does"):
            manager.delete_experiments(all_experiments=True, dry_run=dry_run)

        assert manager._deleted_experiments == []
        assert list(manager.experiments) == ["release", "second"]
        assert (manager.work_dir / "second" / RECORD_FILENAME).exists()
        assert [entry["call"] for entry in manager._read_study()["history"]] == ["add_experiment_from_directory"] * 2

    def test_an_archived_experiment_whose_archive_was_removed_is_deleted_by_a_new_manager(self, tmp_path):
        """As the message says to: the manager created again finds it from its record in the working directory."""
        manager = added(tmp_path)
        manager.archive_experiments()
        (manager.archive_dir / "release.tar.gz").unlink()

        resumed = later(manager)
        assert resumed.experiments["release"].status == ProfilingExperimentStatus.DONE
        resumed.delete_experiments(experiments=["release"])

        assert later(manager).experiments == {}

    def test_an_experiment_whose_record_cannot_be_removed_is_still_held(self, tmp_path):
        """The manager goes on holding what a later manager would find again."""
        manager = added(tmp_path)

        with (
            mock.patch.object(Path, "unlink", side_effect=PermissionError("read-only")),
            pytest.raises(PermissionError, match="read-only"),
        ):
            manager.delete_experiments(experiments=["release"])

        assert list(manager.experiments) == ["release"]


class TestWholeWrites:
    """A record or the study file is written whole or not at all, so that a write stopped part way leaves it intact."""

    def test_a_record_whose_write_fails_is_left_as_it_was(self, tmp_path):
        manager = added(tmp_path, labels={"version": "1.0"})
        record_file = manager.work_dir / "release" / RECORD_FILENAME
        before = record_file.read_text()
        manager.experiments["release"].labels = {"version": "2.0"}

        with (
            mock.patch.object(Path, "replace", side_effect=OSError("disk full")),
            pytest.raises(OSError, match="disk full"),
        ):
            manager._write_record("release")

        assert record_file.read_text() == before
        assert sorted(path.name for path in record_file.parent.iterdir()) == [RECORD_FILENAME, "config.yaml"]

    def test_a_study_file_whose_write_fails_is_left_as_it_was(self, tmp_path):
        manager = added(tmp_path)
        study_file = manager.work_dir / STUDY_FILENAME
        before = study_file.read_text()

        with (
            mock.patch("access.profiling.manager.os.fsync", side_effect=OSError("disk full")),
            pytest.raises(OSError, match="disk full"),
        ):
            manager._write_study({**manager._read_study(), "last_number": 7})

        assert study_file.read_text() == before
        assert not list(manager.work_dir.glob(".*.tmp"))

    def test_what_is_written_replaces_the_file_whole(self, tmp_path):
        manager = added(tmp_path)

        manager._write_study({**manager._read_study(), "last_number": 7})

        assert manager._read_study()["last_number"] == 7
        assert not list(manager.work_dir.glob(".*.tmp"))


class TestArchivedRecords:
    """The record an archive carries, and what a manager built later takes from it."""

    def test_an_archive_replaces_the_experiment_of_the_working_directory(self, tmp_path):
        manager = added(tmp_path, labels={"version": "1.0"})
        manager.archive_experiments()

        experiment = later(manager).experiments["release"]

        assert experiment.status == ProfilingExperimentStatus.ARCHIVED
        assert experiment.path == manager.archive_dir / "release.tar.gz"
        assert experiment.labels == {"version": "1.0"}

    def test_the_count_is_kept_so_the_archive_is_not_extracted_for_it(self, tmp_path):
        manager = added(tmp_path)
        manager.archive_experiments()
        found = later(manager)

        assert found._ncpus("release") == 4
        assert found._parse_ncpus_calls == [], "the record states it"

    @pytest.mark.parametrize(
        "error", [FileNotFoundError("config.yaml"), ValueError("NPROC is not set"), GrammarError("unexpected")]
    )
    def test_a_count_that_cannot_be_read_stops_nothing(self, tmp_path, caplog, error):
        """The other experiments are archived, the study file is copied, and the record leaves the count null. Payu's
        parse_ncpus raises the first without a config.yaml, Cylc's the second for a variable it cannot find, and the
        Rose parser an error of its own for a line it cannot read."""
        manager = added(tmp_path)
        (manager.work_dir / "second").mkdir()
        manager.add_experiment_from_directory("second", Path("second"))

        def parse_ncpus(path, run_path=None):
            if path.name == "release":
                raise error
            return 8

        with mock.patch.object(manager, "parse_ncpus", side_effect=parse_ncpus), caplog.at_level(logging.WARNING):
            manager.archive_experiments()

        assert f"The number of CPUs of experiment 'release' could not be read ({error})" in caplog.text
        found = later(manager)
        assert found.experiments["release"].status == ProfilingExperimentStatus.ARCHIVED
        assert found.experiments["release"].ncpus is None
        assert found.experiments["second"].ncpus == 8
        assert (manager.archive_dir / STUDY_FILENAME).is_file()

    def test_the_record_in_the_working_directory_is_left_as_it_was(self, tmp_path):
        """The count belongs to the archive, where nothing can change it any more."""
        manager = added(tmp_path)
        manager.archive_experiments()

        assert json.loads((manager.work_dir / "release" / RECORD_FILENAME).read_text())["ncpus"] is None


class TestStudyFile:
    """What is true of the whole study: the calls that made it, and the highest number given."""

    def test_a_study_with_no_file_starts_empty(self, tmp_path):
        assert MockProfilingManager([], work_dir=tmp_path)._read_study() == {
            "version": 1,
            "last_number": 0,
            "history": [],
        }

    def test_a_study_file_in_another_format_is_refused_with_its_name(self, tmp_path):
        """Before a number is read out of it, so that no experiment is numbered from a file that cannot be read."""
        manager = added(tmp_path)
        study_file = manager.work_dir / STUDY_FILENAME
        study_file.write_text(json.dumps({"version": 2, "last": 3}))

        with pytest.raises(ValueError, match=rf"The study file '{study_file}' states the format version 2"):
            manager._last_number()

    def test_the_format_the_study_file_is_held_to_is_its_own(self, tmp_path):
        """The records stay in theirs. The study file is read when a manager is built, to check its application."""
        manager = added(tmp_path)

        with (
            mock.patch("access.profiling.manager.STUDY_VERSION", 2),
            pytest.raises(ValueError, match="The study file .* states the format version 1, and .* reads version 2"),
        ):
            later(manager)

    def test_a_study_file_lacking_an_entry_is_refused_with_its_name(self, tmp_path):
        manager = added(tmp_path)
        study_file = manager.work_dir / STUDY_FILENAME
        study_file.write_text(json.dumps({"version": 1, "history": []}))

        with pytest.raises(ValueError, match=rf"The study file '{study_file}' cannot be read, since it lacks .*'last_"):
            manager._last_number()

    def test_a_study_of_another_application_is_refused(self, tmp_path):
        """Its layouts could be keyed as this application's without error, and its runs read as this one's."""
        manager = added(tmp_path)
        study_file = manager.work_dir / STUDY_FILENAME
        study = json.loads(study_file.read_text())
        study["history"][0]["application"] = {"class": "OtherApplication", "name": "other"}
        study_file.write_text(json.dumps(study))

        message = (
            rf"The study of the working directory '{manager.work_dir}' and the archive directory "
            rf"'{manager.archive_dir}' was made with OtherApplication 'other', as its study file records, but this "
            r"manager's application is MockApplication 'mock'\. A study has one application"
        )
        with pytest.raises(ValueError, match=message):
            later(manager)

    def test_each_other_application_is_named_once(self, tmp_path):
        manager = added(tmp_path)
        study_file = manager.work_dir / STUDY_FILENAME
        study = json.loads(study_file.read_text())
        entry = study["history"][0]
        others = [{"class": "MockApplication", "name": "renamed"}, {"class": "Other", "name": "mock"}]
        study["history"] = [
            {**entry, "application": application} for application in [*others, *others, entry["application"]]
        ]
        study_file.write_text(json.dumps(study))

        with pytest.raises(ValueError, match=r"made with MockApplication 'renamed' and Other 'mock', as its study"):
            later(manager)

    def test_the_study_file_of_the_archive_directory_names_the_application_too(self, tmp_path):
        """A study whose working directory is gone is checked against the copy beside its archives."""
        manager = added(tmp_path)
        manager.archive_experiments()
        shutil.rmtree(manager.work_dir)
        study_file = manager.archive_dir / STUDY_FILENAME
        study = json.loads(study_file.read_text())
        study["history"][0]["application"]["name"] = "other"
        study_file.write_text(json.dumps(study))

        with pytest.raises(ValueError, match="was made with MockApplication 'other'"):
            later(manager)

    def test_the_study_file_of_the_archive_directory_is_held_to_the_same(self, tmp_path):
        manager = added(tmp_path)
        manager.archive_experiments()
        (manager.work_dir / STUDY_FILENAME).unlink()
        archived = manager.archive_dir / STUDY_FILENAME
        archived.write_text(json.dumps({**json.loads(archived.read_text()), "version": 2}))

        with pytest.raises(ValueError, match=rf"The study file '{archived}' states the format version 2"):
            manager._read_study()

    def test_each_call_is_written_into_the_history(self, tmp_path):
        manager = added(tmp_path)
        manager.forget_experiment("release")
        added(tmp_path / "again").delete_experiments(experiments=["release"])

        history = json.loads((manager.work_dir / STUDY_FILENAME).read_text())["history"]
        again = json.loads((tmp_path / "again" / "work" / STUDY_FILENAME).read_text())["history"]

        assert [entry["call"] for entry in history] == ["add_experiment_from_directory", "forget_experiment"]
        assert [entry["call"] for entry in again] == ["add_experiment_from_directory", "delete_experiments"]
        assert all(entry["experiments"] == ["release"] for entry in history + again)
        # A call that neither generated nor added experiments says nothing of a control or of the engine.
        assert [(entry["control"], entry["engine"]) for entry in (history[1], again[1])] == [(None, {})] * 2

    def test_an_entry_says_what_made_the_call(self, tmp_path):
        manager = added(tmp_path)

        (entry,) = manager._read_study()["history"]

        assert datetime.fromisoformat(entry.pop("when")).utcoffset().total_seconds() == 0, "in UTC"
        assert entry == {
            "call": "add_experiment_from_directory",
            "access_profiling_version": _installed_version("access-profiling"),
            "manager": "MockProfilingManager",
            "application": {"class": "MockApplication", "name": "mock"},
            # An added experiment was not made from this manager's control, so nothing is said of one.
            "control": None,
            "engine": {},
            "experiments": ["release"],
        }

    def test_a_dry_run_and_a_name_not_held_write_nothing(self, tmp_path):
        manager = added(tmp_path)

        manager.delete_experiments(experiments=["release"], dry_run=True)
        manager.forget_experiment("not-held")

        assert len(manager._read_study()["history"]) == 1

    def test_the_version_is_unknown_where_the_package_is_not_installed(self, tmp_path):
        with mock.patch("access.profiling.versions.version", side_effect=PackageNotFoundError):
            manager = added(tmp_path)

        (entry,) = manager._read_study()["history"]
        assert entry["access_profiling_version"] == "unknown"

    def test_archiving_copies_it_beside_the_archives(self, tmp_path):
        manager = added(tmp_path)
        manager.archive_experiments()

        assert (manager.archive_dir / STUDY_FILENAME).read_text() == (manager.work_dir / STUDY_FILENAME).read_text()

    def test_a_copy_whose_write_fails_leaves_the_one_before_as_it_was(self, tmp_path):
        """The copy is written whole, as the study file is, since the study is read from it once the working directory
        is gone."""
        manager = added(tmp_path)
        manager.archive_experiments()
        copy = manager.archive_dir / STUDY_FILENAME
        before = copy.read_text()
        manager.forget_experiment("release")

        with (
            mock.patch.object(Path, "replace", side_effect=OSError(errno.ENOSPC, "No space left on device")),
            pytest.raises(OSError, match="No space left on device"),
        ):
            manager.archive_experiments()

        assert copy.read_text() == before
        assert not list(manager.archive_dir.glob(".*.tmp"))

    def test_it_is_read_from_the_archive_directory_once_the_working_directory_is_gone(self, tmp_path):
        manager = added(tmp_path)
        manager.archive_experiments()
        shutil.rmtree(manager.work_dir)

        study = later(manager)._read_study()

        assert [entry["call"] for entry in study["history"]] == ["add_experiment_from_directory"]

    def test_a_study_never_written_has_nothing_to_copy(self, tmp_path):
        """As one whose experiments were all put into the manager by hand."""
        path = tmp_path / "work" / "expt"
        path.mkdir(parents=True)
        manager = MockProfilingManager([path], ncpus=[4], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive")

        manager.archive_experiments()

        assert (tmp_path / "archive" / "expt.tar.gz").is_file()
        assert not (tmp_path / "archive" / STUDY_FILENAME).exists()


class TestOneStudyPerArchiveDirectory:
    """Every study numbers its experiments from exp-0001, and an archive replaces the experiment of the working
    directory with its name. Archiving copies the study file of the working directory into the archive directory, so
    an archive directory whose history the working directory's does not begin with is refused: one that another study
    archived into, and one that the study archived into from another working directory since."""

    @staticmethod
    def made_on(day):
        """Makes the calls of a study on the given day, as two studies that are not one are made at different times."""
        clock = mock.Mock(wraps=datetime)
        clock.now.return_value = datetime(2026, 1, day, tzinfo=UTC)
        return mock.patch("access.profiling.manager.datetime", clock)

    def test_a_manager_of_another_study_is_refused(self, tmp_path):
        """Rather than taking the first study's run for the second's experiment of the same name."""
        with self.made_on(1):
            first = added(tmp_path / "first")
        with self.made_on(2):
            second = added(tmp_path / "second")
        first.archive_experiments()

        with pytest.raises(ValueError, match="holds the archives of another study than that of the working directory"):
            MockProfilingManager([], work_dir=second.work_dir, archive_dir=first.archive_dir)

    def test_archiving_into_it_is_refused(self, tmp_path):
        """As where the other study archived only once this manager was built: with overwrite=True, the archives of
        that study would be replaced."""
        with self.made_on(1):
            first = added(tmp_path / "first")
        with self.made_on(2):
            second = added(tmp_path / "second")
        sharing = MockProfilingManager([], work_dir=second.work_dir, archive_dir=first.archive_dir)
        sharing._mock_ncpus = {"release": 4}
        first.archive_experiments()
        archive = first.archive_dir / "release.tar.gz"
        before = archive.read_bytes()

        with pytest.raises(ValueError, match="holds the archives of another study"):
            sharing.archive_experiments(overwrite=True)

        assert archive.read_bytes() == before
        assert later(first).experiments["release"].status == ProfilingExperimentStatus.ARCHIVED

    def test_a_study_with_a_longer_history_is_refused_too(self, tmp_path):
        """Two studies are told apart by what their histories record, not by how long they are."""
        with self.made_on(1):
            first = added(tmp_path / "first")
        with self.made_on(2):
            second = added(tmp_path / "second")
            second.forget_experiment("release")
        first.archive_experiments()

        with pytest.raises(ValueError, match="holds the archives of another study"):
            MockProfilingManager([], work_dir=second.work_dir, archive_dir=first.archive_dir)

    def test_a_study_whose_first_generation_failed_is_refused(self, tmp_path):
        """Its study file records no call, since the numbers are written before the engine is called and the call
        only once it has succeeded. It is still another study: a working directory that takes a study up starts from
        the history of the archive directory."""
        second = choosing(tmp_path / "second")
        with (
            mock.patch.object(MockProfilingManager, "_create_experiments", side_effect=RuntimeError("engine")),
            pytest.raises(RuntimeError, match="engine"),
        ):
            second.generate(second.plan_experiments([ConfigurationChoice(CARTESIAN)]))
        first = added(tmp_path / "first")
        first.archive_experiments()

        with pytest.raises(ValueError, match="holds the archives of another study"):
            MockProfilingManager([], work_dir=second.work_dir, archive_dir=first.archive_dir)

    def test_a_working_directory_left_by_a_study_taken_up_elsewhere_is_refused(self, tmp_path):
        """A manager with a new working directory takes the study up from its archive directory. Once that study has
        archived there, the working directory it left behind is refused, by a manager built before as by one built
        after: archiving from it would put its shorter history over the archive directory's."""
        first = added(tmp_path / "first")
        first.archive_experiments()
        (tmp_path / "second" / "work" / "next").mkdir(parents=True)
        second = MockProfilingManager([], work_dir=tmp_path / "second" / "work", archive_dir=first.archive_dir)
        second._mock_ncpus = {"next": 4}
        second.add_experiment_from_directory("next", Path("next"))
        second.archive_experiments()
        study = (first.archive_dir / STUDY_FILENAME).read_text()

        with pytest.raises(ValueError, match="records only the beginning of the history"):
            first.archive_experiments()
        with pytest.raises(ValueError, match="records only the beginning of the history"):
            later(first)

        assert (first.archive_dir / STUDY_FILENAME).read_text() == study

    def test_a_working_directory_whose_study_file_is_an_earlier_copy_is_refused(self, tmp_path):
        """The trade-off of telling a study by the history its working directory begins with: a study file restored
        from an earlier copy cannot be told from that of a working directory left behind, so it is refused as well.
        Copying the study file of the archive directory into the working directory, as the error says, takes the
        study up again."""
        manager = added(tmp_path)
        before = (manager.work_dir / STUDY_FILENAME).read_text()
        manager.forget_experiment("release")
        manager.archive_experiments()
        (manager.work_dir / STUDY_FILENAME).write_text(before)

        with pytest.raises(ValueError, match="copy the study file of the archive directory into it"):
            later(manager)

        shutil.copy(manager.archive_dir / STUDY_FILENAME, manager.work_dir / STUDY_FILENAME)
        later(manager).archive_experiments()

    def test_one_study_is_not_refused(self, tmp_path):
        """Where its working directory records calls made since it archived."""
        manager = added(tmp_path)
        manager.archive_experiments()
        manager.forget_experiment("release")

        later(manager).archive_experiments()


CARTESIAN = {"ice_in": {"domain_nml": {"distribution_type": "'cartesian'"}}}
ROUNDROBIN = {"ice_in": {"domain_nml": {"distribution_type": "'roundrobin'"}}}


def choosing(tmp_path):
    """A manager with a control and a working directory of its own, ready to generate experiments."""

    manager = MockProfilingManager([], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive")
    manager.control = GitControlSource("https://example.com/repo", "commit")
    return manager


class TestPlanExperiments:
    """One experiment for each configuration choice, recognised afterwards by what the choice states.

    The choices here have no layout, so the application, which raises when it is asked anything, is never
    consulted. Choices with a layout are tested with the Payu manager, whose mock application has layouts.
    """

    def test_each_choice_becomes_an_experiment_numbered_in_order(self, tmp_path):
        manager = choosing(tmp_path)

        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN), ConfigurationChoice(ROUNDROBIN)]))

        (plans,) = manager._created_plans
        assert [plan.name for plan in plans] == ["exp-0001", "exp-0002"]
        assert list(manager.experiments) == ["exp-0001", "exp-0002"]
        assert all(experiment.status == ProfilingExperimentStatus.NEW for experiment in manager.experiments.values())

    def test_a_choice_without_a_layout_changes_what_it_states_and_nothing_else(self, tmp_path):
        manager = choosing(tmp_path)

        manager.generate(manager.plan_experiments([ConfigurationChoice(ROUNDROBIN)]))

        ((plan,),) = manager._created_plans
        assert plan.changes == ROUNDROBIN
        assert plan.layout is None
        # The walltime is one of the changes where the study wants one, not something the plan states.
        assert plan.walltime_hours is None
        assert not plan.regenerating

    def test_the_record_keeps_the_changes_and_the_labels(self, tmp_path):
        manager = choosing(tmp_path)

        manager.generate(
            manager.plan_experiments([ConfigurationChoice(ROUNDROBIN, labels={"distribution": "roundrobin"})])
        )

        record = json.loads((manager.work_dir / "exp-0001" / RECORD_FILENAME).read_text())
        assert record["changes"] == ROUNDROBIN
        assert record["labels"] == {"distribution": "roundrobin"}
        assert record["layout"] is None
        assert manager.experiments["exp-0001"].labels == {"distribution": "roundrobin"}

    def test_the_changes_and_the_labels_of_an_experiment_are_its_own(self, tmp_path):
        """Changing a choice in place after generation reaches neither the experiment nor what identifies it.

        The experiment's are what later calls are compared with, and what its archive's record is written from.
        """
        manager = choosing(tmp_path)
        choice = ConfigurationChoice({"config.yaml": {"walltime": "2:00:00"}}, labels={"grid": [12, 16]})
        manager.generate(manager.plan_experiments([choice]))

        choice.changes["config.yaml"]["walltime"] = "4:00:00"
        choice.labels["grid"].append(1)

        experiment = manager.experiments["exp-0001"]
        assert experiment.changes == {"config.yaml": {"walltime": "2:00:00"}}
        assert experiment.labels == {"grid": [12, 16]}
        manager.generate(manager.plan_experiments([choice]))
        assert list(manager.experiments) == ["exp-0001", "exp-0002"], "four hours is another configuration"

    def test_a_plan_does_not_share_the_dictionaries_of_its_choice(self, tmp_path):
        """Changing a plan in place, between planning and generating, leaves the choice as it was."""
        manager = choosing(tmp_path)
        choice = ConfigurationChoice({"config.yaml": {"walltime": "2:00:00"}}, labels={"grid": [12, 16]})
        (plan,) = manager.plan_experiments([choice]).experiments

        plan.changes["config.yaml"]["walltime"] = "4:00:00"
        plan.labels["grid"].append(1)

        assert choice.changes == {"config.yaml": {"walltime": "2:00:00"}}
        assert choice.labels == {"grid": [12, 16]}

    def test_an_experiment_does_not_share_the_dictionaries_of_the_plan_it_was_created_from(self, tmp_path):
        """The engine is handed the numbered plans and may keep them, so the experiment takes copies of its own."""
        manager = choosing(tmp_path)
        choice = ConfigurationChoice({"config.yaml": {"walltime": "2:00:00"}}, labels={"grid": [12, 16]})
        manager.generate(manager.plan_experiments([choice]))

        ((created,),) = manager._created_plans
        created.stated_changes["config.yaml"]["walltime"] = "4:00:00"
        created.labels["grid"].append(1)

        experiment = manager.experiments["exp-0001"]
        assert experiment.changes == {"config.yaml": {"walltime": "2:00:00"}}
        assert experiment.labels == {"grid": [12, 16]}

    def test_a_choice_the_study_has_is_skipped(self, tmp_path, caplog):
        manager = choosing(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        with caplog.at_level(logging.INFO):
            manager.generate(
                manager.plan_experiments([ConfigurationChoice(CARTESIAN), ConfigurationChoice(ROUNDROBIN)])
            )

        assert "Experiment exp-0001 already exists for this configuration choice. Skipping addition." in caplog.text
        assert [[plan.name for plan in plans] for plans in manager._created_plans] == [["exp-0001"], ["exp-0002"]]
        assert manager._created_plans[1][0].changes == ROUNDROBIN

    def test_nothing_new_generates_nothing(self, tmp_path, caplog):
        manager = choosing(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        assert "No new experiments to generate. Will skip generation." in caplog.text
        assert len(manager._created_plans) == 1
        assert len(manager._read_study()["history"]) == 1

    def test_a_later_manager_recognises_the_choice_from_the_record(self, tmp_path):
        manager = choosing(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        resumed = later(manager)
        resumed.control = manager.control
        resumed.generate(resumed.plan_experiments([ConfigurationChoice(CARTESIAN), ConfigurationChoice(ROUNDROBIN)]))

        ((plan,),) = resumed._created_plans
        assert (plan.name, plan.changes) == ("exp-0002", ROUNDROBIN)

    def test_changes_are_the_same_whatever_the_order_of_their_keys(self, tmp_path):
        """Both when planning, and when generating a plan made before the experiment was created.

        Neither order is sorted, so that the changes held, those planned and those generated each need their keys
        sorted to be found alike.
        """
        manager = choosing(tmp_path)
        reordered = ConfigurationChoice({"a": {"y": 2, "x": 1}, "b": {"z": 3}})
        earlier = manager.plan_experiments([reordered])
        manager.generate(manager.plan_experiments([ConfigurationChoice({"b": {"z": 3}, "a": {"y": 2, "x": 1}})]))

        assert manager.plan_experiments([reordered]).held == ("exp-0001",)
        assert manager.generate(earlier)["outcome"].to_dict() == {"exp-0001": "skipped: already in the study"}
        assert list(manager.experiments) == ["exp-0001"]

    def test_the_same_choice_twice_in_one_call_is_refused(self, tmp_path):
        manager = choosing(tmp_path)

        with pytest.raises(ValueError, match="Two of the configuration choices are the same configuration"):
            manager.generate(
                manager.plan_experiments(
                    [
                        ConfigurationChoice(CARTESIAN, labels={"attempt": 1}),
                        ConfigurationChoice(CARTESIAN, labels={"attempt": 2}),
                    ]
                )
            )

        assert manager._created_plans == [] and manager.experiments == {}
        assert not (manager.work_dir / STUDY_FILENAME).exists(), "so no number was taken"

    def test_it_is_refused_even_where_the_study_already_has_the_experiment(self, tmp_path):
        manager = choosing(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        with pytest.raises(ValueError, match="Two of the configuration choices are the same configuration"):
            manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN), ConfigurationChoice(CARTESIAN)]))

    def test_a_held_experiment_keeps_its_labels(self, tmp_path, caplog):
        manager = choosing(tmp_path)
        manager.generate(
            manager.plan_experiments([ConfigurationChoice(CARTESIAN, labels={"distribution": "cartesian"})])
        )

        manager.generate(
            manager.plan_experiments([ConfigurationChoice(CARTESIAN, labels={"distribution": "the default"})])
        )

        assert manager.experiments["exp-0001"].labels == {"distribution": "cartesian"}
        assert (
            "Experiment exp-0001 keeps the labels it has, {'distribution': 'cartesian'}, and not those of the "
            "configuration choice it was found for, {'distribution': 'the default'}." in caplog.text
        )

    def test_the_same_labels_again_say_nothing(self, tmp_path, caplog):
        manager = choosing(tmp_path)
        manager.generate(
            manager.plan_experiments([ConfigurationChoice(CARTESIAN, labels={"distribution": "cartesian"})])
        )

        manager.generate(
            manager.plan_experiments([ConfigurationChoice(CARTESIAN, labels={"distribution": "cartesian"})])
        )

        assert "keeps the labels" not in caplog.text

    def test_an_added_experiment_is_not_taken_for_a_choice(self, tmp_path):
        """What an added experiment changes is unknown, so it is not the control with nothing changed."""
        manager = added(tmp_path)
        manager.control = GitControlSource("https://example.com/repo", "commit")

        manager.generate(manager.plan_experiments([ConfigurationChoice()]))

        assert list(manager.experiments) == ["release", "exp-0001"]
        assert manager.experiments["exp-0001"].changes == {}

    def test_the_history_says_which_method_was_called(self, tmp_path):
        manager = MockProfilingManager(
            [], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive", control_options={"q": {"queue": "x"}}
        )
        manager.control = GitControlSource("https://example.com/repo", "commit")

        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        (entry,) = manager._read_study()["history"]
        assert entry["call"] == "generate(plan_experiments)"
        assert entry["control"] == manager.control.provenance()
        assert entry["engine"] == {"control_options": {"q": {"queue": "x"}}}
        assert entry["experiments"] == ["exp-0001"]
        assert manager._read_study()["last_number"] == 1

    def test_it_is_refused_without_a_control(self, tmp_path):
        manager = MockProfilingManager([], work_dir=tmp_path / "work", archive_dir=tmp_path / "archive")

        with pytest.raises(ValueError, match="Cannot generate experiments without a control"):
            manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        assert manager._created_plans == []

    def test_a_failed_generation_registers_nothing_and_keeps_its_numbers(self, tmp_path, caplog):
        manager = choosing(tmp_path)

        with (
            mock.patch.object(MockProfilingManager, "_create_experiments", side_effect=RuntimeError("engine")),
            pytest.raises(RuntimeError, match="engine"),
        ):
            manager.generate(
                manager.plan_experiments([ConfigurationChoice(CARTESIAN), ConfigurationChoice(ROUNDROBIN)])
            )

        assert manager.experiments == {}
        assert "none of ['exp-0001', 'exp-0002'] were added to this manager" in caplog.text
        assert not (manager.work_dir / "exp-0001").exists()

        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))
        assert list(manager.experiments) == ["exp-0003"]

    def test_what_the_engine_refuses_beforehand_takes_no_number(self, tmp_path, caplog):
        """Nothing is written before the engine has had its say, so the corrected call starts where this one did."""
        manager = choosing(tmp_path)

        with (
            mock.patch.object(MockProfilingManager, "_refuse_plans", side_effect=ValueError("refused")) as refuse,
            pytest.raises(ValueError, match="refused"),
        ):
            manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        (plans,) = refuse.call_args.args
        assert [plan.name for plan in plans] == ["exp-0001"], "it is asked about what is about to be created"
        assert manager._created_plans == [], "the engine is not asked to create what it refused"
        assert not (manager.work_dir / STUDY_FILENAME).exists()
        assert "were added to this manager" not in caplog.text, "nothing may exist that was never started"

        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))
        assert list(manager.experiments) == ["exp-0001"]

    def test_the_engine_is_not_asked_about_nothing(self, tmp_path):
        """A call that has nothing left to create is not refused for what creating would have needed."""
        manager = choosing(tmp_path)
        manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        with mock.patch.object(MockProfilingManager, "_refuse_plans", side_effect=ValueError("refused")) as refuse:
            manager.generate(manager.plan_experiments([ConfigurationChoice(CARTESIAN)]))

        refuse.assert_not_called()
