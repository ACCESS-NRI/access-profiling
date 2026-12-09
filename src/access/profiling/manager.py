# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""The part of a profiling study that is the same whichever workflow engine runs it.

`ProfilingManager` decides which experiments a study is made of, follows the status they reach, archives them,
and parses their profiling data into results, which `access.profiling.results` selects, tabulates and plots. What
depends on the engine - creating, running and deleting experiments, and reading what the engine and the scheduler
recorded - is left to a subclass for each engine, `PayuManager` or `CylcRoseManager`.

The experiments a manager generates are numbered, `exp-0001` onwards, and a name says nothing about its experiment:
an experiment can also be added under any other name, so nothing is ever read out of one. What an experiment is, is
written in its record, a file in its directory (see `access.profiling.experiment`). What is true of the whole study
is written in the study file, `STUDY_FILENAME` in the working directory: the highest number given so far, and one
entry for each call that created, added, deleted or forgot experiments. A manager stores nothing else, and never a
status. Each of the two files states the version of its own format, and a file of another version is refused when it
is read. Both are written whole, to a temporary file that then replaces them, so that a session stopped part way
through a write leaves the file as it was.
"""

import copy
import dataclasses
import errno
import itertools
import json
import logging
import math
import os
import re
import tarfile
from abc import ABC, abstractmethod
from collections.abc import Callable, Collection, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Generic, TypeVar

import pandas as pd
import xarray as xr
from access.config import ComponentLayout, ParallelComponent, RootAllocation, iter_layouts

from access.profiling.application import Application
from access.profiling.control import ControlSource
from access.profiling.experiment import (
    RECORD_FILENAME,
    RESERVED_LABELS,
    ConfigurationChoice,
    ExperimentPlan,
    ProfilingExperiment,
    ProfilingExperimentStatus,
    ProfilingLog,
    StudyPlan,
    read_archived_record,
    read_record,
    read_versioned,
)
from access.profiling.results import ParsedExperiment, ProfilingResults
from access.profiling.versions import _DISTRIBUTION, _installed_version

logger = logging.getLogger(__name__)

AppT = TypeVar("AppT", bound=Application)
"""The kind of application a manager profiles.

A manager is written once per workflow engine, and each engine drives a particular kind of application - Payu
drives a PayuConfiguration, a Cylc Rose suite a RoseSuiteConfiguration - so the engine knows the concrete type
and should not have to rediscover it.
"""

STUDY_FILENAME: str = "access-profiling-study.json"
"""The name of the study file, in the working directory and, once experiments are archived, in the archive directory."""

STUDY_VERSION: int = 1
"""The version of the format of the study file, which the file states."""

_STUDY_KEYS = ("version", "last_number", "history")

# What a table says of the layout of an experiment planned or generated without one, as from a configuration choice
# that states none.
_CONTROL_LAYOUT = "keeps the layout of the control"

# The names given to generated experiments. Kept apart from the names experiments are added under, so that a
# number is only ever one this manager gave.
_NUMBERED_NAME = re.compile(r"exp-(\d+)")


def _write_whole(path: Path, text: str) -> None:
    """Writes a file whole or not at all.

    The text goes to a temporary file beside the target, which then replaces it in one step. A write that stops part
    way, because the disk is full or the session is killed, therefore leaves the file as it was, rather than cut
    short. A record cut short would stop the study being opened, and a study file cut short would stop every call
    that numbers or logs experiments.

    Args:
        path (Path): The file to write.
        text (str): What it is to hold.
    """
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _cannot_write(error: OSError) -> bool:
    """Returns whether an error says that the study cannot be written at all, as a colleague's may not be.

    Only then do the calls that add and forget experiments go on for the session only. Any other error, such as a full
    disk or an exceeded quota, is one to fix in a study that can be written, and is raised.

    Args:
        error (OSError): What a write to the study raised.

    Returns:
        bool: True for a permission denied and for a read-only file system.
    """
    return isinstance(error, PermissionError) or error.errno == errno.EROFS


def _merge_changes(
    layout_changes: dict,
    stated: dict,
    above: tuple[str, ...] = (),
    sources: tuple[str, str] = ("the layout", "the configuration choice"),
) -> dict:
    """Returns the changes that realise a layout with the changes a configuration choice states merged over them.

    Mappings are merged key by key, and where the two disagree the choice wins, being what the study asked for.
    Two lists are refused instead: the workflow engine merges a list into the control's position by position, by
    rules of its own that are not reproduced here, so there is no saying what merging two of them would come to.
    The control options of a study are merged over the control changes of its application in the same way.

    Args:
        layout_changes (dict): The changes realising the layout, keyed by file. Left as they are.
        stated (dict): The changes the choice states, keyed by file. Left as they are.
        above (tuple[str, ...]): The keys leading to these mappings, for the message.
        sources (tuple[str, str]): What the two sets of changes are, for the message.

    Returns:
        dict: The merged changes.

    Raises:
        ValueError: If both give a list for the same key.
    """
    merged = dict(layout_changes)
    for key, value in stated.items():
        ours = merged.get(key)
        if isinstance(ours, dict) and isinstance(value, dict):
            merged[key] = _merge_changes(ours, value, (*above, key), sources)
        elif isinstance(ours, list) and isinstance(value, list):
            raise ValueError(
                f"Both {sources[0]} and {sources[1]} give a list for {' > '.join((*above, key))}, and two lists "
                f"cannot be merged here. Leave the list out of {sources[1]}, and if every experiment needs the change, "
                "make it in the control instead."
            )
        else:
            merged[key] = value
    return merged


def _with_labels(row: dict, labels: Mapping, columns: Collection[str] = ()) -> dict:
    """Returns a row of a table with the labels as columns of their own, beside those of the table.

    A label named as a column of the table, such as `status` or `layout`, is shown as "<key> (label)", so that neither
    replaces the other. So is a label named so already, such as `status (label)`, which would otherwise replace the
    label `status`, or be replaced by it. A label `ncpus (label)` keeps its name, as does any label named
    `<key> (label)` for a key of `RESERVED_LABELS`, since no label can be named `ncpus` to take its column, and it is
    the name an older record's label `ncpus` is read under. Whether a label is renamed depends on its key alone, so
    that it is put under the same column in every row whatever the other labels of the row are.

    Args:
        row (dict): The columns of the table, for one row.
        labels (Mapping): The labels of the experiment of the row.
        columns (Collection[str]): The columns of the table that this row may not have, such as those only some rows
            fill in, so that a label is put under the same column in every row. Empty by default.

    Returns:
        dict: The row, with the labels.
    """
    taken = {*row, *columns}

    def shown(key: str) -> str:
        column = key
        while column.endswith(" (label)") and column.removesuffix(" (label)") not in RESERVED_LABELS:
            column = column.removesuffix(" (label)")
        return f"{key} (label)" if column in taken else key

    return row | {shown(key): value for key, value in labels.items()}


def _frame(rows: list[dict], columns: list[str], integers: Collection[str] = ()) -> pd.DataFrame:
    """Returns a table for a notebook to show, in which a value that a row lacks is neither NaN nor None.

    A row lacks a label that only some experiments have, a number of CPUs that is not known yet, or the column of the
    experiment a plan regenerates. pandas would show the value as NaN and turn the integers of its column into floats,
    and an empty string beside numbers would make the column one of objects, which raises when it is sorted or compared.
    A column of numbers or of booleans therefore takes the nullable type of pandas, `Int64`, `Float64` or `boolean`,
    whose missing value `<NA>` sorts last and is left out of comparisons and sums. Any other column, of text such as a
    layout, holds an empty string where a row has no value, and selecting rows by a value works in both. A column of
    numbers that neither nullable type holds exactly, such as a label with an integer outside `-(2**63)` to
    `2**63 - 1`, or beyond `2**53` either way beside a float, which `Float64` would round, is one of objects, which
    keeps the numbers as they are. It holds `<NA>` where a row has no value, so that it still sorts and compares.

    Args:
        rows (list[dict]): The rows, keyed by column.
        columns (list[str]): The columns of a table without rows.
        integers (Collection[str]): The columns that hold integers even where no row has a value yet, such as the CPUs
            of jobs that have not run.

    Returns:
        pd.DataFrame: The table, with its columns in the order they first appear in the rows.
    """
    names = list(dict.fromkeys(name for row in rows for name in row)) if rows else columns
    return pd.DataFrame({name: _column([row.get(name) for row in rows], name in integers) for name in names})


def _column(values: list, integers: bool) -> pd.Series:
    """Returns one column of a table, in the type its values share, as `_frame` sets out.

    Args:
        values (list): The values of the column, None where a row has none.
        integers (bool): Whether the column holds integers whatever its values.

    Returns:
        pd.Series: The column.
    """
    present = [value for value in values if value is not None]
    if present and all(isinstance(value, bool) for value in present):
        return pd.Series(values, dtype="boolean")
    numbers = [value for value in present if isinstance(value, int | float) and not isinstance(value, bool)]
    numeric = bool(present) and len(numbers) == len(present)
    whole = numeric and all(isinstance(value, int) for value in numbers)
    # An integer outside -(2**63) to 2**63 - 1 does not fit in `Int64`, and `Float64` rounds one beyond 2**53 either
    # way, so a column with an integer its type would not hold exactly is left one of objects, which keeps it as it is.
    if (integers or whole) and all(isinstance(value, float) or -(2**63) <= value < 2**63 for value in numbers):
        return pd.Series(values, dtype="Int64")
    if numeric and all(isinstance(value, float) or abs(value) <= 2**53 for value in numbers):
        return pd.Series(values, dtype="Float64")
    missing = pd.NA if numeric else ""
    return pd.Series([missing if value is None else value for value in values], dtype=object)


class ProfilingManager(ABC, Generic[AppT]):
    """Abstract base class to handle profiling data and workflows.

    This high-level class generates the experiments of a profiling study, one for each layout of every size the
    study asks for or one for each configuration choice it states, or takes in experiments that already exist. It
    finds the experiments of its working directory and of its archive directory again when it is built. It keeps
    track of the status they reach, archives them, and parses their profiling data into a `ProfilingResults`,
    which selects, tabulates and plots it: the best performing experiment for each number of CPUs, the best of
    several runs, how each region scales, how experiments compare region by region, and how a region changes with
    whatever the study varied. What depends on the workflow engine - creating, running and deleting the
    experiments, and reading what the engine recorded about them - is left to each subclass.

    A manager is the workflow engine, and nothing about any one application: what is being profiled arrives
    as an Application and what it is profiled against as a ControlSource. So a subclass is written once
    per engine rather than once per application, and a new application, or a new setup of one, is data rather
    than code.

    Which of the two answers a question is decided by what wrote the thing being read: the manager reads what
    the engine and the scheduler wrote - the logs, the job records, the CPU count the scheduler charged for -
    and the application reads what its own input files say.

    Args:
        work_dir (Path | str): Working directory where profiling experiments will be generated and run. A `~`
            is expanded to the home directory.
        archive_dir (Path | str): Directory where completed experiments will be archived. A `~` is expanded
            to the home directory.
        application (AppT): The application being profiled, which says how it is parallelised, what it
            writes and how a layout is realised in its own input files.
        control (ControlSource | None): Where the control every experiment perturbs comes from.
            None (the default) is enough to read and plot experiments that already exist, and is rejected by
            generate, which has nothing to perturb without it.
        control_options (dict | None): Changes made to the control before any experiment is created from it, keyed
            by file, in the words of the workflow engine. They are merged over the control changes the application
            needs (`Application.control_changes`), and win where both change one setting. None (the default) makes
            none beyond the application's.

    Raises:
        ValueError: If the history that the study file of the working directory records does not begin with that of
            the archive directory's, as where the archive directory holds the archives of another study, if the study
            file records calls made with another application than this one, or if the record of an experiment, in the
            working directory or in an archive, is not a JSON object, states no format version or another one than
            this version of the package reads, or lacks one of its entries.

    Attributes:
        work_dir (Path): Working directory where profiling experiments will be generated and run.
        archive_dir (Path): Directory where completed experiments will be archived.
        experiments (dict[str, ProfilingExperiment]): The experiments this manager holds, keyed by name: those
            found in the working directory and in the archive directory when it was built, and those it has
            generated or been given since.
        control_options (dict): The study's own changes to the control, as given.
    """

    work_dir: Path
    archive_dir: Path
    experiments: dict[str, ProfilingExperiment]
    control_options: dict

    # Whether one job writes every log of a run, so that the CPUs of the experiment bound the PEs each log names, where
    # its runs were jobs of one size (_runs_of_one_size). An engine whose logs come from jobs of other sizes than the
    # one parse_ncpus reports sets it to False, and its logs are then checked without the CPUs.
    _one_job_writes_every_log: bool = True

    def __init__(
        self,
        work_dir: Path | str,
        archive_dir: Path | str,
        application: AppT,
        control: ControlSource | None = None,
        *,
        control_options: dict | None = None,
    ):
        super().__init__()
        self.work_dir = Path(work_dir).expanduser()
        self.archive_dir = Path(archive_dir).expanduser()
        self._application = application
        self._control = control
        # Copied, so that a dictionary the notebook goes on editing does not change what the study generates.
        self.control_options = copy.deepcopy(control_options) if control_options is not None else {}
        self.experiments = {}
        self._refuse_another_study()
        self._refuse_another_application()

        # The experiments of the working directory, each found again from the record in its directory.
        for record_file in sorted(self.work_dir.glob(f"*/{RECORD_FILENAME}")):
            name = record_file.parent.name
            logger.info(f"Found experiment: {name}")
            record = read_record(record_file)
            path = Path(record["path"])
            self.experiments[name] = ProfilingExperiment.from_record(
                record,
                path if path.is_absolute() else self.work_dir / path,
                None if record["run_path"] is None else Path(record["run_path"]),
            )

        # Discover experiments in the archive directory. An archive is what an experiment is read from once it
        # has one, so it replaces the experiment found in the working directory. The archives are taken in the order
        # of their names, as the records are, so that the order of the experiments is not the file system's.
        if self.archive_dir.is_dir():
            for branch_path in sorted(self.archive_dir.glob("*.tar.gz")):
                if branch_path.is_file():
                    branch_name = branch_path.name[: -len(".tar.gz")]
                    try:
                        record = read_archived_record(branch_path)
                    except (tarfile.TarError, EOFError, OSError) as error:
                        # A damaged archive, or one an earlier version of the package left when its archiving was
                        # stopped part way: archives are now written whole. Skipping it keeps the experiment of the
                        # working directory, which can then be archived again over it.
                        logger.warning(
                            f"Skipping the archive '{branch_path}', which cannot be read: {error}. The file is "
                            "damaged, or an archiving with an earlier version of access-profiling was stopped part "
                            "way. Archive the experiment again with overwrite=True, or remove the file."
                        )
                        continue
                    logger.info(f"Found archived experiment: {branch_name}")
                    self.experiments[branch_name] = (
                        ProfilingExperiment(path=branch_path)
                        if record is None
                        else ProfilingExperiment.from_record(record, branch_path)
                    )

    def __repr__(self) -> str:
        """Returns a string representation of the ProfilingManager."""

        indent = "    "
        summary = f"<{type(self).__name__}>\n"
        summary += indent + f"Application: {self.application.name}\n"
        if self.control is not None:
            summary += indent + f"Control: {self.control.label}\n"
        # Both are said, since what the application adds to the control is not in the notebook that made the manager.
        if self.application.control_changes:
            summary += indent + f"Control changes of the application: {self.application.control_changes}\n"
        if self.control_options:
            summary += indent + f"Control options: {self.control_options}\n"
        summary += indent + f"Working directory: {self.work_dir!r}\n"
        summary += indent + f"Archive directory: {self.archive_dir!r}\n"
        summary += indent + "Experiments:\n"
        for name, exp in self.experiments.items():
            summary += indent * 2 + f"'{name}': {exp!r}\n"
            # The name says nothing about the experiment, so the layout it was given is said here. Printing a
            # manager is how the experiments it found are looked at, so a layout of another application is said
            # to be one, and nothing is raised.
            try:
                key = self.layout_key(name)
            except ValueError:
                key = f"not a layout of {self.application.name}"
            if key is not None:
                summary += indent * 3 + f"Layout: {key}\n"
        return summary

    @property
    def application(self) -> AppT:
        """Returns the application being profiled.

        Returns:
            AppT: The application, as the concrete type this manager's runner drives.
        """
        return self._application

    @property
    def control(self) -> ControlSource | None:
        """Returns where the control configuration every experiment perturbs comes from.

        Returns:
            ControlSource | None: The control, or None if this manager was given none.
        """
        return self._control

    @control.setter
    def control(self, value: ControlSource | None) -> None:
        """Sets where the control configuration comes from.

        Settable so that one manager can profile the same application against several controls in turn -
        two releases, or a release and a fork - without being rebuilt and losing the experiments it holds.

        Args:
            value (ControlSource | None): The control.
        """
        self._control = value

    def _read_study(self) -> dict:
        """Returns what the study file holds.

        The file is read from the working directory, and failing that from the archive directory, where
        archive_experiments copies it, so that a study whose working directory is gone still has its history.

        Returns:
            dict: The study: the version of the format, the highest number given so far and the history. A study
                with no file yet starts at zero, with an empty history.

        Raises:
            ValueError: If the file is not a JSON object, if it states no format version or another one than
                `STUDY_VERSION`, or if it lacks one of its entries.
        """
        for directory in (self.work_dir, self.archive_dir):
            study_file = directory / STUDY_FILENAME
            if study_file.is_file():
                return read_versioned(study_file.read_text(), study_file, "study file", STUDY_VERSION, _STUDY_KEYS)
        return {"version": STUDY_VERSION, "last_number": 0, "history": []}

    def _refuse_another_study(self) -> None:
        """Refuses an archive directory that holds the archives of another study than that of the working directory.

        Every study numbers its experiments from exp-0001, and an archive replaces the experiment of the working
        directory with its name, so a manager would take the other study's runs for its own, and archiving with
        overwrite=True would replace that study's archives. Archiving copies the study file of the working directory
        into the archive directory, so the history of the working directory that archived last begins with the
        archive directory's. One that records only the beginning of the archive directory's history is refused too:
        another working directory has taken the study up and archived since, or the file is an earlier copy, and
        archiving from it would put its shorter history over the archive directory's.

        Raises:
            ValueError: If the history that the study file of the working directory records does not begin with the
                history that the study file of the archive directory records.
        """
        files = [directory / STUDY_FILENAME for directory in (self.work_dir, self.archive_dir)]
        if not all(file.is_file() for file in files):
            return
        work, archive = (
            read_versioned(file.read_text(), file, "study file", STUDY_VERSION, _STUDY_KEYS)["history"]
            for file in files
        )
        if work[: len(archive)] == archive:
            return
        # An empty history is not the beginning of the archive directory's: a working directory that takes a study up
        # starts from that history, so one that records no call is another study's, as after a failed generation.
        if work and archive[: len(work)] == work:
            raise ValueError(
                f"The study file of the working directory '{self.work_dir}' records only the beginning of the history "
                f"that the study file of the archive directory '{self.archive_dir}' records: another working "
                "directory has taken the study up and archived into it since, or this study file is an earlier copy. "
                "Archiving from here would replace the archive directory's study file with this shorter one. Go on "
                "with the study in one working directory: the one that archived last, or this one, once you copy the "
                "study file of the archive directory into it."
            )
        raise ValueError(
            f"The archive directory '{self.archive_dir}' holds the archives of another study than that of the "
            f"working directory '{self.work_dir}': their study files record different histories. Every study "
            "numbers its experiments from exp-0001, so this manager would take the experiments of that study for "
            "its own, and archiving could replace its archives. Give each study an archive directory of its own."
        )

    def _refuse_another_application(self) -> None:
        """Refuses a study that was made with another application than this manager's, as its study file records.

        A study has one application. A manager of another one would take the study's experiments for its own, since
        two configurations of a model can key the same layout without error: it would skip generating those
        layouts, and read the study's runs as runs of its own configuration. The record of an experiment does not
        say which application made it, since that is the same for every experiment of a study, but the study file
        records the application of every call.

        Raises:
            ValueError: If a call the study file records was made with another application.
        """
        own = {"class": type(self.application).__name__, "name": self.application.name}
        others = []
        for entry in self._read_study()["history"]:
            if entry["application"] != own and entry["application"] not in others:
                others.append(entry["application"])
        if others:
            made = " and ".join(f"{other['class']} '{other['name']}'" for other in others)
            raise ValueError(
                f"The study of the working directory '{self.work_dir}' and the archive directory '{self.archive_dir}' "
                f"was made with {made}, as its study file records, but this manager's application is "
                f"{own['class']} '{own['name']}'. A study has one application: build the manager with that one, or "
                "give it working and archive directories of its own."
            )

    def _write_study(self, study: dict) -> None:
        """Writes the study file into the working directory, whole or not at all.

        Args:
            study (dict): The study, as _read_study returned it.
        """
        self.work_dir.mkdir(parents=True, exist_ok=True)
        _write_whole(self.work_dir / STUDY_FILENAME, json.dumps(study, indent=2, default=str) + "\n")

    def _control_options(self) -> dict:
        """Returns the changes made to the control: those the application needs, with the study's merged over them.

        Returns:
            dict: The changes, keyed by file. They are copies of their own, so changing them in place changes
                neither the control options of the study nor the control changes of the application.

        Raises:
            ValueError: If the application and the study both give a list for the same key.
        """
        # _merge_changes copies only the mappings it merges, so a mapping that one side alone has would be shared.
        return copy.deepcopy(
            _merge_changes(
                self.application.control_changes,
                self.control_options,
                sources=("the control changes of the application", "the control options"),
            )
        )

    def _engine_record(self) -> dict:
        """Returns what the workflow engine adds to the history entry of a call that generated experiments.

        Returns:
            dict: The changes made to the control, which are part of what every experiment of the call is, where
                there are any. A subclass adds what else only its engine can say.
        """
        options = self._control_options()
        return {"control_options": options} if options else {}

    def _added_versions(self, experiment: ProfilingExperiment) -> dict:
        """Returns what the workflow engine recorded of the versions an added experiment ran.

        An added experiment was not made from this manager's control, so the history entry of the call names no
        control. What the engine recorded when the experiment ran says instead which versions it used. Whatever
        cannot be read is left out rather than raised, since it is a record to keep, not something to act on.

        Args:
            experiment (ProfilingExperiment): The experiment being added.

        Returns:
            dict: What the engine recorded, for the `engine` of the history entry. Nothing by default, for an engine
                that records nothing of the kind.
        """
        return {}

    def _log(self, call: str, experiments: list[str], control: dict | None = None, engine: dict | None = None) -> None:
        """Adds a call to the history the study file keeps.

        What is true of every experiment of a call is written once here rather than in each experiment's
        record: when it was and what made it. A call that generated experiments also records the control they were
        made from and what the engine adds, which together are what the experiments perturb. A call that added an
        experiment records the versions the engine recorded of its runs instead, and one that deleted or forgot
        experiments records neither.

        Args:
            call (str): The method called.
            experiments (list[str]): The experiments it created, added, deleted or forgot.
            control (dict | None): The provenance of the control the experiments were generated from. None (the
                default) records none.
            engine (dict | None): What the workflow engine adds. None (the default) records nothing of it.
        """
        study = self._read_study()
        study["history"].append(
            {
                "when": datetime.now(UTC).isoformat(timespec="seconds"),
                "call": call,
                "access_profiling_version": _installed_version(_DISTRIBUTION) or "unknown",
                "manager": type(self).__name__,
                "application": {"class": type(self.application).__name__, "name": self.application.name},
                "control": control,
                "engine": engine if engine is not None else {},
                "experiments": experiments,
            }
        )
        self._write_study(study)

    def _write_record(self, name: str) -> None:
        """Writes an experiment's record into its directory under the working directory, whole or not at all.

        The directory is created if need be.

        Args:
            name (str): Name of the experiment.
        """
        directory = self.work_dir / name
        directory.mkdir(parents=True, exist_ok=True)
        record = self.experiments[name].record(self.work_dir)
        _write_whole(directory / RECORD_FILENAME, json.dumps(record, indent=2) + "\n")

    def _remove_record(self, name: str) -> None:
        """Removes an experiment's record, and its directory if the record was all it held.

        Args:
            name (str): Name of the experiment.
        """
        directory = self.work_dir / name
        (directory / RECORD_FILENAME).unlink(missing_ok=True)
        if directory.is_dir() and not any(directory.iterdir()):
            directory.rmdir()

    def _refuse_added_name(self, name: str) -> None:
        """Refuses a name that an experiment cannot be added under.

        The record of an experiment is kept in `<work_dir>/<name>`, and a manager finds the records of the
        directories directly under the working directory, so the name is that of one directory. The name is also the
        key of the experiment, so one the study holds is refused: adding over it would replace an experiment whose
        record or archive a manager built later still finds, and an archived one could not be archived again.

        Args:
            name (str): The name the experiment is being added under.

        Raises:
            ValueError: If the name is not that of a single directory, is `exp-<digits>`, the form of the names
                generated experiments are given, or is that of an experiment the study holds.
        """
        if name in ("", ".", "..") or Path(name).name != name:
            raise ValueError(
                f"Experiment name '{name}' is not the name of a single directory, which its record is kept in under "
                "the working directory. Add the experiment under a name without a '/'."
            )
        if _NUMBERED_NAME.fullmatch(name) is not None:
            raise ValueError(
                f"Experiment name '{name}' is of the form this manager gives the experiments it generates. Add "
                "the experiment under another name."
            )
        if name in self.experiments:
            raise ValueError(
                f"The study already holds an experiment named '{name}' "
                f"({self.experiments[name].status.name}), which a manager finds again from its record or its archive "
                "once it has been added. Add an experiment only once, and another one under a name of its own."
            )

    def _add_experiment(self, name: str, experiment: ProfilingExperiment, call: str) -> None:
        """Holds an experiment that a call added, and writes the call to the history and the experiment's record.

        Where the study cannot be written, as a colleague's may not be, the experiment is held in this session only,
        with a warning that says whether a manager built later finds it, from a record or an archive it already had.
        Any other error is raised, and the experiment is not held, so that it can be added again once the error is
        fixed.

        Args:
            name (str): Name of the experiment.
            experiment (ProfilingExperiment): The experiment.
            call (str): The method that added it, as the history names it.
        """
        self.experiments[name] = experiment
        # The history first: where it cannot be written, no record is either, so that a record already on disk is
        # left as it was whichever write fails, and the warning can say what a manager built later finds.
        try:
            self._log(call, [name], engine=self._added_versions(experiment))
            self._write_record(name)
        except BaseException as error:
            if not isinstance(error, OSError) or not _cannot_write(error):
                # As where its name is refused: held, it would be refused when added again, once the error is fixed.
                del self.experiments[name]
                raise
            later = (
                "a manager built later finds it as it was recorded before"
                if self._found_later(name)
                else "a manager built later does not find it, so add it again in each session until you archive it"
            )
            logger.warning(
                f"Could not update the working directory '{self.work_dir}' ({error}), so experiment '{name}' is "
                f"added in this session only: {later}."
            )

    def _found_later(self, name: str) -> bool:
        """Returns whether a manager built later finds an experiment, from its record or from its archive.

        Args:
            name (str): Name of the experiment.

        Returns:
            bool: True where its record is in the working directory, or where its archive is in the archive directory
                and can be read.
        """
        if (self.work_dir / name / RECORD_FILENAME).is_file():
            return True
        try:
            read_archived_record(self.archive_dir / f"{name}.tar.gz")
        except (tarfile.TarError, EOFError, OSError, ValueError):
            # As where there is none: a manager skips an archive it cannot read when it is built, and refuses the
            # study for one whose record is in another format, so it finds the experiment in neither.
            return False
        return True

    def _last_number(self) -> int:
        """Returns the highest number given to an experiment of this study so far.

        A number is never given twice, not even that of a deleted experiment: an engine may keep something
        under the name, as Payu keeps the branch, and a new experiment would be created on top of it. So the
        study file counts, and the names held are counted too, for a study whose file is gone.

        Returns:
            int: The number, or 0 where none has been given.
        """
        numbers = [self._read_study()["last_number"]]
        for name in self.experiments:
            match = _NUMBERED_NAME.fullmatch(name)
            if match is not None:
                numbers.append(int(match.group(1)))
        return max(numbers)

    def _held_identities(self) -> dict[tuple[str | None, str], str]:
        """Returns the experiments whose record says what they are, keyed by what identifies them.

        An experiment is identified by the layout it was given and by what the study changed beyond it. One
        whose changes are unknown, as an added one's are, is identified by nothing and is left out.

        Returns:
            dict[tuple[str | None, str], str]: The name of each such experiment, keyed by the key of its layout,
                or None if it was given none, and by its changes, written out with their keys in order.
        """
        held = {}
        for name, experiment in self.experiments.items():
            if experiment.changes is None:
                continue
            held[(self.layout_key(name), json.dumps(experiment.changes, sort_keys=True))] = name
        return held

    def layout_key(self, name: str) -> str | None:
        """Returns the key of the layout an experiment was given, which says what the experiment's name does not.

        Args:
            name (str): Name of the experiment.

        Returns:
            str | None: The key, as the application states it, or None for an experiment that was given no
                layout: one added by hand, or archived before experiments had records. A layout read back from
                such an experiment's configuration has no key here, since it is not what identifies it.

        Raises:
            ValueError: If the layout is not a layout of this manager's application, as the layout of an
                experiment generated with another application is not.
        """
        experiment = self.experiments[name]
        if experiment.layout is None or not experiment.layout_given:
            return None
        try:
            return self.application.layout_key(experiment.layout)
        except ValueError as error:
            raise ValueError(
                f"Experiment '{name}' was given a layout that is not a layout of '{self.application.name}', the "
                f"application of this manager. {error} A study has one application: build the manager with the "
                "application its experiments were generated with, or give it working and archive directories of "
                "its own."
            ) from error

    @abstractmethod
    def profiling_logs(self, path: Path, run_path: Path | None = None) -> dict[str, dict[int, ProfilingLog]]:
        """Returns all profiling logs from the specified path.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            dict[str, dict[int, ProfilingLog]]: Dictionary mapping log names to their logs, keyed by run number.
                Configurations with no concept of repeated runs should return a single run, numbered 0.
        """

    @abstractmethod
    def parse_ncpus(self, path: Path, run_path: Path | None = None) -> int:
        """Parses the number of CPUs a given experiment occupied.

        This is what the experiment cost, not what it put to work: a scheduler that hands out whole compute
        nodes charges a run that gives its components 402 cores on 104 core nodes for all 416 cores it
        occupies.
        Two layouts that fill the same nodes are the same size for the purposes of a scaling study, however
        differently they divide the cores among the components.

        How to find that number is up to each subclass, since it depends on the workflow engine and on what the
        scheduler recorded.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            int: Number of CPUs the experiment occupied.
        """

    @abstractmethod
    def parse_status(self, path: Path, run_path: Path | None = None) -> ProfilingExperimentStatus | None:
        """Parses the state a given experiment's run actually reached.

        Submitting a run says nothing about how it ended, so this reads what the workflow engine recorded and
        reports DONE, FAILED or RUNNING accordingly. How to find that out is up to each subclass, since it
        depends on the engine and on what it writes.

        Returning None means the state could not be determined - no record written yet, or one that cannot be
        read - and leaves the experiment's status as it stands. That is a missing answer rather than an error,
        so a subclass should log the reason at DEBUG and return None rather than raise.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            ProfilingExperimentStatus | None: The state the run reached, or None if it cannot be determined.
        """

    @property
    def parallel_component(self) -> ParallelComponent:
        """Returns the component tree describing how the application is parallelised.

        Returns:
            ParallelComponent: Root of the component tree, as the application being profiled states it. It
                holds the domains and the requirements that every valid layout of that application must
                satisfy; requirements specific to a particular study belong in the allocation strategy passed
                to the layout search instead.
        """
        return self.application.parallel_component

    def select_layouts(
        self,
        total_cores: int,
        allocations: RootAllocation | None = None,
        max_layouts: int | None = None,
    ) -> list[ComponentLayout]:
        """Returns the valid layouts of the application for a given number of cores, fewest idle cores first.

        Args:
            total_cores (int): Total number of cores the layouts must distribute among the application's
                components.
            allocations (RootAllocation | None): Allocation strategy deciding how many cores each component may
                receive, and any further constraints the layouts must satisfy. None (the default) states nothing,
                so every component takes the default of the search: any number of cores where the cores are
                divided among the components, and all of them where they share the cores. This is rarely what is
                wanted: the number of valid layouts grows very quickly with the number of cores.
            max_layouts (int | None): Maximum number of layouts to enumerate. None (the default) enumerates all of
                them. Note that this bounds the *enumeration*, so the returned layouts are the first ones found and
                not necessarily those with the fewest idle cores. Without lower bounds on the components or a limit
                on idle cores, the first ones found can leave most of the cores idle. Returning the best ones
                instead would mean ranking the whole result set, which is the cost this argument exists to avoid:
                the search is lazy and layout counts reach millions at production core counts. Sorting is applied
                to what was enumerated, so it orders the returned layouts without deciding which ones they are.

        Returns:
            list[ComponentLayout]: The layouts found, sorted by increasing number of idle cores.
        """
        layouts = iter_layouts(self.parallel_component, total_cores, allocations=allocations)
        if max_layouts is not None:
            layouts = itertools.islice(layouts, max_layouts + 1)
        found = list(layouts)
        if max_layouts is not None and len(found) > max_layouts:
            logger.warning(
                f"More than {max_layouts} layouts found for {total_cores} cores. Only the first {max_layouts} "
                "enumerated will be used, which are not necessarily the ones with the fewest idle cores: "
                "finding those would mean enumerating all of them. Tighten the allocation strategy to choose "
                "which layouts are found rather than how many."
            )
            found = found[:max_layouts]
        return sorted(found, key=lambda layout: layout.idle_cores)

    @staticmethod
    def _validate_sizing(num_nodes_list: list[float], cores_per_node: int) -> None:
        """Rejects the sizes no layout search could be made for.

        Everything is checked before the first search, so that a bad value late in the list costs nothing and
        plan_scaling_experiments either plans all the experiments it was asked for or none of them.

        Args:
            num_nodes_list (list[float]): Numbers of nodes to generate experiments for.
            cores_per_node (int): Number of cores available on each node.

        Raises:
            ValueError: If cores_per_node is not a positive integer, or if any of the node counts is not
                positive or is not a whole number of cores.
        """
        if not isinstance(cores_per_node, int) or cores_per_node <= 0:
            raise ValueError(f"Cores per node must be a positive integer. Got {cores_per_node} instead")

        for num_nodes in num_nodes_list:
            if num_nodes <= 0:
                raise ValueError(f"Number of nodes must be > 0. Got {num_nodes} instead")
            ProfilingManager._total_cores(num_nodes, cores_per_node)

    @staticmethod
    def _total_cores(num_nodes: float, cores_per_node: int) -> int:
        """Returns the number of cores a given number of nodes holds.

        A fraction of a node is a number of cores only where it makes a whole one. Floating point states most
        fractions inexactly, so a product within its error of a whole number is that number: 60/104 nodes of 104
        cores are 60 cores, although the product comes to 59.99999999999999, which truncating would make 59.

        Args:
            num_nodes (float): Number of nodes.
            cores_per_node (int): Number of cores available on each node.

        Returns:
            int: The number of cores.

        Raises:
            ValueError: If the nodes do not hold a whole number of cores.
        """
        cores = num_nodes * cores_per_node
        whole = int(round(cores))
        if not math.isclose(cores, whole):
            raise ValueError(
                f"{num_nodes} nodes of {cores_per_node} cores are {cores} cores, which is not a whole number of them. "
                f"Give a number of nodes that makes a whole number of cores, such as {max(whole, 1)}/{cores_per_node}."
            )
        return whole

    @staticmethod
    def _warn_planned_before(keys: list[str], planned: dict[str, float], num_nodes: float, total_cores: int) -> None:
        """Warns of the layouts found for a size that an earlier size of the same plan has planned already.

        A layout is planned once, for the first size it is found for, and the plan of a later size leaves it out.
        The plan does not show this, and the later size has no experiment of that layout, so it is said.

        Args:
            keys (list[str]): The keys of the layouts found for the size.
            planned (dict[str, float]): The number of nodes each layout this call has already planned was planned
                for, keyed by the key of the layout. A layout the study already has is not one of them.
            num_nodes (float): Number of nodes of the size.
            total_cores (int): Number of cores of the size.
        """
        planned_before = [planned[key] for key in keys if key in planned]
        if planned_before:
            sizes = ", ".join(str(size) for size in dict.fromkeys(planned_before))
            logger.warning(
                f"{len(planned_before)} of the {len(keys)} layouts found for {num_nodes} nodes ({total_cores} cores) "
                f"were already planned for {sizes} nodes, so they are not planned again: a layout makes one "
                "experiment, planned for the first size it is found for."
            )

    def _plan_experiments(
        self,
        num_nodes_list: list[float],
        cores_per_node: int,
        walltime: float | Callable[[float], float],
        allocations: RootAllocation | Callable[[float], RootAllocation] | None,
        max_layouts: int | None,
        regenerate_failed: bool,
        choice: ConfigurationChoice,
    ) -> StudyPlan:
        """Returns the experiments a scaling study is to create, one per layout it has not covered yet.

        Args:
            num_nodes_list (list[float]): Numbers of nodes to generate experiments for.
            cores_per_node (int): Number of cores available on each node.
            walltime (float | Callable[[float], float]): Walltime in hours, or a function of the node count.
            allocations (RootAllocation | Callable[[float], RootAllocation] | None): Allocation strategy, or a
                function of the node count, or None to give every component the default of the search.
            max_layouts (int | None): Maximum number of layouts to enumerate for each number of nodes.
            regenerate_failed (bool): Whether to plan an experiment this manager already holds again when its
                run failed.
            choice (ConfigurationChoice): The changes and the labels every experiment of the plan has, with no layout.

        Returns:
            StudyPlan: What to create, in the order the sizes were asked for.
        """
        plans: list[ExperimentPlan] = []
        rows: list[dict] = []
        held_now: list[str] = []
        # The layouts this call has already covered. self.experiments on its own does not say, the
        # registration being deferred until the engine has returned, and the same layout is regularly valid at
        # two different node counts. Those it plans are kept with the number of nodes they were planned for; those
        # the study already holds keep the size they were made for, which need not be one of this call's.
        covered: set[str] = set()
        planned: dict[str, float] = {}
        held = self._held_identities()
        stated = json.dumps(choice.changes, sort_keys=True)
        for num_nodes in num_nodes_list:
            total_cores = self._total_cores(num_nodes, cores_per_node)
            layouts = self.select_layouts(
                total_cores,
                allocations=allocations(num_nodes) if callable(allocations) else allocations,
                max_layouts=max_layouts,
            )
            if not layouts:
                logger.warning(
                    f"No layouts found for {num_nodes} nodes ({total_cores} cores). Check the bounds and the "
                    "constraints of the allocation strategy."
                )
                continue
            logger.info(f"Found {len(layouts)} layouts for {num_nodes} nodes ({total_cores} cores).")

            walltime_hrs = walltime(num_nodes) if callable(walltime) else walltime

            keys = [self.application.layout_key(layout) for layout in layouts]
            self._warn_planned_before(keys, planned, num_nodes, total_cores)

            for layout, key in zip(layouts, keys, strict=True):
                if key in covered:
                    continue
                covered.add(key)

                # An experiment of a scaling study is its layout and the changes the study stated.
                name = held.get((key, stated))
                existing = self.experiments[name] if name is not None else None
                if existing is not None and not (
                    regenerate_failed and existing.status == ProfilingExperimentStatus.FAILED
                ):
                    logger.info(f"Experiment {name} already exists for layout {key}. Skipping addition.")
                    held_now.append(name)
                    if existing.labels != choice.labels:
                        logger.warning(
                            f"Experiment {name} keeps the labels it has, {existing.labels}, and not those of the plan "
                            f"it was found for, {choice.labels}."
                        )
                    continue
                planned[key] = num_nodes
                if existing is not None:
                    logger.info(f"Regenerating experiment {name}, whose run failed.")
                    if existing.labels != choice.labels:
                        logger.warning(
                            f"Experiment {name} keeps the labels it has, {existing.labels}, and not those of the plan "
                            f"it is regenerated by, {choice.labels}."
                        )

                plans.append(
                    ExperimentPlan(
                        name=name,
                        layout=layout,
                        changes=_merge_changes(self.application.config_changes(layout), choice.changes),
                        walltime_hours=walltime_hrs,
                        regenerating=existing is not None,
                        stated_changes=choice.changes,
                        labels=choice.labels,
                    )
                )
                row = {"nodes": num_nodes, "cores": total_cores, "layout": key, "walltime (hours)": walltime_hrs}
                if existing is not None:
                    row["regenerates"] = name
                # A regenerated experiment keeps its own labels, and only some rows regenerate one.
                labels = choice.labels if existing is None else existing.labels
                rows.append(_with_labels(row, labels, columns=("regenerates",)))

        return StudyPlan(
            "plan_scaling_experiments",
            tuple(plans),
            _frame(rows, [], integers=("cores",)),
            tuple(held_now),
            self._study_identity(),
        )

    def plan_scaling_experiments(
        self,
        num_nodes_list: list[float],
        cores_per_node: int,
        walltime: float | Callable[[float], float],
        allocations: RootAllocation | Callable[[float], RootAllocation] | None = None,
        max_layouts: int | None = None,
        regenerate_failed: bool = False,
        changes: dict | None = None,
        labels: dict | None = None,
    ) -> StudyPlan:
        """Plans the experiments of a scaling study, one per valid layout of the application being profiled.

        For each requested number of nodes, the valid layouts are enumerated and each one becomes an
        experiment. A scaling study asks for several numbers of nodes, and a study of the best layout of one
        budget for a single one. Layouts whose experiment the study already has, or that were already planned
        for another size of the same call, are left out, so the same layout found for two different numbers of
        nodes only makes one experiment. Nothing is written: the plan is created with generate().

        That happens whenever a layout fits both budgets, which is a matter of how many idle cores the
        allocation strategy tolerates: a layout spending 508 cores is valid on 520 and on 546, leaving 2.3% and
        7.0% of them idle. It is rarer for a strategy that gives every component a lower bound in fractions of
        the total, since its bounds move with the budget. Strategies stated in cores, strategies without lower
        bounds, and callables repeat themselves more often. The experiment is planned for the first size, and its
        job is of that size where the application asks for the budget, as the Payu models do. A warning says how
        many of the layouts of a size were already planned, and for which sizes, since the plan does not show it.
        A layout whose experiment the study already has is not planned, and that experiment keeps the size it was
        made for, which need not be a size of this call: the plan's `held` names it, and the warning does not count it.

        Which experiment already runs a layout is told from the experiments' records, not from their names: by
        the layout and by the changes the study stated beyond it. A study that varies a setting across its sizes
        plans once for each value, with the changes that set it and the labels that say it, and each value makes
        experiments of its own.

        An experiment that failed may be planned again, which is what regenerate_failed asks for. The changes
        each experiment makes are worked out afresh from the arguments of this call rather than replayed from
        what was generated before, so correcting whatever produced the failure - the walltime, the allocation,
        the application's own config_changes - and generating the plan is what puts the correction on the
        experiment. Regenerating leaves the status alone, so an experiment that failed still reads as failed:
        running it again takes run_experiments(retry_failed=True), which is also what clears that record.

        Args:
            num_nodes_list (list[float]): Numbers of nodes to plan experiments for. Fractional values are
                allowed where they make a whole number of cores, such as `60 / 104` for 60 cores of a 104-core
                node: the number of cores the layouts are searched for is the product with cores_per_node. A
                fraction is meant for a job within one node, which can be charged for exactly its cores. An
                engine may request whole nodes for a larger job, as Payu does on Gadi. The layouts of 1.5 nodes
                then use the cores of 1.5 nodes, but their jobs are charged for two.
            cores_per_node (int): Number of cores available on each node. Must be a positive integer.
            walltime (float | Callable[[float], float]): Walltime in hours to request for each experiment,
                either as a fixed value or as a function of the number of nodes.
            allocations (RootAllocation | Callable[[float], RootAllocation] | None): Allocation strategy
                deciding how many cores each component may receive, either as a single strategy or as a
                function of the number of nodes. A single strategy is usually enough, since the bounds of an
                allocation may be written as fractions of the total core count, which resolve to a different
                number of cores at every size in the study. Pass a function only where a bound cannot be
                expressed that way; note that allocation bounds are in cores, so it typically multiplies by
                cores_per_node itself. None (the default) gives every component the default of the search, as
                select_layouts describes.
            max_layouts (int | None): Maximum number of layouts to enumerate for each number of nodes. None
                (the default) enumerates all of them.
            regenerate_failed (bool): Whether to plan an experiment this manager already holds again when its run
                failed, so that a correction reaches it. False (the default) leaves out every experiment already
                held, whatever became of it. Only failed ones are ever regenerated: a running one would be rewritten
                underneath a live job, and one that finished has results that its configuration should go on
                matching. The statuses are brought up to date first, so that a run that failed in an earlier session
                is found.
            changes (dict | None): Changes every experiment makes beyond its layout, keyed by file, as the changes
                of a `ConfigurationChoice` are, such as the time step of the ocean. They are merged over the changes
                that realise each layout, and win. They may not set the walltime, which `walltime` gives. None (the
                default) makes none.
            labels (dict | None): The study's own keys and values for every experiment of the plan, such as
                `{"dt": 900}`, as JSON values. An experiment found again or regenerated keeps its own, with a warning
                where they differ. None (the default) gives none.

        Returns:
            StudyPlan: The experiments to create, with a table of their sizes, layouts, walltimes and labels.

        Raises:
            ValueError: If cores_per_node is not a positive integer, if any of the node counts is not positive or is
                not a whole number of cores, if the changes or the labels are not JSON values, if a label is named as
                one of `RESERVED_LABELS`, or if the changes and a layout both give a list for the same key.
        """
        self._validate_sizing(num_nodes_list, cores_per_node)
        # A choice without a layout checks the changes and the labels, and copies them, as for plan_experiments.
        choice = ConfigurationChoice(
            changes if changes is not None else {}, labels=labels if labels is not None else {}
        )
        if regenerate_failed:
            # Which runs failed is the engine's to say, and a status does not outlive the session: an experiment
            # found again from its record is NEW until the engine has been asked.
            self.update_statuses()
        return self._plan_experiments(
            num_nodes_list, cores_per_node, walltime, allocations, max_layouts, regenerate_failed, choice
        )

    def plan_experiments(self, choices: list[ConfigurationChoice]) -> StudyPlan:
        """Plans one experiment for each configuration choice, whatever it is that the choices change.

        Where plan_scaling_experiments searches for the layouts of a study, this method searches nothing: a study
        states each configuration it wants an experiment of, as changes to the files of the control. A study of a
        setting on the layout of the control gives changes alone, and one that varies the layout as well gives each
        choice a layout, for example one that select_layouts returned. Nothing is written: the plan is created with
        generate().

        What an experiment changes is worked out from its choice:

        - without a layout, the changes are the choice's own, and the application is not consulted;
        - with a layout, they are the changes realising the layout, as the application states them, with the
          choice's merged over them. Mappings are merged key by key and the choice wins. Where both give a list
          for the same key, the plan is refused, since lists are the workflow engine's to merge.

        Nothing checks the changes of a choice against its layout. The application works out what a layout
        comes to from its own fields, so a choice that changes a setting those depend on does not change them.
        Nothing here states a walltime either: it is one of the changes, in the file the engine reads it from.

        A choice the study already has an experiment for is left out. That is told from the experiments' records,
        by the layout and the changes, so that planning again in a later session plans nothing twice, and an
        experiment of a scaling study is the experiment of its layout with the changes stated for it. The labels
        are not part of it: an experiment found this way keeps the labels it has, with a warning where the choice
        gives others.

        There is no regenerating a failed experiment here. A corrected change is another configuration, and so
        another experiment, and the failed one is deleted with delete_experiments.

        Args:
            choices (list[ConfigurationChoice]): The configurations to create an experiment for.

        Returns:
            StudyPlan: The experiments to create, with a table of their layouts, cores and labels. The layout of a
                choice without one is `keeps the layout of the control`, and its cores are `<NA>`.

        Raises:
            ValueError: If two of the choices are the same configuration, or if a choice and its layout both give a
                list for the same key.
        """
        plans: list[ExperimentPlan] = []
        rows: list[dict] = []
        held_now: list[str] = []
        asked: set[tuple[str | None, str]] = set()
        held = self._held_identities()
        for choice in choices:
            key = None if choice.layout is None else self.application.layout_key(choice.layout)
            identity = (key, json.dumps(choice.changes, sort_keys=True))
            if identity in asked:
                raise ValueError(
                    f"Two of the configuration choices are the same configuration: the layout {key} with the "
                    f"changes {choice.changes}. A study has one experiment for each configuration, so give it once."
                )
            asked.add(identity)

            name = held.get(identity)
            if name is not None:
                logger.info(f"Experiment {name} already exists for this configuration choice. Skipping addition.")
                held_now.append(name)
                labels = self.experiments[name].labels
                if labels != choice.labels:
                    logger.warning(
                        f"Experiment {name} keeps the labels it has, {labels}, and not those of the configuration "
                        f"choice it was found for, {choice.labels}."
                    )
                continue

            # With a layout, the application says what the layout comes to and the choice has the last word.
            # Without one, the layout is the control's, and the application has nothing to say.
            changes = (
                choice.changes
                if choice.layout is None
                else _merge_changes(self.application.config_changes(choice.layout), choice.changes)
            )
            plans.append(
                ExperimentPlan(
                    name=None,
                    layout=choice.layout,
                    changes=changes,
                    walltime_hours=None,
                    stated_changes=choice.changes,
                    labels=choice.labels,
                )
            )
            if choice.layout is None:
                row = {"layout": _CONTROL_LAYOUT, "cores": None}
            else:
                row = {"layout": key, "cores": choice.layout.n_cores}
            rows.append(_with_labels(row, choice.labels))

        return StudyPlan(
            "plan_experiments",
            tuple(plans),
            _frame(rows, [], integers=("cores",)),
            tuple(held_now),
            self._study_identity(),
        )

    def generate(self, plan: StudyPlan) -> pd.DataFrame:
        """Creates the experiments of a plan, numbering them, and returns what became of each.

        The experiments are numbered, `exp-0001` onwards, in the order of the plan, on from the highest number the
        study has given. The plan is checked against what this manager holds by then: an experiment it has come to
        hold since the plan was made, as by generating this plan or another, is left out. Generating a plan twice
        therefore creates nothing twice. A manager does not see what another manager of the same study creates
        after it was built, so a study is generated from one manager at a time.

        An experiment the plan regenerates is regenerated only if its run is still FAILED, which the workflow engine
        is asked again: one run again since the plan was made, or running now, is left as it is. An experiment the plan
        found in the study, and that the study no longer holds, as one deleted since, has nothing created in its place,
        and a warning says to make the plan again.

        A plan is the plan of the study that made it, whose application it was worked out for, so the plan of
        another study, as that of another manager in the same notebook, is refused.

        Experiments become known to this manager only once the engine has created them, since an experiment
        it holds is one that can be run, archived and deleted. A generation that fails therefore registers
        nothing, not even what the engine managed to create before failing, and it is the whole call that is
        abandoned: correcting the cause and generating again creates the rest, under the numbers that follow,
        since the ones the failed call took are not given again. A call the engine refuses before it creates
        anything, as `_refuse_plans` lets it, takes no numbers. A regenerated experiment is already registered and
        so survives such a failure, whether or not the engine reached it.

        Deciding what to generate is the same question for every workflow engine and is answered by the plans;
        creating it is each engine's own and is left to _create_experiments.

        Args:
            plan (StudyPlan): What plan_scaling_experiments or plan_experiments returned.

        Returns:
            pd.DataFrame: The experiments of the plan, as status() shows them, in the order of the study, with a first
                column, `outcome`, saying what became of each: `created`, `regenerated`,
                `skipped: already in the study` for one the study held when the plan was made or has come to hold
                since, or `skipped: no longer failed` for one the plan regenerates whose run is no longer FAILED.

        Raises:
            ValueError: If this manager has no control, if the plan was made by another study, or if an experiment the
                plan regenerates is no longer held.
            Exception: Whatever the workflow engine raises, unchanged. No experiment is registered when it does.
        """
        self._refuse_no_control()
        if plan.study != self._study_identity():
            raise ValueError(
                f"The plan was made by the study of {plan.study}, and this manager's is that of "
                f"{self._study_identity()}. A plan holds what its own application comes to, so generate it with the "
                "manager that made it, or make the plan again with this one."
            )
        if any(planned.regenerating for planned in plan.experiments):
            # A run may have been retried since the plan was made, and one running now is not to be rewritten.
            self.update_statuses()
        held = self._held_identities()
        number = self._last_number()
        named: list[ExperimentPlan] = []
        # The table says what became of every experiment of the plan, so that a call that creates nothing says why.
        outcomes = dict.fromkeys(plan.held, "skipped: already in the study")
        for name in plan.held:
            if name not in self.experiments:
                # The plan left its configuration out, and the table shows only the experiments the study holds.
                logger.warning(
                    f"Experiment {name}, which the study held when the plan was made, is no longer held, so nothing is "
                    "created for its configuration. Make the plan again to create it."
                )
        for planned in plan.experiments:
            if planned.regenerating:
                if planned.name not in self.experiments:
                    raise ValueError(
                        f"The plan regenerates experiment {planned.name}, which this study no longer holds. Make the "
                        "plan again."
                    )
                status = self.experiments[planned.name].status
                if status != ProfilingExperimentStatus.FAILED:
                    logger.info(f"Experiment {planned.name} is {status.name} now, not FAILED, so it is left as it is.")
                    outcomes[str(planned.name)] = "skipped: no longer failed"
                    continue
                named.append(planned)
                continue
            key = None if planned.layout is None else self.application.layout_key(planned.layout)
            name = held.get((key, json.dumps(planned.stated_changes, sort_keys=True)))
            if name is not None:
                logger.info(f"Experiment {name} has been created for this configuration since the plan was made.")
                outcomes[name] = "skipped: already in the study"
                continue
            number += 1
            named.append(dataclasses.replace(planned, name=f"exp-{number:04d}"))
        self._generate(f"generate({plan.call})", named)
        outcomes.update({str(planned.name): "regenerated" if planned.regenerating else "created" for planned in named})
        return self._table(outcomes)

    def _study_identity(self) -> str:
        """Returns what tells this study from another: its application and its working directory.

        Returns:
            str: The class and the name of the application, and the working directory, resolved.
        """
        return f"{type(self.application).__name__} '{self.application.name}' in '{self.work_dir.resolve()}'"

    def _refuse_no_control(self) -> None:
        """Refuses to generate experiments for a manager that was given no control.

        Raises:
            ValueError: If this manager has no control.
        """
        if self.control is None:
            raise ValueError(
                "Cannot generate experiments without a control: every experiment is a perturbation of one, so "
                "there is nothing to generate from. Pass a ControlSource to this manager."
            )

    def _generate(self, call: str, plans: list[ExperimentPlan]) -> None:
        """Creates the planned experiments and starts holding them: what follows planning, whatever planned them.

        Args:
            call (str): The call that created them, for the history of the study.
            plans (list[ExperimentPlan]): What to create, each with its name.

        Raises:
            Exception: Whatever the workflow engine raises, unchanged. No experiment is registered when it
                does.
        """
        if not plans:
            logger.warning("No new experiments to generate. Will skip generation.")
            return

        # What the engine can tell it could not create is refused first: nothing is written yet, so a call
        # refused here takes no number.
        self._refuse_plans(plans)

        # The numbers are taken before the engine is called and stay taken if it fails, since how far it got is
        # unknown: an experiment it half created must not be created over.
        new_numbers = [int(str(plan.name).removeprefix("exp-")) for plan in plans if not plan.regenerating]
        if new_numbers:
            study = self._read_study()
            study["last_number"] = max(new_numbers)
            self._write_study(study)

        try:
            created = self._create_experiments(plans)
        except Exception:
            # How far the engine got is unknown, so nothing new is registered: an experiment this manager has
            # never heard of is simply generated again on the next call, whereas one registered without
            # anything on disk behind it would be submitted by run_experiments() and would never be
            # generated, the check above having claimed it.
            new_names = sorted(str(plan.name) for plan in plans if not plan.regenerating)
            logger.warning(
                f"Experiment generation failed, so none of {new_names} were added to this manager. Some may "
                "already exist in the working directory, so their numbers are not given again: correcting the "
                "cause and calling this method again generates the experiments under the numbers that follow."
            )
            regenerating = sorted(str(plan.name) for plan in plans if plan.regenerating)
            if regenerating:
                logger.warning(
                    f"The experiments being regenerated, {regenerating}, are still held by this manager, "
                    "since they were already. How far the engine got through them is unknown, so some may "
                    "carry the correction and others not."
                )
            raise

        # What the study stated goes into each record, since it is what tells the experiment from the others. The
        # experiment takes copies of its own: it is compared with later calls and written into its archive's record
        # long after the choice it came from, whose dictionaries a study may still change in place.
        planned = {plan.name: plan for plan in plans}
        for name, experiment in created.items():
            experiment.changes = copy.deepcopy(planned[name].stated_changes)
            experiment.labels = copy.deepcopy(planned[name].labels)
            self.experiments[name] = experiment
            self._write_record(name)
        names = [str(plan.name) for plan in plans]
        control = self.control.provenance() if self.control is not None else None
        self._log(call, names, control=control, engine=self._engine_record())

    def _refuse_plans(self, plans: list[ExperimentPlan]) -> None:
        """Refuses the planned experiments that this manager's workflow engine can tell it could not create.

        Called with what `_create_experiments` is about to be called with, before the study takes a number for any
        of the plans. A call refused here leaves the study as it was, whereas one that fails in
        `_create_experiments` keeps its numbers, how far the engine got being unknown. So a subclass checks here
        whatever it can check without writing anything. Nothing is refused by default.

        Args:
            plans (list[ExperimentPlan]): What is about to be created, at least one plan, each with its name.

        Raises:
            Exception: Whatever the subclass refuses the plans with.
        """

    @abstractmethod
    def _create_experiments(self, plans: list[ExperimentPlan]) -> dict[str, ProfilingExperiment]:
        """Creates the planned experiments with this manager's workflow engine.

        Called once with everything one generate call creates, so that an engine which sets up many experiments in
        one invocation is invoked once, and only with what `_refuse_plans` let through. The changes made to the
        control first are `_control_options()`.
        Raising abandons the whole call and registers nothing.

        Args:
            plans (list[ExperimentPlan]): What to create. A plan marked as regenerating corrects an experiment
                this manager already holds, so the engine is to apply its changes to what is already there
                rather than start it over. A plan without a layout keeps the layout of the control, and one
                without a walltime states none beyond what its changes say.

        Returns:
            dict[str, ProfilingExperiment]: The experiments this manager is to start holding, keyed by name,
                each with the layout of its plan. The ones being regenerated are left out, being held already.
                The stated changes and the labels of each plan are put on its experiment by the caller.
        """

    @abstractmethod
    def run_experiments(self, retry_failed: bool = False) -> pd.DataFrame:
        """Runs the experiments this manager holds that have not run, with its workflow engine.

        Every NEW experiment is submitted, and so is every FAILED one where retry_failed asks for it, and each is
        marked RUNNING once the engine has taken it. The statuses are brought up to date first, since a status does
        not outlive the session and an experiment held as NEW may have run in an earlier one. The method returns
        once the experiments are submitted, without waiting for them to finish. Every other experiment is left as it
        is: one running, one that has run, one archived, and one that failed where retry_failed does not ask for it.

        Args:
            retry_failed (bool): Whether to run the experiments whose runs failed as well as the new ones. False
                (the default) runs only the new ones.

        Returns:
            pd.DataFrame: Every experiment, as status() shows them, with a first column, `outcome`, saying what became
                of each: `submitted`, or `skipped: still running`, `skipped: already run`, `skipped: already archived`
                or `skipped: its run failed (retry_failed=False)`.
        """

    def _not_submitted(self, retry_failed: bool) -> dict[str, str]:
        """Returns why run_experiments leaves each experiment it does not submit as it is.

        Every NEW experiment is submitted, and every FAILED one where retry_failed asks for it. Any other has run,
        is running or is archived, or failed and is not to be retried. The statuses are taken as they are, so a
        caller brings them up to date first.

        Args:
            retry_failed (bool): Whether run_experiments submits the FAILED experiments too.

        Returns:
            dict[str, str]: The outcome of each experiment left as it is, keyed by its name, in the order of the study:
                `skipped: still running`, `skipped: already run`, `skipped: already archived`, or
                `skipped: its run failed (retry_failed=False)`.

        Raises:
            ValueError: If an experiment has a status that is neither submitted nor skipped.
        """
        wanted = {ProfilingExperimentStatus.NEW, *([ProfilingExperimentStatus.FAILED] if retry_failed else [])}
        reasons = {
            ProfilingExperimentStatus.RUNNING: "skipped: still running",
            ProfilingExperimentStatus.DONE: "skipped: already run",
            ProfilingExperimentStatus.ARCHIVED: "skipped: already archived",
            ProfilingExperimentStatus.FAILED: "skipped: its run failed (retry_failed=False)",
        }
        outcomes = {}
        for name, exp in self.experiments.items():
            if exp.status in wanted:
                continue
            if exp.status not in reasons:
                # Every member of the enum is accounted for, so this is one added without deciding whether it is
                # submitted, which the engines would otherwise do.
                raise ValueError(f"Experiment {name} has an unknown status {exp.status}.")
            outcomes[name] = reasons[exp.status]
        return outcomes

    def archive_experiments(
        self,
        exclude_dirs: list[str] | None = None,
        exclude_files: list[str] | None = None,
        follow_symlinks: bool = False,
        overwrite: bool = False,
    ) -> pd.DataFrame:
        """Archives completed experiments to the specified archive path.

        This method will create a tar.gz archive containing relevant data from an experiment. No data will be deleted
        once an experiment is archived, but data will be parsed directly from the archive instead of the original
        experiment directory.

        Args:
            exclude_dirs (list[str] | None): Directory patterns to exclude when archiving experiments.
            exclude_files (list[str] | None): File patterns to exclude when archiving experiments.
            follow_symlinks (bool): Whether to follow symlinks when archiving experiments. Defaults to False.
            overwrite (bool): Whether to overwrite existing archives. Defaults to False.

        The record in each archive states the number of CPUs of the experiment. Where the count cannot be read, the
        record leaves it null, with a warning, and the experiment is archived all the same.

        Returns:
            pd.DataFrame: Every experiment, as status() shows them, with a first column, `outcome`, saying what became
                of each: `archived`, or `skipped: not yet run`, `skipped: still running`, `skipped: its run failed` or
                `skipped: already archived`.

        Raises:
            ValueError: If the archive directory is the working directory, if its study file records a history
                that the working directory's does not begin with, as where it holds the archives of another study, or
                if an experiment has a status that is neither archived nor skipped. Nothing is archived when it is
                raised for either directory.
            FileExistsError: If an experiment to archive already has an archive and overwrite is False.
        """
        # The study file is copied beside the archives, which it cannot be where they are its own directory. Refused
        # before anything is archived, rather than once every experiment is.
        if self.archive_dir.resolve() == self.work_dir.resolve():
            raise ValueError(
                f"The archive directory '{self.archive_dir}' is the working directory '{self.work_dir}'. Archiving "
                "copies the study file of the working directory into the archive directory, so that the study is "
                "still there once the working directory is gone, and the two must be different directories. Create "
                "the manager with an archive directory of its own."
            )
        # Again, since another study may have archived into the directory since this manager was built.
        self._refuse_another_study()
        # Only DONE experiments are archived, so a run that finished since the last look should be counted
        # among them rather than skipped as still running.
        self.update_statuses()
        outcome = {
            ProfilingExperimentStatus.NEW: "skipped: not yet run",
            ProfilingExperimentStatus.RUNNING: "skipped: still running",
            ProfilingExperimentStatus.DONE: "archived",
            ProfilingExperimentStatus.FAILED: "skipped: its run failed",
            ProfilingExperimentStatus.ARCHIVED: "skipped: already archived",
        }
        outcomes = {}
        for name, exp in self.experiments.items():
            if exp.status not in outcome:
                # As in _not_submitted: a status added without deciding what archiving does with it.
                raise ValueError(f"Experiment {name} has an unknown status {exp.status}.")
            outcomes[name] = outcome[exp.status]

        self.archive_dir.mkdir(parents=True, exist_ok=True)
        for branch, exp in self.experiments.items():
            if exp.status == ProfilingExperimentStatus.DONE:
                # The run is over, so the count can no longer change. Kept in the archive's record, it is not
                # read out of the tarball again. A count that cannot be read now is left to be read from the
                # tarball when the experiment is parsed, rather than stopping the other experiments being archived,
                # whatever the reader raised: a YAML parser raises errors of its own.
                try:
                    self._ncpus(branch)
                except Exception as error:
                    logger.warning(
                        f"The number of CPUs of experiment '{branch}' could not be read ({error}), so the record in "
                        "its archive leaves it null. It is read from the archive when the experiment is parsed."
                    )
            exp.archive(
                self.archive_dir / branch,
                exclude_dirs=exclude_dirs,
                exclude_files=exclude_files,
                follow_symlinks=follow_symlinks,
                overwrite=overwrite,
                record=exp.record(self.work_dir),
            )

        # The study goes with its archives, so that it can still be told once the working directory is gone.
        study_file = self.work_dir / STUDY_FILENAME
        if study_file.is_file():
            _write_whole(self.archive_dir / STUDY_FILENAME, study_file.read_text())
        return self._table(outcomes)

    def add_experiment_from_directory(self, name: str, path: Path | str, labels: dict | None = None) -> None:
        """Adds an existing experiment from the specified directory.

        Note that the directory must already exist on disk and be inside the working directory. Also, the experiment
        will be marked as DONE, so any runs associated with the experiment must already be completed.

        The experiment keeps the name it is given, and gets a record in `<work_dir>/<name>`, from which a manager
        built later finds it again. The history entry of the call records which versions its runs used, as the
        workflow engine recorded them, where it recorded any. Where the working directory cannot be written, as a
        colleague's study may not be, the experiment is added in this session only, with a warning. It is then added
        again in each session until it is archived, since a manager built later finds an archived experiment, and
        adding an experiment under the name of one the study holds is refused. Any other error writing the study, such
        as a full disk, is raised, and the experiment is not added, so that it can be added again once the error is
        fixed.

        Args:
            name (str): Name of the experiment: the name of a single directory, other than one of the form
                `exp-<digits>`, which is what generated experiments are named.
            path (Path | str): Path to the experiment directory, absolute or relative to the working directory. A
                `~` is expanded to the home directory.
            labels (dict | None): The study's own keys and values for this experiment, as JSON values. None (the
                default) gives it none.

        Raises:
            ValueError: If the name is not that of a single directory, is of the form generated experiments are
                given or is that of an experiment the study holds, if the specified path does not exist, is not a
                directory, or is not inside the working directory, or if the labels are not JSON values or one has a
                key of `RESERVED_LABELS`. Nothing is added when it is raised.
        """
        self._refuse_added_name(name)
        path = Path(path).expanduser()
        if not path.is_absolute():
            path = self.work_dir / path
        if not path.is_dir():
            raise ValueError(f"Experiment path '{path}' does not exist or is not a directory.")
        if not path.resolve().is_relative_to(self.work_dir.resolve()):
            raise ValueError(f"Experiment path '{path}' is not inside the working directory '{self.work_dir}'.")
        experiment = ProfilingExperiment(path=path, labels=labels, complete=True)
        self._add_experiment(name, experiment, "add_experiment_from_directory")

    def forget_experiment(self, name: str) -> None:
        """Forgets an experiment, without deleting any of its files.

        This removes the experiment from the manager's tracking, together with its record in the working directory,
        and adds the call to the history of the study, so that a manager built later does not find it there again.
        It does not delete any of the experiment's own files, nor its archive: a manager built later still finds an
        experiment that was archived, from its tarball in the archive directory. delete_experiments is the one that
        deletes the files.

        Where the working directory cannot be written, as a colleague's study may not be, the experiment is
        forgotten in this session only, with a warning that says whether a manager built later finds it again. Any
        other error writing the study, such as a full disk, is raised, with the experiment still held.

        Args:
            name (str): Name of the experiment to forget.
        """
        if name in self.experiments:
            # The working directory first, so that the experiment is still held if writing it fails part way, and the
            # history before the record, so that whichever write fails, the record is still there for the warning to
            # say that a manager built later finds the experiment again.
            try:
                self._log("forget_experiment", [name])
                self._remove_record(name)
            except OSError as error:
                if not _cannot_write(error):
                    raise
                if self._found_later(name):
                    logger.warning(
                        f"Could not update the working directory '{self.work_dir}' ({error}), so experiment '{name}' "
                        "is forgotten in this session only: a manager built later finds it again."
                    )
                else:
                    logger.warning(
                        f"Could not update the working directory '{self.work_dir}' ({error}), so the history does not "
                        f"say that experiment '{name}' was forgotten. A manager built later does not find it, since it "
                        "has neither a record nor an archive that can be read."
                    )
            del self.experiments[name]
        else:
            logger.warning(f"Experiment '{name}' not found; cannot forget it.")

    @abstractmethod
    def _delete_experiments(self, names: list[str], dry_run: bool, **kwargs) -> None:
        """Deletes the on-disk artifacts of the experiments selected for deletion.

        This is the runner-specific counterpart to delete_experiments, which handles selection, validation and
        manager-state bookkeeping. The whole selection comes at once, and while this runs the manager still holds
        every experiment, so that what the selected ones share with the rest can be told apart. Implementations
        should only remove files and, when dry_run is True, log what would be removed without making any changes.

        Args:
            names (list[str]): Names of the experiments to delete, at least one. Guaranteed to be managed by this
                instance.
            dry_run (bool): If True, log what would be deleted without making any changes.
            **kwargs: Runner-specific options forwarded verbatim from delete_experiments.
        """

    def delete_experiments(
        self,
        experiments: list[str] | None = None,
        all_experiments: bool = False,
        dry_run: bool = False,
        **kwargs,
    ) -> None:
        """Deletes experiments and removes them from the manager.

        The selection, validation and manager-state bookkeeping are handled here, while the actual on-disk deletion is
        delegated to the runner-specific _delete_experiments method.

        An archived experiment is refused: its archive is not deleted, and a manager built later would find it again
        from there.

        Args:
            experiments (list[str] | None): List of experiment names to delete.
            all_experiments (bool): If True, deletes all experiments managed by this instance.
            dry_run (bool): If True, logs what would be deleted without making any changes. Defaults to False.
            **kwargs (Any): Runner-specific options forwarded to _delete_experiments.

        Raises:
            ValueError: If both experiments and all_experiments are specified, or neither is, if any of the
                experiments is archived, or if the workflow engine refuses to delete one of them as it stands. Nothing
                is deleted when it is raised.
            KeyError: If any experiment name is not managed by this instance.
        """
        if all_experiments and experiments is not None:
            raise ValueError("Pass either experiments=[...] or all_experiments=True, not both.")
        if not all_experiments and not experiments:
            raise ValueError("No experiments specified. Pass either experiments=[...] or all_experiments=True.")
        existing = set(self.experiments.keys())
        names_to_delete = list(self.experiments) if all_experiments else list(dict.fromkeys(experiments or ()))
        unmanaged = set(names_to_delete) - existing
        if unmanaged:
            raise KeyError(
                f"Experiments {unmanaged} are not managed by this manager "
                f"(existing: {existing}). Please check the names and try again."
            )
        if not names_to_delete:
            return
        # An archive is the one copy of an experiment that is kept, and a manager built later finds the experiment
        # again from it, so deleting the rest would not delete the experiment. The archive is the user's to delete.
        archived = [
            name for name in names_to_delete if self.experiments[name].status == ProfilingExperimentStatus.ARCHIVED
        ]
        if archived:
            raise ValueError(
                f"Experiments {archived} are archived, and delete_experiments does not delete archives, from which a "
                "manager created later finds them again. Nothing was deleted. To delete one, remove its archive "
                f"'<name>.tar.gz' from '{self.archive_dir}' by hand, create the manager again, and delete the "
                "experiment with it if it is still in the working directory. Otherwise, leave the archived ones out."
            )

        self._delete_experiments(names_to_delete, dry_run=dry_run, **kwargs)

        if dry_run:
            return

        for name in names_to_delete:
            self._remove_record(name)
            del self.experiments[name]
        self._log("delete_experiments", names_to_delete)

    @staticmethod
    def _parse_optional(log: ProfilingLog, ncpus: int | None) -> xr.Dataset | None:
        """Parses an optional log, or says why it was skipped.

        Args:
            log (ProfilingLog): The log, which a run need not have written.
            ncpus (int | None): The number of CPUs of the experiment's job, or None where it is not known.

        Returns:
            xr.Dataset | None: The parsed log, or None if it was skipped.
        """
        try:
            return log.parse(ncpus=ncpus)
        except FileNotFoundError:
            logger.info(f"Optional profiling log '{log.filepath}' not found. Skipping.")
        except ValueError as e:
            # A parser raises ValueError on a log it cannot read. An optional log is often one in another format: a
            # Rose suite hands every parser the log of every task, and a run may be configured not to write the timers
            # its log holds. It can also be one in the parser's format that it can only partly read, or that it misread
            # into data ProfilingLog refuses, which the ValueError does not tell apart, so the message names what was
            # said rather than a cause.
            logger.info(f"Optional profiling log '{log.filepath}' could not be read by its parser ({e}). Skipping.")
        except Exception as e:
            # A warning, unlike a log that is not there or that its parser cannot read: the parser failed in a way it
            # does not mean to, which is one to look into before the log is missed from a plot.
            logger.warning(
                f"Failed to parse optional profiling log '{log.filepath}' with exception:\n    {e}\nSkipping."
            )
        return None

    def parse_profiling_data(self) -> ProfilingResults:
        """Parses the profiling logs of every finished experiment, and returns them as results.

        The statuses are brought up to date first, so that a run that finished since the last look is parsed. Every
        experiment that is DONE or ARCHIVED is parsed. Every other one is passed over with a warning, and the results
        say why in their `skipped`.

        Experiments that ran several times produce one set of profiling logs per run. In that case the parsed
        datasets are concatenated along a 'run' dimension, coordinated by the number the workflow engine gives each
        run. Experiments with a single run are stored without a 'run' dimension, so that they can be used
        directly. The results' select_best_run() or aggregate_runs() reduce the 'run' dimension before plotting.
        Note that if all but one run fail to produce a log, the result has no 'run' dimension.

        While the directory of an experiment is open, the number of CPUs its job occupied and the layout it ran are read
        too, since the selections and the plots need them, unless the experiment has them already, as the record of an
        archived experiment gives both, and that of one generated from a layout gives the layout. One that cannot be
        read is kept with the reason, which a selection or a plot that needs it raises with the name of the experiment.
        Both are kept on the experiment, so they are read once. The CPUs are read before the logs, and each log is
        checked against them, as ProfilingLog.parse() describes: a log whose data contradicts its metrics is refused as
        one its parser cannot read. The logs of an engine whose jobs are of several sizes, such as the tasks of a Cylc
        suite, are checked without the CPUs. So are those of an experiment whose runs the engine cannot show were jobs
        of one size, such as Payu runs whose job files record different requests. Whatever else the workflow engine
        reads out of the experiment's files, its attributes, is read at every call and kept on the results only, as
        `ParsedExperiment.attrs`: the record does not hold them.

        Every call parses the logs again and returns new results. Those an earlier call returned are left as they
        were.

        Returns:
            ProfilingResults: The profiling data of every finished experiment, with its labels, its layout and its
                number of CPUs.

        Raises:
            Exception: Whatever the parser of a log that is not optional raises, or the ValueError of
                ProfilingLog.parse() for such a log whose parser read no region, or whose data contradicts its
                metrics, with a note naming the experiment.
        """
        # A run that finished since the last look is one whose data is wanted now, so ask before deciding
        # which experiments have any.
        self.update_statuses()

        parsed: dict[str, ParsedExperiment] = {}
        skipped: dict[str, str] = {}
        for exp_name, exp in self.experiments.items():
            if exp.status not in (ProfilingExperimentStatus.DONE, ProfilingExperimentStatus.ARCHIVED):
                logger.warning(
                    f"Experiment '{exp_name}' is not completed (status: {exp.status.name}). Skipping parsing profiling "
                    "data."
                )
                skipped[exp_name] = f"its status is {exp.status.name}"
                continue
            logger.info(f"Parsing profiling data for experiment '{exp_name}'.")
            with exp.directory() as (exp_path, run_path):
                # The CPUs are read first, since a log is checked against them where they bound the job that wrote it.
                ncpus_error = self._read_ncpus(exp, exp_path, run_path)
                bound = self._one_job_writes_every_log and self._runs_of_one_size(exp_path, run_path)
                try:
                    data = self._parse_logs(exp_path, run_path, exp.ncpus if bound else None)
                except Exception as error:
                    # The path of an archived experiment's log is gone by the time the error is read.
                    error.add_note(f"While parsing the logs of experiment '{exp_name}'.")
                    raise
                layout_error = self._read_layout(exp, exp_path, run_path)
                attrs, attrs_error = self._read_attrs(exp_path, run_path)
            parsed[exp_name] = ParsedExperiment(
                data, exp.labels, exp.layout, exp.ncpus, layout_error, ncpus_error, attrs, attrs_error
            )
        return ProfilingResults(self.application, parsed, skipped)

    def _parse_logs(self, exp_path: Path, run_path: Path | None, ncpus: int | None) -> dict[str, xr.Dataset]:
        """Returns the profiling data of the logs of one experiment, keyed by log name.

        Args:
            exp_path (Path): Path to the experiment directory, extracted where it is archived.
            run_path (Path | None): Optional path to a separate runs directory.
            ncpus (int | None): The number of CPUs of the experiment's job, which each log is checked against, or
                None where it is not known.

        Returns:
            dict[str, xr.Dataset]: The data of each log, with a 'run' dimension where several runs produced it.

        Raises:
            Exception: Whatever the parser of a log that is not optional raises, or the ValueError of
                ProfilingLog.parse() for such a log whose parser read no region, or whose data contradicts its
                metrics.
        """
        data = {}
        for log_name, run_logs in self.profiling_logs(exp_path, run_path).items():
            datasets: dict[int, xr.Dataset] = {}
            for run, log in run_logs.items():
                logger.info(f"Parsing {log_name} profiling log for run {run}: {log.filepath}. ")
                dataset = self._parse_optional(log, ncpus) if log.optional else log.parse(ncpus=ncpus)
                if dataset is None:
                    continue
                datasets[run] = dataset
                logger.info(" Done.")
            # A single run is stored as is; several runs are concatenated along a new 'run' dimension.
            if len(datasets) == 1:
                data[log_name] = next(iter(datasets.values()))
            elif datasets:
                data[log_name] = xr.concat(
                    [ds.expand_dims({"run": [run]}) for run, ds in sorted(datasets.items())],
                    dim="run",
                    join="outer",
                )
        return data

    def _read_ncpus(self, experiment: ProfilingExperiment, exp_path: Path, run_path: Path | None) -> str | None:
        """Reads the number of CPUs of an experiment being parsed, unless it has it already.

        Args:
            experiment (ProfilingExperiment): The experiment, which is given the count.
            exp_path (Path): Path to its directory, which is open.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            str | None: Why the count could not be read, or None where it was, or was known already.
        """
        if experiment.ncpus is None:
            try:
                experiment.ncpus = self.parse_ncpus(exp_path, run_path)
            # Whatever the reader raises: a YAML parser raises errors of its own, as the namelist and NUOPC parsers
            # that read a layout do, and one experiment whose count cannot be read stops no other analysis, the reason
            # being raised by the reader that needs it. The reason names the type of the error, which its message
            # alone, such as a KeyError's quoted key, may not.
            except Exception as error:
                return f"{type(error).__name__}: {error}"
        return None

    def _read_layout(self, experiment: ProfilingExperiment, exp_path: Path, run_path: Path | None) -> str | None:
        """Reads the layout of an experiment being parsed back out of its files, unless it has one already.

        An experiment generated from a layout search already carries the layout it was generated from, in this
        session and, through its record, in every later one. It is the whole of it, and nothing else on disk says
        more. Only an experiment that was given no layout is read back from its configuration.

        Args:
            experiment (ProfilingExperiment): The experiment, which is given the layout.
            exp_path (Path): Path to its directory, which is open.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            str | None: Why the layout could not be read, or None where it was, or was known already, or where its
                files do not state one.
        """
        if experiment.layout is None:
            try:
                experiment.layout = self._parse_layout(exp_path, run_path)
            # Whatever the reader raises, as for the count of CPUs.
            except Exception as error:
                return f"{type(error).__name__}: {error}"
        return None

    def _read_attrs(self, exp_path: Path, run_path: Path | None) -> tuple[dict[str, Any], str | None]:
        """Reads the attributes of an experiment being parsed.

        Args:
            exp_path (Path): Path to its directory, which is open.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            tuple[dict[str, Any], str | None]: The attributes, none where they could not be read, and why they could
                not be read, or None where they were.
        """
        try:
            return self._parse_attrs(exp_path, run_path), None
        # Whatever the reader raises, as for the count of CPUs: only what computes from them needs them, and it says why
        # they are missing.
        except Exception as error:
            return {}, f"{type(error).__name__}: {error}"

    def _ncpus(self, exp_name: str) -> int:
        """Returns the number of CPUs occupied by an experiment, parsing it at most once.

        The count is kept on the experiment itself, so it lasts exactly as long as the experiment does: an
        experiment added under a name used by a deleted one is parsed afresh rather than inheriting what the
        old one used. An archived experiment has the count its record states, which archive_experiments put
        there, instead of having its tarball extracted to read the same answer back.

        Args:
            exp_name (str): Name of the experiment.

        Returns:
            int: Number of CPUs the experiment occupied, as reported by parse_ncpus.
        """
        experiment = self.experiments[exp_name]
        if experiment.ncpus is None:
            with experiment.directory() as (exp_path, run_path):
                experiment.ncpus = self.parse_ncpus(exp_path, run_path)
        return experiment.ncpus

    def _parse_layout(self, path: Path, run_path: Path | None) -> ComponentLayout | None:
        """Returns the layout an experiment ran, read back out of its configuration files.

        The application reads the files, and which files those are is the workflow engine's: those of the
        experiment directory, unless a subclass knows of a copy the run kept, as a Cylc run keeps the
        configuration it used.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            ComponentLayout | None: The layout, or None if the files do not say.
        """
        return self.application.parse_layout(path)

    def _parse_attrs(self, path: Path, run_path: Path | None) -> dict[str, Any]:
        """Returns what else the workflow engine reads out of an experiment's files, besides its layout and its CPUs.

        These are the experiment's attributes, keyed by name, which the functions computing from the results read
        from `ParsedExperiment.attrs`. An engine whose experiments have such attributes overrides this. The default
        reads none.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            dict[str, Any]: The attributes, keyed by name.
        """
        return {}

    def _runs_of_one_size(self, path: Path, run_path: Path | None) -> bool:
        """Returns whether every run of an experiment was a job of the size that `parse_ncpus` reports.

        The logs of an experiment are checked against its CPUs only where they were, since the log of a run in a
        larger job can name a PE beyond them. An engine that records the size of each run's job overrides this, so
        that the logs of an experiment whose runs were jobs of other sizes are checked without the CPUs. The default
        answers yes, as is true of the runs of a generated experiment, which all run its one layout.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            bool: True where every run was a job of that size.
        """
        return True

    def status(self) -> pd.DataFrame:
        """Returns where every experiment of the study is, asking the workflow engine afresh.

        A status is not stored, so this is how a notebook sees which experiments have run, finished or failed,
        whichever session it is in. The labels are columns of their own, since the names of the experiments say
        nothing about them.

        Returns:
            pd.DataFrame: One row for each experiment, indexed by its name, with its status, the CPUs its job
                occupied, the key of the layout it was given, and one column for each label. The layout of one
                generated without a layout is `keeps the layout of the control`. A value that is not known, as the
                CPUs of a job that has not run or a label the experiment does not have, is `<NA>` in a column of
                numbers and empty in one of text.
        """
        self.update_statuses()
        return self._table()

    def _table(self, outcomes: Mapping[str, str] | None = None) -> pd.DataFrame:
        """Returns experiments as status() shows them, with the statuses they have.

        A call that acts on the study returns what became of each experiment it looked at, those it left as they were
        included, so that a call that did nothing says why.

        Args:
            outcomes (Mapping[str, str] | None): What a call did with each experiment it looked at, or why it left it
                as it was, keyed by its name. Only those experiments are shown, with their outcome in a first column,
                `outcome`. None (the default) shows every experiment, without the column.

        Returns:
            pd.DataFrame: One row for each experiment, in the order of the study.
        """
        names = list(self.experiments) if outcomes is None else [name for name in self.experiments if name in outcomes]
        rows = []
        for name in names:
            experiment = self.experiments[name]
            # A table is how the experiments are looked at, so a layout of another application is said to be one,
            # as the manager's repr says it, and nothing is raised.
            try:
                key = self.layout_key(name)
            except ValueError:
                key = f"not a layout of {self.application.name}"
            # An experiment whose changes are known was generated, and without a layout where it was given none. One
            # added by hand, or archived before experiments had records, has a layout that is not known.
            if key is None and experiment.changes is not None:
                key = _CONTROL_LAYOUT
            row = {"experiment": name} if outcomes is None else {"experiment": name, "outcome": outcomes[name]}
            row |= {"status": experiment.status.name, "ncpus": experiment.ncpus, "layout": key}
            rows.append(_with_labels(row, experiment.labels))
        columns = ["experiment", *([] if outcomes is None else ["outcome"]), "status", "ncpus", "layout"]
        return _frame(rows, columns, integers=("ncpus",)).set_index("experiment")

    def update_statuses(self) -> None:
        """Brings the status of every experiment up to date with the state its run actually reached.

        Every experiment is consulted but the archived ones, and each of the others for its own reason. A
        status lives in memory and so does not outlive the session, which means NEW says only that this
        manager has not submitted the experiment, not that it has never run. A failed experiment may have been
        fixed and run again by hand. A finished one may have been run again deliberately - parse_status reads
        the newest run, so a run under way reads back as running, which is what keeps parse_profiling_data off
        its half-written output and archive_experiments from tarring it mid-run.

        Only an archived experiment is settled: its tarball does not change, the directory it was made from
        may be gone, and asking would mean extracting the archive to be told what is already known.

        The answer is never cached, unlike the CPU count in _ncpus - a count does not change once a run is
        over, whereas the whole point of a status is that it does.

        An experiment whose state cannot be determined is left as it stands, so an experiment not yet run and
        one whose records cannot be read both simply keep the status they had.
        """
        for name, experiment in self.experiments.items():
            if experiment.status == ProfilingExperimentStatus.ARCHIVED:
                continue
            with experiment.directory() as (exp_path, run_path):
                status = self.parse_status(exp_path, run_path)
            if status is None:
                logger.debug(f"Could not determine the state of the run of experiment '{name}'. Leaving it be.")
                continue
            if status != experiment.status:
                logger.info(f"Experiment '{name}' is now {status.name}.")
                experiment.status = status
