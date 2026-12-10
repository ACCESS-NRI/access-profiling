# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""Profiling studies of applications driven by Payu, such as the ACCESS models ACCESS-ESM1.6 and ACCESS-OM3.

`PayuManager` is the manager for every application Payu runs: it generates experiments as branches of a clone of the
control with the experiment generator, runs them with the experiment runner, and reads back what Payu and the
scheduler recorded about each run - the CPUs it occupied, the state it reached and the profiling logs it wrote. What
is being profiled arrives as a `PayuConfiguration`.
"""

import hashlib
import json
import logging
import os
import posixpath
import re
import subprocess
from pathlib import Path

import pandas as pd
from access.config import YAMLParser
from experiment_generator.experiment_generator import ExperimentGenerator
from experiment_runner.experiment_runner import ExperimentRunner

from access.profiling.control import ControlSource
from access.profiling.experiment import RECORD_FILENAME, ExperimentPlan, ProfilingLog
from access.profiling.manager import ProfilingExperiment, ProfilingExperimentStatus, ProfilingManager
from access.profiling.payu_configuration import PayuConfiguration
from access.profiling.payujson_parser import PayuJSONProfilingParser
from access.profiling.run_length import MODEL_YEARS

logger = logging.getLogger(__name__)

# The name Payu gives the output directory of a run, the run number following it in three digits or more.
_OUTPUT_DIR = re.compile(r"output([0-9]{3,})")

# What experiment-runner counts as a run an experiment has done, in its archive.
_RUNNER_OUTPUTS = "output[0-9][0-9][0-9]*"

# The defaults Payu applies to queue and ncpus in payu.subcommands.run_cmd.runcmd, which _requested_ncpus mirrors.
# They are copied rather than imported because Payu states them as bare literals in the body of that function, and
# exposes them nowhere: if Payu ever changes them, these have to follow.
_PAYU_DEFAULT_QUEUE = "normal"
_PAYU_DEFAULT_NCPUS = 1

# The cores of a node of each queue: the node size Payu takes where config.yaml states no platform.nodesize, and
# requires it to equal where it does. Payu maps each queue to the topology of its nodes in
# payu.schedulers.pbs.PBS.QUEUE_MAPS, and PBS.get_queue_node_shape counts the cores of those nodes in what pbsnodes
# reports. These are the queues of that map, with the cores of their nodes on Gadi (Cascade Lake, Sapphire Rapids,
# Broadwell and Skylake), since pbsnodes is not there to ask when the logs are read. Payu submits to no queue missing
# from the map: if it maps more, they have to be added here.
_PAYU_QUEUE_NODE_SIZES = {
    "normal": 48,
    "express": 48,
    "normalsr": 104,
    "expresssr": 104,
    "normalbw": 28,
    "expressbw": 28,
    "normalsl": 32,
}


def _study_laboratory(lab_dir: Path, model_type: str, work_dir: Path) -> Path:
    """Returns the Payu laboratory of the study whose working directory is given, under the user's `lab_dir`.

    The study's own directory is named after the model and a digest of the working directory: the same in every
    session of a study, and different for another study, so that one `lab_dir` can hold the laboratories of any
    number of studies without two of them sharing one.

    Args:
        lab_dir (Path): The directory the user chose for the laboratories of their studies.
        model_type (str): The model type identifier, as Payu defines it.
        work_dir (Path): The working directory of the study.

    Returns:
        Path: The study's laboratory, absolute: `<lab_dir>/<model type>-<8 hex digits>`.
    """
    digest = hashlib.sha256(str(work_dir.resolve()).encode()).hexdigest()[:8]
    return lab_dir.resolve() / f"{model_type}-{digest}"


def _refuse_payu_lab_path() -> None:
    """Refuses to have Payu act while `PAYU_LAB_PATH` is set in the environment.

    Payu takes the laboratory from this variable before `config.yaml`, but only where the variable is set: in the
    Payu steps this process runs on the login node. experiment-runner submits `payu run` with no laboratory, so the
    PBS job never receives it and reads `config.yaml`. The links the manager reads through would then lead to a
    laboratory the runs never write to, and a hard sweep would act on a laboratory other studies may share.

    Raises:
        RuntimeError: If `PAYU_LAB_PATH` is set.
    """
    if "PAYU_LAB_PATH" in os.environ:
        raise RuntimeError(
            f"PAYU_LAB_PATH is set, to '{os.environ['PAYU_LAB_PATH']}'. Payu would use it instead of the laboratory "
            "that each experiment's config.yaml states, but only on this node: the PBS job never receives it. Unset "
            "it, for example with `del os.environ['PAYU_LAB_PATH']` in a notebook, and try again."
        )


def _refuse_no_start_point(control: ControlSource) -> None:
    """Refuses a control that states no start point, which the Payu experiment generator cannot clone.

    Args:
        control (ControlSource): The control.

    Raises:
        ValueError: If the control states no start point.
    """
    if control.start_point is None:
        raise ValueError(
            f"The control {control.label!r} states no start point. The Payu experiment generator "
            "clones the control and branches every experiment from a particular state of it, so it has "
            "to be told which: give the control a tag, a branch, a commit or a revision."
        )


def _refuse_config_yaml_spelling(changes: dict) -> None:
    """Refuses the changes of a plan that name `config.yaml` by another spelling of its path, such as `./config.yaml`.

    The manager reads the laboratory, the experiment and the walltime under `config.yaml` alone, so changes keyed
    otherwise would escape those refusals. The generator writes `./config.yaml` to the same file, beside the changes
    keyed `config.yaml` rather than merged with them, and drops `config.yaml/`, since it chooses how to write a file by
    the suffix of its key.

    Args:
        changes (dict): Changes keyed by file, in the generator's format.

    Raises:
        ValueError: If a key names `config.yaml` but is not spelled so.
    """
    for key in changes:
        if key != "config.yaml" and posixpath.normpath(key) == "config.yaml":
            raise ValueError(
                f"The changes of an experiment name config.yaml as {key!r}. The manager reads what Payu is told of the "
                "laboratory, the experiment and the walltime under 'config.yaml' alone, so write the key as "
                "'config.yaml'."
            )


def _refuse_control_paths(changes: dict) -> None:
    """Refuses changes made to the control keyed by a path that is not that of a file in the clone, as Git writes it.

    The generator applies a change to the control only where its key is the exact path of a file in the clone,
    relative to it, since it looks each file up by that path, and drops any other without a word. The experiments
    would then run without the change. A key naming a file the control does not have is dropped too, but that
    cannot be told before the clone exists.

    Args:
        changes (dict): Changes keyed by file, in the generator's format.

    Raises:
        ValueError: If a key is an absolute path, or a relative one written otherwise than as it normalises.
    """
    for key in changes:
        if posixpath.isabs(key) or posixpath.normpath(key) != key:
            raise ValueError(
                f"The changes made to the control name the file {key!r}. experiment-generator applies a change to "
                "the control only where its key is the path of a file of the clone, relative to it and written as "
                f"Git writes it, and drops any other without a word. Write the key as the path relative to the "
                f"control, such as {posixpath.normpath(key).lstrip('/')!r}."
            )


def _generator_config(
    model_type: str,
    control: ControlSource,
    work_dir: Path,
    repository_directory: str,
    control_options: dict,
    perturbations: dict,
) -> dict:
    """Returns the configuration the experiment generator is run with.

    The generator clones the control into the working directory, under the repository directory, at the
    control's start point, and branches `ctrl` from it; the control options are applied to that branch, and
    then each perturbation becomes a branch of its own.

    Args:
        model_type (str): The model type identifier, as Payu defines it.
        control (ControlSource): Where the control comes from. Must state a start point.
        work_dir (Path): The working directory of the study.
        repository_directory (str): The name the clone takes under the working directory.
        control_options (dict): The changes made to the control before any experiment is created from it,
            keyed by file.
        perturbations (dict): The perturbation blocks, keyed by experiment number.

    Returns:
        dict: The configuration.

    Raises:
        ValueError: If the control states no start point.
    """
    _refuse_no_start_point(control)
    return {
        "model_type": model_type,
        "repository_url": control.origin,
        "start_point": control.start_point,
        "test_path": str(work_dir),
        "repository_directory": repository_directory,
        "control_branch_name": "ctrl",
        "Control_Experiment": control_options,
        "Perturbation_Experiment": perturbations,
    }


def clone_control(work_dir: Path | str, control: ControlSource, model_type: str) -> Path:
    """Clones a control into a working directory, the way generating a study does, and returns where it is.

    A configuration can be read out of a control's own files, with `from_control`, but the manager that
    profiles it cannot be built before the configuration is, and it is the manager's generation that clones
    the control. This makes the same clone first: under the control's directory in the working directory, at
    the control's start point, on a branch `ctrl`, through the experiment generator, so that generating the
    study finds the clone there and reuses it. A control already cloned is left as it is. This is the one place
    the package fetches anything, and it is called explicitly: a control that needs credentials prompts here,
    from a terminal, rather than from a configuration being built. An `ExistingDirectoryControlSource` needs
    no clone: its files are read from `control.path`.

    Args:
        work_dir (Path | str): The working directory of the study. A `~` is expanded to the home directory.
        control (ControlSource): Where the control comes from. Must state a start point.
        model_type (str): The model type identifier, as Payu defines it: the `model_type` of the configuration
            the control is to be read into, which the generator checks against Payu's list of models.

    Returns:
        Path: The clone, `work_dir / control.directory`.

    Raises:
        ValueError: If the control states no start point.
    """
    work_dir = Path(work_dir).expanduser()
    ExperimentGenerator(_generator_config(model_type, control, work_dir, control.directory, {}, {})).run()
    return work_dir / control.directory


def _walltime_string(hours: float) -> str:
    """Returns a walltime in hours as the HH:MM:SS string a Payu configuration states it in.

    The seconds are rounded rather than truncated, and the hours are left to run past 24 rather than becoming
    a count of days. Formatting a timedelta gets both wrong: an hour count whose seconds are not whole leaves
    a fraction behind, so 0.12345 hours reads as "0:07:24.420000", and a day or more is written out as
    "1 day, 1:00:00". A scheduler reads neither.

    Args:
        hours (float): Walltime to request, in hours.

    Returns:
        str: The walltime as HH:MM:SS, the hours unpadded and counting past 24.
    """
    hours_part, remainder = divmod(round(hours * 3600), 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{hours_part}:{minutes:02d}:{seconds:02d}"


class PayuManager(ProfilingManager[PayuConfiguration]):
    """Profiling of any application driven by Payu, such as the ACCESS models.

    One class for every application Payu runs: what is being profiled arrives as a PayuConfiguration, so
    ACCESS-ESM1.6 and ACCESS-OM3 are two values rather than two subclasses. What is written here is the engine - the
    experiment generator and runner, Payu's own output layout, and the job records the scheduler leaves
    behind - and none of it is any one application's.

    Args:
        work_dir (Path | str): Working directory where profiling experiments will be generated and run. A `~`
            is expanded to the home directory.
        archive_dir (Path | str): Directory where completed experiments will be archived. A `~` is expanded
            to the home directory.
        application (PayuConfiguration): The application being profiled.
        control (ControlSource | None): Where the control every experiment perturbs comes from.
            None (the default) is enough to read and plot experiments that already exist.
        lab_dir (Path | str | None): Directory, on the scratch file system, to put the study's Payu laboratory in:
            Payu runs the study's experiments in `<lab_dir>/<model type>-<8 hex digits>`, and keeps their outputs
            there. One directory can hold the laboratories of any number of studies. A `~` is expanded to the home
            directory. None (the default) is enough to read, plot, archive and delete experiments that already
            exist, but not to generate any.
        control_options (dict | None): Changes made to the control before any experiment is branched from it, in
            the experiment generator's format and keyed by file, such as `{"config.yaml": {"umask": 0o2}}`. The
            generator applies them as they are rather than branch by branch, so a list is given as it is to be
            merged: wrapped in another list, as in the changes of a configuration choice, it would become the
            control's first item. They are merged over the control changes of the application, and may not name a
            `laboratory`, which is the study's own, nor an `experiment`, which the manager gives the control. None
            (the default) makes none beyond the application's.
    """

    def __init__(
        self,
        work_dir: Path | str,
        archive_dir: Path | str,
        application: PayuConfiguration,
        control: ControlSource | None = None,
        *,
        lab_dir: Path | str | None = None,
        control_options: dict | None = None,
    ):
        super().__init__(work_dir, archive_dir, application, control, control_options=control_options)
        self.lab_dir = Path(lab_dir).expanduser() if lab_dir is not None else None

    @property
    def laboratory(self) -> Path | None:
        """Returns the Payu laboratory the study's experiments are generated to run in.

        Returns:
            Path | None: The laboratory, absolute: `<lab_dir>/<model type>-<8 hex digits>`, the digits being the
                same in every session of the study and different for another one. None without a `lab_dir`.
        """
        if self.lab_dir is None:
            return None
        return _study_laboratory(self.lab_dir, self.application.model_type, self.work_dir)

    def _engine_record(self) -> dict:
        """Returns what Payu adds to the history entry of a call that generated experiments.

        Returns:
            dict: The laboratory the experiments run in, which a later session with no `lab_dir` cannot work out,
                and the changes made to the control.
        """
        laboratory = self.laboratory
        return {"laboratory": None if laboratory is None else str(laboratory), **super()._engine_record()}

    def _run_directory(self, names: list[str]) -> str:
        """Returns the name of the directory the runner is to run each experiment from, under `<work_dir>/<name>`.

        The runner is given one name for the whole call. It runs each experiment at `<work_dir>/<name>/<directory>`,
        cloning the experiment's branch there from `<work_dir>/<directory>` where it is not there yet. The name is the
        control's, where the manager has one. Without a control it is read from where the records put the experiments,
        as `_clone_directory` reads it, since a study can clone its control under any name: from a generated experiment
        of the call where there is one, since an added one can be anywhere.

        Args:
            names (list[str]): Names of the experiments to submit, at least one.

        Returns:
            str: The name of the directory.

        Raises:
            ValueError: If the manager has no control and the experiments are not all at
                `<work_dir>/<name>/<directory>`, for the directory of the first generated experiment of the call, or of
                the first experiment where none is generated.
        """
        if self.control is not None:
            return self.control.directory
        generated = [name for name in names if self.experiments[name].changes is not None]
        directory = self.experiments[(generated or names)[0]].path.name
        misplaced = [name for name in names if self.experiments[name].path != self.work_dir / name / directory]
        if misplaced:
            raise ValueError(
                f"Experiments {misplaced} are not where experiment-runner would run the experiments of this call from, "
                f"'{self.work_dir / '<name>' / directory}', so nothing was submitted. A manager created without a "
                "control reads that directory from the records of the experiments it submits, and the runner takes one "
                "for the whole call. Create the manager with the control the experiments were generated from."
            )
        return directory

    def _clone_directory(self, names: list[str]) -> str:
        """Returns the name of the directory the runner is to delete each experiment from, under `<work_dir>/<name>`.

        The runner is given one name for the whole call. For each experiment, it has Payu sweep
        `<work_dir>/<name>/<directory>`, and then deletes the whole of `<work_dir>/<name>`. It passes over an experiment
        that is not there, which would then be forgotten with nothing deleted. The name is the control's, where the
        manager has one. Without a control it is read from where the records put the experiments, since a study can
        clone its control under any name: from a generated experiment of the call where there is one, since an added
        one can be anywhere.

        Args:
            names (list[str]): Names of the experiments to delete, at least one.

        Returns:
            str: The name of the directory.

        Raises:
            ValueError: If an experiment is not at `<work_dir>/<name>/<directory>`, as one added from another
                directory is not, nor one generated from a control cloned under another name, or if `<work_dir>/<name>`
                holds anything but that directory and the experiment's record, which the runner would delete with it.
        """
        if self.control is not None:
            directory = self.control.directory
        else:
            generated = [name for name in names if self.experiments[name].changes is not None]
            directory = self.experiments[(generated or names)[0]].path.name
        misplaced = [name for name in names if not self._alone_in_its_directory(name, directory)]
        if misplaced:
            advice = (
                " Delete experiments generated from a control cloned under another name in a call of their own, with "
                "a manager created without a control."
                if self.control is not None
                else ""
            )
            raise ValueError(
                f"Experiments {misplaced} are not where experiment-runner deletes the experiments of this call from, "
                f"'{self.work_dir / '<name>' / directory}', alone with their records, so nothing was deleted. The "
                "runner passes over an experiment that is not there, which would be forgotten all the same, and "
                f"deletes the whole of '{self.work_dir / '<name>'}' once Payu has swept one that is. Move anything "
                "else out of that directory. Delete an experiment added from another directory by hand, and forget it "
                f"with forget_experiment.{advice}"
            )
        return directory

    def _alone_in_its_directory(self, name: str, directory: str) -> bool:
        """Returns whether an experiment is at `<work_dir>/<name>/<directory>`, with nothing but its record beside it.

        Args:
            name (str): Name of the experiment.
            directory (str): The name of the directory the runner deletes the experiment from.

        Returns:
            bool: True if deleting `<work_dir>/<name>` whole deletes the experiment and nothing else.
        """
        parent = self.work_dir / name
        if self.experiments[name].path != parent / directory:
            return False
        return not parent.is_dir() or all(entry.name in (directory, RECORD_FILENAME) for entry in parent.iterdir())

    def _perturbation_block(self, plan: ExperimentPlan) -> dict:
        """Returns what the experiment generator is to make of one planned experiment.

        A perturbation block names the branch it applies to and then, keyed by the configuration file each
        change belongs in, everything that distinguishes this experiment from the control. The plan's changes
        say what its layout comes to and what the study stated; the experiment name is added here, and so is
        the walltime of a plan that has one, since they are Payu's question rather than any model's.

        Args:
            plan (ExperimentPlan): The experiment to create.

        Returns:
            dict: The perturbation block, ready to hand to the experiment generator.
        """
        # Everything this experiment changes in the control configuration, keyed by the file each change
        # applies to. Copied, so that adding Payu's own entries cannot reach back into the plan: a regenerating
        # plan is handed over as it is, and is generated again while its experiment stays FAILED.
        changes_by_file = dict(plan.changes)
        # Not every model has something of its own to change in there.
        changes_by_file["config.yaml"] = dict(changes_by_file.get("config.yaml", {}))
        # A plan made from a configuration choice has no walltime of its own: the choice states one among its
        # changes, or leaves the control's.
        if plan.walltime_hours is not None:
            changes_by_file["config.yaml"]["walltime"] = _walltime_string(plan.walltime_hours)
        # Payu names the laboratory's work and archive sub-directories after this. Left to work the name out
        # itself it would give every experiment the control directory's name, which is the same string for
        # all of them, and the runs would share one directory.
        changes_by_file["config.yaml"]["experiment"] = plan.name

        pert_config = {"branches": [plan.name]}
        pert_config.update(changes_by_file)
        return pert_config

    def _refuse_plans(self, plans: list[ExperimentPlan]) -> None:
        """Refuses the planned experiments that could not be created to run in the study's own laboratory.

        Args:
            plans (list[ExperimentPlan]): The experiments about to be created. Their changes to `config.yaml` must
                name neither a laboratory nor an experiment, which `_create_experiments` sets, nor a walltime where
                the plan has one of its own.

        Raises:
            ValueError: If this manager has no `lab_dir`, if the control states no start point, which the generator
                needs to branch from, if the application and the control options both give a list for one key, if
                the changes made to the control name a file by a path that is absolute or not normalised, such as
                `./config.yaml`, if those of a plan name `config.yaml` by another spelling of its path, if the
                changes made to the control give `config.yaml` anything but a dict, if the control options name a
                laboratory, if the changes made to the control name an experiment, if the
                changes of a plan name a laboratory or an experiment, or if they name a walltime and the plan has one
                of its own.
            RuntimeError: If `PAYU_LAB_PATH` is set in the environment.
        """
        if self.laboratory is None:
            raise ValueError(
                "Cannot create experiments without a lab_dir: Payu runs every experiment in a laboratory, and the "
                "study's own is made under it. Pass this manager a lab_dir on the scratch file system."
            )
        _refuse_payu_lab_path()
        assert self.control is not None, "the base class refuses a manager with no control before generating"
        _refuse_no_start_point(self.control)
        _refuse_control_paths(self._control_options())
        for plan in plans:
            _refuse_config_yaml_spelling(plan.changes)
        config_changes = self._control_options().get("config.yaml", {})
        # A dict, not any mapping: _merge_changes merges dicts alone, so the control options giving another mapping
        # would replace the application's changes to config.yaml rather than be merged with them.
        if not isinstance(config_changes, dict):
            raise ValueError(
                f"The changes made to the control give config.yaml a {type(config_changes).__name__}, but they are to "
                "be a dict of the keys of config.yaml to their values, such as {'queue': 'normalsr'}, which the "
                "manager merges key by key and experiment-generator applies. Give 'config.yaml' a dict in the control "
                "options, or in the control changes of the application."
            )
        # Merged here, before a number is taken, rather than first in _create_experiments.
        if "experiment" in self._control_options().get("config.yaml", {}):
            raise ValueError(
                "The changes made to the control name a Payu experiment, but the manager names the control's "
                "experiment itself, after its branch. Remove 'experiment' from the control options, or from the "
                "control changes of the application."
            )
        if "laboratory" in self.control_options.get("config.yaml", {}):
            raise ValueError(
                "The control options name a Payu laboratory, but each study runs in a laboratory of its own, under "
                "the manager's lab_dir. Remove 'laboratory' from the control options, and pass the directory to put "
                "the study's laboratory in as lab_dir."
            )
        if "laboratory" in self.application.control_changes.get("config.yaml", {}):
            raise ValueError(
                f"The control changes of the application {self.application.name!r} name a Payu laboratory, but each "
                "study runs in a laboratory of its own, under the manager's lab_dir. The application cannot be "
                "profiled with Payu as it stands: remove 'laboratory' from its control_changes."
            )
        for plan in plans:
            config_changes = plan.changes.get("config.yaml", {})
            reserved = sorted({"laboratory", "experiment"} & config_changes.keys())
            if reserved:
                raise ValueError(
                    f"The changes of an experiment set {reserved} in config.yaml, which the manager sets itself: "
                    "every experiment of a study runs in the study's laboratory, under its own name. Remove "
                    f"{reserved} from the changes."
                )
            # A scaling study gives each size its walltime, which would silently replace the one the changes state.
            if plan.walltime_hours is not None and "walltime" in config_changes:
                raise ValueError(
                    "The changes of a scaling study set the walltime in config.yaml, which the walltime of the plan "
                    "sets for each size. Give the walltime as the walltime argument of plan_scaling_experiments, and "
                    "remove it from the changes."
                )

    def _create_experiments(self, plans: list[ExperimentPlan]) -> dict[str, ProfilingExperiment]:
        """Creates the planned experiments as branches of a Payu control clone.

        Every plan becomes one perturbation of the control, and the generator is invoked once with all of
        them: it clones the control itself and sets up the branches in one pass. A plan being regenerated is
        applied to the branch that already exists rather than starting it over, leaving its history intact,
        which is the generator's own behaviour.

        The changes of a plan are handed to the generator as they are, so those a configuration choice states
        are in the generator's format: what one branch of a perturbation states, keyed by file. A value that is
        a list is therefore wrapped in another list, the generator reading a plain list as one value for each
        branch, `"REMOVE"` deletes a key, `"PRESERVE"` keeps an item of a list as the control has it, and a
        string of a Fortran namelist carries its own quotes, as `"'roundrobin'"` does. The control is changed
        first, by the control changes of the application with the study's control options merged over them, by
        the study's laboratory, and by an experiment name, `ctrl`, after its branch.

        Args:
            plans (list[ExperimentPlan]): The experiments to create. Their changes to `config.yaml` must name
                neither a laboratory nor an experiment, which are set here, nor a walltime where the plan has one.

        Returns:
            dict[str, ProfilingExperiment]: The experiments new to this manager, keyed by branch name.

        Raises:
            ValueError: If this manager has no control or no `lab_dir`, if the control states no start point,
                which the generator needs to branch from, if the application and the control options both give a list
                for one key, if the changes made to the control name a file by a path that is absolute or not
                normalised, if those of a plan name `config.yaml` by another spelling of its path, if the changes made
                to the control give `config.yaml` anything but a dict, if the control options name a laboratory, if
                the changes made to the control name an experiment, if the changes of a plan name a laboratory or an
                experiment, or if they name a walltime and the plan has one.
            RuntimeError: If `PAYU_LAB_PATH` is set in the environment.
            Exception: Whatever the experiment generator raises, unchanged.
        """
        # Bound once, and checked before anything is read off it. generate refuses a
        # missing control before it ever gets here, but this hook is callable on its own and `control` is a
        # settable property, so the check belongs where the attribute is actually used. For the same reason, what
        # _refuse_plans refuses is refused here again.
        control = self.control
        if control is None:
            raise ValueError(
                "Cannot create experiments without a control: every experiment is a branch of one, so there "
                "is nothing to clone. Pass a ControlSource to this manager."
            )
        self._refuse_plans(plans)
        laboratory = self.laboratory
        control_options = self._control_options()
        config_options = control_options.get("config.yaml", {})
        # Payu runs every experiment in a laboratory, and with PAYU_LAB_PATH unset, as _refuse_plans requires, every
        # Payu step reads it from config.yaml, on the login node and in the PBS job. The default,
        # /scratch/<project>/<user>/<model>, is shared by every study of the model, while every study numbers its
        # experiments from exp-0001: two studies would run in each other's directories, the runner would skip an
        # experiment another study already ran, and a hard sweep would delete another study's runs. The generator's
        # and the runner's lab_path reaches Payu only while it checks a branch out, and the runner's `payu run`
        # passes no laboratory, so PAYU_LAB_PATH never reaches the PBS job. The laboratory is therefore written into
        # the control, which every experiment branches from. The manager's options are left as they are.
        # The control is named an experiment too, after its branch. The generator checks the control out again at
        # every later call, and Payu, given a branch with neither a name nor an archive in its laboratory, refuses
        # to check it out: the archive of the clone is in the laboratory the clone was made in, which is not the
        # study's. A named experiment needs no archive, and the control is never run.
        control_options = {
            **control_options,
            "config.yaml": {**config_options, "laboratory": str(laboratory), "experiment": "ctrl"},
        }
        generator_config = _generator_config(
            self.application.model_type,
            control,
            self.work_dir,
            control.directory,
            control_options,
            {f"Experiment_{seqnum}": self._perturbation_block(plan) for seqnum, plan in enumerate(plans, start=1)},
        )
        logger.info(f"The experiments of this study run in the Payu laboratory '{laboratory}'.")
        ExperimentGenerator(generator_config).run()

        # The layout goes with each one: this is the whole of it, grids and all, and an experiment asked
        # later what its components were given answers from this rather than reading back the configuration
        # it was written into. The regenerated ones are left out, this manager holding them already.
        return {
            plan.name: ProfilingExperiment(path=self.work_dir / plan.name / control.directory, layout=plan.layout)
            for plan in plans
            if not plan.regenerating
        }

    @staticmethod
    def _archived_output(path: Path) -> bool:
        """Returns whether a run of an experiment got as far as archiving output.

        Args:
            path (Path): Path to the Payu experiment directory.

        Returns:
            bool: True if the experiment has archived at least one output directory.
        """
        return bool(PayuManager._output_dirs(path))

    @staticmethod
    def _output_dirs(path: Path) -> dict[int, Path]:
        """Returns the output directories Payu archived for an experiment, keyed by run number.

        Payu names them outputNNN, NNN being the number of the run in three digits or more, so output003 holds the
        same run as payu_jobs/3. Anything else in the archive whose name starts with "output", such as `output1`, a
        file or a copy named `output000-old`, is not one of them, and is passed over rather than taken for a run.

        Args:
            path (Path): Path to the Payu experiment directory.

        Returns:
            dict[int, Path]: The output directories, keyed by run number, in increasing order of it.
        """
        numbered = ((_OUTPUT_DIR.fullmatch(entry.name), entry) for entry in (path / "archive").glob("output*"))
        return dict(sorted((int(match[1]), entry) for match, entry in numbered if match is not None and entry.is_dir()))

    def _refuse_entries_counted_as_runs(self, branches: list[str]) -> None:
        """Refuses experiments whose archive holds an entry that experiment-runner counts as a run, but Payu did not
        write.

        The runner counts the runs an experiment has done by the entries of its archive whose names start with
        `output` and three digits, and submits only those still to do. Such an entry that is not an output directory
        of Payu, such as a copy named `output000-old`, would be counted as a run done, so that fewer runs than asked,
        or none, would be submitted, and the experiment would be reported submitted all the same. A failed experiment
        that archived output is swept before it is submitted again (`_sweep_for_resubmission`), which deletes its whole
        archive, so there the entry, likely a copy the user made, would be deleted instead. Either way, it is refused
        before anything is swept or submitted.

        Args:
            branches (list[str]): The experiments to submit.

        Raises:
            ValueError: If the archive of one of them holds such an entry.
        """
        counted = {}
        for branch in branches:
            path = self.experiments[branch].path
            outputs = set(self._output_dirs(path).values())
            entries = sorted(entry.name for entry in (path / "archive").glob(_RUNNER_OUTPUTS) if entry not in outputs)
            if entries:
                counted[branch] = entries
        if counted:
            raise ValueError(
                f"The archives of experiments hold entries that experiment-runner counts as runs done, but that are "
                f"not output directories of Payu: {counted}. It would submit fewer runs than asked, or none. A failed "
                "experiment that archived output is swept with 'payu sweep --hard' before it is submitted again, which "
                "would delete these entries with the rest of its archive. Nothing was swept or submitted. Move these "
                "entries out of the archives."
            )

    @staticmethod
    def _sweep_for_resubmission(branch: str, path: Path) -> None:
        """Clears what a failed run left behind, so that submitting the experiment again runs it again.

        The runner asks for the difference between the runs wanted and the output directories already
        archived, so an experiment that failed after archiving one is an experiment it considers done and
        will not submit. Payu's own hard sweep is what settles that: it takes away the laboratory's archive
        for this experiment - every output and restart, the record of the runs, and the symlink to them -
        and wipes the experiment's uuid, leaving nothing to be counted and nothing to be resumed from. The
        experiment is named outright in its configuration, so the archive comes back under the same name.

        Args:
            branch (str): Name of the branch the experiment lives on, for the log.
            path (Path): Path to the Payu experiment directory, which the sweep is run from.

        Raises:
            subprocess.CalledProcessError: If Payu could not sweep the experiment.
        """
        logger.info(f"Experiment '{branch}' failed with output already archived. Sweeping it to run it again.")
        subprocess.run(["payu", "sweep", "--hard"], cwd=path, check=True, capture_output=True, text=True)

    def run_experiments(
        self, retry_failed: bool = False, nruns: int = 1, startfrom_restart: str = "cold"
    ) -> pd.DataFrame:
        """Runs Payu experiments for profiling data generation.

        Every experiment this manager holds as NEW is submitted, and only those that the runner returned
        from having submitted are marked RUNNING. A submission that fails therefore leaves them all NEW,
        which is what lets this method be called again to submit them: the runner updates a branch it has
        already cloned from its origin rather than cloning it again, refuses to submit an experiment whose job is
        still live, and tops each one up to nruns rather than starting it afresh.

        An experiment that failed is submitted too where retry_failed asks for it, which is what runs it
        again after whatever went wrong has been put right - by hand on its branch, or by generating the plan of
        plan_scaling_experiments(regenerate_failed=True), whose corrections the runner brings into the
        run directory when it submits. One that failed having already archived output is swept first, since
        the runner counts what is archived against the runs asked for and would otherwise submit nothing
        while this method went on to call the experiment running.

        Args:
            retry_failed (bool): Whether to submit the experiments whose runs failed as well as the new
                ones. False (the default) submits only the new ones.
            nruns (int): How many runs each experiment is to have, counting those it has archived already. Several
                runs of one experiment measure how much its timings vary from run to run. Defaults to 1.
            startfrom_restart (str): What every experiment submitted starts from, in experiment-runner's words:
                "cold" (the default) for the initial conditions of the control, and `"<experiment>/restart<NNN>"` for
                a restart that experiment archived, which each one submitted then links to.

        Returns:
            pd.DataFrame: Every experiment, as status() shows them, with a first column, `outcome`, saying what became
                of each: `submitted`, `skipped: still running`, `skipped: already run`, `skipped: already archived`,
                or `skipped: its run failed (retry_failed=False)`.

        Raises:
            ValueError: If nruns is less than 1, if the archive of an experiment to submit holds an entry that
                experiment-runner counts as a run but that is not an output directory of Payu, such as a copy named
                `output000-old`, or if the manager has no control and an experiment to submit is not at
                `<work_dir>/<name>/<directory>`, for the directory of the first generated experiment among them, or of
                the first where none is generated (`_run_directory`). Nothing is submitted when it is.
            RuntimeError: If `PAYU_LAB_PATH` is set in the environment. Nothing is submitted when it is.
            Exception: Whatever the experiment runner raises, unchanged. No status is advanced when it does.
            subprocess.CalledProcessError: If Payu could not sweep an experiment being run again. Nothing is
                submitted and no status is advanced when it does.
        """
        # The runner starts no run for 0, and the experiments would be marked RUNNING all the same.
        if nruns < 1:
            raise ValueError(f"The number of runs must be at least 1, not {nruns}.")
        _refuse_payu_lab_path()

        # An experiment is only new as far as this manager knows: a status does not outlive the session, so
        # one generated and run in an earlier session comes back NEW. Ask before deciding what to submit.
        self.update_statuses()

        outcomes = self._not_submitted(retry_failed)
        branches = [branch for branch in self.experiments if branch not in outcomes]
        if not branches:
            logger.info("No new experiments to run. Will skip execution.")
            return self._table(outcomes)
        self._refuse_entries_counted_as_runs(branches)

        # The directory is read before anything is swept, so that a refusal leaves every experiment as it was.
        # No keep_uuid: it would have every clone reuse one experiment_uuid, so each run's metadata.yaml
        # would claim to be the same experiment as all the others. Each experiment is named outright when it is
        # generated, so nothing here depends on the uuid to tell the runs apart.
        runner_config = {
            "test_path": self.work_dir,
            "repository_directory": self._run_directory(branches),
            "running_branches": branches,
            "nruns": [nruns] * len(branches),
            "startfrom_restart": [startfrom_restart] * len(branches),
        }
        for branch in branches:
            exp = self.experiments[branch]
            if exp.status == ProfilingExperimentStatus.FAILED and self._archived_output(exp.path):
                self._sweep_for_resubmission(branch, exp.path)

        ExperimentRunner(runner_config).run()

        # Only a runner that returned has submitted anything. An experiment left NEW by a failed submission
        # is one this method offers the runner again, which is safe: the runner updates a branch it has
        # already cloned from its origin rather than cloning it again, its PBS job manager refuses to submit an
        # experiment that already has a job neither finished nor suspended, and it only tops the run count up to
        # nruns. RUNNING, by contrast, sticks - parse_status reports nothing about an experiment that never ran,
        # so update_statuses leaves it be and this method would never offer it again.
        for branch in runner_config["running_branches"]:
            self.experiments[branch].status = ProfilingExperimentStatus.RUNNING
            outcomes[branch] = "submitted"
        return self._table(outcomes)

    def delete_experiments(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        experiments: list[str] | None = None,
        all_experiments: bool = False,
        dry_run: bool = False,
        remove_repo_dir: bool = False,
    ) -> None:
        """Deletes Payu experiments from the work directory and remove them from the manager.

        Args:
            experiments (list[str] | None): List of experiments (branches) to delete.
            all_experiments (bool): If True, deletes all experiments managed by this instance.
            dry_run (bool): If True, performs a dry run without deleting files. Defaults to False.
            remove_repo_dir (bool): If True, also removes the clone of the control under the working directory,
                which holds the branch of every experiment. It is kept anyway while an experiment left after the
                deletion is NEW, RUNNING or FAILED, and so may still be run from it, or is inside it. A manager created
                without a control keeps it too unless one of the experiments deleted was generated.

        Raises:
            RuntimeError: If `PAYU_LAB_PATH` is set in the environment. Nothing is deleted when it is.
            ValueError: If both experiments and all_experiments are given, or neither is, if any of the experiments is
                archived, or if any is not alone in `<work_dir>/<name>/<directory>` beside its record, `<directory>`
                being the name of the clone of the control. experiment-runner passes over an experiment that is not
                there, and deletes the whole of `<work_dir>/<name>` once Payu has swept one that is. Nothing is deleted
                when it is raised.
            KeyError: If any experiment name is not managed by this instance. Nothing is deleted when it is.
        """
        # remove_repo_dir would already be forwarded to _delete_experiments via the base class **kwargs, but this
        # override declares it explicitly so it stays a documented, discoverable and typo-checked argument of the
        # public Payu API rather than a hidden keyword convention. That deliberately narrows the base method,
        # which accepts any keyword: widening it back would let a misspelled one through to be swallowed, so
        # the narrowing is the point and the type checker is told to allow it.
        super().delete_experiments(
            experiments=experiments,
            all_experiments=all_experiments,
            dry_run=dry_run,
            remove_repo_dir=remove_repo_dir,
        )

    def _delete_experiments(self, names: list[str], dry_run: bool, remove_repo_dir: bool = False, **kwargs) -> None:
        """Deletes Payu experiments (branches) via the experiment runner, in a single call to it.

        The clone of the control under the working directory holds the branch of every experiment, and the
        runner clones each experiment's own directory from it and pulls corrections from it when it submits an
        experiment again. An experiment that may still be run therefore needs it: a NEW one, whose branch is
        nowhere else, and a RUNNING or FAILED one, which may have to be run again. So remove_repo_dir is only
        passed on to the runner when no experiment left after the deletion is one of those, and the statuses
        are brought up to date first, since a run may have finished since they were last looked at. Finished
        experiments do not need the clone, their directories being clones of their own. When it is passed on is
        `_may_remove_clone`'s to say.

        The experiments left are not given to the runner as its running_branches: it would take each of them
        to need the clone for as long as its directory exists, finished or not.

        Args:
            names (list[str]): Names of the experiments (branches) to delete.
            dry_run (bool): If True, performs a dry run without deleting files.
            remove_repo_dir (bool): If True, also removes the clone of the control, unless `_may_remove_clone` keeps
                it. Why it is kept is logged at INFO.
            **kwargs: Ignored. Accepted so that this stays substitutable for the base method, whose callers
                may pass options other runners take.

        Raises:
            RuntimeError: If `PAYU_LAB_PATH` is set in the environment. Nothing is deleted when it is.
            ValueError: If an experiment is not where the runner deletes it from, as `_clone_directory` says. Nothing
                is deleted when it is.
        """
        _refuse_payu_lab_path()
        directory = self._clone_directory(names)
        if remove_repo_dir:
            remove_repo_dir = self._may_remove_clone(names, directory)

        runner_config = {
            "test_path": self.work_dir,
            "repository_directory": directory,
        }

        runner = ExperimentRunner(runner_config)

        runner.delete_experiments(
            branches=names,
            hard=True,
            dry_run=dry_run,
            remove_repo_dir=remove_repo_dir,
        )

    def _may_remove_clone(self, names: list[str], directory: str) -> bool:
        """Returns whether the runner may remove `<work_dir>/<directory>`, the clone of the control, in a call.

        The clone is kept while an experiment left after the call may still be run from it, as `_delete_experiments`
        says, or is itself inside it. Without a control, the directory is known to be the clone only where an
        experiment of the call was generated: otherwise its name is read from the path of an added experiment, which
        can name any directory under the working directory, another experiment's included. Why it is kept is logged
        at INFO.

        Args:
            names (list[str]): Names of the experiments the call deletes.
            directory (str): The name of the clone, as `_clone_directory` returned it.

        Returns:
            bool: True if the runner may remove the clone.
        """
        clone = self.work_dir / directory
        if self.control is None and all(self.experiments[name].changes is None for name in names):
            logger.info(
                f"Keeping '{clone}', which this manager, created without a control, cannot tell is the clone of one: "
                "no experiment of this call was generated from it."
            )
            return False
        self.update_statuses()
        still_to_run = {
            ProfilingExperimentStatus.NEW,
            ProfilingExperimentStatus.RUNNING,
            ProfilingExperimentStatus.FAILED,
        }
        needing = [
            f"'{name}' ({exp.status.name})"
            for name, exp in self.experiments.items()
            if name not in names and (exp.status in still_to_run or exp.path.resolve().is_relative_to(clone.resolve()))
        ]
        if needing:
            logger.info(
                f"Keeping the clone of the control in '{clone}', which experiments left may still be run from, or "
                f"are in: {', '.join(needing)}."
            )
            return False
        return True

    def archive_experiments(
        self,
        exclude_dirs: list[str] | None = None,
        exclude_files: list[str] | None = None,
        follow_symlinks: bool = True,
        overwrite: bool = False,
    ) -> pd.DataFrame:
        """Archives completed experiments to the specified archive path.

        Args:
            exclude_dirs (list[str] | None): Directory patterns to exclude when archiving experiments. Defaults to
                [".git", "restart*"] if not provided.
            exclude_files (list[str] | None): File patterns to exclude when archiving experiments. Defaults to
                ["*.nc"] if not provided.
            follow_symlinks (bool): Whether to follow symlinks when archiving experiments. Defaults to True.
            overwrite (bool): Whether to overwrite existing archives. Defaults to False.

        Returns:
            pd.DataFrame: Every experiment, as status() shows them, with a first column, `outcome`, saying what became
                of each: `archived`, or why it was skipped, as `ProfilingManager.archive_experiments` says.
        """
        if exclude_dirs is None:
            exclude_dirs = [".git", "restart*"]
        if exclude_files is None:
            exclude_files = ["*.nc"]
        return super().archive_experiments(
            exclude_dirs=exclude_dirs, exclude_files=exclude_files, follow_symlinks=follow_symlinks, overwrite=overwrite
        )

    def parse_ncpus(self, path: Path, run_path: Path | None = None) -> int:
        """Parses the number of CPUs a given Payu experiment occupied.

        There are two ways to know this, and both are used. What the scheduler recorded is the better answer, so
        it is tried first; failing that, the request Payu would have made is worked out from the configuration.
        The two agree whenever both are available, since the first is the result of submitting the second.

        Args:
            path (Path): Path to the Payu experiment directory. Must contain a config.yaml file.
            run_path (Path | None): Optional path to a separate runs directory. Unused for Payu experiments.

        Returns:
            int: Number of CPUs the experiment occupied, including any left idle to fill whole compute nodes.
        """
        recorded = self._recorded_ncpus(path)
        if recorded is not None:
            return recorded

        config_path = path / "config.yaml"
        return self._requested_ncpus(YAMLParser().load(config_path))

    def _parse_attrs(self, path: Path, run_path: Path | None) -> dict[str, float | None]:
        """Returns the model years one run of a Payu experiment simulates, as its attributes.

        The configuration reads them out of the experiment's files, with `PayuConfiguration.parse_model_years`.

        Args:
            path (Path): Path to the Payu experiment directory.
            run_path (Path | None): Optional path to a separate runs directory. Unused for Payu experiments.

        Returns:
            dict[str, float | None]: The model years under `MODEL_YEARS`, or None there where the configuration states
                no run length.
        """
        return {MODEL_YEARS: self.application.parse_model_years(path)}

    @staticmethod
    def _recorded_ncpus(path: Path) -> int | None:
        """Returns the number of CPUs the scheduler recorded for the most recent run, if it recorded any.

        Every way of not finding it is a missing answer rather than an error: experiments archived before Payu
        recorded job information, runs under a scheduler that reports none, and jobs whose scheduler query
        failed all fall back to reading the configuration instead. The reason is logged at DEBUG level.

        Args:
            path (Path): Path to the Payu experiment directory.

        Returns:
            int | None: Recorded number of CPUs, or None if no job file records one.
        """
        job_file = PayuManager._latest_run_job_file(path)
        return None if job_file is None else PayuManager._job_ncpus(job_file)

    @staticmethod
    def _job_ncpus(job_file: Path) -> int | None:
        """Returns the number of CPUs the scheduler recorded in one Payu job file, if it recorded any.

        Payu writes one job file per run, holding the job information it read back from the scheduler. Under PBS
        that is the output of `qstat -f -F json`, whose Resource_List.ncpus is the request the job was charged
        for - the whole-node figure, not the sum over the submodels. Where there is none, the reason is logged at
        DEBUG level, naming the file.

        Args:
            job_file (Path): Path to the Payu job file.

        Returns:
            int | None: Recorded number of CPUs, or None if the job file cannot be read or records none.
        """
        job_info = PayuManager._read_job_file(job_file)
        if job_info is None:
            return None

        if job_info.get("scheduler_type") != "pbs":
            logger.debug(f"The Payu job file {job_file} records no PBS job information.")
            return None

        try:
            job_id = job_info["scheduler_job_id"]
            return int(job_info["scheduler_job_info"]["Jobs"][job_id]["Resource_List"]["ncpus"])
        except (KeyError, TypeError, ValueError) as error:
            logger.debug(f"The Payu job file {job_file} has no usable Resource_List.ncpus: {error}.")
            return None

    def _runs_of_one_size(self, path: Path, run_path: Path | None) -> bool:
        """Returns whether every run of a Payu experiment was a job of one size, as the job files record.

        `parse_ncpus` reads the request of the latest run only, and an experiment added from existing runs may have
        run earlier ones in jobs of other sizes. Each run is read from the job file of its latest attempt, as
        `_run_job_files` finds it. The runs were of one size where every run that archived output has a job file, and
        all of them record the same request. Otherwise a run may have been a larger job than the latest, so the logs
        are checked without the CPUs. Checking every log against the largest request instead would also need every
        run to record one, and would name in a refusal CPUs that need not be those of the job of the log.

        Args:
            path (Path): Path to the Payu experiment directory.
            run_path (Path | None): Optional path to a separate runs directory. Unused for Payu experiments.

        Returns:
            bool: True where the job file of every run records the same request.
        """
        job_files = self._run_job_files(path)
        requests = {self._job_ncpus(job_file) for job_file in job_files.values()}
        return self._output_dirs(path).keys() <= job_files.keys() and len(requests) == 1 and None not in requests

    @staticmethod
    def _attempt_order(job_file: Path) -> tuple[int, float]:
        """Orders the attempts at one run of an experiment, the earliest first.

        Payu names each job file after the scheduler job that produced it, as in "149764665.gadi-pbs", or
        after the time the run started where there was no scheduler to name it, as in "20260924120000".
        Both count up with every attempt, so the number each name starts with is what tells them apart.

        A name that starts with no number at all is ordered by when the file was last written, and before
        every name that does, since there is nothing in it to order by and no reason to prefer it. A file
        that has gone by the time it is asked about sorts first: Payu removes the job file of a queued job
        it finds has already exited, so a listing can outlive what it lists.

        Args:
            job_file (Path): Path to a Payu job file.

        Returns:
            tuple[int, float]: Sort key placing the latest attempt last.
        """
        leading = job_file.name.split(".")[0]
        # ASCII digits alone, which int() reads: isdigit() also takes such as '²', which it does not.
        if leading.isascii() and leading.isdigit():
            return (int(leading), 0.0)

        try:
            return (-1, job_file.stat().st_mtime)
        except OSError:
            return (-1, 0.0)

    @staticmethod
    def _run_job_files(path: Path) -> dict[int, Path]:
        """Returns the job file of the latest attempt at each run of an experiment, keyed by run number.

        Payu writes one job file per attempt, under a directory named after the run number. A run that
        failed archives no output, so the number it was does not move on and submitting it again writes a
        second file beside the first rather than replacing it - the new job having a new name. Only the
        latest attempt says where the experiment now stands, and the earlier ones are what it was told
        before, so they are passed over here rather than left to the order a directory happens to be read in.

        Args:
            path (Path): Path to the Payu experiment directory.

        Returns:
            dict[int, Path]: The latest attempt at each run, keyed by the run number.
        """
        # Only *.json: Payu leaves its lock files and, when a lock times out, timestamped .tmp copies beside
        # them. Earliest first, so that the last file recorded for a run is the one left standing.
        latest: dict[int, Path] = {}
        for job_file in sorted(path.glob("archive/payu_jobs/*/run/*.json"), key=PayuManager._attempt_order):
            # The directory is named after the run number: one named anything else is not Payu's.
            if job_file.parts[-3].isascii() and job_file.parts[-3].isdigit():
                latest[int(job_file.parts[-3])] = job_file
        return latest

    @staticmethod
    def _latest_run_job(path: Path) -> dict | None:
        """Returns what Payu recorded for the most recent run of an experiment, if it recorded anything.

        Payu fills each job file in as the run proceeds: the scheduler's job information, then the model's
        return code, then its own. The most recent run is the one asked about here - an experiment run
        several times keeps a file for each - and, of the attempts at that run, the most recent of those.

        Every way of not finding it is a missing answer rather than an error, logged at DEBUG: an experiment
        archived before Payu recorded job information, one that has not run yet, and a file that cannot be
        read all mean the same thing to a caller, which is that Payu has nothing to say.

        Args:
            path (Path): Path to the Payu experiment directory.

        Returns:
            dict | None: The parsed job file of the most recent run, or None if there is none to read.
        """
        job_file = PayuManager._latest_run_job_file(path)
        return None if job_file is None else PayuManager._read_job_file(job_file)

    @staticmethod
    def _latest_run_job_file(path: Path) -> Path | None:
        """Returns the job file of the latest attempt at the most recent run of an experiment, if there is one.

        Where there is none, as for an experiment that has not run yet, that is logged at DEBUG level.

        Args:
            path (Path): Path to the Payu experiment directory.

        Returns:
            Path | None: The job file, or None if Payu wrote none.
        """
        job_files = PayuManager._run_job_files(path)
        if not job_files:
            logger.debug(f"No Payu job file found under {path / 'archive/payu_jobs'}.")
            return None

        return job_files[max(job_files)]

    @staticmethod
    def _read_job_file(job_file: Path) -> dict | None:
        """Returns what one Payu job file records, if it can be read.

        Payu writes each job file as a JSON object. One that cannot be read, is not UTF-8, is not JSON or holds
        anything but an object is not Payu's record of a run, and says nothing: the reason is logged at DEBUG.

        Args:
            job_file (Path): Path to a Payu job file.

        Returns:
            dict | None: The parsed job file, or None if it cannot be read as one.
        """
        try:
            # A decoding error, UnicodeDecodeError or json.JSONDecodeError, is a ValueError.
            job_info = json.loads(job_file.read_text())
        except (OSError, ValueError) as error:
            logger.debug(f"Could not read the Payu job file {job_file}: {error}.")
            return None
        if not isinstance(job_info, dict):
            logger.debug(f"The Payu job file {job_file} holds {type(job_info).__name__}, not a JSON object.")
            return None
        return job_info

    def _added_versions(self, experiment: ProfilingExperiment) -> dict:
        """Returns the versions the runs of an added experiment used, as Payu recorded them in its job files.

        Payu writes into the job file of each run the `config.yaml` it ran with, its own version, and the
        experiment's metadata, whose `url` is the repository of the control. With its run log on, as it is by
        default, Payu also commits the configuration files that changed just before the run starts, and records
        that commit as `payu_run_id`. The run log commits only the files Payu lists for the model, so the commit may
        not hold every file a run used.

        Each run is read from the job file of its latest attempt, as `_run_job_files` finds it. A job file that
        cannot be read is left out, with the reason at DEBUG.

        Args:
            experiment (ProfilingExperiment): The experiment being added.

        Returns:
            dict: `runs`, a list holding for each run, in order, its number (`run`), the repository of the control
                (`repository`), the commit the run started from (`commit`), the modules its `config.yaml` loads
                (`modules`) and the version of Payu (`payu_version`). Each is null where the job file records none,
                or where what should hold it, `experiment_metadata` or `payu_config`, is not a JSON object. Nothing
                where no job file can be read.
        """
        runs = []
        for run, job_file in sorted(self._run_job_files(experiment.path).items()):
            job_info = self._read_job_file(job_file)
            if job_info is None:
                continue
            metadata = job_info.get("experiment_metadata")
            config = job_info.get("payu_config")
            runs.append(
                {
                    "run": run,
                    "repository": metadata.get("url") if isinstance(metadata, dict) else None,
                    "commit": job_info.get("payu_run_id"),
                    "modules": config.get("modules") if isinstance(config, dict) else None,
                    "payu_version": job_info.get("payu_version"),
                }
            )
        return {"runs": runs} if runs else {}

    def parse_status(self, path: Path, run_path: Path | None = None) -> ProfilingExperimentStatus | None:
        """Parses the state the most recent Payu run of an experiment reached.

        Payu records its own verdict on a run as payu_run_status, 0 or 1, and writes it from the finally block
        of the run command, so it lands whether the run succeeded or raised. Its presence is therefore what
        says the run is over; the stage a job file reports only says how far it had got when last written, and
        a run job never reaches the "exited" stage that collate and sync jobs end at.

        A run killed outright - a walltime limit, a node failure - never reaches that finally block, so its
        job file stays at the stage it died in. Telling that apart from a run still going needs the scheduler,
        so a run without a verdict is reported failed when PBS says its job is over, and running otherwise,
        including when the scheduler cannot be asked. See _job_is_over.

        A run that succeeded is done, unless Payu is to follow it with another: an experiment submitted for several
        runs (`nruns`) is submitted one run at a time, each job submitting the next once it has recorded its verdict.
        Such a run reads as running until PBS says its job is over, by when the job file of the next run is written,
        unless Payu stopped there, its `stop_run` file found or the next submission failed.

        Args:
            path (Path): Path to the Payu experiment directory.
            run_path (Path | None): Optional path to a separate runs directory. Unused for Payu experiments.

        Returns:
            ProfilingExperimentStatus | None: The state of the run, or None if Payu recorded nothing readable.
        """
        job_info = self._latest_run_job(path)
        if job_info is None:
            return None

        run_status = job_info.get("payu_run_status")
        if run_status is None:
            # Nothing written down says the run is over, but a job killed before Payu could say so would read
            # the same, so the scheduler is asked.
            if self._job_is_over(job_info):
                logger.debug(f"The job of the latest run of {path} is over, but Payu recorded no verdict on it.")
                return ProfilingExperimentStatus.FAILED
            return ProfilingExperimentStatus.RUNNING

        if run_status == 0:
            # Payu records, as payu_n_runs, the runs still to go when the run started, this one included, and submits
            # the next only after recording its verdict on this one, from the same job. Until that job is over, the
            # next run may yet appear; once it is, Payu has submitted it or stopped.
            remaining = job_info.get("payu_n_runs")
            if isinstance(remaining, int) and remaining > 1 and not self._job_is_over(job_info):
                return ProfilingExperimentStatus.RUNNING
            return ProfilingExperimentStatus.DONE

        # Payu's own status covers the whole run, so a non-zero one is a failure wherever it happened. The
        # model's return code is reported alongside it to say whether the model itself was what failed.
        model_status = job_info.get("payu_model_run_status")
        logger.debug(f"Payu reports run status {run_status} (model run status {model_status}) for {path}.")
        return ProfilingExperimentStatus.FAILED

    @staticmethod
    def _job_is_over(job_info: dict) -> bool:
        """Returns whether the scheduler says the job a Payu job file records is over.

        Only PBS is asked, with `qstat -x`, which also reports jobs that have finished. A job it reports in the
        finished state is over, and so is one it no longer knows, its history having expired: either way, nothing
        is still running it. A job in any other state - queued, held, running, exiting - is not over.

        A job that cannot be asked about is taken not to be over either, so that its run reads as running, as
        the job file alone says: a job file that names no PBS job, or names it with anything but a string, a job ID
        that cannot be passed to qstat, such as one holding a NUL, a machine without qstat, a qstat that does not
        answer within a minute, or a reply that cannot be read, as text or as JSON. Those are logged at DEBUG.

        Args:
            job_info (dict): The parsed job file of a run.

        Returns:
            bool: True if PBS says the job is over, False otherwise.
        """
        job_id = job_info.get("scheduler_job_id")
        if job_info.get("scheduler_type") != "pbs" or not isinstance(job_id, str) or not job_id:
            logger.debug(
                f"The Payu job file names no PBS job to ask about: its scheduler_type is "
                f"{job_info.get('scheduler_type')!r}, and its scheduler_job_id {job_id!r}."
            )
            return False

        try:
            reply = subprocess.run(
                ["qstat", "-x", "-f", "-F", "json", job_id], capture_output=True, text=True, timeout=60
            )
        except (OSError, subprocess.TimeoutExpired, ValueError) as error:
            # A ValueError: subprocess.run refuses an argument holding a NUL, and text=True raises UnicodeDecodeError,
            # which is one, on a reply it cannot decode.
            logger.debug(f"Could not ask PBS about job {job_id}: {error}.")
            return False

        if reply.returncode != 0:
            if "Unknown Job Id" in reply.stderr:
                return True
            logger.debug(f"PBS could not report on job {job_id}: {reply.stderr.strip()}")
            return False

        try:
            state = json.loads(reply.stdout)["Jobs"][job_id]["job_state"]
        except (json.JSONDecodeError, KeyError, TypeError) as error:
            logger.debug(f"Could not read the state of job {job_id} from what PBS reported: {error!r}.")
            return False
        return state == "F"

    @staticmethod
    def _requested_ncpus(payu_config: dict) -> int:
        """Returns the number of CPUs Payu requests from the scheduler for a given configuration.

        This mirrors what Payu itself does in payu.subcommands.run_cmd before submitting. It works out the cores
        the model needs. Where they fit in one node, it requests exactly those cores. Where they do not, it
        requests whole nodes: the first node and every node beyond it, warning about the cores that go unused.
        For example, 60 cores on nodes of 104 are a request of 60, and 120 cores a request of 208. Reproducing the
        rule rather than reading the summed submodel counts is what makes the answer agree with the job that was
        actually submitted.

        ncpureq replaces the count the model asks for, but is still rounded up like any other: it overrides the
        request, not the node arithmetic. Where `npernode` puts fewer cores than a node holds on each node, the
        nodes are counted at that many cores each, and each is still requested whole.

        The answer hinges on the size of a compute node, which `platform.nodesize` states. A configuration that
        leaves it out is submitted by Payu on the nodes of its queue, `normal` by default, whose size Payu reads
        from PBS: 48 cores on `normal`, 104 on `normalsr`. Taking the same size here, from
        _PAYU_QUEUE_NODE_SIZES, reproduces the request Payu made rather than guessing at it.

        This is Payu's rule under PBS, the scheduler of Gadi, and the only one reproduced here. Under
        `scheduler: slurm`, Payu sizes the request on nodes of 64 cores, whatever the queue and `platform` say.

        Args:
            payu_config (dict): Parsed contents of the experiment's config.yaml.

        Returns:
            int: Number of CPUs the request comes to.

        Raises:
            ValueError: If the configuration states no node size, and a queue whose node size is not known.
        """
        node_size = payu_config.get("platform", {}).get("nodesize")
        if node_size is None:
            queue = payu_config.get("queue", _PAYU_DEFAULT_QUEUE)
            if queue not in _PAYU_QUEUE_NODE_SIZES:
                raise ValueError(
                    f"The size of a node of the queue '{queue}' is not known, and config.yaml states no "
                    f"platform.nodesize. The queues whose node size is known are {', '.join(_PAYU_QUEUE_NODE_SIZES)}."
                )
            node_size = _PAYU_QUEUE_NODE_SIZES[queue]

        if "ncpureq" in payu_config:
            # A hard override of the count the model asks for; Payu still rounds it up to whole nodes past one.
            n_cpus = payu_config["ncpureq"]
        elif "submodels" in payu_config and "ncpus" not in payu_config:
            n_cpus = sum(submodel.get("ncpus", 0) for submodel in payu_config["submodels"])
        else:
            # Note the precedence: a top-level ncpus wins over the submodels, as it does in Payu.
            n_cpus = payu_config.get("ncpus", _PAYU_DEFAULT_NCPUS)

        cpus_per_node = payu_config.get("npernode", node_size)
        if n_cpus > node_size and (cpus_per_node < node_size or n_cpus % node_size):
            n_cpus = node_size * (1 + (n_cpus - 1) // cpus_per_node)
        return n_cpus

    def profiling_logs(self, path: Path, run_path: Path | None = None) -> dict[str, dict[int, ProfilingLog]]:
        """Returns all profiling logs from the specified path.

        Payu can be asked to submit the same experiment several times, in which case each run produces its own
        output directory and its own telemetry log. Payu numbers both after the same run counter, so the logs of
        every run are returned, keyed by that number.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory. Unused for Payu experiments.

        Returns:
            dict[str, dict[int, ProfilingLog]]: Dictionary mapping log names to their logs, keyed by run number.

        Raises:
            FileNotFoundError: If the experiment has no archive directory, or no output directory in it.
        """
        logs: dict[str, dict[int, ProfilingLog]] = {}

        # Check archive directory exists
        archive = path / "archive"
        if not archive.is_dir():
            raise FileNotFoundError(f"Directory {archive} does not exist!")

        # Parse payu json profiling data if available. Payu names the directory holding each log after the run
        # number, and keeps one log per attempt at it; the latest attempt is the one that ran.
        for run, json_path in self._run_job_files(path).items():
            logs.setdefault("payu", {})[run] = ProfilingLog(json_path, PayuJSONProfilingParser())

        # Get the logs of each component of every output directory.
        output_dirs = self._output_dirs(path)
        if not output_dirs:
            raise FileNotFoundError(f"No output files found in {path}!")
        for run, output_dir in output_dirs.items():
            for name, log in self.application.component_logs(output_dir).items():
                logs.setdefault(name, {})[run] = log

        return logs
