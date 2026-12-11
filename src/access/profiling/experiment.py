# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""The experiments a profiling study is made of, and the profiling logs they produce.

A `ProfilingExperiment` is one experiment held by a manager: the directory it runs in, the status it has reached
and, once they are known, the cores it occupied and the layout it ran. Once finished it can be archived to a
tarball, and it is read from the tarball after that. A `ProfilingLog` pairs one log file with the parser that
reads it, and refuses what the parser read where it holds no region or contradicts its metrics.
A `ConfigurationChoice` is one configuration a study asks an experiment for, and an `ExperimentPlan` is
an experiment a manager has decided to create, before any workflow engine has touched it. A `StudyPlan` holds the
experiments one call planned, which a notebook shows before it creates them. An `ExperimentCoordinate`
is a quantity of an experiment's layout that a table or a plot puts the experiments side by side by, such as the
cores of one component, which `component_cores` reads with `ComponentLayout.find`.

An experiment's name says nothing about it, so what it is has to be written down. Each experiment has a record, a
small JSON file named `RECORD_FILENAME`: in its directory under the working directory, and as the first member of
its archive. The record holds only what differs from one experiment to the next, which is what lets a new manager
find the experiment again and tell whether a study already has it. Its status is not part of it: a status changes,
and is the workflow engine's to say.

The record also states the version of its own format, `RECORD_VERSION`. It is written once and may be read from an
archive years later, by a later version of this package, so the file itself has to say how it is to be read.
"""

import copy
import errno
import io
import json
import logging
import os
import tarfile
import tempfile
import time
from collections.abc import Callable, Hashable, Iterable
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path

import pandas as pd
import xarray as xr
from access.config import ComponentLayout

from access.profiling.metrics import pemax, pemin, tavg, tmax, tmed, tmin
from access.profiling.parser import ProfilingParser, flatten_hierarchical

logger = logging.getLogger(__name__)

RECORD_FILENAME: str = "access-profiling.json"
"""The name of an experiment's record, in its directory under the working directory and in its archive."""

RECORD_VERSION: int = 1
"""The version of the format of an experiment's record, which every record states."""

# What every record holds, which is checked when one is read, so that a record missing an entry is refused with its
# name rather than with a bare KeyError.
_RECORD_KEYS = ("version", "path", "run_path", "complete", "layout", "changes", "labels", "ncpus")


def _make_unique_region_names(regions: list[object]) -> list[object]:
    """Return region names with deterministic suffixes for duplicates.

    The second region of a name is given the suffix `_2`, the third `_3`, and so on, passing over a suffixed name that
    the log already has, so that `A`, `A`, `A_2` come to `A`, `A_3`, `A_2`.
    """

    taken = set(regions)
    counts: dict[object, int] = {}
    unique_regions: list[object] = []
    for region in regions:
        count = counts.get(region, 0) + 1
        name = region
        if count > 1:
            while f"{region}_{count}" in taken:
                count += 1
            name = f"{region}_{count}"
        counts[region] = count
        unique_regions.append(name)
    return unique_regions


class ProfilingLog:
    """Represents a profiling log file.

    Args:
        filepath (Path): Path to the log file.
        parser (ProfilingParser): Parser to use for this log file.
        optional (bool): Whether this log might be missing or does not contain parsable data. If True, no error should
            be raised if the log is missing or unparsable. Defaults to False.
    """

    filepath: Path  # Path to the log file
    parser: ProfilingParser  # Parser to use for this log file
    _optional: bool = False  # Whether this log might not be present

    def __init__(self, filepath: Path, parser: ProfilingParser, optional: bool = False) -> None:
        self.filepath = filepath
        self.parser = parser
        self._optional = optional

    @property
    def optional(self) -> bool:
        """Returns whether this log might not be present.

        Returns:
            bool: True if the log might be missing or might not contain parsable data, in which case a manager
                skips it rather than raising.
        """
        return self._optional

    def parse(self, *, ncpus: int | None = None) -> xr.Dataset:
        """Parses the log file and returns the profiling data as an xarray Dataset.

        Accepts all three parser output formats (see parser.py module docstring):

        - **Flat**: standard 1D Dataset over the `region` dimension.
        - **Hierarchical nested dict**: automatically flattened via
          `flatten_hierarchical` before building the Dataset.
        - **Per-PE**: produces a 2D Dataset with both `region` and `pe` dimensions.
          Use `aggregate_pe_data` on the result to compute summary statistics.

        The data is then checked against what its metrics are. Of the times across PEs the parser reports, `tmin`
        is at most `tavg` and `tmed`, and they are at most `tmax`. The PEs of `pemin` and `pemax` are numbered from
        0, or from 1, so neither is negative, nor larger than the CPUs of the job, where those are given. A value the
        parser leaves out as None is NaN, as one that a node of a hierarchical result leaves out is, and a missing value
        is not checked.

        Args:
            ncpus (int | None): The number of CPUs the job that wrote the log occupied, or None where it is not known.

        Returns:
           xr.Dataset: Parsed profiling data.

        Raises:
            FileNotFoundError: If the log is not there, as the parser raises it.
            ValueError: If the parser cannot read the log, as it raises for one not in its format, if it read no
                region, or if the data contradicts its metrics, naming the regions where it does, since the parser
                cannot have read the log correctly.
            KeyError: If a flat or a per-PE result lacks one of the metrics the parser declares.
        """
        data = self.parser.parse(self.filepath)

        # Flatten hierarchical (nested dict) format if needed
        if "region" not in data:
            data = flatten_hierarchical(data, self.parser.metrics)
        if len(data["region"]) == 0:
            raise ValueError(
                f"{type(self.parser).__name__} read no region in '{self.filepath}', so it cannot have read the log "
                "correctly."
            )

        has_pe = "pe" in data
        dims = ["region", "pe"] if has_pe else ["region"]
        coords: dict = {"region": _make_unique_region_names(list(data["region"]))}
        if has_pe:
            coords["pe"] = data["pe"]

        variables = {}
        for metric in self.parser.metrics:
            values = xr.DataArray(data[metric], dims=dims)
            # A value left out as None makes an array of objects, on which a statistic across runs raises. It is made
            # NaN, as flatten_hierarchical makes a metric that a node leaves out.
            if values.dtype == object:
                values = values.astype(float)
            variables[metric] = values.pint.quantify(metric.units)
        dataset = xr.Dataset(data_vars=variables, coords=coords)
        self._refuse_contradictions(dataset, ncpus)
        return dataset

    def _refuse_contradictions(self, dataset: xr.Dataset, ncpus: int | None) -> None:
        """Refuses data that contradicts what its metrics are, as parse() describes.

        No log of timers can hold such data, so a parser that returns it has misread the log, for example a log in a
        format close to its own, with its columns in another order. It is refused as a log the parser cannot read is,
        rather than plotted as if it were right.

        Args:
            dataset (xr.Dataset): The data of the log.
            ncpus (int | None): The number of CPUs of the job, or None where it is not known.

        Raises:
            ValueError: If the data contradicts its metrics.
        """
        checked = [metric for metric in (tmin, tavg, tmed, tmax, pemin, pemax) if metric in dataset]
        # A missing value is NaN, and a comparison with NaN is false, so it contradicts nothing. The cast compares
        # numbers given as strings as numbers, and refuses values that are not numbers.
        values = dataset[checked].pint.dequantify().astype(float)
        for low, high in ((tmin, tavg), (tavg, tmax), (tmin, tmed), (tmed, tmax), (tmin, tmax)):
            if low in values and high in values:
                self._refuse_where(values[low] > values[high], f"the {low} above the {high}")
        for metric in (pemin, pemax):
            if metric in values:
                if ncpus is None:
                    self._refuse_where(values[metric] < 0, f"a negative {metric}")
                else:
                    outside = (values[metric] < 0) | (values[metric] > ncpus)
                    self._refuse_where(outside, f"a {metric} that is not one of the {ncpus} CPUs of its job")

    def _refuse_where(self, contradicts: xr.DataArray, what: str) -> None:
        """Refuses the log where its data contradicts its metrics, naming the regions where it does.

        Args:
            contradicts (xr.DataArray): Whether the data contradicts its metrics, for each region and any other
                dimension.
            what (str): What the data has that it cannot have, for the message.

        Raises:
            ValueError: If the data contradicts its metrics anywhere.
        """
        others = [dim for dim in contradicts.dims if dim != "region"]
        by_region = contradicts.any(others) if others else contradicts
        regions = [str(region) for region in by_region.region.values[by_region.values]]
        if regions:
            raise ValueError(
                f"{type(self.parser).__name__} read {what} in the regions {regions} of '{self.filepath}', which no log "
                "of timers has, so it cannot have read the log correctly."
            )


BUILT_IN_COORDINATES: tuple[str, ...] = ("experiment", "ncpus")
"""The coordinates every experiment has: its name, and the CPUs its job occupied, which no label may be named."""

RESERVED_LABELS: tuple[str, ...] = (*BUILT_IN_COORDINATES, "run")
"""The keys no label may have: the `BUILT_IN_COORDINATES`, and the label `ProfilingResults.split_runs` gives each
run."""


def _refuse_labels(what: str, labels: dict) -> None:
    """Refuses labels that a record could not hold, or that are named as a coordinate every experiment has.

    Args:
        what (str): What the labels are, and whose, for the message.
        labels (dict): The labels.

    Raises:
        ValueError: If the labels are not JSON values, or if one has a key of `RESERVED_LABELS`.
    """
    _refuse_other_than_json(what, labels)
    reserved = sorted(set(labels) & set(RESERVED_LABELS))
    if reserved:
        raise ValueError(
            f"The {what} {reserved} are named as coordinates a table or a plot reads off every experiment, "
            f"{list(RESERVED_LABELS)}, which they would hide. Give the labels other keys."
        )


def _refuse_other_than_json(what: str, value: dict) -> None:
    """Refuses a value that an experiment's record could not hold and give back as it was.

    Args:
        what (str): What the value is and whose, for the message.
        value (dict): The value.

    Raises:
        ValueError: If the value is not made of JSON values, as NaN and infinity are not, or is not the same once
            written and read again, as a tuple or a key that is not a string is not.
    """
    try:
        unchanged = json.loads(json.dumps(value, allow_nan=False)) == value
    except (TypeError, ValueError) as error:
        raise ValueError(
            f"The {what} must be JSON values: strings, finite numbers, booleans, null, and lists and mappings of them "
            f"with strings as keys. Got {value!r}."
        ) from error
    if not unchanged:
        raise ValueError(
            f"The {what} must be JSON values, which {value!r} is not: written to a record and read again, it is "
            "not what it was. Use lists rather than tuples, and strings as keys."
        )


@dataclass(frozen=True)
class ConfigurationChoice:
    """One configuration a study asks an experiment for: changes to the control's files, a layout, or both.

    The changes are stated the way the workflow engine of the manager takes them, keyed by the path of each file
    relative to the control directory, and are written as given. With a layout, they are merged over the changes
    that realise the layout, and nothing checks the one against the other: the application works out what a layout
    comes to from its own fields, not from what a choice changes.

    The changes and the labels are kept in the experiment's record, which is how a study tells whether it already
    has the experiment of a choice. They are therefore JSON values. A choice holds copies of its own, so changing
    the dictionaries it was made from afterwards changes neither the choice nor the experiment generated from it.

    Args:
        changes (dict): What the experiment changes in the control, keyed by file. Empty (the default) changes
            nothing beyond the layout.
        layout (ComponentLayout | None): The layout the experiment runs, for example one that
            `ProfilingManager.select_layouts` returned. None (the default) keeps the layout of the control.
        labels (dict): The study's own keys and values for the experiment, such as `{"distribution":
            "roundrobin"}`. They say what the choice is to whoever reads the study, and are not part of what
            identifies the experiment. No label may have a key of `RESERVED_LABELS`. Empty by default.

    Raises:
        ValueError: If the changes or the labels are not JSON values, or if a label has a key of `RESERVED_LABELS`.
    """

    changes: dict = field(default_factory=dict)
    layout: ComponentLayout | None = None
    labels: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        _refuse_other_than_json("changes of a configuration choice", self.changes)
        _refuse_labels("labels of a configuration choice", self.labels)
        # Copied, rather than written and read back as JSON, which would turn a YAML library's quoted string into
        # a plain one and lose its quotes. A study may build several choices from one dictionary and change it
        # between batches, so each choice holds what it was validated as.
        object.__setattr__(self, "changes", copy.deepcopy(self.changes))
        object.__setattr__(self, "labels", copy.deepcopy(self.labels))


@dataclass(frozen=True)
class ExperimentPlan:
    """One experiment a manager has decided to create, before any engine has touched it.

    A plan holds copies of its own, as a `ConfigurationChoice` does, so changing one plan's dictionaries in place
    changes neither the other plans of its call nor what they were made from.

    Args:
        name (str | None): The experiment's name. It is the key this manager holds it under, the branch or directory
            it lives in, and the name written into the experiment's own configuration. None in a `StudyPlan`, until
            `ProfilingManager.generate` numbers the experiment, but for one being regenerated, which keeps its own.
        layout (ComponentLayout | None): The layout the experiment runs, or None for an experiment that keeps the
            layout of the control.
        changes (dict): Every configuration file change the engine is to make, keyed by the path of each file
            relative to the control directory: those realising the layout, with the stated ones merged over them.
        walltime_hours (float | None): Walltime to request, or None where the plan states none of its own: the
            changes may state one, and otherwise the experiment keeps the control's.
        regenerating (bool): Whether this plan corrects an experiment the manager already holds, rather than
            describing a new one.
        stated_changes (dict): What the study stated beyond the layout, which the experiment's record keeps as its
            changes. Empty (the default) for an experiment that is its layout and nothing more.
        labels (dict): The study's own keys and values for the experiment. Empty by default.
    """

    name: str | None
    layout: ComponentLayout | None
    changes: dict
    walltime_hours: float | None
    regenerating: bool = False
    stated_changes: dict = field(default_factory=dict)
    labels: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        # Copied, as the changes of a configuration choice are and for the same reason. A plan is made from a choice,
        # and merging keeps a dictionary of the choice that the layout's changes do not have, so without the copies a
        # plan would share it with its choice, and the plans of a scaling plan, made from one choice, with each other.
        object.__setattr__(self, "changes", copy.deepcopy(self.changes))
        object.__setattr__(self, "stated_changes", copy.deepcopy(self.stated_changes))
        object.__setattr__(self, "labels", copy.deepcopy(self.labels))


@dataclass(frozen=True, eq=False, repr=False)
class StudyPlan:
    """The experiments a study is to create, planned and not yet created.

    `ProfilingManager.plan_scaling_experiments` and `ProfilingManager.plan_experiments` make a plan and write nothing,
    so a plan is what a notebook shows before anything is created or submitted: how many experiments there are, with
    which layouts, walltimes and labels, and which the study already has. `ProfilingManager.generate` creates them.
    The experiments are numbered then, and not when they are planned, against what the study holds by that time, so
    that a plan generated in a later session, or twice, creates nothing twice.

    Args:
        call (str): The method that made the plan, which the history of the study records the experiments under.
        experiments (tuple[ExperimentPlan, ...]): What to create, in order, unnamed but for an experiment being
            regenerated, which keeps its name.
        table (pd.DataFrame): One row for each experiment to create, saying what it is, which is what the plan shows.
            A number the experiment has no value for, as for a label it does not have, is `<NA>`, and text is empty.
        held (tuple[str, ...]): The experiments the study already has for what was asked, which are left as they are.
        study (str): Which study made the plan: its application and its working directory. Its changes are what that
            application comes to, so `generate` refuses the plan of another study.
    """

    call: str
    experiments: tuple[ExperimentPlan, ...]
    table: pd.DataFrame
    held: tuple[str, ...] = ()
    study: str = ""

    def __repr__(self) -> str:
        """Returns how many experiments the plan creates, regenerates and leaves, with the table of them.

        The table is cut as pandas cuts a long one, so that a plan of hundreds of layouts shows its first and last
        rows, and keeps every column whole, since the key of a layout is what the plan is read for.
        """
        regenerating = sum(plan.regenerating for plan in self.experiments)
        header = (
            f"<StudyPlan of {self.call}: {len(self.experiments) - regenerating} new experiments, {regenerating} to "
            f"regenerate, {len(self.held)} already held>"
        )
        if self.table.empty:
            return header
        rows = {"max_rows": pd.get_option("display.max_rows"), "min_rows": pd.get_option("display.min_rows")}
        return f"{header}\n{self.table.to_string(**rows)}"


@dataclass(frozen=True)
class ExperimentCoordinate:
    """A quantity of the layout an experiment runs, which a table or a plot puts the experiments side by side by.

    The experiments of a study differ in two kinds of things. What the study says about an experiment is in its
    labels, and a label is named by its key, as a plain string. What the layout of an experiment says is read with
    a coordinate: a name and a function that works the quantity out from a layout, such as the number of cores the
    layout gives one component. Nothing is read out of the name of an experiment.

    Args:
        name (str): What the quantity is called. It names the coordinate in the data
            `ProfilingResults.gather` returns, and is the default label of an axis.
        value (Callable[[ComponentLayout], Hashable]): Returns the quantity for a layout. It raises `ValueError`
            for a layout that does not have the quantity.
    """

    name: str
    value: Callable[[ComponentLayout], Hashable]


def component_cores(name: str) -> ExperimentCoordinate:
    """Returns the coordinate that is the number of cores a layout gives the named component.

    The component is looked for at any depth of the layout, as `ComponentLayout.find` looks for it, and the
    coordinate is named `"<name> cores"`.

    Args:
        name (str): Name of the component, as the layout names it.

    Returns:
        ExperimentCoordinate: The coordinate. Its value raises `ValueError` for a layout that holds no such
            component.
    """

    def cores(layout: ComponentLayout) -> int:
        try:
            return layout.find(name).n_cores
        except KeyError:
            raise ValueError(
                f"The layout holds no component '{name}'. It holds {sorted(_component_names(layout))}."
            ) from None

    return ExperimentCoordinate(f"{name} cores", cores)


def _component_names(layout: ComponentLayout) -> list[str]:
    """Returns the name of every component in a layout, itself included, for saying what it does hold."""

    names = [layout.name]
    for sub_layout in layout.sub_layouts:
        names.extend(_component_names(sub_layout))
    return names


class ProfilingExperimentStatus(Enum):
    """Enumeration representing the status of a profiling experiment.

    A status is kept in memory, on the experiment, so it does not outlive the session. A manager brings it up to
    date with what the workflow engine recorded in `ProfilingManager.update_statuses`, which archiving, parsing and
    running experiments all call first. `CylcRoseManager.add_rose_experiment` starts a suite from those records
    too.

    Attributes:
        NEW: Experiment has been created but not started. Every experiment a manager generates starts here, as
            does a suite added with no run recorded, but since a status does not outlive the session, this only
            says that this manager has not submitted it: `update_statuses` moves it on if the engine has records
            of a run.
        RUNNING: Experiment is running or is queued. Set by `run_experiments` once it has submitted the
            experiment, and by `update_statuses` while the engine's records say a run is under way.
        DONE: Experiment has finished successfully. Set by `update_statuses` from the engine's records, and by
            `add_experiment_from_directory`, which takes the experiment it adds to be complete. Only a DONE
            experiment is archived, and only a DONE or an ARCHIVED one is parsed.
        FAILED: Experiment ran but did not finish successfully. Set by `update_statuses` from the engine's
            records. `run_experiments(retry_failed=True)` runs it again, and generating the plan of
            `plan_scaling_experiments(regenerate_failed=True)` regenerates it first.
        ARCHIVED: Experiment has been archived. Set by `ProfilingExperiment.archive`, and from the start for an
            experiment created from a tarball. It is final: `update_statuses` leaves an archived experiment alone.
    """

    NEW = 1
    RUNNING = 2
    DONE = 3
    FAILED = 4
    ARCHIVED = 5


def _leads_into_a_loop(link: Path) -> bool:
    """Returns whether resolving a symlink never ends, as for a link in a loop of symlinks or a link into one.

    Such a link is left out of the archive. The data filter resolves the target of each link it extracts, and raises
    where that target is a link of a loop already extracted, whatever the order of the archive. Leaving it out also
    keeps `Path.resolve()` from meeting a loop, on which it raises `RuntimeError` before Python 3.13.

    Args:
        link (Path): The symlink.

    Returns:
        bool: True if the link is, or leads into, a loop of symlinks.
    """
    try:
        link.stat()
    except OSError as error:
        return error.errno == errno.ELOOP
    return False


def _target_inside(link: Path, root: Path) -> Path | None:
    """Returns where a symlink points relative to the directory being archived, if it points inside it.

    Args:
        link (Path): The symlink.
        root (Path): The directory being archived.

    Returns:
        Path | None: The target of the link relative to root, or None if the target is outside root.
    """
    target = link.resolve()
    real_root = root.resolve()
    return target.relative_to(real_root) if target.is_relative_to(real_root) else None


def _excluded(file: Path, name: Path, exclude_dirs: list[str], exclude_files: list[str]) -> bool:
    """Returns whether an entry of the walk is left out of the archive by the exclusion patterns.

    The patterns are matched against the entry's path in the archive, so that the directories above the one being
    archived never match, and a file is matched by the name it is archived under.

    Args:
        file (Path): The entry on disk, as the walk yields it.
        name (Path): Its path in the archive, relative to the directory being archived.
        exclude_dirs (list[str]): Directory patterns: an entry in a matching directory is left out, and so is a
            symlink to a directory that is kept as a link and matches one itself.
        exclude_files (list[str]): File patterns, matched against the entry itself.

    Returns:
        bool: True if the entry is left out.
    """
    directories = list(name.parents)[:-1]  # the last is the directory being archived itself
    if file.is_symlink() and file.is_dir():
        directories.append(name)
    if any(directory.match(pattern) for directory in directories for pattern in exclude_dirs):
        return True
    return any(name.match(pattern) for pattern in exclude_files)


def _experiment_directory_walker(
    path: Path, arcname: Path, root: Path, follow_symlinks: bool = False, followed: tuple[Path, ...] = ()
):
    """Walks through the experiment directory, yielding files and corresponding names in the archive.

    Only what the data filter that ProfilingExperiment directory extracts archives with accepts is yielded: regular
    files, and symlinks inside the experiment. What the walk leaves out is logged at INFO. Symlinks are treated
    in a special manner.

    - if the target is inside the experiment directory, the symlink itself is always returned, whether the target
      is a file or a directory, so that what it points to is archived once, where it is
    - if follow_symlinks is True and the target is a directory, then all the contents of the target directory are
      recursively iterated, unless it holds the symlink, or one followed on the way to it, which would be followed
      for ever: the symlink is then left out
    - if follow_symlinks is True and the target is a file, then the target file name is returned, not the symlink.
      A target that does not exist, or that is not a regular file, is left out
    - if follow_symlinks is False and the target is outside the experiment directory, then the symlink is left out:
      kept as a link, it could not be extracted, since the data filter refuses links that point outside the archive
    - a symlink in a loop of symlinks, or leading into one, is left out, since the archive could not be extracted
      with it (`_leads_into_a_loop`)

    A directory is walked through rather than returned, and anything else, such as a named pipe, is left out, since
    the data filter refuses to extract it.

    Args:
        path (Path): Path to walk through.
        arcname (Path): Archive name for the current path.
        root (Path): The directory being archived, which the walk started from. A symlink whose target is inside it
            counts as being inside the experiment directory.
        follow_symlinks (bool): Whether to follow symlinks. Defaults to False.
        followed (tuple[Path, ...]): The directories holding the symlinks followed on the way to path. Empty by
            default, as the walk starts.

    Yields:
        Tuple[Path, Path]: A tuple containing the file path and its archive name.
    """
    if path.is_symlink():
        if _leads_into_a_loop(path):
            logger.info(
                f"Leaving {path} out of the archive: it is, or leads into, a loop of symlinks, which the archive could "
                "not extract."
            )
        elif _target_inside(path, root) is not None:
            # Add symlink itself without following: what a symlink inside the experiment points to is archived
            # where it is
            yield path, arcname
        elif not follow_symlinks:
            logger.info(
                f"Leaving {path} out of the archive: it links outside the experiment, to {path.resolve()}, and "
                "symlinks are not followed."
            )
        else:
            yield from _follow(path, arcname, root, followed)

    elif path.is_dir():
        # Recursively add directory contents
        for child in path.iterdir():
            yield from _experiment_directory_walker(
                child, Path(arcname) / child.name, root, follow_symlinks=follow_symlinks, followed=followed
            )
    elif path.is_file():
        yield path, arcname
    else:
        logger.info(
            f"Leaving {path} out of the archive: it is not a regular file, which the archive could not extract."
        )


def _follow(link: Path, arcname: Path, root: Path, followed: tuple[Path, ...]):
    """Walks through what a symlink outside the experiment points to, as `_experiment_directory_walker` sets out.

    Args:
        link (Path): The symlink, whose target is outside the experiment directory.
        arcname (Path): Archive name of the symlink, which its target is archived under.
        root (Path): The directory being archived.
        followed (tuple[Path, ...]): The directories holding the symlinks followed on the way to the link.

    Yields:
        Tuple[Path, Path]: A tuple containing the file path and its archive name.
    """
    target = link.resolve()
    if target.is_dir():
        # The walk goes through real directories, so the link is followed for ever where its target holds the
        # directory the link is in, or that of a link followed on the way to it.
        if any(directory.is_relative_to(target) for directory in (*followed, link.parent)):
            logger.info(
                f"Leaving {link} out of the archive: it links to {target}, which holds it, or a symlink followed on "
                "the way to it, so following it would never end."
            )
            return
        # Recursively add target contents
        for child in target.iterdir():
            yield from _experiment_directory_walker(
                child, Path(arcname) / child.name, root, follow_symlinks=True, followed=(*followed, link.parent)
            )
    elif target.is_file():
        # Target is outside the experiment directory, add the target file instead
        yield target, arcname
    else:
        reason = "is not a regular file, which the archive could not extract" if target.exists() else "does not exist"
        logger.info(f"Leaving {link} out of the archive: it links to {target}, which {reason}.")


def _read_versioned(text: str | bytes, source: Path, what: str, version: int, keys: Iterable[str]) -> dict:
    """Returns what a file written by this package holds, refusing one in a format this version does not read.

    Args:
        text (str | bytes): The contents of the file.
        source (Path): The file, or the archive it is in, for the message.
        what (str): What the file is, for the message.
        version (int): The version of the format that this version of the package reads.
        keys (Iterable[str]): The entries the file holds in that version.

    Returns:
        dict: What the file holds.

    Raises:
        ValueError: If the contents are not a JSON object, if they state no format version or another one than
            `version`, or if they lack one of the keys.
    """
    try:
        content = json.loads(text)
    except ValueError as error:
        raise ValueError(f"The {what} '{source}' cannot be read, since it is not JSON: {error}.") from error
    if not isinstance(content, dict):
        raise ValueError(
            f"The {what} '{source}' cannot be read, since it holds a JSON {type(content).__name__} and not an object."
        )
    found = content.get("version")
    if found != version:
        stated = "no format version" if found is None else f"the format version {found}"
        raise ValueError(
            f"The {what} '{source}' states {stated}, and this version of access-profiling reads version {version}. "
            "Update access-profiling if a later version of it wrote the file."
        )
    missing = [key for key in keys if key not in content]
    if missing:
        raise ValueError(f"The {what} '{source}' cannot be read, since it lacks the entries {missing}.")
    return content


def _read_record(record_file: Path) -> dict:
    """Returns the record of an experiment, from its directory under the working directory.

    Args:
        record_file (Path): The record.

    Returns:
        dict: The record.

    Raises:
        ValueError: If the record is not a JSON object, if it states no format version or another one than
            `RECORD_VERSION`, or if it lacks one of its entries.
    """
    return _read_versioned(record_file.read_text(), record_file, "record", RECORD_VERSION, _RECORD_KEYS)


def _read_archived_record(archive_file: Path) -> dict | None:
    """Returns the record an archive holds, read without extracting the archive.

    `ProfilingExperiment.archive` writes the record first, so only the start of the tarball is read.

    Args:
        archive_file (Path): The archive.

    Returns:
        dict | None: The record, or None for an archive that holds none, as one made before experiments had
            records does.

    Raises:
        ValueError: If the record is not a JSON object, if it states no format version or another one than
            `RECORD_VERSION`, or if it lacks one of its entries.
    """
    with tarfile.open(archive_file) as tar:
        first = tar.next()
        if first is None or first.name != RECORD_FILENAME:
            return None
        member = tar.extractfile(first)
        assert member is not None, "the record is added as a regular file"
        return _read_versioned(member.read(), archive_file, "record in the archive", RECORD_VERSION, _RECORD_KEYS)


class ProfilingExperiment:
    """Represents a profiling experiment.

    The number of CPUs the experiment occupied is kept here rather than in the manager, so that it lives
    and dies with the experiment it describes: deleting an experiment takes its count with it, and one
    added later under the same name starts without one. Only a manager can work the count out, since how
    to read it depends on the workflow engine, so ncpus is filled in when the manager parses or archives the
    experiment rather than at construction.

    The layout is kept here for the same reason, and arrives one of two ways. An experiment generated
    from a layout search, or from a configuration choice that has a layout, is given the layout it was
    generated from, which is the whole of it, grids included, and its record keeps it, so that the
    experiment has it again in a later session and once it is archived. One that was given no layout -
    generated from a choice without one, added from a directory, or archived before experiments had records -
    is read back from its configuration when the manager parses the experiment, which recovers what each
    component was given rather than how it divided its domain.

    Args:
        path (Path): Path to the experiment directory.
        run_path (Path | None): Path to a separate runs directory. If None, runs are assumed to be
            inside path. When provided, the runs directory is also traversed during archival.
            path contents are stored under experiment/ and run_path contents under runs/.
        layout (ComponentLayout | None): Layout the experiment was given, where it was given one. None (the
            default) leaves it to be read back from the configuration when it is asked for.
        changes (dict | None): What the study changed in the control beyond the layout, keyed by file. None (the
            default) says they are unknown, as they are for an experiment this manager did not generate.
        labels (dict | None): The study's own keys and values for this experiment, as JSON values, since the
            record keeps them, with no key of `RESERVED_LABELS`. None (the default) gives it none.
        complete (bool): Whether the experiment was added as one that had finished. Defaults to False.

    Raises:
        ValueError: If the labels are not JSON values, or if a label has a key of `RESERVED_LABELS`.

    Attributes:
        path (Path): Path to the experiment directory, or to its tarball once it has been archived.
        run_path (Path | None): Path to a separate runs directory, or None. Always None once the experiment has
            been archived, its runs being in the tarball.
        status (ProfilingExperimentStatus): Status of the experiment. ARCHIVED where path is a tarball, DONE
            where the experiment was added as complete, and NEW otherwise.
        ncpus (int | None): CPUs the experiment occupied, or None while that is still unknown.
        layout (ComponentLayout | None): Layout the experiment runs, or None while that is unknown.
        layout_given (bool): Whether the layout is the one the experiment was given, rather than one read back
            from its configuration. Only a given layout is part of what identifies the experiment, and only a
            given one is written into its record.
        changes (dict | None): What the study changed in the control beyond the layout, or None if unknown.
        labels (dict): The study's own keys and values for this experiment.
        complete (bool): Whether the experiment was added as one that had finished.
    """

    path: Path
    run_path: Path | None
    status: ProfilingExperimentStatus = ProfilingExperimentStatus.NEW
    ncpus: int | None = None
    layout: ComponentLayout | None = None

    def __init__(
        self,
        path: Path,
        run_path: Path | None = None,
        layout: ComponentLayout | None = None,
        changes: dict | None = None,
        labels: dict | None = None,
        complete: bool = False,
    ) -> None:
        self.path = path
        self.run_path = run_path
        self.layout = layout
        self.layout_given = layout is not None
        self.changes = changes
        self.labels = copy.deepcopy(labels) if labels is not None else {}
        _refuse_labels("labels of an experiment", self.labels)
        self.complete = complete
        if self.path.name.endswith(".tar.gz"):
            self.status = ProfilingExperimentStatus.ARCHIVED
        elif complete:
            self.status = ProfilingExperimentStatus.DONE

    @classmethod
    def from_record(cls, record: dict, path: Path, run_path: Path | None = None) -> "ProfilingExperiment":
        """Returns the experiment a record describes.

        Args:
            record (dict): The record, as `record` returned it.
            path (Path): Where the experiment is now: its directory, or its tarball.
            run_path (Path | None): Where its runs are, if they are kept elsewhere.

        A record written before a key was reserved for a coordinate, as `run`, `ncpus` and `experiment` are, may
        have a label of that key. The label is read under the key "<key> (label)", with a warning, so that the
        study can still be opened and the label still read.

        Returns:
            ProfilingExperiment: The experiment, with the layout, the changes, the labels and the CPU count the
                record states.

        Raises:
            ValueError: If the layout the record states is not a layout, or if the record has both a label of a
                reserved key and one of the key it would be read under.
        """
        layout = None if record["layout"] is None else ComponentLayout.from_dict(record["layout"])
        labels = {}
        for key, value in record["labels"].items():
            if key in RESERVED_LABELS:
                renamed = f"{key} (label)"
                if renamed in record["labels"]:
                    raise ValueError(
                        f"The record of the experiment at '{path}' has a label '{key}', whose key is now reserved, "
                        f"and a label '{renamed}', which is what the first would be read as. Rename one of them in "
                        "the record."
                    )
                now = "the label split_runs gives each run" if key == "run" else "a coordinate every experiment has"
                logger.warning(
                    f"The record of the experiment at '{path}' has a label '{key}', which is now {now}. It is read as "
                    f"the label '{renamed}'."
                )
                key = renamed
            labels[key] = value
        experiment = cls(path, run_path, layout, changes=record["changes"], labels=labels, complete=record["complete"])
        experiment.ncpus = record["ncpus"]
        return experiment

    def record(self, work_dir: Path) -> dict:
        """Returns this experiment's record: the version of its format, and what differs from one experiment of a
        study to the next.

        Args:
            work_dir (Path): The working directory of the study, which the experiment's path is stated
                relative to where it is inside it.

        Returns:
            dict: The record, as JSON values.
        """
        path = self.path.relative_to(work_dir) if self.path.is_relative_to(work_dir) else self.path
        return {
            "version": RECORD_VERSION,
            "path": str(path),
            "run_path": None if self.run_path is None else str(self.run_path),
            "complete": self.complete,
            # A layout read back from the configuration is left out: it says less than the one the experiment
            # was given, and is not what identifies it.
            "layout": self.layout.to_dict() if self.layout is not None and self.layout_given else None,
            "changes": self.changes,
            "labels": self.labels,
            "ncpus": self.ncpus,
        }

    def __repr__(self) -> str:
        """Returns a string representation of the ProfilingExperiment.

        The fields that may be unset are reported only once they are set, so that the representation of an
        experiment states what is known about it and nothing else. The layout is left out altogether: a
        whole component tree on this line would bury everything else on it, and what is wanted here is
        what an experiment is, not how it divides its cores.
        """
        fields = [f"path={self.path!r}"]
        if self.run_path is not None:
            fields.append(f"run_path={self.run_path!r}")
        fields.append(f"status={self.status.name}")
        if self.ncpus is not None:
            fields.append(f"ncpus={self.ncpus}")
        if self.labels:
            fields.append(f"labels={self.labels}")
        return f"{type(self).__name__}({', '.join(fields)})"

    @contextmanager
    def directory(self):
        """Context manager returning the experiment and runs directories.

        If the experiment has been archived, it will be extracted to a temporary directory. Otherwise, the original
        directory paths will be used. Note that after exiting the context, the temporary directory is removed.

        Returns:
            tuple[Path, Path | None]: The experiment directory path and optional runs directory path.
        """
        if self.path.name.endswith(".tar.gz"):
            with tempfile.TemporaryDirectory(prefix="access-profiling_", suffix="_data") as tmpdir:
                with tarfile.open(self.path) as tar:
                    tar.extractall(path=Path(tmpdir), filter="data")
                path = Path(tmpdir) / "experiment"
                run_path = Path(tmpdir) / "runs"
                yield path, run_path if run_path.exists() else None
        else:
            yield self.path, self.run_path

    def _ready_to_archive(self, archive_file: Path) -> bool:
        """Returns whether this experiment may be archived, saying why in the log when it may not.

        Only a finished experiment has anything worth keeping: one still to start or still running has not
        produced it yet, one that failed has nothing worth keeping, and one already archived has had it kept. The
        last is said at INFO, the others as a warning: archiving a study again passes over every experiment it
        archived before, which is no cause for concern.

        Args:
            archive_file (Path): Where the archive would be written, named in the log message.

        Returns:
            bool: True if archiving should go ahead.

        Raises:
            ValueError: If the status is not one this knows how to judge.
        """
        if self.status == ProfilingExperimentStatus.DONE:
            logger.info(f"Archiving experiment at {self.path} to {archive_file}")
            return True

        reasons = {
            ProfilingExperimentStatus.NEW: "is not yet started",
            ProfilingExperimentStatus.RUNNING: "is still running",
            ProfilingExperimentStatus.FAILED: "did not run successfully",
            ProfilingExperimentStatus.ARCHIVED: "is already archived",
        }
        if self.status not in reasons:
            # Every member of the enum is accounted for above, so this is one added without deciding whether
            # it may be archived - which would otherwise fall through and archive it.
            raise ValueError(f"Experiment at {self.path} has an unknown status {self.status}.")

        level = logging.INFO if self.status == ProfilingExperimentStatus.ARCHIVED else logging.WARNING
        logger.log(level, f"Experiment at {self.path} {reasons[self.status]}. Skipping archiving.", stacklevel=3)
        return False

    def archive(
        self,
        archive_path: Path,
        exclude_dirs: list[str] | None = None,
        exclude_files: list[str] | None = None,
        follow_symlinks: bool = False,
        overwrite: bool = False,
        record: dict | None = None,
    ):
        """Archives the experiment to the specified archive path.

        Only experiments with status DONE will be archived. No error will be raised if the experiment is not DONE.

        A record is written first, as `RECORD_FILENAME`, so that it can be read back without extracting the rest.
        The archive is written whole or not at all: it is written to a temporary file beside it, which then takes
        its name. Otherwise an archiving stopped part way would leave a tarball whose record is readable ahead of
        the rest, and a manager built later would read the experiment from it.

        Symlinks to files and directories inside the experiment directory will be included as symlinks, pointing
        to their targets relative to where they are in the archive, so that they still point at them once the archive
        is extracted. Symlinks to files and directories outside the experiment directory will be followed if
        follow_symlinks is True, otherwise they are left out. Only what the archive can be extracted with is kept:
        a symlink to nothing, a symlink that would be followed for ever and anything that is not a regular file, such
        as a named pipe, are left out too, each logged at INFO (`_experiment_directory_walker`). path contents are
        stored under experiment/ in the archive, which holds that directory even where every file in it is left out.
        If run_path is set, its contents are stored under runs/ in the archive.

        Args:
            archive_path (Path): Path to the archive destination. This should include the file name, but without
                the .tar.gz suffix.
            exclude_dirs (list[str] | None): Directory patterns to exclude when archiving.
            exclude_files (list[str] | None): File patterns to exclude when archiving.
            follow_symlinks (bool): Whether to follow symlinks when archiving. Defaults to False.
            overwrite (bool): Whether to overwrite existing archives. Defaults to False.
            record (dict | None): The experiment's record, to keep in the archive. None (the default) keeps none.

        Raises:
            FileExistsError: If the archive destination already exists and overwrite is False.
            ValueError: If the experiment status is unknown.
        """

        archive_file = archive_path.parent / (archive_path.name + ".tar.gz")

        if not self._ready_to_archive(archive_file):
            return

        if not overwrite and archive_file.exists():
            raise FileExistsError(f"Archive destination {archive_file} already exists.")

        exclude_dirs = exclude_dirs or []
        exclude_files = exclude_files or []

        paths_to_walk = (
            [(self.path, Path("experiment"))]
            if self.run_path is None
            else [(self.path, Path("experiment")), (self.run_path, Path("runs"))]
        )

        partial = archive_file.with_name(f".{archive_file.name}.{os.getpid()}.tmp")
        try:
            with tarfile.open(partial, "w:gz") as tar:
                if record is not None:
                    data = json.dumps(record, indent=2).encode()
                    info = tarfile.TarInfo(RECORD_FILENAME)
                    info.size = len(data)
                    info.mtime = time.time()
                    tar.addfile(info, io.BytesIO(data))
                for path, prefix in paths_to_walk:
                    # A directory reached through a symlink, as a Cylc run directory often is, is archived as what it
                    # points to, rather than as the one link.
                    root = path.resolve()
                    # The directory itself, so that it is extracted even where every file in it is left out.
                    tar.add(root, arcname=prefix, recursive=False)
                    for file, arcname in _experiment_directory_walker(
                        root, prefix, root, follow_symlinks=follow_symlinks
                    ):
                        if _excluded(file, arcname.relative_to(prefix), exclude_dirs, exclude_files):
                            continue
                        logger.debug(f"Archiving file: {file} as {arcname}")
                        inside = _target_inside(file, root) if file.is_symlink() else None
                        if inside is None:
                            tar.add(file, arcname=arcname)
                            continue
                        # Rewritten relative to the link's place in the archive, which also keeps it extractable at all:
                        # the data filter directory() extracts with refuses a link to an absolute path.
                        link = tar.gettarinfo(file, arcname=str(arcname))
                        link.linkname = os.path.relpath(prefix / inside, arcname.parent)
                        tar.addfile(link)
            partial.replace(archive_file)
        except BaseException:
            partial.unlink(missing_ok=True)
            raise

        self.status = ProfilingExperimentStatus.ARCHIVED
        self.path = archive_file
        self.run_path = None
