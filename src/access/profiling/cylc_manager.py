# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""Profiling studies of applications driven by a Cylc Rose suite, such as the ACCESS models ACCESS-AM3 and ACCESS-rAM3.

`CylcRoseManager` is the manager for every rose suite: it generates experiments as copies of the control suite, with
the changes of each written into its files, runs them with `rose suite-run`, and reads back what the suite and Cylc
recorded about each run - the CPUs its jobs occupied, the state its tasks reached and the profiling logs they wrote.
A suite prepared by hand is added with `add_rose_experiment` instead. What is being profiled arrives as a
`RoseSuiteConfiguration`.

The changes of an experiment are keyed by the file of the suite they change, relative to the suite directory, and
take one of two shapes. A Rose configuration, whose name ends in `.conf`, is read and written with `RoseConfParser`,
and takes the settings of each section. Any other file, such as a `suite.rc` or a site file, is a text the suite's
own tools read in their own ways, so it takes texts to replace.
"""

import hashlib
import logging
import os
import re
import shutil
import sqlite3
import subprocess
from collections.abc import Sequence
from contextlib import closing
from pathlib import Path, PurePosixPath

import pandas as pd
from access.config import ComponentLayout, RoseConfig

from access.profiling.control import ExistingDirectoryControlSource
from access.profiling.cylc_parser import CylcDBReader, CylcProfilingParser
from access.profiling.experiment import (
    ExperimentPlan,
    ProfilingExperiment,
    ProfilingExperimentStatus,
    ProfilingLog,
)
from access.profiling.manager import ProfilingManager
from access.profiling.rose_configuration import (
    SUITE_CONF,
    SUITE_VARIABLES,
    RoseSuiteConfiguration,
    _parse,
    opt_conf_paths,
)
from access.profiling.run_length import MODEL_YEARS

logger = logging.getLogger(__name__)

# The PBS request for CPUs in a job script, as Cylc writes the directive - `#PBS -l ncpus=576` - possibly after
# other resources in the same list.
_PBS_NCPUS = re.compile(r"^#PBS\s+-l\s+(?:[^\s,]+,)*ncpus=(?P<ncpus>\d+)\b", re.MULTILINE)

# What the name of an application may be, since it begins the name of every suite of a study, and so the name of the
# directory the suite is run from: letters, digits, '_', '.' and '-', beginning with a letter or a digit.
_SUITE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")

# The version control information `rose suite-run` writes into the run directory of a suite, and the banner it writes
# above what each command printed: a line of 80 '#', the command after a '# ', and another line of 80 '#'.
_VERSION_FILE = "log/rose-suite-run.version"
_VERSION_SECTION = re.compile(r"^#{80}\n# (.*)\n#{80}\n", re.MULTILINE)


def _suite_version(text: str) -> dict:
    """Returns what the version control information `rose suite-run` wrote says of a suite.

    Rose writes the suite's directory on the first line. It then runs `svn info`, `svn status` and `svn diff` in that
    directory, and then `git describe`, `git status` and `git diff`. It writes what a command printed only where it
    printed something, and stops at the first command of a version control system that fails. Nothing of git is
    written for a repository without an annotated tag, since `git describe` fails there.

    A diff shows only the changes to files under version control that are not staged, so whether the suite had
    uncommitted changes is read from the status instead. `svn status` prints only where a file differs from the
    revision or is not under version control, but it also lists the externals of a working copy. `git status` says
    `nothing to commit` only where nothing is staged, changed or untracked, in English, which Rose asks for with
    `LANG=C`. A suite is therefore taken to have uncommitted changes wherever its status does not show it clean, so
    that a change is never missed. This includes a working copy with externals, a `git status` in another language,
    and one in the short format that `status.short` asks for, which prints nothing for a clean suite.

    Args:
        text (str): What the file holds.

    Returns:
        dict: The suite's directory (`source`). For a Subversion working copy, also its URL (`url`), its revision
            (`revision`) and whether it had uncommitted changes (`uncommitted_changes`). For a git repository, what
            `git describe` printed (`describe`) and whether it had uncommitted changes.
    """
    source, _, rest = text.partition("\n")
    pieces = _VERSION_SECTION.split(rest)
    printed = dict(zip(pieces[1::2], pieces[2::2], strict=True))
    record = {"source": source}
    if "svn info --non-interactive" in printed:
        lines = printed["svn info --non-interactive"].splitlines()
        info = {key: value for key, _, value in (line.partition(": ") for line in lines)}
        record.update(
            url=info.get("URL"),
            revision=info.get("Revision"),
            uncommitted_changes="svn status --non-interactive" in printed,
        )
    elif "git describe" in printed:
        record.update(
            describe=printed["git describe"].strip(),
            uncommitted_changes="nothing to commit" not in printed.get("git status", ""),
        )
    return record


def _suite_name(application_name: str, work_dir: Path, experiment: str) -> str:
    """Returns the name of the suite an experiment of a study runs as.

    `rose suite-run` names a suite after the directory it is run from, and Cylc runs every suite of a user in
    `~/cylc-run/<name>`. The name of an experiment alone, `exp-0001` in every study, would have two studies run in
    one directory. The name is therefore made of the application's, a digest of the working directory and the
    experiment's, as the Payu laboratory of a study is named: the same in every session of the study, and different
    for another one.

    Args:
        application_name (str): The name of the application being profiled.
        work_dir (Path): The working directory of the study.
        experiment (str): The name of the experiment.

    Returns:
        str: The name, `<application name>-<8 hex digits>-<experiment>`.
    """
    digest = hashlib.sha256(str(work_dir.resolve()).encode()).hexdigest()[:8]
    return f"{application_name}-{digest}-{experiment}"


def _walltime_duration(hours: float) -> str:
    """Returns a walltime in hours as the value of a suite variable stating it: an ISO 8601 duration, quoted.

    The variables of `[jinja2:suite.rc]` are Jinja2 values, so a duration is a string with its quotes, as in
    `MAIN_CLOCK='PT1H10M'`. The seconds are rounded, as for Payu, and written only where there are some.

    Args:
        hours (float): Walltime to request, in hours.

    Returns:
        str: The value, such as `'PT24H00M'`, or `'PT0H07M24S'` for 0.12345 hours.
    """
    hours_part, remainder = divmod(round(hours * 3600), 3600)
    minutes, seconds = divmod(remainder, 60)
    duration = f"PT{hours_part}H{minutes:02d}M" + (f"{seconds:02d}S" if seconds else "")
    return f"'{duration}'"


def _by_file(changes: dict) -> dict:
    """Returns changes to the files of a suite, each file keyed by its path as `PurePosixPath` writes it.

    A file can be named in several ways, such as `rose-suite.conf` and `./rose-suite.conf`. Keyed as they are given,
    the changes made to it under each name would be made to the control's text separately, and the text written last
    would replace the others. Two names of one file in the same changes, such as those of a choice merged over those
    of its layout, are refused rather than merged, since which of the two is to be made last cannot be told.

    Args:
        changes (dict): The changes, keyed by the file of the suite they change, relative to its directory.

    Returns:
        dict: The same changes, keyed by each file's path in its one spelling.

    Raises:
        ValueError: If a file is not named by a string, if what a file is given is not a mapping, or if the changes
            name one file in two ways.
    """
    by_file: dict[str, dict] = {}
    names: dict[str, str] = {}
    for file, change in changes.items():
        if not isinstance(file, str):
            raise ValueError(
                f"The changes name the file {file!r}, which is not a string. Name a file of the suite by its path "
                "relative to the suite directory, such as 'rose-suite.conf'."
            )
        if not isinstance(change, dict):
            raise ValueError(
                f"The changes to {file} are not a mapping: a Rose configuration takes {{section: {{setting: value}}}}, "
                "and any other file {old text: new text}."
            )
        path = str(PurePosixPath(file))
        if path in by_file:
            raise ValueError(
                f"The changes name the file {path} in two ways, {names[path]!r} and {file!r}, so which of their "
                f"changes is to be made last cannot be told. Name it {path!r} in every change, as the changes the "
                "application makes for a layout do."
            )
        by_file[path] = change
        names[path] = file
    return by_file


def _source_file(directory: Path, file: str) -> Path:
    """Returns the file of a suite that a change names, refusing one whose writing would reach outside the suite.

    The file may itself be a symbolic link, as `rose-suite.conf` is in the suites of ACCESS-AM3: it is read through
    the link, and `_create_experiments` writes the changed file in place of the link. A symbolic link to a directory
    on the way is refused instead. A copy of a suite keeps it as a link, so the file reached through it may be outside
    the copy, and writing it would change whatever the link leads to, the control included.

    Args:
        directory (Path): The suite directory.
        file (str): The file, relative to the suite directory.

    Returns:
        Path: The file, which may be a symbolic link.

    Raises:
        ValueError: If the path is absolute, leads out of the suite through `..`, passes through a symbolic link to
            a directory, or is not a file the suite has.
    """
    relative = Path(file)
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError(
            f"The changes name the file {file!r}, which is not inside the suite. Name a file of the suite relative to "
            "its directory, such as 'rose-suite.conf'."
        )
    path = directory
    for part in relative.parts[:-1]:
        path = path / part
        if path.is_symlink():
            raise ValueError(
                f"The changes name the file {file!r}, which is reached through the symbolic link {path} to a "
                "directory. Writing it would change what the link leads to, which may be outside the experiment's "
                "copy of the suite. Name the file through the directory the link leads to, where it is in the suite."
            )
    path = directory / relative
    if not path.is_file():
        raise ValueError(f"The changes name the file {file!r}, which the suite {directory} does not have.")
    return path


def _set_setting(settings: RoseConfig, key: str, value: object, where: str) -> None:
    """Sets one setting of a Rose configuration, enabling it where the file ignores it.

    Args:
        settings (RoseConfig): The settings of the section, or of no section, as `RoseConfParser` reads them.
        key (str): The setting.
        value (object): Its value, which has to be one line of text with nothing to trim.
        where (str): The section and the file, for a message.

    Raises:
        ValueError: If the key is not a string or carries ignore marks, if the value is not one line of text with
            nothing to trim, or if the key cannot be a setting there, as a section's name cannot.
    """
    if not isinstance(key, str):
        raise ValueError(
            f"The changes set {key!r} in {where}, which is not a string. A Rose setting is named as the file names it, "
            "such as 'MAIN_ATM_PROCX'."
        )
    # A key with marks would be enabled by `enable`, which drops them: the opposite of what the marks ask for.
    if key.startswith("!"):
        raise ValueError(
            f"The changes set {key} in {where}, a setting named with its ignore marks. Name the setting without them: "
            "a setting the file ignores is enabled when it is set."
        )
    if not isinstance(value, str):
        raise ValueError(
            f"The changes set {key} in {where} to {value!r}, which is not a string. A Rose setting is given as the "
            "file is to state it, such as '16', or \"'PT2H'\" for a Jinja2 string."
        )
    # A setting the file ignores, `!KEY` or `!!KEY`, is enabled where it stands, as `rose suite-run -D` overrides it.
    # One written more than once, as under several headers of its section, is set where it is written last, which
    # is where Rose reads it.
    try:
        settings.enable(key, value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Cannot set {key} in {where} to {value!r}: {error}") from error


def _edit_conf(text: str, layers: list[dict], file: str) -> str:
    """Returns the text of a Rose configuration with the changes of each layer made to it, one layer after another.

    A layer gives the settings of each section, `{section: {setting: value}}`, with the settings of no section under
    `""`. A value is a string, written as given: a Jinja2 string carries its quotes. A setting the section lacks is
    added at its end, where the file writes the header of the section in use once: `RoseConfig` adds none to a
    section written under several. A setting the file ignores is enabled where it stands, and so is given its value
    there, as is a setting with nothing after its `=`. A setting written more than once, as under several headers of
    its section, is set where it is written last, which is where Rose reads it. Its lines in another state than that
    one, such as `!KEY` above `KEY`, are deleted, and its other lines keep their values, which that one overrides. The
    rest of the file is kept as it is, comments included.

    Args:
        text (str): The file.
        layers (list[dict]): The changes, in the order they are made.
        file (str): The file's path in the suite, for a message.

    Returns:
        str: The file with the changes made.

    Raises:
        ValueError: If the file cannot be parsed, if a layer is not of that shape, if the file has no section a layer
            names, or ignores it where it writes its header last, if a setting is named with its ignore marks, if a
            setting the section lacks is added to a section the file writes under several headers in use, or if a
            value is not one line of text with nothing to trim.
    """
    conf = _parse(text, Path(file))
    for layer in layers:
        for section, settings in layer.items():
            if not isinstance(settings, dict):
                raise ValueError(
                    f"The changes to {file} give {settings!r} for {section!r}. A Rose configuration takes the "
                    "settings of each section, {section: {setting: value}}, with those of no section under ''."
                )
            target = conf if section == "" else conf.active().get(section)
            if not isinstance(target, dict):
                raise ValueError(
                    f"{file} has no section [{section}] in use, so its settings cannot be changed. Name a section the "
                    "file has, without the brackets, such as 'jinja2:suite.rc'."
                )
            where = f"[{section}] of {file}" if section else file
            # A header in use is the name in brackets at the start of a line, since a setting cannot start with '['
            # and the lines that continue a value are indented.
            headers = len(re.findall(rf"^\[{re.escape(section)}\]", text, re.MULTILINE)) if section else 0
            written = {
                key.lstrip("!")
                for name, block in conf.items()
                if isinstance(block, dict) and name.lstrip("!") == section
                for key in block
            }
            for key, value in settings.items():
                if headers > 1 and isinstance(key, str) and not key.startswith("!") and key not in written:
                    raise ValueError(
                        f"Cannot add {key} to {where}, which writes the section under {headers} headers: a setting the "
                        "section does not have is added only to a section written under one. Write the setting in the "
                        "control under one of its headers, with any value, and it is set where it stands, or write "
                        "the section under one header."
                    )
                _set_setting(target, key, value, where)
    return str(conf)


def _optional_configuration(opt_path: Path, file: str, selected_by: str | None = None) -> RoseConfig:
    """Returns an optional configuration that Rose applies over a Rose configuration, read.

    Args:
        opt_path (Path): The optional configuration.
        file (str): The file's path in the suite, for a message.
        selected_by (str | None): The variable of the suite that selects it, for a message, or None (the default)
            where the `opts=` of the file names it.

    Returns:
        RoseConfig: The optional configuration.

    Raises:
        ValueError: If it cannot be parsed.
    """
    text = opt_path.read_text(encoding="utf-8")
    try:
        return _parse(text, opt_path)
    except ValueError as error:
        if selected_by is None:
            raise ValueError(
                f"{error} It is an optional configuration that the opts= of {file} names, so whether it undoes the "
                f"changes to {file} cannot be checked. Or remove its key from the opts= of {file}, in the control."
            ) from error
        raise ValueError(
            f"{error} It is the optional configuration of {file} that the variable {selected_by} of the suite selects, "
            f"so whether it undoes the changes to {file} cannot be checked."
        ) from error


def _ignores(opt: RoseConfig, section: str) -> bool | None:
    """Returns whether an optional configuration ignores a section, or `None` where it writes no header of it.

    Where it writes the header more than once, the header written last says whether it ignores the section.
    """
    if section not in {name.lstrip("!") for name, value in opt.items() if isinstance(value, dict)}:
        return None
    return not isinstance(opt.active().get(section), dict)


def _undoes(opt: RoseConfig, section: str, key: str, value: str) -> bool | None:
    """Returns whether an optional configuration undoes a setting changed to a value, or `None` where it writes none.

    It undoes it where it writes it ignored, or in use with another value. Where it writes it more than once, under
    one header of its section or several, the setting is in the state and has the value it is written with last.
    """
    if section:
        blocks = [block for name, block in opt.items() if isinstance(block, dict) and name.lstrip("!") == section]
        written = {name.lstrip("!") for block in blocks for name in block}
        # The settings in use of every block of the section's name, whatever the state of its headers.
        settings = blocks[0].active() if blocks else {}
    else:
        written = {name.lstrip("!") for name, setting in opt.items() if not isinstance(setting, dict)}
        settings = {name: setting for name, setting in opt.active().items() if not isinstance(setting, dict)}
    if key not in written:
        return None
    return key not in settings or settings[key] != value


def _refuse_undone(
    conf_path: Path,
    text: str,
    changes: list[dict],
    file: str,
    opt_keys: Sequence[str] = (),
    selected_by: str | None = None,
) -> None:
    """Refuses changes to a Rose configuration that the optional configurations Rose applies over it would undo.

    These are those that its `opts=` names, then those that the task of an app applies, whose keys
    `RoseSuiteConfiguration.app_opt_conf_keys` reads from the suite's variables, such as the configuration of the UM's
    resolution in ACCESS-AM3. Rose applies them over the file, one after another, so the last of them to write a setting
    decides what the suite runs with. That one undoes the change where it writes the setting ignored, which leaves the
    suite without it, or in use with another value, which replaces it. Every setting of a section is undone too where
    the last of them to write the header of the section ignores it. Where one of them writes the header more than once,
    the header written last says whether it ignores the section. One that writes it in use after one that ignores it
    keeps the settings of the file. What `import=` names undoes nothing, since Rose reads the settings of an imported
    configuration only where the file has none. The other keys given when the suite or a task is run, by
    `rose suite-run -O`, `ROSE_SUITE_OPT_CONF_KEYS`, `ROSE_APP_OPT_CONF_KEYS` or variables of the suite that the
    configuration does not name, cannot be seen here. `run_experiments` passes no `-O`, and refuses to run while either
    environment variable names any key. `opts=` is read as the changes leave it, and the optional configurations are
    those of the suite on disk, not as the changes leave them.

    Args:
        conf_path (Path): The file, in the suite the experiment is copied from, or in its copy where it is regenerated.
        text (str): The text of the file with the changes made to it.
        changes (list[dict]): The changes made to it, `{section: {setting: value}}`, which `_edit_conf` has made.
        file (str): The file's path in the suite, for a message.
        opt_keys (Sequence[str]): The keys of the optional configurations that the task of the file's app applies,
            after those of `opts=`. None are, by default.
        selected_by (str | None): The variable of the suite that selects the optional configurations of `opt_keys`,
            for a message. None (the default) where there are none.

    Raises:
        FileNotFoundError: If the optional configuration of a key of `opts=` not in brackets does not exist.
        ValueError: If `opts=` cannot be split into keys, if an optional configuration it names cannot be parsed, or
            if they would undo a change.
    """
    # The value each setting is left with, which the last change to set it gives.
    values = {
        (section, key): value
        for change in changes
        for section, settings in change.items()
        for key, value in settings.items()
    }
    # The optional configuration that undoes each setting, and that ignores each section, or None, where one decides.
    undoing: dict[tuple[str, str], Path | None] = {}
    ignoring: dict[str, Path | None] = {}
    paths = opt_conf_paths(conf_path, opt_keys, text=text)
    # Those after the optional configurations of opts= are those that the variable selects.
    from_opts = len(opt_conf_paths(conf_path, text=text))
    selected = paths[from_opts:]
    for index, opt_path in enumerate(paths):
        opt = _optional_configuration(opt_path, file, selected_by if index >= from_opts else None)
        for section in {section for section, _ in values if section}:
            ignores = _ignores(opt, section)
            if ignores is not None:
                ignoring[section] = opt_path if ignores else None
        for (section, key), value in values.items():
            undoes = _undoes(opt, section, key, value)
            if undoes is not None:
                undoing[(section, key)] = opt_path if undoes else None
    named = {path: f"{path} (selected by {selected_by})" if path in selected else str(path) for path in paths}
    undone = []
    for section, key in values:
        name = f"[{section}]{key}" if section else key
        if ignoring.get(section):
            undone.append(f"{name}, whose section {named[ignoring[section]]} ignores")
        elif undoing.get((section, key)):
            undone.append(f"{name}, which {named[undoing[(section, key)]]} writes ignored or with another value")
    if undone:
        # A key can be removed from opts= only where opts= names every optional configuration that undoes a change.
        undoers = {ignoring.get(section) or undoing.get((section, key)) for section, key in values}
        remedy = (
            ", in the control."
            if undoers & set(selected)
            else ", or remove its key from the opts= of the file, in the control."
        )
        raise ValueError(
            f"The changes to {file} set {'; '.join(undone)}. Rose applies the optional configurations that the opts= "
            "of the file names over it, in that order, and then any that the task of its app applies, so the "
            "experiment would not run with the values written. Make each change in the optional configuration "
            f"named, the last to write the setting or the header of its section, instead{remedy}"
        )


def _refuse_opt_conf_keys() -> None:
    """Refuses to run a suite while the environment names keys of optional configurations that Rose would apply.

    `rose suite-run` applies those of `ROSE_SUITE_OPT_CONF_KEYS` over `rose-suite.conf`, and `rose task-run` those of
    `ROSE_APP_OPT_CONF_KEYS` over the `rose-app.conf` of a task's app, wherever the variable reaches the task.
    Generation checks neither, so a suite would not run as its experiment records.

    Raises:
        RuntimeError: If either variable names any key.
    """
    for variable, command, applied_over, conf in (
        ("ROSE_SUITE_OPT_CONF_KEYS", "rose suite-run", "the rose-suite.conf of each suite", "rose-suite.conf"),
        (
            "ROSE_APP_OPT_CONF_KEYS",
            "rose task-run",
            "the rose-app.conf of the app of each task it reaches",
            "the app's rose-app.conf",
        ),
    ):
        # As Rose reads it: a value with no key in it applies none.
        keys = os.environ.get(variable, "")
        if keys.strip():
            raise RuntimeError(
                f"{variable} is set, to '{keys}'. {command} would apply the optional configurations of these keys "
                f"over {applied_over}, which generation does not check, so the suites would not run as their "
                f"experiments record. Unset it, for example with `del os.environ['{variable}']` in a notebook, and try "
                f"again. To run the suites with these keys, add them to the opts= of {conf}, in the control or in the "
                "changes of the experiments, where generation checks them."
            )


def _replace_text(text: str, layers: list[dict], file: str) -> str:
    """Returns the text of a file with the replacements of each layer made in it, one layer after another.

    A layer maps a text to the text replacing it, `{old text: new text}`, and every occurrence is replaced, in the
    text the replacements before it left. A text that does not occur is refused rather than passed over: the change
    would otherwise be lost without a word, as where the control writes the text in another way.

    Args:
        text (str): The file.
        layers (list[dict]): The replacements, in the order they are made.
        file (str): The file's path in the suite, for a message.

    Returns:
        str: The file with the replacements made.

    Raises:
        ValueError: If a text to replace or a replacement is not a string, if a text to replace is empty, or if it
            does not occur.
    """
    for layer in layers:
        for old, new in layer.items():
            if not isinstance(old, str):
                raise ValueError(
                    f"The changes to {file} replace {old!r}, which is not a string. A file other than a Rose "
                    "configuration takes texts to replace, {old text: new text}."
                )
            if not isinstance(new, str):
                raise ValueError(
                    f"The changes to {file} replace {old!r} by {new!r}, which is not a string. A file other than a "
                    "Rose configuration takes texts to replace, {old text: new text}."
                )
            if not old:
                raise ValueError(
                    f"The changes to {file} replace an empty text, which occurs between every two characters. Give "
                    "the text to replace."
                )
            if old not in text:
                raise ValueError(
                    f"The changes to {file} replace {old!r}, which does not occur in it. Give the text as the control "
                    "writes it, after any change made before this one."
                )
            text = text.replace(old, new)
    return text


# The directories of a run that Rose puts elsewhere and links to, where a root-dir is set for them, in the order they
# are deleted in: share/cycle is in share.
_ROSE_LINKED_DIRECTORIES = ("share/cycle", "share", "work")


def _realpath(path: Path) -> Path:
    """Returns where a path leads, with every link on the way followed.

    `Path.resolve` raises `RuntimeError` on a loop of links before Python 3.13, which would stop a deletion after the
    experiments before it had lost their directories. `os.path.realpath` returns a link in a loop as it is.

    Args:
        path (Path): The path.

    Returns:
        Path: Where it leads.
    """
    return Path(os.path.realpath(path))


def _rose_target(run_path: Path, directory: str = "") -> Path | None:
    """Returns where a link of a run leads, where that is where Rose puts the directory the link stands for.

    Where a `root-dir` is set, Rose puts the run directory at `<root-dir>/cylc-run/<suite name>` and makes
    `~/cylc-run/<suite name>` a link to it. Where an absolute root-dir is set for the `share`, `share/cycle` or
    `work` directory of the run, such as `root-dir{share}`, Rose puts that directory at
    `<root-dir>/cylc-run/<suite name>/share` and links to it from the run directory. A link that leads anywhere else
    is not Rose's, such as one to inputs that runs share, and what it leads to may not be the run's alone. This holds
    for the directory of a relative root-dir too, which Rose uses as the directory itself, not named after the suite.

    Args:
        run_path (Path): The run directory, or a link to it.
        directory (str): The directory of the run whose link it is, such as `"share"`. `""` (the default) is the
            run directory itself.

    Returns:
        Path | None: Where the link leads, or None where that is not where Rose puts the directory.
    """
    target = _realpath(run_path / directory)
    tail = ("cylc-run", run_path.name, *PurePosixPath(directory).parts)
    return target if target.parts[-len(tail) :] == tail else None


def _rose_links(run_path: Path) -> list[tuple[Path, Path | None]]:
    """Returns the links of a run directory to the directories of the run that Rose put elsewhere.

    A run directory that is a link Rose did not make has none: what it leads to may not be the run's, and nothing in
    it is deleted.

    Args:
        run_path (Path): The run directory, or a link to it.

    Returns:
        list[tuple[Path, Path | None]]: Each link, in the order to delete them in, with where it leads, or None where
            Rose did not make it, as `_rose_target` returns it.
    """
    if run_path.is_symlink() and _rose_target(run_path) is None:
        return []
    return [
        (run_path / directory, _rose_target(run_path, directory))
        for directory in _ROSE_LINKED_DIRECTORIES
        if (run_path / directory).is_symlink()
    ]


def _run_directories(run_path: Path) -> list[Path]:
    """Returns the directories of a run, which deleting it can delete.

    These are the run directory, both as named and where it leads, and the directories of the run that Rose put
    elsewhere, such as a `share` on `/scratch`. The run directory as named counts, as deleting a link deletes the
    link: a run directory that is a link in another run is in that run.

    Args:
        run_path (Path): The run directory, or a link to it.

    Returns:
        list[Path]: The directories, absolute.
    """
    named = [run_path.absolute(), _realpath(run_path)]
    return named + [target for _, target in _rose_links(run_path) if target is not None]


def _overlap(ours: list[Path], theirs: list[Path]) -> bool:
    """Returns whether two runs share a directory: a directory of one is, holds or is in a directory of the other.

    Args:
        ours (list[Path]): The directories of a run, as `_run_directories` returns them.
        theirs (list[Path]): Those of another.

    Returns:
        bool: Whether deleting either run would delete some of the other.
    """
    return any(a.is_relative_to(b) or b.is_relative_to(a) for a in ours for b in theirs)


def _why_left(run_path: Path, kept: dict[str, list[Path]]) -> str | None:
    """Returns why deleting an experiment leaves its run directory, if it does.

    Args:
        run_path (Path): The run directory of the experiment, or a link to it.
        kept (dict[str, list[Path]]): The directories of the runs of the experiments that are not deleted with it, by
            name, as `_run_directories` returns them before anything is deleted.

    Returns:
        str | None: Why the run directory is left, as a clause that follows "since", or None where it is deleted.
    """
    if run_path.name in ("", ".."):
        return (
            "it does not end in the name of a directory, and deleting it would delete the directory it leads to, "
            "such as every suite's run"
        )
    ours = _run_directories(run_path)
    sharing = [name for name, theirs in kept.items() if _overlap(ours, theirs)]
    if sharing:
        return (
            f"a directory of its run is, holds or is in a directory of the runs of the experiments {sharing}, which "
            "are not deleted with it"
        )
    return None


def _log_dry_run(
    exp_path: Path, run_path: Path | None, links: list[tuple[Path, Path | None]], left: str | None
) -> None:
    """Logs what deleting an experiment would delete.

    Args:
        exp_path (Path): The experiment directory.
        run_path (Path | None): The run directory, or a link to it, or None where the experiment has none.
        links (list[tuple[Path, Path | None]]): Its links to the directories Rose put elsewhere, as `_rose_links`
            returns them.
        left (str | None): Why the run directory would be left, as `_why_left` returns it, or None where it would
            be deleted.
    """
    if run_path is None:
        run = "no run directory, since it has none"
    elif left is not None:
        run = f"leave run directory '{run_path}', since {left}"
    elif not run_path.is_symlink():
        run = f"run directory '{run_path}'"
    elif (target := _rose_target(run_path)) is not None and target.is_dir():
        run = f"run directory '{target}', which '{run_path}' links to, and then the link"
    else:
        run = f"the link '{run_path}', but not '{_realpath(run_path)}', which it leads to"
    logger.info(f"Dry run: would delete experiment directory '{exp_path}' and {run}.")
    for link, target in links:
        if target is not None and target.is_dir():
            logger.info(f"Dry run: would delete '{target}', which '{link}' links to, and then the link.")
        else:
            logger.info(f"Dry run: would delete the link '{link}', but not '{_realpath(link)}', which it leads to.")


def _delete_link(link: Path, target: Path | None, suite: str) -> None:
    """Deletes a link of a run, and first the directory it leads to, where Rose put the directory there.

    Args:
        link (Path): The link.
        target (Path | None): Where it leads, or None where Rose did not make it, as `_rose_target` returns it.
        suite (str): The name of the suite, which names its run directory.
    """
    if target is None:
        logger.warning(
            f"Leaving '{_realpath(link)}', which '{link}' links to, since it is not in 'cylc-run/{suite}' of a "
            "root-dir, where Rose puts a run, and may not be the run's alone. Deleting the link."
        )
    elif target.is_dir():
        logger.info(f"Deleting '{target}', which '{link}' links to, and then the link.")
        shutil.rmtree(target)
    else:
        logger.info(f"Deleting the link '{link}', which leads to no directory.")
    link.unlink()


def _delete_run(run_path: Path | None, links: list[tuple[Path, Path | None]]) -> None:
    """Deletes a run directory, and first the directories of the run that Rose put elsewhere.

    Args:
        run_path (Path | None): The run directory, or a link to it, or None where the experiment has none.
        links (list[tuple[Path, Path | None]]): Its links to the directories Rose put elsewhere, as `_rose_links`
            returns them.
    """
    if run_path is None:
        return
    for link, target in links:
        _delete_link(link, target, run_path.name)
    if run_path.is_symlink():
        _delete_link(run_path, _rose_target(run_path), run_path.name)
    elif run_path.is_dir():
        logger.info(f"Deleting run directory '{run_path}'.")
        shutil.rmtree(run_path)
    else:
        logger.warning(f"Run directory '{run_path}' does not exist. Skipping deletion.")


class CylcRoseManager(ProfilingManager[RoseSuiteConfiguration]):
    """Profiling of any application driven by a Cylc Rose suite, such as the ACCESS models.

    One class for every rose suite: what tells ACCESS-AM3 from ACCESS-rAM3 is the components they run, the
    variables of their `rose-suite.conf` that state the parallelism of each, and which parsers read their task
    logs, all of which arrive as a RoseSuiteConfiguration. What is written here is the engine - the copies of the
    control suite, `rose suite-run`, the Cylc run directory and the suite database the scheduler writes - and none
    of it is any one suite's.

    Args:
        work_dir (Path | str): Working directory where profiling experiments will be generated and run. A `~`
            is expanded to the home directory.
        archive_dir (Path | str): Directory where completed experiments will be archived. A `~` is expanded
            to the home directory.
        application (RoseSuiteConfiguration): The suite being profiled.
        control (ControlSource | None): Where the control suite comes from, which every generated experiment is a
            copy of. Nothing here clones or checks it out: it is expected at the path of an
            `ExistingDirectoryControlSource`, and otherwise at `<work_dir>/<control.directory>`, `git clone` or
            `rosie checkout` having been run in a terminal, where a credentials prompt can be answered. None (the
            default) is enough to add, read and plot suites, but not to generate any.
        control_options (dict | None): Changes made to every copy of the control suite before its own, in the shapes
            `_create_experiments` describes and keyed by file, such as `{"rose-suite.conf": {"jinja2:suite.rc":
            {"RUNLEN": "'P1D'"}}}`. They are merged over the control changes of the application. None (the default)
            makes none beyond the application's.
    """

    # The edits `_refuse_plans` worked out last, with the plans, the changes made to the control and the control
    # directory they are of. `_generate` calls `_create_experiments` next with the same plans, which writes these
    # rather than work them out again, since reading a large Rose configuration takes seconds: 20 for the UM app of
    # ACCESS-AM3.
    _checked: tuple[list[ExperimentPlan], dict | None, Path, dict[str, dict[str, str]]] | None = None

    # Each task of a suite is a job of its own, and parse_ncpus reports the one that ran the layout, while a task in a
    # larger job, such as a driving model, can write a log naming PEs beyond it.
    _one_job_writes_every_log = False

    def _control_directory(self) -> Path:
        """Returns the directory of the control suite, which every experiment is a copy of.

        Returns:
            Path: The path of an `ExistingDirectoryControlSource`, and otherwise `<work_dir>/<control.directory>`.

        Raises:
            ValueError: If this manager has no control, or if the directory has no `rose-suite.conf`.
        """
        # Bound once, and checked here: generating refuses a missing control before it gets this far, but the hooks
        # that call this can be called on their own, and `control` is a settable property.
        control = self.control
        if control is None:
            raise ValueError(
                "Cannot create experiments without a control: every experiment is a copy of the control suite, so "
                "there is nothing to copy. Pass a ControlSource to this manager."
            )
        if isinstance(control, ExistingDirectoryControlSource):
            directory = control.path
        else:
            directory = self.work_dir / control.directory
        if not (directory / SUITE_CONF).is_file():
            revision = "" if control.start_point is None else f" at {control.start_point}"
            raise ValueError(
                f"The control suite is not in {directory}: there is no {SUITE_CONF} there. Nothing here fetches a "
                f"suite, so check out {control.origin}{revision} into {directory} first, with `git clone` or `rosie "
                "checkout`, and try again."
            )
        return directory

    def _edits(
        self, control_dir: Path, plans: list[ExperimentPlan], control_options: dict
    ) -> dict[str, dict[str, str]]:
        """Returns the text of every file each planned experiment changes, as it is to be written, writing nothing.

        This is both what `_refuse_plans` checks and what `_create_experiments` writes, so that the two cannot
        disagree. The changes are made in layers, each over the one before: the control options, the plan's changes,
        and its walltime. A file the same changes are made to for several experiments is edited once, since reading
        a large Rose configuration takes seconds. A file is keyed by its path as `_by_file` writes it, so that changes
        naming it in two ways are made to one text. A file named by a symbolic link is read through it, and its text
        is keyed by the name given, not by the file the link leads to.

        Args:
            control_dir (Path): The directory of the control suite.
            plans (list[ExperimentPlan]): The experiments to create.
            control_options (dict): The changes made to every experiment before its own.

        Returns:
            dict[str, dict[str, str]]: The text of each file, keyed by experiment and then by the file's path relative
                to the suite directory.

        Raises:
            FileNotFoundError: If the optional configuration of a key that the `opts=` of a Rose configuration names,
                not in brackets, does not exist.
            ValueError: If the application's name cannot begin the name of a suite, if the changes are not of the
                shape `_by_file` takes, if a plan states a walltime and the application no `walltime_variable` or the
                plan's changes set it, if a Rose configuration cannot be parsed, if a change cannot be made, or if the
                optional configurations would undo one, or one of them cannot be parsed, as `_refuse_undone` says, or
                if the variable naming that of an app is not a quoted string, as
                `RoseSuiteConfiguration.app_opt_conf_keys` says.
        """
        if _SUITE_NAME.fullmatch(self.application.name) is None:
            raise ValueError(
                f"The name of the application, {self.application.name!r}, cannot begin the name of a suite, which is "
                "the name of the directory the suite is run from. Name the application with letters, digits, '_', "
                "'.' and '-', beginning with a letter or a digit."
            )
        walltime_variable = self.application.walltime_variable
        texts: dict[tuple[Path, str], str] = {}
        checked: set[tuple[Path, str, tuple[str, ...]]] = set()
        edits = {}
        for plan in plans:
            layers = [_by_file(control_options), _by_file(plan.changes)]
            if plan.walltime_hours is not None:
                if walltime_variable is None:
                    raise ValueError(
                        f"{self.application.name} states its walltime in no variable of {SUITE_CONF}, so a walltime "
                        "cannot be written for it. Plan the experiments with plan_experiments instead, with the "
                        "layouts select_layouts returns and the walltime among the changes, in the file the suite "
                        "states it in."
                    )
                # A scaling study gives each size its walltime, which would silently replace the one the changes state.
                # Settings of another shape are refused by `_edit_conf`, with the other changes to the file.
                variables = layers[1].get(SUITE_CONF, {}).get(SUITE_VARIABLES)
                if isinstance(variables, dict) and walltime_variable in variables:
                    raise ValueError(
                        f"The changes of a scaling study set {walltime_variable} in {SUITE_CONF}, which the walltime "
                        "of the plan sets for each size. Give the walltime as the walltime argument of "
                        "plan_scaling_experiments, and remove it from the changes."
                    )
                walltime = _walltime_duration(plan.walltime_hours)
                layers.append({SUITE_CONF: {SUITE_VARIABLES: {walltime_variable: walltime}}})
            # The Rose configurations of an experiment being regenerated are edited where it has them, so that a
            # correction made there by hand is kept, as on a Payu branch. Its other files are taken from the control
            # again, since replacing a text a second time can apply it twice: 3600 would become 36000, then 360000.
            conf_dir = self.experiments[plan.name].path if plan.regenerating else control_dir
            files = {}
            conf_changes = {}
            for file in dict.fromkeys(file for layer in layers for file in layer):
                changes = [layer[file] for layer in layers if file in layer]
                is_conf = Path(file).suffix == ".conf"
                source = _source_file(conf_dir if is_conf else control_dir, file)
                key = (source, repr(changes))
                if key not in texts:
                    texts[key] = (_edit_conf if is_conf else _replace_text)(source.read_text(), changes, file)
                files[file] = texts[key]
                if is_conf:
                    conf_changes[file] = changes
            self._refuse_undone_edits(conf_dir, files, conf_changes, checked)
            edits[plan.name] = files
        return edits

    def _refuse_undone_edits(
        self,
        conf_dir: Path,
        files: dict[str, str],
        conf_changes: dict[str, list[dict]],
        checked: set[tuple[Path, str, tuple[str, ...]]],
    ) -> None:
        """Refuses the changes to the Rose configurations of one experiment that optional configurations would undo.

        This is done once every file of the experiment is edited, since the variables of its `rose-suite.conf` can name
        an optional configuration that the task of an app applies over the app's file. Changes to a file checked
        already, against the same optional configurations, are not checked again.

        Args:
            conf_dir (Path): The directory the experiment's Rose configurations are read from.
            files (dict[str, str]): The text of each file the experiment changes, keyed by its path in the suite.
            conf_changes (dict[str, list[dict]]): The changes made to each Rose configuration, keyed likewise.
            checked (set[tuple[Path, str, tuple[str, ...]]]): The file, the changes and the keys of each check made,
                which this adds to.

        Raises:
            FileNotFoundError: For the reasons `_refuse_undone` and `RoseSuiteConfiguration.app_opt_conf_keys` give.
            ValueError: For the reasons they give.
        """
        for file, changes in conf_changes.items():
            opt_keys = self.application.app_opt_conf_keys(file, conf_dir / SUITE_CONF, files.get(SUITE_CONF))
            check = (conf_dir / file, repr(changes), tuple(opt_keys))
            if check not in checked:
                selected_by = self.application.app_opt_conf_variables.get(file)
                _refuse_undone(conf_dir / file, files[file], changes, file, opt_keys, selected_by)
                checked.add(check)

    def _refuse_plans(self, plans: list[ExperimentPlan]) -> None:
        """Refuses the planned experiments whose changes could not be written, or whose runs would share a directory.

        Everything `_create_experiments` would write is worked out, and nothing is written, so that a call refused
        here takes no number. What is worked out is kept for `_create_experiments`, called next with the same plans.

        A new experiment whose run would share a directory with the run of an experiment the study holds is refused
        too, as `add_rose_experiment` refuses such a suite: a directory of one run would be, hold or be in a directory
        of the other, once every link is followed. Deleting either experiment would then leave its run directory, as
        `_delete_experiments` says. An experiment being regenerated keeps the run directory it has, and is not
        compared. The run directory of a new experiment, `~/cylc-run/<suite name>`, is compared where it leads before
        the suite has run. Where a `root-dir` is set, Rose makes it a link to `<root-dir>/cylc-run/<suite name>` only
        when the suite runs, so a held run directory that holds or is in that one, such as `<root-dir>/cylc-run`, is
        not foreseen. The `root-dir` is not read here, since it can also be set in the site or user `rose.conf`.

        Args:
            plans (list[ExperimentPlan]): The experiments about to be created.

        Raises:
            FileNotFoundError: For the reason `_create_experiments` gives.
            ValueError: For the reasons `_create_experiments` gives, or if the run of a new experiment would share a
                directory with the run of an experiment the study holds.
        """
        control_dir = self._control_directory()
        options = self._control_options()
        held = {
            name: _run_directories(exp.run_path) for name, exp in self.experiments.items() if exp.run_path is not None
        }
        sharing = {}
        for plan in plans:
            if plan.regenerating:
                continue
            ours = _run_directories(self._generated_run_path(plan.name))
            names = [name for name, theirs in held.items() if _overlap(ours, theirs)]
            if names:
                sharing[plan.name] = names
        if sharing:
            shared = [name for name in held if any(name in names for names in sharing.values())]
            raise ValueError(
                f"The runs of the experiments {list(sharing)}, in '{Path.home() / 'cylc-run'}/<suite name>', would "
                f"share a directory with the runs of the experiments {shared}, which the study holds: a directory of "
                "one would be, hold or be in a directory of another, once every link is followed. Deleting either "
                f"would then leave its run directory. Nothing was generated. Forget the experiments {shared} with "
                "forget_experiment, and add them again with the run directory of each suite itself, such as "
                "'~/cylc-run/<suite>'."
            )
        self._checked = (plans, options, control_dir, self._edits(control_dir, plans, options))

    def _generated_run_path(self, name: str) -> Path:
        """Returns the run directory of a generated experiment, where `rose suite-run` run in its copy installs it.

        Args:
            name (str): The name of the experiment.

        Returns:
            Path: `~/cylc-run/<suite name>`, as `_suite_name` names the suite.
        """
        return Path.home() / "cylc-run" / _suite_name(self.application.name, self.work_dir, name)

    def _create_experiments(self, plans: list[ExperimentPlan]) -> dict[str, ProfilingExperiment]:
        """Creates the planned experiments as copies of the control suite, with their changes written into their files.

        A new experiment is a copy of the control suite at `<work_dir>/<experiment>/<suite name>`, as `_suite_name`
        names it, without the version control directories `.git` and `.svn`, and with its symbolic links kept as
        links. A file the changes name is the exception: where it is a link, the copy has the changed file in its
        place, with the permissions of the file the control's link leads to. Its run directory is
        `~/cylc-run/<suite name>`, where `rose suite-run` run in the copy installs the suite. A plan being regenerated
        is written into the copy the experiment has already.

        The changes are the engine's words, keyed by the file of the suite they change, relative to its directory. A
        file is named once in each set of changes: `rose-suite.conf` and `./rose-suite.conf` are one file. What a file
        takes depends on its kind:

        - a Rose configuration, whose name ends in `.conf`, takes the settings of each section, `{section: {setting:
          value}}`, with those of no section under `""`. A value is a string, written as the file is to state it,
          so a Jinja2 string carries its quotes. A setting the section lacks is added, but for a section the file
          writes under several headers in use, and one the file ignores is enabled. A section the file lacks is
          refused, and so is a change that the optional configurations named by the file's `opts=`, or by the
          variable of the suite that the application's `app_opt_conf_variables` names for the file, would undo, as
          `_refuse_undone` says, since Rose applies them over the file.
        - any other file takes texts to replace, `{old text: new text}`. Every occurrence is replaced, and a text
          that does not occur is refused.

        The changes made to the control are made first, the control changes of the application with the control
        options merged over them, then the plan's changes, and then its walltime, which is written into the
        application's `walltime_variable` as an ISO 8601 duration. What `_refuse_plans` worked out for these very
        plans, with the same changes to the control, is written as it is, and is otherwise worked out here.

        Args:
            plans (list[ExperimentPlan]): The experiments to create.

        Returns:
            dict[str, ProfilingExperiment]: The experiments new to this manager, keyed by name, each with its suite
                directory, its run directory and the layout of its plan.

        Raises:
            ValueError: If this manager has no control, if the control suite is not in its directory, if the
                application's name cannot begin the name of a suite, if the changes are not keyed by the files of
                the suite, name one file in two ways or give a file anything but a mapping, if a plan states a
                walltime and the application no `walltime_variable` or the plan's changes set it, or if a change
                cannot be made: a file it names is not a file of the suite,
                is reached through a symbolic link to a directory, or is a Rose configuration that cannot be parsed,
                a section it names is not in the file, a
                setting it adds is to a section written under several headers in use, a value is not one line of
                text, a text to replace does not occur, or the optional configurations named by the `opts=` of the
                file, or by a variable of the suite, would undo it, or one of them cannot be parsed, as
                `_refuse_undone` says, or if that variable is not a quoted string.
            FileNotFoundError: If the optional configuration of a key that the `opts=` of a Rose configuration names,
                not in brackets, does not exist, which Rose refuses too.
            OSError: If a copy cannot be made, as where its directory exists already.
        """
        control_dir = self._control_directory()
        options = self._control_options()
        # Taken once, so that a later call with the same plans, the files having changed since, works them out again.
        checked, self._checked = self._checked, None
        if checked is not None and checked[0] is plans and checked[1:3] == (options, control_dir):
            edits = checked[3]
        else:
            edits = self._edits(control_dir, plans, options)
        created = {}
        for plan in plans:
            if plan.regenerating:
                suite_dir = self.experiments[plan.name].path
            else:
                suite_dir = self.work_dir / plan.name / _suite_name(self.application.name, self.work_dir, plan.name)
                shutil.copytree(control_dir, suite_dir, symlinks=True, ignore=shutil.ignore_patterns(".git", ".svn"))
                run_path = self._generated_run_path(plan.name)
                created[plan.name] = ProfilingExperiment(path=suite_dir, run_path=run_path, layout=plan.layout)
                logger.info(f"Created experiment {plan.name} as the suite '{suite_dir}', to run in '{run_path}'.")
            for file, text in edits[plan.name].items():
                path = suite_dir / file
                if path.is_symlink():
                    # Writing through the link would change what it leads to, which may be outside the copy, as an
                    # absolute link leads to the control's own file. The permissions are taken through the control's
                    # link, since a relative link that leads out of the suite leads elsewhere from the copy.
                    path.unlink()
                    path.write_text(text)
                    shutil.copymode(control_dir / file, path)
                else:
                    # Written in place, which keeps the permissions of the file.
                    path.write_text(text)
        return created

    def parse_ncpus(self, path: Path, run_path: Path | None = None) -> int:
        """Parses the number of CPUs a given Cylc/Rose experiment occupied.

        The layout is read first: finding the configuration file is this manager's, since where a rose suite
        keeps it and how it is written is the runner's business, while what its variables are called, and so how
        many CPUs they come to, is the suite's and is answered by the configuration.

        The job that runs the layout may occupy more CPUs than the layout puts to work, to fill whole compute
        nodes, and the scheduler charges for those. So, as PayuManager.parse_ncpus reads what the scheduler was
        asked for, this reads the PBS requests in the job scripts Cylc submitted, and reports the smallest that
        covers the layout: that of the job that ran it. Where no job script covers the layout - no run directory,
        no job submitted to PBS - the layout's own count is reported. See _requested_ncpus.

        Args:
            path (Path): Path to the experiment directory. Must contain a rose-suite.conf file.
            run_path (Path | None): Optional path to a separate runs directory. Its run configuration is
                preferred over the one in path when present, since it records what the run actually used, and
                its job scripts say what the run's jobs asked PBS for.

        Returns:
            int: Number of CPUs the experiment occupied, including any left idle to fill whole compute nodes.

        Raises:
            FileNotFoundError: If neither configuration file exists, or an optional configuration of the suite's own
                file does not, as `RoseSuiteConfiguration.occupied_cpus` says.
            ValueError: For the reasons `RoseSuiteConfiguration.occupied_cpus` gives, such as a file without a
                `[jinja2:suite.rc]` section, or without a variable the configuration names, but for that of an I/O
                server written ignored.
        """
        layout_cpus = self._layout_ncpus(path, run_path)
        if run_path is None:
            return layout_cpus

        covering = [ncpus for ncpus in self._requested_ncpus(run_path) if ncpus >= layout_cpus]
        if not covering:
            logger.debug(f"No job in {run_path} asked PBS for the {layout_cpus} CPUs of the layout, or more.")
            return layout_cpus
        return min(covering)

    @staticmethod
    def _requested_ncpus(run_path: Path) -> list[int]:
        """Returns the numbers of CPUs the jobs of a suite's run asked PBS for.

        Cylc writes the directives of a task's job into the script it submits, at
        log/job/<cycle>/<task>/NN/job for the latest attempt at it, so a job submitted to PBS has a `#PBS -l
        ncpus=<n>` line there. A job asking for chunks with `select` instead, or not submitted to PBS, says
        nothing here.

        Args:
            run_path (Path): Path to the Cylc run directory.

        Returns:
            list[int]: The request of every job script that makes one, in no particular order.
        """
        requests = []
        for script in run_path.glob("log/job/*/*/NN/job"):
            match = _PBS_NCPUS.search(script.read_text(errors="replace"))
            if match is not None:
                requests.append(int(match["ncpus"]))
        return requests

    def _layout_ncpus(self, path: Path, run_path: Path | None) -> int:
        """Returns the number of CPUs the layout of a suite puts to work, from its rose-suite.conf.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory, whose run configuration is
                preferred.

        Returns:
            int: Number of CPUs the layout puts to work.

        Raises:
            FileNotFoundError: If neither configuration file exists, or an optional configuration of the suite's own
                file does not, as `RoseSuiteConfiguration.occupied_cpus` says.
            ValueError: For the reasons `RoseSuiteConfiguration.occupied_cpus` gives, such as a file without a
                `[jinja2:suite.rc]` section, or without a variable the configuration names, but for that of an I/O
                server written ignored.
        """
        return self.application.occupied_cpus(self._suite_conf(path, run_path))

    def _parse_layout(self, path: Path, run_path: Path | None) -> ComponentLayout | None:
        """Returns the layout a suite ran, from the same file as its CPU count.

        That is the configuration the run recorded, where there is one, since it says what the run used, with the
        values `rose suite-run` was given and the optional configurations it applied. Otherwise it is the suite's
        own `rose-suite.conf`, with the optional configurations that its `opts=` names. The layout and the CPU count
        of a suite therefore never disagree.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory, whose run configuration is
                preferred.

        Returns:
            ComponentLayout | None: The layout, or None if the variables give no component any cores.

        Raises:
            FileNotFoundError: If neither configuration file exists, or an optional configuration of the suite's own
                file does not, as `RoseSuiteConfiguration.read_layout` says.
            ValueError: For the reasons `RoseSuiteConfiguration.read_layout` gives, such as a file without a
                `[jinja2:suite.rc]` section, or without a variable the configuration names.
        """
        return self.application.read_layout(self._suite_conf(path, run_path))

    def _parse_attrs(self, path: Path, run_path: Path | None) -> dict[str, float | None]:
        """Returns the model years each cycle of a suite simulates, as its attributes, from the same file as its layout.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory, whose run configuration is
                preferred.

        Returns:
            dict[str, float | None]: The model years under `MODEL_YEARS`, or None there where the configuration names
                no `run_length_variable`, which reads no file.

        Raises:
            FileNotFoundError: If the configuration names a `run_length_variable` and neither configuration file
                exists, or an optional configuration of the suite's own file does not.
            ValueError: For the reasons `RoseSuiteConfiguration.read_model_years` gives.
        """
        # Before the file is looked for, so that a suite without it has no model years rather than an error, as for
        # the configurations of Payu that state no run length.
        if self.application.run_length_variable is None:
            return {MODEL_YEARS: None}
        return {MODEL_YEARS: self.application.read_model_years(self._suite_conf(path, run_path))}

    @staticmethod
    def _suite_conf(path: Path, run_path: Path | None) -> Path:
        """Returns the file the variables of a suite are read from.

        Both the run and the suite state them: `log/rose-suite-run.conf`, which `rose suite-run` writes into the run
        directory, is preferred, being what the run used. The suite's own `rose-suite.conf` is read with the optional
        configurations that its `opts=` names, which the run's has applied already.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Optional path to a separate runs directory.

        Returns:
            Path: The run's configuration, if it is there, or else the suite's `rose-suite.conf`.

        Raises:
            FileNotFoundError: If neither configuration file exists.
        """
        config_paths = []
        if run_path is not None:
            config_paths.append(run_path / "log/rose-suite-run.conf")
        config_paths.append(path / SUITE_CONF)

        config_path = next((candidate for candidate in config_paths if candidate.is_file()), None)
        if config_path is None:
            tried = ", ".join(str(p) for p in config_paths)
            raise FileNotFoundError(f"Could not find suitable config file. Tried: {tried}")
        return config_path

    def add_rose_experiment(self, rose: str, run_path: Path | str | None = None, labels: dict | None = None) -> None:
        """Adds the given rose as an experiment to this manager.

        The experiment is named after the rose, and gets a record in its directory, from which a manager built
        later finds it again. The history entry of the call records the version of the suite that `rose suite-run`
        wrote into the run directory, where the suite has run. Where the working directory, or the suite's directory in
        it, cannot be written, as a colleague's may not be, the experiment is added in this session only, with a
        warning. It is then added again in each session until it is archived, since a manager built later finds an
        archived suite, and adding a suite under the name of an experiment the study holds is refused. Any other error
        writing the study, such as a full disk, is raised, and the experiment is not added, so that it can be added
        again once the error is fixed.

        The experiment takes the status the suite database in its run directory records, as parse_status reads
        it: DONE once every task has succeeded, FAILED once one has not, and RUNNING while some are still going or
        still to run. A suite with no run recorded there is NEW, which is what run_experiments runs.

        Args:
            rose (str): The rose to add as an experiment.
            run_path (Path | str | None): Path to the Cylc run directory of the suite, where its results are, or will be
                once it runs: it does not have to exist yet. Without it, nothing the suite records can be read, so
                the suite stays NEW, a run of it is never seen to finish, and its logs cannot be parsed. A `~` is
                expanded to the home directory, and a relative path is taken from the current directory and recorded
                absolute, so that a manager built later in another directory finds the same run directory.
            labels (dict | None): The study's own keys and values for this experiment, as JSON values. None (the
                default) gives it none.

        Raises:
            ValueError: If the rose is not the name of a single directory, is named as generated experiments are,
                `exp-<digits>`, or is the name of an experiment the study holds, if the experiment path does not
                exist, if the run directory does not end in the name of a directory, as `.`, `/` and a path ending in
                `..` do not, if a directory of its run is, holds or is in a directory of the run of an experiment the
                study holds, once every link is followed, or if the labels are not JSON values or one has a key of
                `RESERVED_LABELS`. Nothing is added when it is raised.
        """
        self._refuse_added_name(rose)
        if run_path is not None:
            run_path = Path(run_path).expanduser()
            # Deleting the experiment deletes its run directory, which has to be a directory of its own.
            if run_path.name in ("", ".."):
                raise ValueError(
                    f"The run directory '{run_path}' does not end in the name of a directory, and deleting the "
                    "experiment would delete the directory that it leads to, such as every suite's run where it ends "
                    "in '..'. Name the run directory itself, such as '~/cylc-run/<suite>'."
                )
            # Absolute, as a manager built later reads the record's run directory from wherever it runs. Not resolved,
            # so that a link the user named is kept.
            run_path = run_path.absolute()
            ours = _run_directories(run_path)
            sharing = [
                name
                for name, held in self.experiments.items()
                if held.run_path is not None and _overlap(ours, _run_directories(held.run_path))
            ]
            if sharing:
                raise ValueError(
                    f"A directory of the run in '{run_path}' is, holds or is in a directory of the runs of the "
                    f"experiments {sharing}, which the study holds. Cylc runs each suite in directories of its own, "
                    "so this cannot be the suite's run directory. Name the run directory of this suite, such as "
                    "'~/cylc-run/<suite>'."
                )
        experiment_path = self.work_dir / rose
        if not experiment_path.is_dir():
            raise ValueError(f"Experiment path '{experiment_path}' does not exist or is not a directory.")

        experiment = ProfilingExperiment(path=experiment_path, run_path=run_path, labels=labels)
        status = self.parse_status(experiment_path, run_path)
        experiment.status = status if status is not None else ProfilingExperimentStatus.NEW
        self._add_experiment(rose, experiment, "add_rose_experiment")

    def _added_versions(self, experiment: ProfilingExperiment) -> dict:
        """Returns the version of an added suite, as `rose suite-run` recorded it when it last ran the suite.

        `rose suite-run` writes the version control information of the suite into its run directory, as
        `log/rose-suite-run.version`, which `_suite_version` reads. A suite added without its run directory, or not
        run yet, has none. A file that cannot be read is left out, with the reason at DEBUG.

        Args:
            experiment (ProfilingExperiment): The suite being added.

        Returns:
            dict: `suite`, what `_suite_version` reads, or nothing where there is no file to read.
        """
        if experiment.run_path is None:
            return {}
        version_file = experiment.run_path / _VERSION_FILE
        try:
            # A diff holds whatever the suite's files do, which need not be UTF-8.
            text = version_file.read_text(errors="replace")
        except OSError as error:
            logger.debug(f"Could not read the version of the suite from {version_file}: {error}.")
            return {}
        return {"suite": _suite_version(text)}

    def run_experiments(self, retry_failed: bool = False) -> pd.DataFrame:
        """Runs Rose Cylc experiments via `rose suite-run` for profiling data generation.

        An experiment whose suite failed is run where retry_failed asks for it, with `rose suite-run --new`. This
        removes its run directory first, as `rose suite-clean` does, logs and database included, so that the suite
        starts over and its status is that of the new run. Rose refuses a suite that is still running, which a
        failed one usually is, since Cylc keeps it going for its failed task to be triggered again: it has to be
        stopped first, with `cylc stop --kill <suite>`, which nothing here runs.

        `rose suite-run` runs in this process's environment, and applies the optional configurations of the keys that
        `ROSE_SUITE_OPT_CONF_KEYS` names over `rose-suite.conf`, after those of its `opts=`. Generation checks only
        the latter, so a suite would not run as its experiment records, and nothing is run while the variable names
        any key. The same holds for `ROSE_APP_OPT_CONF_KEYS`, whose keys `rose task-run` applies over the
        `rose-app.conf` of a task's app wherever the variable reaches the task.

        Args:
            retry_failed (bool): Whether to run the experiments whose suites failed as well as the new ones.
                False (the default) runs only the new ones.

        Returns:
            pd.DataFrame: Every experiment, as status() shows them, with a first column, `outcome`, saying what became
                of each: `submitted`, `skipped: still running`, `skipped: already run`, `skipped: already archived`,
                or `skipped: its run failed (retry_failed=False)`.

        Raises:
            RuntimeError: If `ROSE_SUITE_OPT_CONF_KEYS` or `ROSE_APP_OPT_CONF_KEYS` names any key in the environment.
                Nothing is run when either does.
            subprocess.CalledProcessError: If `rose suite-run` fails, as for a failed suite still running, once what
                Rose wrote is logged. The experiments after it are not run, and a later call runs them.
        """
        _refuse_opt_conf_keys()

        # An experiment is only new as far as this manager knows: a status does not outlive the session, so
        # one generated and run in an earlier session comes back NEW. Ask before deciding what to submit.
        self.update_statuses()

        outcomes = self._not_submitted(retry_failed)
        to_run = {name: exp for name, exp in self.experiments.items() if name not in outcomes}

        if not to_run:
            logger.info("No new experiments to run. Will skip execution.")
            return self._table(outcomes)

        for name, exp in to_run.items():
            # The database of a failed run records the task that failed, and a run over it would still read as
            # failed.
            command = ["rose", "suite-run"]
            if exp.status == ProfilingExperimentStatus.FAILED:
                command.append("--new")
            logger.info(f"Running experiment '{name}' via {' '.join(command)} in '{exp.path}'.")
            try:
                result = subprocess.run(command, cwd=exp.path, check=True, capture_output=True, text=True)
            except subprocess.CalledProcessError as e:
                for line in e.stdout.splitlines():
                    logger.info(f"[{name}] {line}")
                for line in e.stderr.splitlines():
                    logger.error(f"[{name}] {line}")
                raise
            for line in result.stdout.splitlines():
                logger.info(f"[{name}] {line}")
            for line in result.stderr.splitlines():
                logger.warning(f"[{name}] {line}")
            exp.status = ProfilingExperimentStatus.RUNNING
            outcomes[name] = "submitted"
        return self._table(outcomes)

    def _delete_experiments(self, names: list[str], dry_run: bool, **kwargs) -> None:
        """Deletes the experiment and run directories of Rose Cylc experiments.

        A run directory that is a symbolic link, as `rose suite-run` makes it where a `root-dir` is set, is deleted
        where the link leads, and then the link. So are the `share/cycle`, `share` and `work` directories of the run,
        which Rose puts at `<root-dir>/cylc-run/<suite name>/` and links to where an absolute `root-dir` is set for
        them. A root-dir is set in `rose-suite.conf`, or in the `[rose-suite-run]` section of the site or user
        `rose.conf`.

        A link that leads anywhere else is deleted without what it leads to, with a warning, since that may not be the
        run's alone. So is a link to the directory of a relative root-dir, which Rose uses as the directory itself.
        Where the run directory is such a link, nothing in what it leads to is deleted. A link that leads to no
        directory is deleted alone.

        A run directory is left, with a warning, where a directory of its run is, holds or is in a directory of the run
        of an experiment not deleted with it, once every link is followed. The directories of a run are its run
        directory, as named and where it leads, and the directories of the run that Rose put elsewhere. These are
        compared before anything is deleted, so that what is left does not depend on the order of the names. A run
        directory that does not end in the name of a directory, such as `/` or one ending in `..`, is left too. The
        experiment directory and the record are deleted all the same.

        Args:
            names (list[str]): Names of the experiments to delete.
            dry_run (bool): If True, logs what would be deleted without making any changes.
            **kwargs: Ignored. Accepted so that this stays substitutable for the base method, whose callers
                may pass options other runners take.

        Raises:
            ValueError: If the directory of an experiment in the working directory is a link, as that of a suite
                added by hand can be, since deleting it would delete the suite it leads to. Nothing is deleted when
                it is raised.
        """
        linked = [name for name in names if self.experiments[name].path.is_symlink()]
        if linked:
            raise ValueError(
                f"The directories of the experiments {linked} in the working directory are links, and deleting one "
                "would delete the suite it leads to. Nothing was deleted. Remove the links by hand, after which a "
                "manager built again no longer finds them, or leave the experiments out."
            )
        # What each deletion does is found before anything is deleted, so that it does not depend on what was deleted
        # before it, and a dry run says what the deletion does. A run can be reached through a link in another, and the
        # link of share/cycle can be in the directory share leads to.
        kept = {
            name: _run_directories(exp.run_path)
            for name, exp in self.experiments.items()
            if name not in names and exp.run_path is not None
        }
        runs = {name: self.experiments[name].run_path for name in names}
        left = {name: _why_left(run_path, kept) for name, run_path in runs.items() if run_path is not None}
        links = {
            name: _rose_links(run_path)
            for name, run_path in runs.items()
            if run_path is not None and left[name] is None
        }
        for name, run_path in runs.items():
            exp_path = self.experiments[name].path
            if dry_run:
                _log_dry_run(exp_path, run_path, links.get(name, []), left.get(name))
                continue
            if exp_path.is_dir():
                logger.info(f"Deleting experiment directory '{exp_path}'.")
                shutil.rmtree(exp_path)
            else:
                logger.warning(f"Experiment directory '{exp_path}' does not exist. Skipping deletion.")
            if left.get(name) is None:
                _delete_run(run_path, links.get(name, []))
            else:
                logger.warning(f"Leaving run directory '{run_path}' of experiment '{name}', since {left[name]}.")

    def archive_experiments(
        self,
        exclude_dirs: list[str] | None = None,
        exclude_files: list[str] | None = None,
        follow_symlinks: bool = False,
        overwrite: bool = False,
    ) -> pd.DataFrame:
        """Archives completed experiments to the specified archive path.

        Args:
            exclude_dirs (list[str] | None): Directory patterns to exclude when archiving. Defaults to
                [".svn", "share"] if not provided.
            exclude_files (list[str] | None): File patterns to exclude when archiving. Defaults to
                ["*.nc"] if not provided.
            follow_symlinks (bool): Whether to follow symlinks when archiving. Defaults to False.
            overwrite (bool): Whether to overwrite existing archives. Defaults to False.

        Returns:
            pd.DataFrame: Every experiment, as status() shows them, with a first column, `outcome`, saying what became
                of each: `archived`, or why it was skipped, as `ProfilingManager.archive_experiments` says.
        """
        if exclude_dirs is None:
            exclude_dirs = [".svn", "share"]
        if exclude_files is None:
            exclude_files = ["*.nc"]
        return super().archive_experiments(
            exclude_dirs=exclude_dirs,
            exclude_files=exclude_files,
            follow_symlinks=follow_symlinks,
            overwrite=overwrite,
        )

    def parse_status(self, path: Path, run_path: Path | None = None) -> ProfilingExperimentStatus | None:
        """Parses the state the tasks of a Rose Cylc suite reached.

        Cylc records the state of each task in the task_states table of the suite database, and a run status per
        attempt at it in the task_jobs table: 0 where the attempt succeeded, non-zero where it failed, and nothing
        while it is still going or where its job could not be submitted. A suite has failed as soon as Cylc gives up
        on one of its tasks, whose state is then `failed` or `submit-failed`. It is done once the latest attempt at
        every task it has recorded has succeeded and no task of its pool is still to run, and still running otherwise.
        An attempt that failed therefore fails the suite only where Cylc does not run the task again, as it does where
        the suite sets `execution retry delays`, and not at all where a later attempt succeeds. A task that has not
        been submitted yet has no attempt, only a state in the task_pool table, which holds the tasks Cylc has yet to
        finish with, such as `waiting`, `queued` or `held`: a suite between two tasks, or stopped before its last one,
        is still running, since one read as done would be archived, and an archived experiment is never looked at
        again. A task of the pool that is `succeeded` or `expired` is finished with. The pool is read rather than the
        task_states table, which keeps the last state of a task Cylc removed from the pool, such as one a suicide
        trigger removed while it was `waiting`, in a suite that has finished.

        Args:
            path (Path): Path to the experiment directory. Unused: the database lives with the run.
            run_path (Path | None): Path to the runs directory, which holds cylc-suite.db.

        Returns:
            ProfilingExperimentStatus | None: The state of the suite, or None if the database says nothing
                readable - no run directory, no database yet, or no task recorded in it.
        """
        if run_path is None:
            logger.debug("No Cylc run directory, so there is no suite database to read a status from.")
            return None

        cylcdb = run_path / "cylc-suite.db"
        if not cylcdb.is_file():
            logger.debug(f"No Cylc suite database at {cylcdb}.")
            return None

        # A connection used as a context manager only ends a transaction, so it is closed explicitly. The URI is made
        # by pathlib, which escapes what a URI reads otherwise, such as a '#' or a '?' in the name of the run directory,
        # from the resolved path, since a file URI names an absolute one and a run path may be relative.
        try:
            with closing(sqlite3.connect(cylcdb.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
                states = {row[0] for row in connection.execute("SELECT status FROM task_states")}
                pool = {row[0] for row in connection.execute("SELECT status FROM task_pool")}
                # SQLite takes a column that is not aggregated from the row holding the maximum: the latest attempt.
                latest = "SELECT run_status, MAX(submit_num) FROM task_jobs GROUP BY cycle, name"
                statuses = [row[0] for row in connection.execute(latest)]
        except sqlite3.Error as error:
            logger.debug(f"Could not read task statuses from {cylcdb}: {error}.")
            return None

        if not statuses:
            logger.debug(f"The Cylc suite database at {cylcdb} records no task yet.")
            return None

        if states & {"failed", "submit-failed"}:
            return ProfilingExperimentStatus.FAILED
        if any(status != 0 for status in statuses) or pool - {"succeeded", "expired"}:
            return ProfilingExperimentStatus.RUNNING
        return ProfilingExperimentStatus.DONE

    def profiling_logs(self, path: Path, run_path: Path | None = None) -> dict[str, dict[int, ProfilingLog]]:
        """Returns all profiling logs from the specified path.

        Args:
            path (Path): Path to the experiment directory.
            run_path (Path | None): Path to the Cylc run directory.

        Returns:
            dict[str, dict[int, ProfilingLog]]: Dictionary mapping log names to their logs, keyed by run number.
                Cylc workflows have no concept of repeated runs, so every log is returned as the single run 0.

        Raises:
            ValueError: If no run directory is given.
            RuntimeError: If the run directory holds no task job logs.
        """
        if run_path is None:
            raise ValueError("Cylc run_path is required to locate profiling logs.")

        logs = {}

        # setup log paths
        suite_log = run_path / "log/suite/log"  # cylc log file
        cylcdb = run_path / "cylc-suite.db"  # database with task runtimes
        jobdir = run_path / "log/job"  # where task logs are stored

        logs["cylc_suite_log"] = ProfilingLog(suite_log, CylcProfilingParser())
        # cylcdb.read_text = lambda x: x # hack to make log work
        logs["cylc_tasks"] = ProfilingLog(cylcdb, CylcDBReader())

        # Search for available profiling logs for the components in the configuration.
        # matches <cycle> / <task> / NN / job.out e.g. 20220226T0000Z/Lismore_d1100_GAL9_um_fcst_000/NN/job.out
        # NN is the last attempt
        # job.out is the stdout
        # this pattern is followed for all cylc workflows.
        # as tasks of interest will likely have their own logging regions e.g. UM each task_cycle is
        # treated as a "component" of the configuration.
        possible_component_logs = list(jobdir.glob("*/*/NN/job.out"))
        if not possible_component_logs:
            raise RuntimeError(f"Could not find any known logs in {jobdir}")

        for logfile in possible_component_logs:
            cycle, task = logfile.parts[-4:-2]
            for parser_name, parser in self.application.parsers.items():
                logs[f"{task}_cycle{cycle}_{parser_name}"] = ProfilingLog(logfile, parser, optional=True)

        # Cylc workflows have no concept of repeated runs, so every log is registered as the single run 0.
        return {name: {0: log} for name, log in logs.items()}
