# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""What is being profiled, as opposed to what runs it.

A profiling study varies along two axes that are not the same kind of thing. How an application is *run* -
where the engine puts its output, what the scheduler recorded, how a job is submitted - is behaviour, and it
belongs to a manager. What is being run - which components exist, over which domains, which files state the
parallelism, which logs to read - is data, and it belongs here.

The rule that places a member is which side of that line it reads from:

> The manager reads what the engine and the scheduler wrote.
>
> The application reads what its own input files say.

So finding an engine's output directory is the manager's, because the engine chose that name, while reading
the file that states how the work is divided is the application's, because the application chose what that
file means. The pair that writes a layout into those files and reads one back out of them therefore lives
here, together: they are inverses over the same text, and keeping them apart is how they drift.

Nothing here knows which engine runs the application, and nothing here names a particular application. An
application is a *value* of this type, not a subclass of a manager: two setups of one application differ in
data, and a new application is a new module of data rather than a new class in the hierarchy. Anything that
has to know what a particular runner or code writes belongs in a module named for it.
"""

from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from access.config import ComponentLayout, ParallelComponent

from access.profiling.experiment import ProfilingLog
from access.profiling.parser import ProfilingParser

LogLocator = Callable[[Path], Path | None]
"""How to find one log inside an output directory.

Takes the directory, returns the file, or None when the application that wrote the directory does not say where
it is.
"""


def log_at(relative_path: str) -> LogLocator:
    """Returns a locator for a log at a fixed place inside an output directory.

    Args:
        relative_path (str): Path of the log, relative to the output directory.

    Returns:
        LogLocator: The locator.
    """

    def locate(output_dir: Path) -> Path | None:
        return output_dir / relative_path

    return locate


def run_length_years(
    years: int = 0, months: int = 0, seconds: float = 0, *, days_per_year: int | None, source: str
) -> float:
    """Returns how many model years a run of the given length simulates, exactly.

    Years and months are counted as model years, twelve months to the year, whatever the calendar. A length in days,
    or in shorter units, is counted in the years of the model's calendar, which is exact only where every year has the
    same length: 365 days in a calendar without leap years, 360 in a 360-day one. In a calendar with leap years, how
    many years a number of days makes depends on the dates, which the configuration of a run does not state, so such a
    length is refused rather than approximated.

    Args:
        years (int): Whole years of the run length.
        months (int): Whole months of the run length.
        seconds (float): The rest of the run length, in seconds: days are 86400 seconds each.
        days_per_year (int | None): The days in every year of the model's calendar, or None where its years differ in
            length, as in a calendar with leap years, or where the calendar is not stated.
        source (str): What states the run length, such as the path of a file, for a message.

    Returns:
        float: The model years.

    Raises:
        ValueError: If the length has seconds and the calendar's years differ in length, or if it is not positive.
    """
    if seconds and days_per_year is None:
        raise ValueError(
            f"{source} states a run length of {seconds} seconds besides any years and months. How many model years "
            "that is depends on the dates, since the model's calendar has years of different lengths or is not "
            "stated, so state the run length in whole months or years."
        )
    total = years + months / 12 + (seconds / (86400 * days_per_year) if seconds else 0)
    if total <= 0:
        raise ValueError(f"{source} states a run of {total} model years, which simulates no time.")
    return total


@dataclass(frozen=True)
class LogSpec:
    """One profiling log an application writes, declared rather than discovered.

    Args:
        name (str): What the log is called in the parsed data, and so the `log` a caller names in a
            Region. User-facing: changing it changes a published name.
        locator (LogLocator): How to find the file inside one output directory.
        parser (ProfilingParser): What reads it.
        component (str | None): The component of the layout whose cores this log's regions ran on, named as
            the component tree names it. None when the log is not one component's alone - a coupled profile
            covering several - in which case a caller naming regions says which component each group is.
        optional (bool): Whether a run may legitimately not produce this log.
    """

    name: str
    locator: LogLocator
    parser: ProfilingParser
    component: str | None = None
    optional: bool = False

    def resolve(self, output_dir: Path) -> ProfilingLog | None:
        """Returns this log in a given output directory, or None if it is not there.

        Args:
            output_dir (Path): The output directory to look in.

        Returns:
            ProfilingLog | None: The log, or None if the file does not exist.
        """
        path = self.locator(output_dir)
        if path is None or not path.is_file():
            return None
        return ProfilingLog(path, self.parser, optional=self.optional)


class Application(ABC):
    """Abstract base class for one application, set up one particular way.

    An application states which components it runs, over which domains, and what its own input files have to
    say for a given layout. It is deliberately not a subclass of anything that runs experiments - the same
    application can be profiled by any manager whose runner drives it.

    Attributes:
        name (str): A short name for this setup, distinguishing it from others of the same application. It
            is part of the key of every layout of it, and it is what the history of a study records the
            application under.
        experiment_prefix (str): The prefix of the key of every layout of this application. Shared by every
            setup of one application.

    These two are declared as attributes rather than abstract properties so that a subclass can satisfy them
    with a plain dataclass field, which is what every one of them does. The cost is that nothing refuses a
    subclass that forgets one until something reads it.
    """

    name: str
    experiment_prefix: str

    @property
    @abstractmethod
    def parallel_component(self) -> ParallelComponent:
        """Returns the component tree describing how this application is parallelised.

        Returns:
            ParallelComponent: Root of the tree, holding the domains and the requirements every valid layout
                of this application must satisfy. What a particular study wants belongs in the allocation
                strategy passed to the layout search instead.
        """

    @property
    @abstractmethod
    def logs(self) -> tuple[LogSpec, ...]:
        """Returns the profiling logs this application's components write.

        Returns:
            tuple[LogSpec, ...]: One entry per log. An application without a component writes none of its
                logs, so this follows the components rather than the application as a whole.
        """

    @abstractmethod
    def layout_key(self, layout: ComponentLayout) -> str:
        """Returns the key identifying a given layout.

        Must be distinct for every distinct layout and the same every time for the same one: it is what tells
        a manager whether it already holds an experiment for a layout, across sessions as well as within one.
        It is not the experiment's name, which is a number and says nothing.

        Args:
            layout (ComponentLayout): The layout, as returned by the layout search.

        Returns:
            str: The key.

        Raises:
            ValueError: If the layout is not a layout of this application.
        """

    @abstractmethod
    def config_changes(self, layout: ComponentLayout) -> dict:
        """Returns the configuration file changes needed to run a given layout.

        Args:
            layout (ComponentLayout): The layout, as returned by the layout search.

        Returns:
            dict: Changes to apply, keyed by the path of each configuration file relative to the control
                directory.

        Raises:
            ValueError: If the layout is not a layout of this application, or cannot be realised by it.
        """

    @abstractmethod
    def parse_layout(self, output_dir: Path) -> ComponentLayout | None:
        """Returns the layout an experiment ran, read back out of its configuration files.

        The inverse of `config_changes`, over the same files. Kept beside it deliberately: a change to what one
        writes is a change to what the other reads.

        Args:
            output_dir (Path): Directory holding the configuration files the experiment ran with.

        Returns:
            ComponentLayout | None: The layout, or None if the files do not say.
        """

    def parse_model_years(self, output_dir: Path) -> float | None:
        """Returns the model years one run of an experiment simulates, read out of its configuration files.

        This is what `ProfilingResults.with_cost` divides by and into: an experiment's model years per day, and its
        cost per model year. The files state a run length in the application's own words, which `run_length_years` turns
        into model years, exactly or not at all.

        The default states no run length, and returns None: the experiments of such an application are given their
        cost alone. It is not abstract, so that an application written before it keeps working. An application that
        states a run length overrides it, and raises where an experiment's files lack one, so that the cost says why.

        Args:
            output_dir (Path): Directory holding the configuration files the experiment ran with.

        Returns:
            float | None: The model years, or None if this application states no run length anywhere.

        Raises:
            ValueError: If the files state no run length, or one that cannot be turned into model years exactly.
        """
        return None

    @property
    def control_changes(self) -> dict:
        """Returns the changes the control needs for any experiment of this application to be profiled.

        They are made to the control before any experiment is created from it, keyed by file, in the words of the
        workflow engine, as the changes of a `ConfigurationChoice` are. A study's own control options are merged
        over them, and win where both change one setting. What a generated layout needs of the files is not here
        but in `config_changes`, since an experiment that keeps the control's layout needs none of it.

        Returns:
            dict: The changes. The default is none, an empty dict.
        """
        return {}

    def component_logs(self, output_dir: Path) -> dict[str, ProfilingLog]:
        """Returns the logs present in one output directory.

        Args:
            output_dir (Path): The output directory.

        Returns:
            dict[str, ProfilingLog]: The logs that are there, keyed by their names. A log a run did not write
                is absent rather than present and empty.
        """
        found = {}
        for spec in self.logs:
            log = spec.resolve(output_dir)
            if log is not None:
                found[spec.name] = log
        return found

    def component_for_log(self, log_name: str) -> str | None:
        """Returns the component whose cores a log's regions ran on.

        Args:
            log_name (str): Name of the log.

        Returns:
            str | None: The component, as the component tree names it, or None if the log is not one
                component's alone or is not one of this application's.
        """
        for spec in self.logs:
            if spec.name == log_name:
                return spec.component
        return None
