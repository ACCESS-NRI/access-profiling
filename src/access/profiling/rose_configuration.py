# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""What a Cylc Rose suite states about itself.

Everything here knows that a rose suite is the runner: that its parallelism is stated as variables in the
`[jinja2:suite.rc]` section of `rose-suite.conf`, and that which variables those are is what tells one suite from
another. None of it belongs in the generic contract.

A suite is put together from components, as a Payu model is: a component is one code whose parallelism the suite's
variables state, and says once how those variables are read and written. `RoseProcessGrid` is a code that decomposes
a two-dimensional grid over a process grid, as the UM does, and `RoseRanks` one that is given a number of ranks and
nothing else. A configuration arranges components, so a new suite is a new value of `RoseSuiteConfiguration` rather
than new code.

The files are read and written with `RoseConfParser` from access-config-utils. A setting Rose is told to ignore,
written `!KEY=VALUE` or `!!KEY=VALUE`, is one the suite does not run with, so it is never read as the setting. A
setting written both in use and ignored is in the state written last, as Rose reads it, which `RoseConfig.active`
gives. So is a section whose header is written both in use and ignored, and it holds the settings under every header
of its name. Optional configurations, such as an app's `opt/rose-app-<key>.conf`, are read over the file they change,
in the order Rose applies them, which `opt_conf_paths` gives. Rose also reads the configurations that a file's
`import=` names, under the file, with their own optional configurations. Those are not read here, so `refuse_import`
refuses a file whose `import=` is in use, for a reader that would otherwise read it without them, which could give
another value than the one Rose runs with. Rose reads a few things that `RoseConfParser` does not, such as an empty
header `[]`, so a file the parser cannot read is refused with a `ValueError` naming it, wherever one is parsed.
"""

import re
import shlex
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath

from access.config import (
    ComponentLayout,
    CoreSharing,
    Domain,
    DomainDecompositionSpec,
    FixedThreadsPerRankConstraint,
    LocalConstraint,
    MPICartesianGrid,
    ParallelComponent,
    RoseConfig,
    RoseConfParser,
)

from access.profiling.application import Application, LogSpec
from access.profiling.parser import ProfilingParser
from access.profiling.run_length import run_length_years

SUITE_CONF: str = "rose-suite.conf"
"""The file of a suite that states its variables, relative to the suite directory."""

SUITE_VARIABLES: str = "jinja2:suite.rc"
"""The section of `rose-suite.conf` holding the variables the suite's `suite.rc` is written with."""

# Rose reads an optional configuration onto the file it changes, as if it were written after it, but with its settings
# before its first header as settings of no section. Rose goes back to those with the empty header `[]`, which
# `RoseConfParser` does not read, so a header of a name no Rose file uses stands for it before each optional
# configuration. Without it, those settings would be read into the last section of the text before.
_NO_SECTION: str = "access-profiling:no-section"

# The start of a header: the settings of no section are the lines before the first. A header starts its line, as
# `RoseConfParser` reads one, and a line going on with a value starts with blanks.
_HEADER = re.compile(r"^\[", re.MULTILINE)


def _head(conf_path: Path, text: str | None = None) -> str:
    """Returns the text of a Rose configuration file above its first header, which holds its settings of no section.

    Args:
        conf_path (Path): The file.
        text (str | None): The text of the file, where it is other than the file's own. By default, the file is read.

    Returns:
        str: The text.
    """
    return _HEADER.split(conf_path.read_text(encoding="utf-8") if text is None else text, maxsplit=1)[0]


def _parse(text: str, conf_path: Path) -> RoseConfig:
    """Returns a text of a Rose configuration file parsed, refusing one the parser cannot read with an error naming it.

    Args:
        text (str): Text of the file, or of its start.
        conf_path (Path): The file, for a message.

    Returns:
        RoseConfig: The configuration.

    Raises:
        ValueError: If the parser cannot read the text, such as one holding an empty header `[]`, with the parser's
            error as its cause.
    """
    try:
        return RoseConfParser().parse(text)
    # The parser raises errors of its own, such as lark's `UnexpectedCharacters`.
    except Exception as error:
        reason = str(error).partition("\n")[0]
        raise ValueError(
            f"{conf_path} cannot be read ({type(error).__name__}: {reason}). Rose reads some files that cannot be "
            "read here: an empty header [], which returns to the settings of no section, a header with blanks before "
            "it or inside its brackets, and a setting whose name starts with [, such as [a]=1. Write the file "
            "without them."
        ) from error


def opt_conf_paths(conf_path: Path, opt_keys: Sequence[str] = (), text: str | None = None) -> list[Path]:
    """Returns the optional configurations Rose applies over a Rose configuration file, in the order it applies them.

    Rose applies the optional configurations of the keys that the file's own `opts=` names, in use and above its first
    header, and then those of the keys it is given, such as the keys of `ROSE_APP_OPT_CONF_KEYS` for an app's task.
    The configuration of a key is `opt/<name>-<key>.conf` beside the file, as `opt/rose-app-<key>.conf` is for
    `rose-app.conf`. A key in brackets, `(key)`, names one that may be missing, which is left out. Only the settings
    above the first header are parsed, since a large file takes seconds to parse.

    Args:
        conf_path (Path): The file, such as a suite's `rose-suite.conf` or an app's `rose-app.conf`.
        opt_keys (Sequence[str]): The keys Rose is given, applied after those of `opts=`. None are, by default.
        text (str | None): The text of the file, where `opts=` is to be read from text other than the file's own,
            such as the file with changes made to it. By default, the file is read.

    Returns:
        list[Path]: The optional configurations, the first applied first.

    Raises:
        FileNotFoundError: If the file does not exist, or the optional configuration of a key not in brackets does
            not, which Rose refuses too.
        ValueError: If the settings above the file's first header cannot be parsed, or if its `opts=` cannot be split
            into keys, such as where it leaves a quote open, which Rose refuses too.
    """
    head = _head(conf_path, text)
    opts = _parse(head, conf_path).active().get("opts")
    try:
        # As Rose splits it.
        keys = shlex.split(opts or "")
    except ValueError as error:
        raise ValueError(
            f"{conf_path} states opts as {opts}, which cannot be split into keys ({error}). Rose refuses it too."
        ) from error
    paths = []
    for key in [*keys, *opt_keys]:
        name = key[1:-1] if key.startswith("(") and key.endswith(")") else key
        path = conf_path.parent / "opt" / f"{conf_path.stem}-{name}{conf_path.suffix}"
        if path.is_file():
            paths.append(path)
        elif name == key:
            raise FileNotFoundError(
                f"There is no {path}, the optional configuration of the key {key!r} for {conf_path}. Rose refuses "
                f"it too. Write the key as ({key}) where the file may be missing."
            )
    return paths


def refuse_import(conf_path: Path, opt_paths: Sequence[Path], text: str | None = None) -> None:
    """Refuses a Rose configuration file whose `import=` is in use, with its optional configurations over it.

    Rose reads `import=` once the optional configurations are applied, as it reads any setting of no section, so one of
    them can set it, or ignore it. An empty `import=` imports nothing. Only the settings above the first header of each
    file are parsed.

    Args:
        conf_path (Path): The file, such as a suite's `rose-suite.conf` or an app's `rose-app.conf`.
        opt_paths (Sequence[Path]): Its optional configurations, in the order Rose applies them, which
            `opt_conf_paths` gives.
        text (str | None): The text of the file, where it is other than the file's own, such as the file with changes
            made to it. By default, the file is read.

    Raises:
        FileNotFoundError: If the file, or an optional configuration, does not exist.
        ValueError: If the settings above the first header of the file, or of an optional configuration, cannot be
            parsed, or if `import=` is in use.
    """
    # Each optional configuration is parsed alone first, so that an error is placed in it.
    heads = [_head(conf_path, text)]
    for opt_path in opt_paths:
        heads.append(_head(opt_path))
        _parse(heads[-1], opt_path)
    imports = _parse("\n".join(heads), conf_path).active().get("import")
    if imports:
        source = f"{conf_path} with {', '.join(map(str, opt_paths))}" if opt_paths else str(conf_path)
        raise ValueError(
            f"{source} states import as {imports}. Rose reads the configurations it names too, which are not read "
            "here, so the file is refused rather than read without them."
        )


def read_section(conf_path: Path, section: str, opt_paths: Sequence[Path] = ()) -> dict[str, str]:
    """Returns the settings of one section of a Rose configuration file that Rose uses.

    A setting Rose is told to ignore is left out, since the suite does not run with it. A setting written both in
    use and ignored is in the state written last, as Rose reads it. A section whose header is written both in use
    and ignored is read as Rose reads it too: it is in the state of the header written last, and holds the settings
    under every header of its name, a setting written under more than one of them as it is written last. A setting
    with nothing after its `=` reads as the empty string, as Rose reads it. A value continued over several lines is
    one string, its lines joined by newlines.

    Optional configurations are read over the file as Rose applies them: as if each were written after the file and
    those before it. A section of the same name therefore adds its settings to those read before it, and replaces a
    setting read before with its own, in the state it writes it. A section or a setting that it ignores is ignored,
    even where the text before it uses it, and one that it uses is used, even where the text before it ignores it.

    Args:
        conf_path (Path): The file, such as a suite's `rose-suite.conf` or an app's `rose-app.conf`.
        section (str): The section, as its header names it without the brackets, such as `jinja2:suite.rc`.
        opt_paths (Sequence[Path]): Optional configurations of the file, such as an app's `opt/rose-app-<key>.conf`,
            in the order Rose applies them, which `opt_conf_paths` gives. With none, the default, the file is read
            alone.

    Returns:
        dict[str, str]: The values, keyed by setting.

    Raises:
        FileNotFoundError: If the file, or an optional configuration, does not exist.
        ValueError: If the file, or an optional configuration, cannot be parsed, or if the file holds no such section,
            or ignores it where it writes it last, the optional configurations being read after the file.
    """
    return _read_section(conf_path, section, opt_paths)[0]


def _read_section(
    conf_path: Path, section: str, opt_paths: Sequence[Path] = (), text: str | None = None
) -> tuple[dict[str, str], frozenset[str]]:
    """Returns what `read_section` does, and the names of the settings of the section that Rose ignores.

    A setting is ignored where it is written ignored (`!KEY` or `!!KEY`), under a header of the section in any state,
    and is not in use where it is written last.

    Args:
        conf_path (Path): The file.
        section (str): The section, as its header names it without the brackets.
        opt_paths (Sequence[Path]): Optional configurations of the file, in the order Rose applies them.
        text (str | None): The text of the file, where it is other than the file's own. By default, the file is read.

    Returns:
        tuple[dict[str, str], frozenset[str]]: The values of the settings in use, keyed by setting, and the names of
            those ignored.

    Raises:
        FileNotFoundError: If the file, or an optional configuration, does not exist.
        ValueError: If the file, or an optional configuration, cannot be parsed, or if the file holds no such section,
            or ignores it where it writes it last.
    """
    if text is None:
        text = conf_path.read_text(encoding="utf-8")
    if not opt_paths:
        source = str(conf_path)
        conf = _parse(text, conf_path)
    else:
        source = f"{conf_path} with {', '.join(map(str, opt_paths))}"
        # Each optional configuration is parsed alone first, so that an error in it is placed at its own line and
        # named with it. The header before each starts the parser afresh, so the text of all then fails only on an
        # error in the file, whose lines come first and keep their numbers.
        for opt_path in opt_paths:
            _parse(opt_path.read_text(encoding="utf-8"), opt_path)
        conf = _parse(
            text + "".join(f"\n[{_NO_SECTION}]\n{opt_path.read_text(encoding='utf-8')}" for opt_path in opt_paths),
            conf_path,
        )
    settings = conf.active().get(section)
    if not isinstance(settings, RoseConfig):
        raise ValueError(f"The Rose configuration {source} has no section [{section}] in use.")
    active = {key: "" if value is None else value for key, value in settings.active().items()}
    # The parser keeps the headers of a section written in different states apart, as keys of their own.
    written_ignored = {
        key.lstrip("!")
        for name, block in conf.items()
        if name.lstrip("!") == section and isinstance(block, RoseConfig)
        for key in block
        if key.startswith("!")
    }
    return active, frozenset(written_ignored - active.keys())


def _suite_variables(conf_path: Path, text: str | None = None) -> tuple[dict[str, str], frozenset[str]]:
    """Returns the variables of a suite as Rose runs it, and the names of those it ignores, as `_read_section` does.

    The optional configurations that the file's `opts=` names are read over it, in the order Rose applies them. The
    copy of the file that a run records, `log/rose-suite-run.conf`, has them applied already, and no `opts=`.

    Args:
        conf_path (Path): The suite's `rose-suite.conf`, or the copy of it the run recorded.
        text (str | None): The text of the file, where it is other than the file's own, such as the file with changes
            made to it. By default, the file is read.

    Returns:
        tuple[dict[str, str], frozenset[str]]: The values of the variables in use, keyed by variable, and the names
            of those ignored.

    Raises:
        FileNotFoundError: If the file does not exist, or the optional configuration of a key of its `opts=` not in
            brackets does not.
        ValueError: If the file, or an optional configuration, cannot be parsed, if its `opts=` cannot be split into
            keys, if its `import=` is in use, or if it has no `[jinja2:suite.rc]` section in use.
    """
    opt_paths = opt_conf_paths(conf_path, text=text)
    refuse_import(conf_path, opt_paths, text)
    return _read_section(conf_path, SUITE_VARIABLES, opt_paths, text)


def _integers(variables: Mapping[str, str], name: str, source: str, count: int = 1) -> tuple[int, ...]:
    """Returns the whole numbers a variable of a suite holds, separated by commas where it holds several.

    A variable the configuration names and the file does not hold is an error rather than a zero: it means the
    configuration describes a different suite from the one being read, and a plausible-looking core count from the
    wrong suite is worse than a refusal.

    Args:
        variables (Mapping[str, str]): The variables of the suite.
        name (str): The variable.
        source (str): What to call the file in a message.
        count (int): How many numbers the variable holds.

    Returns:
        tuple[int, ...]: The numbers.

    Raises:
        ValueError: If the variable is not set, or does not hold `count` whole numbers.
    """
    if name not in variables:
        raise ValueError(f"Cannot find the variable {name} in {source}.")
    try:
        numbers = tuple(int(part) for part in variables[name].split(","))
    except ValueError:
        numbers = ()
    if len(numbers) != count:
        raise ValueError(
            f"The variable {name} of {source} is {variables[name]!r}, which is not {count} whole number(s) separated "
            "by commas."
        )
    return numbers


def _string(variables: Mapping[str, str], name: str, source: str) -> str:
    """Returns the string a variable of a suite holds, without its quotes.

    The variables are Jinja2, so a string is quoted. Anything else is an expression, whose value cannot be told here,
    including one that starts and ends with a quote, such as `'P1M' if SHORT else 'P1Y'`: a string holds no quote of
    the kind it is quoted with.

    Args:
        variables (Mapping[str, str]): The variables of the suite.
        name (str): The variable.
        source (str): What to call the file in a message.

    Returns:
        str: The string.

    Raises:
        ValueError: If the variable is not set, or is not a quoted string.
    """
    if name not in variables:
        raise ValueError(f"Cannot find the variable {name} in {source}.")
    quoted = re.fullmatch(r"""(['"])((?:(?!\1).)+)\1""", variables[name])
    if quoted is None:
        raise ValueError(f"The variable {name} of {source} is {variables[name]}, which is not a quoted string.")
    return quoted.group(2)


# An ISO 8601 duration of whole numbers, as a suite states a length of time, such as P1M or PT6H. Weeks are left out,
# as no suite states one.
_DURATION = re.compile(
    r"P(?:(?P<years>\d+)Y)?(?:(?P<months>\d+)M)?(?:(?P<days>\d+)D)?"
    r"(?:T(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+)S)?)?"
)

# The calendars Cylc cycles in, as a suite's variable names them, and the days in each year of them: the gregorian
# has years of two lengths.
_CALENDAR_DAYS_PER_YEAR: dict[str, int | None] = {"360day": 360, "365day": 365, "366day": 366, "gregorian": None}


class RoseComponent(ABC):
    """Abstract base class for one code a Rose suite runs, whose parallelism variables of the suite state.

    A component says how its variables are read and written, so that a configuration arranges components rather than
    restating them: the leaf of the component tree the search decomposes, what a layout of it writes into the
    suite's variables, and what the variables say back.

    Attributes:
        name (str): How the component tree names it, and so the key a caller uses for it in an allocation strategy
            or a Region.
        token (str): How `RoseSuiteConfiguration.layout_key` abbreviates it. Changing it changes the key of every
            layout, so that the experiments on disk are no longer recognised as the experiments of their layouts.

    These two are declared as attributes rather than abstract properties, for the reason `Application` gives.
    """

    name: str
    token: str

    @property
    @abstractmethod
    def suite_variables(self) -> tuple[str, ...]:
        """Returns the variables of the suite this component reads, every one of them.

        Returns:
            tuple[str, ...]: The names of the variables.
        """

    @property
    @abstractmethod
    def leaf(self) -> ParallelComponent:
        """Returns the leaf of the component tree this component becomes.

        Returns:
            ParallelComponent: The leaf, carrying the grid the search decomposes, if any, and the requirements every
                layout of the component meets.

        Raises:
            ValueError: If the component states too little for its layouts to be searched for.
        """

    @abstractmethod
    def variable_changes(self, layout: ComponentLayout) -> dict[str, str]:
        """Returns the values of the suite's variables that run a given layout of this component.

        Args:
            layout (ComponentLayout): What the component was given, as the layout search returned it.

        Returns:
            dict[str, str]: The values, as the file is to state them, keyed by variable.

        Raises:
            ValueError: If the layout cannot be written into the variables.
        """

    @abstractmethod
    def read_layout(self, variables: Mapping[str, str], source: str) -> ComponentLayout | None:
        """Returns the layout of this component that the suite's variables state.

        Args:
            variables (Mapping[str, str]): The variables of the suite.
            source (str): What to call the file in a message.

        Returns:
            ComponentLayout | None: The layout, or None where the variables give the component no cores.

        Raises:
            ValueError: If a variable that states the layout is not set, or does not hold whole numbers.
        """

    @abstractmethod
    def occupied_cpus(self, variables: Mapping[str, str], source: str, ignored: AbstractSet[str] = frozenset()) -> int:
        """Returns the number of CPUs this component occupies, as the suite's variables state it.

        Args:
            variables (Mapping[str, str]): The variables of the suite.
            source (str): What to call the file in a message.
            ignored (AbstractSet[str]): The variables the file writes but Rose ignores, which Rose gives the suite
                no value of. Empty by default.

        Returns:
            int: The number of CPUs, including those of anything the component runs beside its layout.

        Raises:
            ValueError: If a variable the component names is not set, or does not hold whole numbers.
        """


@dataclass(frozen=True, kw_only=True)
class RoseProcessGrid(RoseComponent):
    """A code decomposing a two-dimensional grid over the process grid the suite's variables state, as the UM does.

    The process grid is stated either as two variables, one for each extent, or as one variable holding both,
    separated by a comma. The code may also run OpenMP threads, and an I/O server whose ranks the job asks for beside
    the process grid. The search chooses the process grid and, where the suite states them, the threads. It never
    chooses the I/O server, whose ranks are counted as the suite states them and never written.

    Args:
        name (str): How the component tree names it.
        token (str): How `RoseSuiteConfiguration.layout_key` abbreviates it.
        variables (tuple[str, ...]): The names of the two variables stating the extents of the process grid, or the
            name of the one variable stating both.
        grid (Domain | None): The grid the code decomposes, or None where it is not known. A component without one
            is read but not searched for, and a layout read back from it carries no decomposition.
        threads_variable (str | None): The variable stating the OpenMP threads of each rank. None (the default)
            runs one thread per rank, and every layout of the component has one.
        io_server_variable (str | None): The variable stating the ranks of the I/O server, which the job runs on
            cores of their own, each running as many threads as a rank of the process grid. None (the default) runs
            no I/O server, and so does a suite that writes the variable ignored, since Rose then gives the suite no
            such variable. A suite that does not write it at all is refused, as for any other variable.
        local_constraints (tuple[LocalConstraint, ...]): The requirements every layout of the code meets, such as
            `UM_CONSTRAINTS` in `access.profiling.models.components`.

    Raises:
        ValueError: If it names other than one or two variables for the process grid, or if its grid is not
            two-dimensional.
    """

    name: str
    token: str
    variables: tuple[str, ...]
    grid: Domain | None = None
    threads_variable: str | None = None
    io_server_variable: str | None = None
    local_constraints: tuple[LocalConstraint, ...] = ()

    def __post_init__(self) -> None:
        if len(self.variables) not in (1, 2):
            raise ValueError(
                f"{self.name} names the variables {self.variables} for its process grid. Name two variables, one for "
                "each extent, or one variable stating both."
            )
        if self.grid is not None and self.grid.ndim != 2:
            raise ValueError(
                f"{self.name} is given a {self.grid.ndim}-dimensional grid {self.grid.shape}. Its decomposition is "
                "written as a two-dimensional process grid, so the grid it decomposes has to be one too."
            )

    @property
    def suite_variables(self) -> tuple[str, ...]:
        optional = (self.threads_variable, self.io_server_variable)
        return (*self.variables, *(variable for variable in optional if variable is not None))

    @property
    def leaf(self) -> ParallelComponent:
        if self.grid is None:
            raise ValueError(
                f"{self.name} states no grid, so its process grids cannot be searched for. Give it the grid it "
                "decomposes."
            )
        # A suite stating no threads runs one per rank, so a layout with more could not be written.
        threads = () if self.threads_variable is not None else (FixedThreadsPerRankConstraint(n_threads=1),)
        return ParallelComponent(
            name=self.name, domain=self.grid, local_constraints=(*threads, *self.local_constraints)
        )

    def variable_changes(self, layout: ComponentLayout) -> dict[str, str]:
        if layout.decomposition is None:
            raise ValueError(
                f"The layout of {self.name!r} states no decomposition, so there is no process grid to write into "
                "the suite's variables."
            )
        if self.threads_variable is None and layout.threads_per_rank != 1:
            raise ValueError(
                f"The layout of {self.name!r} runs {layout.threads_per_rank} threads per rank, but the suite states "
                "no threads, so it runs one."
            )
        nx, ny = layout.decomposition.grid
        if len(self.variables) == 1:
            changes = {self.variables[0]: f"{nx},{ny}"}
        else:
            changes = {self.variables[0]: str(nx), self.variables[1]: str(ny)}
        if self.threads_variable is not None:
            changes[self.threads_variable] = str(layout.threads_per_rank)
        return changes

    def _process_grid(self, variables: Mapping[str, str], source: str) -> tuple[int, int]:
        """Returns the extents of the process grid the variables state."""
        if len(self.variables) == 1:
            nx, ny = _integers(variables, self.variables[0], source, count=2)
        else:
            (nx,), (ny,) = (_integers(variables, name, source) for name in self.variables)
        return nx, ny

    def _threads(self, variables: Mapping[str, str], source: str) -> int:
        """Returns the threads of each rank the variables state, one where the suite states none."""
        return 1 if self.threads_variable is None else _integers(variables, self.threads_variable, source)[0]

    def read_layout(self, variables: Mapping[str, str], source: str) -> ComponentLayout:
        nx, ny = self._process_grid(variables, source)
        threads = self._threads(variables, source)
        decomposition = None if self.grid is None else DomainDecompositionSpec(self.grid, MPICartesianGrid((nx, ny)))
        return ComponentLayout(
            name=self.name,
            n_cores=nx * ny * threads,
            n_ranks=nx * ny,
            threads_per_rank=threads,
            decomposition=decomposition,
        )

    def occupied_cpus(self, variables: Mapping[str, str], source: str, ignored: AbstractSet[str] = frozenset()) -> int:
        nx, ny = self._process_grid(variables, source)
        if self.io_server_variable is None or self.io_server_variable in ignored:
            io_ranks = 0
        else:
            io_ranks = _integers(variables, self.io_server_variable, source)[0]
        return (nx * ny + io_ranks) * self._threads(variables, source)


@dataclass(frozen=True, kw_only=True)
class RoseRanks(RoseComponent):
    """A code given the number of ranks one variable of the suite states, and nothing else, one thread each.

    ACCESS-CM3 gives its ocean and its sea ice their cores this way. A variable holding 0 gives the code no cores,
    which is read as the suite not running it.

    Args:
        name (str): How the component tree names it.
        token (str): How `RoseSuiteConfiguration.layout_key` abbreviates it.
        variable (str): The variable stating its ranks.
    """

    name: str
    token: str
    variable: str

    @property
    def suite_variables(self) -> tuple[str, ...]:
        return (self.variable,)

    @property
    def leaf(self) -> ParallelComponent:
        return ParallelComponent(name=self.name, local_constraints=(FixedThreadsPerRankConstraint(n_threads=1),))

    def variable_changes(self, layout: ComponentLayout) -> dict[str, str]:
        return {self.variable: str(layout.n_ranks)}

    def read_layout(self, variables: Mapping[str, str], source: str) -> ComponentLayout | None:
        (ranks,) = _integers(variables, self.variable, source)
        if ranks == 0:
            return None
        return ComponentLayout(name=self.name, n_cores=ranks, n_ranks=ranks, threads_per_rank=1, decomposition=None)

    def occupied_cpus(self, variables: Mapping[str, str], source: str, ignored: AbstractSet[str] = frozenset()) -> int:
        return _integers(variables, self.variable, source)[0]


def _app_variables(variables: Mapping[str, str], configuration: str) -> dict[str, str]:
    """Returns the variables that select an optional configuration of an app, each app's file keyed in one spelling.

    A file is keyed by its path as `PurePosixPath` writes it, as the manager keys the files that changes name, so that
    `./app/um/rose-app.conf` and `app/um/rose-app.conf` are one file. Keyed otherwise, it would match no changes.

    Args:
        variables (Mapping[str, str]): The variables, keyed by the `rose-app.conf` of each app.
        configuration (str): The configuration, for a message.

    Returns:
        dict[str, str]: The same variables, keyed by each file's path in its one spelling.

    Raises:
        ValueError: If they are not a mapping, if a key is not the `rose-app.conf` of an app as a path inside the
            suite, if two keys name one file, or if a variable is empty or not a string.
    """
    if not isinstance(variables, Mapping):
        raise ValueError(
            f"The app_opt_conf_variables of {configuration} are not a mapping. Key each variable by the rose-app.conf "
            "of its app, such as {'app/um/rose-app.conf': 'EXPT_HORIZ_ATM'}."
        )
    by_app: dict[str, str] = {}
    for file, variable in variables.items():
        path = PurePosixPath(file)
        if path.is_absolute() or ".." in path.parts or path.name != "rose-app.conf":
            raise ValueError(
                f"The app_opt_conf_variables of {configuration} name the file {file!r}, which is not the "
                "rose-app.conf of an app of the suite. Name it by its path relative to the suite directory, such as "
                "'app/um/rose-app.conf'."
            )
        if not isinstance(variable, str) or not variable:
            raise ValueError(
                f"The app_opt_conf_variables of {configuration} give {path} the variable {variable!r}. Give it the "
                "name of a variable of [jinja2:suite.rc], such as 'EXPT_HORIZ_ATM'."
            )
        if str(path) in by_app:
            raise ValueError(
                f"The app_opt_conf_variables of {configuration} name the file {path} in two ways, so which of their "
                "variables selects its optional configuration cannot be told. Name it once."
            )
        by_app[str(path)] = variable
    return by_app


@dataclass(frozen=True, kw_only=True)
class RoseSuiteConfiguration(Application):
    """A configuration of a model driven by a Cylc Rose suite: the codes it runs, and which parsers read its logs.

    The codes run side by side, each on cores of its own, as the UM, the ocean and the sea ice of ACCESS-CM3 do. A
    suite may instead run each code as a job of its own, as ACCESS-rAM3 runs its two nests one after the other: the
    codes then share the cores, and the suite occupies as many as the largest of them.

    Args:
        name (str): Short name for this configuration, which is part of the key of every layout of it.
        model_name (str): The model's name, which names the root of the component tree together with `name`.
        components (tuple[RoseComponent, ...]): The codes the suite runs, in the order the component tree declares
            them.
        parsers (Mapping[str, ProfilingParser]): The parsers this suite's task logs are read with, keyed by name.
        core_sharing (CoreSharing): Whether the codes divide the cores between them (`CoreSharing.PARTITIONED`, the
            default), or each runs as a job of its own on the same number of cores (`CoreSharing.SHARED`).
        experiment_prefix (str): Prefix of the key of every layout of this configuration.
        walltime_variable (str | None): The variable of `[jinja2:suite.rc]` stating the walltime of the job that runs
            the layout, as an ISO 8601 duration, such as `MAIN_CLOCK` in ACCESS-AM3. None (the default) for a suite
            that states it elsewhere, which a study then changes as a change of its own.
        run_length_variable (str | None): The variable of `[jinja2:suite.rc]` stating the model time one task of the
            model simulates, as a quoted ISO 8601 duration: the length of a cycle, such as `EXPT_RESUB` in ACCESS-AM3.
            None (the default) for a suite where it is not known, whose model years are then not read.
        calendar_variable (str | None): The variable of `[jinja2:suite.rc]` naming the calendar the suite cycles in,
            such as `EXPT_CALENDAR` in ACCESS-AM3: `'360day'`, `'365day'`, `'366day'` or `'gregorian'`. It is read
            only for a run length in days or shorter units. None (the default) for a suite where it is not known.
        app_opt_conf_variables (Mapping[str, str]): The variable of `[jinja2:suite.rc]` naming the key of an optional
            configuration that the task of an app applies, keyed by the app's `rose-app.conf` as a path relative to
            the suite directory, such as `EXPT_HORIZ_ATM` for `app/um/rose-app.conf` in ACCESS-AM3. A path
            is kept in one spelling, so `./app/um/rose-app.conf` is kept as `app/um/rose-app.conf`. Generation checks
            the changes to that file against that optional configuration too. Empty (the default) for a suite that
            names none, or where it is not known.

    Raises:
        ValueError: If the name is empty, if the configuration runs no component, if it uses one variable for
            two settings, or if `app_opt_conf_variables` is not a mapping, names a file that is not the
            `rose-app.conf` of an app inside the suite, names one file twice, or gives a file no variable's name.
    """

    name: str
    model_name: str
    components: tuple[RoseComponent, ...]
    parsers: Mapping[str, ProfilingParser] = field(default_factory=dict)
    core_sharing: CoreSharing = CoreSharing.PARTITIONED
    experiment_prefix: str = "rose-layout"
    walltime_variable: str | None = None
    run_length_variable: str | None = None
    calendar_variable: str | None = None
    app_opt_conf_variables: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("RoseSuiteConfiguration.name must be non-empty: it is what tells one suite from another.")
        if not self.components:
            raise ValueError(
                f"{self.model_name} configuration {self.name!r} runs no component. There is nothing to profile."
            )
        object.__setattr__(
            self,
            "app_opt_conf_variables",
            _app_variables(self.app_opt_conf_variables, f"{self.model_name} configuration {self.name!r}"),
        )
        # A variable states one setting: two settings written into it would overwrite each other, and the layout
        # read back would not be the one written. Two apps may apply the optional configuration of one variable.
        names = [name for component in self.components for name in component.suite_variables]
        names += [
            name
            for name in (self.walltime_variable, self.run_length_variable, self.calendar_variable)
            if name is not None
        ]
        names += sorted(set(self.app_opt_conf_variables.values()))
        shared = sorted({name for name in names if names.count(name) > 1})
        if shared:
            raise ValueError(
                f"{self.model_name} configuration {self.name!r} uses the variables {shared} for more than one "
                "setting. Give each setting a variable of its own."
            )

    @property
    def logs(self) -> tuple[LogSpec, ...]:
        """Returns no logs, since a rose suite's are not found by name.

        A rose suite's logs are one per task per cycle, so they are found by walking the run directory rather
        than by naming files in an output directory. The manager does that walking, using `parsers`. A group of
        their regions names its component, since no log here declares one.

        Returns:
            tuple[LogSpec, ...]: An empty tuple.
        """
        return ()

    @property
    def _root_name(self) -> str:
        """Returns the name of the root of the component tree: the model's and the configuration's."""
        return f"{self.model_name} {self.name}"

    @property
    def parallel_component(self) -> ParallelComponent:
        """Returns the component tree describing how this suite is parallelised.

        Returns:
            ParallelComponent: Root of the component tree, the components under it as the suite runs them.

        Raises:
            ValueError: If a component states too little for its layouts to be searched for, as a process grid with
                no grid does.
        """
        return ParallelComponent(
            name=self._root_name,
            subcomponents=tuple(component.leaf for component in self.components),
            core_sharing=self.core_sharing,
        )

    def _component_layouts(self, layout: ComponentLayout) -> tuple[tuple[RoseComponent, ComponentLayout], ...]:
        """Returns what each component was given, paired with the component.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            tuple[tuple[RoseComponent, ComponentLayout], ...]: Each component and its layout, in tree order.

        Raises:
            ValueError: If the layout is not a layout of this configuration.
        """
        names = [component.name for component in self.components]
        given = [sub_layout.name for sub_layout in layout.sub_layouts]
        if given != names:
            raise ValueError(
                f"The layout {layout.name!r} gives cores to {given}, but {self.model_name} configuration "
                f"{self.name!r} runs {names}."
            )
        return tuple(zip(self.components, layout.sub_layouts, strict=True))

    def layout_key(self, layout: ComponentLayout) -> str:
        """Returns the key identifying a given layout.

        The key records the configuration and then what each component received: its process grid where it
        decomposes one, and its ranks otherwise, followed by its threads where it runs more than one per rank.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            str: The key, such as `am3-layout_n96e_atm_16x6` or `am3-layout_n96e_atm_8x6_t2`.

        Raises:
            ValueError: If the layout is not a layout of this configuration.
        """
        parts = []
        for component, sub_layout in self._component_layouts(layout):
            decomposition = sub_layout.decomposition
            size = str(sub_layout.n_ranks) if decomposition is None else "x".join(map(str, decomposition.grid))
            threads = "" if sub_layout.threads_per_rank == 1 else f"_t{sub_layout.threads_per_rank}"
            parts.append(f"{component.token}_{size}{threads}")
        return f"{self.experiment_prefix}_{self.name}_{'_'.join(parts)}"

    def config_changes(self, layout: ComponentLayout) -> dict:
        """Returns the changes to the suite's variables needed to run a given layout.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            dict: The values of the variables, as the file is to state them, keyed by variable, under the section of
                `rose-suite.conf` that holds them: `{"rose-suite.conf": {"jinja2:suite.rc": {...}}}`.

        Raises:
            ValueError: If the layout is not a layout of this configuration, or cannot be written into the
                variables, as a layout read back from a component with no grid cannot.
        """
        variables: dict[str, str] = {}
        for component, sub_layout in self._component_layouts(layout):
            variables.update(component.variable_changes(sub_layout))
        return {SUITE_CONF: {SUITE_VARIABLES: variables}}

    def parse_layout(self, output_dir: Path) -> ComponentLayout | None:
        """Returns the layout a suite runs, read back out of the variables of its `rose-suite.conf`.

        The optional configurations that the `opts=` of the file names are read over it, as Rose applies them.
        `CylcRoseManager` reads a suite that ran from the configuration its run recorded instead, with `read_layout`.

        Args:
            output_dir (Path): The suite directory. Must contain a `rose-suite.conf`.

        Returns:
            ComponentLayout | None: The layout, or None if the variables give no component any cores.

        Raises:
            FileNotFoundError: If the suite has no `rose-suite.conf`, or the optional configuration of a key of its
                `opts=` not in brackets does not exist.
            ValueError: If the file, or an optional configuration, cannot be parsed, if its `opts=` cannot be split
                into keys, if its `import=` is in use, if it has no `[jinja2:suite.rc]` section, if a variable a
                component names is not set in it, but for that of an I/O server written ignored, or if a variable
                does not hold whole numbers.
        """
        return self.read_layout(output_dir / SUITE_CONF)

    def read_layout(self, conf_path: Path) -> ComponentLayout | None:
        """Returns the layout the variables of a suite state, from the file they are read from.

        A process grid whose component states its grid comes back with its decomposition, so that a layout written
        with `config_changes` is read back as it was, the cores of its root aside: what the root held beyond what its
        components were given is not in the file. A component the variables give no cores is left out. The manager
        finds the file, as for `occupied_cpus`. The optional configurations that the `opts=` of the file names are
        read over it, as Rose applies them.

        Args:
            conf_path (Path): The suite's `rose-suite.conf`, or the copy of it the run recorded.

        Returns:
            ComponentLayout | None: The layout, or None if the variables give no component any cores.

        Raises:
            FileNotFoundError: If the file does not exist, or the optional configuration of a key of its `opts=` not in
                brackets does not.
            ValueError: If the file, or an optional configuration, cannot be parsed, if its `opts=` cannot be split
                into keys, if its `import=` is in use, if it has no `[jinja2:suite.rc]` section, if a variable a
                component names is not set in it, but for that of an I/O server written ignored, or if a variable
                does not hold whole numbers.
        """
        variables, ignored = _suite_variables(conf_path)
        # The CPUs are counted too, though they are not part of the layout, so that a suite is refused for a variable
        # it lacks, such as that of an I/O server, rather than read with a layout and no count of its CPUs.
        for component in self.components:
            component.occupied_cpus(variables, str(conf_path), ignored)
        sub_layouts = tuple(
            sub_layout
            for component in self.components
            if (sub_layout := component.read_layout(variables, str(conf_path))) is not None
        )
        if not sub_layouts:
            return None
        # Components sharing the cores each sit on all of them, so the root holds as many as the largest.
        combine = max if self.core_sharing is CoreSharing.SHARED else sum
        return ComponentLayout(
            name=self._root_name,
            n_cores=combine(sub_layout.n_cores for sub_layout in sub_layouts),
            n_ranks=combine(sub_layout.n_ranks for sub_layout in sub_layouts),
            threads_per_rank=None,
            decomposition=None,
            sub_layouts=sub_layouts,
            core_sharing=self.core_sharing,
        )

    def app_opt_conf_keys(self, file: str, suite_conf: Path, text: str | None = None) -> list[str]:
        """Returns the keys of the optional configurations that the task of an app applies.

        The variable that `app_opt_conf_variables` names for the app holds the key as a quoted string. It is returned
        in brackets, since Rose skips the optional configuration of such a key where the app does not have it, as
        ACCESS-AM3 applies that of its UM's resolution only where it exists. Where the suite does not set the
        variable, the task applies none. The optional configurations that the `opts=` of `rose-suite.conf` names are
        read over it, as Rose applies them.

        Args:
            file (str): The app's `rose-app.conf`, as a path in the suite, such as `app/um/rose-app.conf`.
            suite_conf (Path): The suite's `rose-suite.conf`.
            text (str | None): The text of `rose-suite.conf`, where it is other than the file's own, such as the file
                with changes made to it. By default, the file is read.

        Returns:
            list[str]: The key, or none where the configuration names no variable for the app, or where the suite does
                not set it.

        Raises:
            FileNotFoundError: If `rose-suite.conf` does not exist, or the optional configuration of a key of its
                `opts=` not in brackets does not.
            ValueError: If `rose-suite.conf`, or an optional configuration, cannot be parsed, if its `opts=` cannot be
                split into keys, if its `import=` is in use, if it has no `[jinja2:suite.rc]` section in use, or if
                the variable is not a quoted string, which makes the key an expression whose value cannot be told.
        """
        variable = self.app_opt_conf_variables.get(file)
        if variable is None:
            return []
        variables = _suite_variables(suite_conf, text)[0]
        if variable not in variables:
            return []
        try:
            key = _string(variables, variable, str(suite_conf))
        except ValueError as error:
            raise ValueError(
                f"{error} It names the optional configuration that the task of the app of {file} applies, which "
                "therefore cannot be told."
            ) from error
        return [f"({key})"]

    def read_model_years(self, conf_path: Path) -> float | None:
        """Returns the model years one task of the model simulates, from the file the suite's variables are read from.

        That is the length of a cycle, which `run_length_variable` states as an ISO 8601 duration, such as `'P1M'`:
        each cycle runs the model's task once, so each of its logs records one cycle. Years and months are counted as
        model years, and a length in days or shorter units in the calendar `calendar_variable` names, which is refused
        where its years differ in length, as in the gregorian, or where the configuration names no calendar.

        `CylcRoseManager` reads them when an experiment is parsed, from the configuration its run recorded, and keeps
        them in the experiment's attributes, under `access.profiling.run_length.MODEL_YEARS`. The optional
        configurations that the `opts=` of the file names are read over it, as Rose applies them.

        Args:
            conf_path (Path): The suite's `rose-suite.conf`, or the copy of it the run recorded.

        Returns:
            float | None: The model years, or None if this configuration names no `run_length_variable`.

        Raises:
            FileNotFoundError: If the file does not exist, or the optional configuration of a key of its `opts=` not in
                brackets does not.
            ValueError: If the file, or an optional configuration, cannot be parsed, if its `opts=` cannot be split
                into keys, if its `import=` is in use, if it has no `[jinja2:suite.rc]` section, if a variable the
                configuration names is not set in it or is not a quoted string, if the run length is not an ISO 8601
                duration of whole numbers, if the calendar is not one of those above where it is needed, or if the
                length cannot be turned into model years exactly.
        """
        if self.run_length_variable is None:
            return None
        variables = _suite_variables(conf_path)[0]
        source = str(conf_path)
        duration = _string(variables, self.run_length_variable, source)
        parts = _DURATION.fullmatch(duration)
        if parts is None or not any(parts.groupdict().values()):
            raise ValueError(
                f"The variable {self.run_length_variable} of {source} is {duration!r}, which is not an ISO 8601 "
                "duration of whole numbers, such as 'P1M' or 'PT6H'."
            )
        length = {unit: int(value or 0) for unit, value in parts.groupdict().items()}
        seconds = ((length["days"] * 24 + length["hours"]) * 60 + length["minutes"]) * 60 + length["seconds"]
        days_per_year = None
        if seconds and self.calendar_variable is not None:
            calendar = _string(variables, self.calendar_variable, source)
            if calendar not in _CALENDAR_DAYS_PER_YEAR:
                raise ValueError(
                    f"The variable {self.calendar_variable} of {source} names the calendar {calendar!r}, which is not "
                    f"one of {list(_CALENDAR_DAYS_PER_YEAR)}, so a run length in days cannot be turned into model "
                    "years."
                )
            days_per_year = _CALENDAR_DAYS_PER_YEAR[calendar]
        return run_length_years(
            length["years"],
            length["months"],
            seconds,
            days_per_year=days_per_year,
            source=f"The variable {self.run_length_variable} of {source}",
        )

    def occupied_cpus(self, conf_path: Path) -> int:
        """Returns the number of CPUs a suite occupies, from the variables it states them in.

        The manager finds the file, since where it is and how it is written is the runner's business; what its
        variables are called, and so what they mean, is the suite's. Components that divide the cores add up, and
        components that share them occupy as many as the largest of them. The optional configurations that the
        `opts=` of the file names are read over it, as Rose applies them.

        Args:
            conf_path (Path): The suite's `rose-suite.conf`, or the copy of it the run recorded.

        Returns:
            int: The number of CPUs.

        Raises:
            FileNotFoundError: If the file does not exist, or the optional configuration of a key of its `opts=` not in
                brackets does not.
            ValueError: If the file, or an optional configuration, cannot be parsed, if its `opts=` cannot be split
                into keys, if its `import=` is in use, if it has no `[jinja2:suite.rc]` section, if a variable a
                component names is not set in it, but for that of an I/O server written ignored, or if a variable
                does not hold whole numbers.
        """
        variables, ignored = _suite_variables(conf_path)
        counts = [component.occupied_cpus(variables, str(conf_path), ignored) for component in self.components]
        return max(counts) if self.core_sharing is CoreSharing.SHARED else sum(counts)
