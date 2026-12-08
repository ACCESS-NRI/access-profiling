# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""The UM-based ACCESS suites driven by Cylc and Rose: ACCESS-AM3, ACCESS-rAM3 and ACCESS-CM3.

What tells them apart, for profiling purposes, is the components they run and the variables of their
`rose-suite.conf` that state the parallelism of each. ACCESS-AM3 runs one UM, whose process grid it states as two
variables, with an I/O server and OpenMP threads besides. ACCESS-rAM3 runs two nests of the UM as jobs of their own,
each stating its process grid as one comma-separated pair. ACCESS-CM3 runs the UM beside an ocean and a sea ice it
couples through NUOPC, each given its ranks by a variable. All read their task logs with the same two UM parsers.
None of that is code, so no suite has any.
"""

import re
from pathlib import Path

from access.config import CoreSharing, Domain

from access.profiling.control import GitControlSource
from access.profiling.models.components import UM_CONSTRAINTS
from access.profiling.rose_configuration import (
    SUITE_CONF,
    SUITE_VARIABLES,
    RoseProcessGrid,
    RoseRanks,
    RoseSuiteConfiguration,
    opt_conf_paths,
    read_section,
    refuse_import,
)
from access.profiling.um_parser import UMProfilingParser, UMTotalRuntimeParser

UM_SUITE_PARSERS: dict = {
    "UM_regions": UMProfilingParser(),
    "UM_total": UMTotalRuntimeParser(),
}
"""The parsers the UM suites read their task logs with, keyed by name.

The UM writes one profiling log per task, read twice: once for its regions and once for its total run time.
"""

# Where an ACCESS-AM3 suite states the UM's grid, relative to the suite directory, and the section and the settings
# that state it there: the namelist the UM itself reads its sizes from. The optional configurations Rose applies over
# the UM app change them: those its `opts=` names, then that of the suite's resolution, which the variable of
# rose-suite.conf names, where the suite has one.
_UM_APP_CONF: str = "app/um/rose-app.conf"
_UM_RESOLUTION_VARIABLE: str = "EXPT_HORIZ_ATM"
_UM_SIZES: str = "namelist:nlsizes"
_UM_GRID_SETTINGS: tuple[str, str] = ("global_row_length", "global_rows")


def _am3(name: str, grid: Domain) -> RoseSuiteConfiguration:
    """Returns the ACCESS-AM3 configuration of a resolution: one UM, over the given grid.

    Args:
        name (str): The configuration's name.
        grid (Domain): The UM's grid, longitudes first.

    Returns:
        RoseSuiteConfiguration: The configuration.
    """
    return RoseSuiteConfiguration(
        name=name,
        model_name="ACCESS-AM3",
        components=(
            RoseProcessGrid(
                name="UM",
                token="atm",
                variables=("MAIN_ATM_PROCX", "MAIN_ATM_PROCY"),
                grid=grid,
                threads_variable="MAIN_OMPTHR_ATM",
                io_server_variable="MAIN_IOS_NPROC",
                local_constraints=UM_CONSTRAINTS,
            ),
        ),
        parsers=UM_SUITE_PARSERS,
        experiment_prefix="am3-layout",
        walltime_variable="MAIN_CLOCK",
        run_length_variable="EXPT_RESUB",
        calendar_variable="EXPT_CALENDAR",
        app_opt_conf_variables={_UM_APP_CONF: _UM_RESOLUTION_VARIABLE},
    )


AM3_N96E: RoseSuiteConfiguration = _am3("n96e", Domain((192, 144)))
"""ACCESS-AM3 at N96e: the UM on a grid of 192 longitudes by 144 latitudes.

Its `rose-suite.conf` names the two extents of the UM's process grid separately, adds the I/O server's ranks to their
product, and multiplies the result by the OpenMP threads each rank runs. This is the arithmetic of the pbs_cpus macro
in site/nci_gadi.rc: `cpus(x, y, i, nt) = (x*y + i)*nt`. The walltime of the UM's job is `MAIN_CLOCK`. Each cycle
runs the UM's task once over `EXPT_RESUB`, such as `'P1M'`, in the calendar `EXPT_CALENDAR` names, which is how many
model years each of its logs records. The UM's task applies the optional configuration of the resolution that
`EXPT_HORIZ_ATM` names over `app/um/rose-app.conf`, where the suite has it, so generation checks the changes to that
file against it too.
"""

AM3_CONFIGS_REPOSITORY: str = "git@github.com:ACCESS-NRI/ACCESS-AM3-configs.git"
"""The repository holding the released ACCESS-AM3 configurations."""
AM3_N96E_SOURCE: GitControlSource = GitControlSource(
    repository=AM3_CONFIGS_REPOSITORY,
    start_point="release-n96e-3.0",
)
"""The release `AM3_N96E` describes, as a control to profile it against.

Cylc takes its control the same way Payu does - ACCESS-AM3's configurations are a git repository whose releases
are tags - but nothing here clones it: the suite is expected in the working directory already, under `config`, where
generating a study copies it from, so this records what a study was run against rather than fetching it.
"""

AM3_N512E: RoseSuiteConfiguration = _am3("n512e", Domain((1024, 768)))
"""ACCESS-AM3 at N512e: the UM on a grid of 1024 longitudes by 768 latitudes, its parallelism stated in the same
variables as N96e.
"""
AM3_N512E_SOURCE: GitControlSource = GitControlSource(
    repository=AM3_CONFIGS_REPOSITORY,
    start_point="release-n512e-1.0",
)
"""The release `AM3_N512E` describes, as a control to profile it against."""


def am3_from_control(directory: Path, name: str | None = None) -> RoseSuiteConfiguration:
    """Returns the ACCESS-AM3 configuration a suite already checked out describes, read from its own files.

    The UM's grid is read from the sizes the UM itself reads, `global_row_length` and `global_rows` in the
    `[namelist:nlsizes]` section of `app/um/rose-app.conf`, as the optional configurations Rose applies over it change
    them. The suite names its resolution in the variable `EXPT_HORIZ_ATM` of its `rose-suite.conf`, and has the UM's
    task apply `app/um/opt/rose-app-<resolution>.conf` where that file exists. This is where the N512e release states
    its grid, its `rose-app.conf` stating N96e's. Before it, Rose applies those that the `opts=` of `rose-app.conf`
    names, and `EXPT_HORIZ_ATM` is read from `rose-suite.conf` with those that its own `opts=` names. The files are read
    as Rose applies them, one over another, so a section or a size that an optional configuration ignores is ignored,
    even where a file read before it uses it. A suite where either file imports other configurations with `import=` is
    refused, since Rose reads their settings too, such as a resolution that `rose-suite.conf` itself does not state.
    The suite applies the optional configurations other variables name too, but neither release states the grid in
    them. Everything else is what every ACCESS-AM3 suite states, so the suites of the two releases give back
    `AM3_N96E` and `AM3_N512E`.

    Args:
        directory (Path): The suite directory, as `rosie checkout` or `git clone` left it.
        name (str | None): The configuration's name. None (the default) names it after the resolution, `n<N>e` for
            a grid of 2N longitudes, as the presets are named.

    Returns:
        RoseSuiteConfiguration: The configuration.

    Raises:
        FileNotFoundError: If the suite has no `app/um/rose-app.conf` or no `rose-suite.conf`, or if the optional
            configuration of a key that the `opts=` of either names, not in brackets, does not exist.
        ValueError: If either file, or an optional configuration over it, cannot be parsed, if the `import=` of
            either file is in use, if its `opts=` cannot be split into keys, if `app/um/rose-app.conf`, with the
            optional configurations over it, has no `[namelist:nlsizes]` section in use, if `rose-suite.conf` has no
            `[jinja2:suite.rc]` section in use or states `EXPT_HORIZ_ATM` as anything but a quoted string, or if the
            sizes are not two positive whole numbers.
    """
    conf_path = directory / _UM_APP_CONF
    keys = []
    suite_conf = directory / SUITE_CONF
    suite_opt_paths = opt_conf_paths(suite_conf)
    refuse_import(suite_conf, suite_opt_paths)
    resolution = read_section(suite_conf, SUITE_VARIABLES, suite_opt_paths).get(_UM_RESOLUTION_VARIABLE)
    if resolution is not None:
        # A Jinja2 string: anything else is an expression, whose value, and so the file it selects, cannot be told.
        # Its quote may not occur inside it, or `'n512e' if HIRES else 'n96e'` would read as a string.
        quoted = re.fullmatch(r"""(['"])((?:(?!\1).)+)\1""", resolution)
        if quoted is None:
            raise ValueError(
                f"{suite_conf} states {_UM_RESOLUTION_VARIABLE} as {resolution}, which is not a quoted string, so the "
                "optional configuration of the UM it selects, which may state the UM's grid, cannot be told."
            )
        # Rose skips an optional configuration the suite does not have, as it skips that of a key in brackets.
        keys = [f"({quoted.group(2)})"]
    opt_paths = opt_conf_paths(conf_path, keys)
    refuse_import(conf_path, opt_paths)
    sizes = read_section(conf_path, _UM_SIZES, opt_paths)
    source = f"{conf_path} with {', '.join(map(str, opt_paths))}" if opt_paths else str(conf_path)
    missing = [setting for setting in _UM_GRID_SETTINGS if setting not in sizes]
    if missing:
        raise ValueError(f"[{_UM_SIZES}] of {source} states no {missing}, so the UM's grid cannot be read from it.")
    try:
        grid = Domain(tuple(int(sizes[setting]) for setting in _UM_GRID_SETTINGS))
    except ValueError as error:
        stated = {setting: sizes[setting] for setting in _UM_GRID_SETTINGS}
        raise ValueError(
            f"[{_UM_SIZES}] of {source} states the UM's grid as {stated}, which are not two positive whole numbers."
        ) from error
    return _am3(name if name is not None else f"n{grid.shape[0] // 2}e", grid)


RAM3: RoseSuiteConfiguration = RoseSuiteConfiguration(
    name="ram3",
    model_name="ACCESS-rAM3",
    components=tuple(
        RoseProcessGrid(
            name=f"UM {nest}",
            token=nest,
            variables=(f"rg01_{nest}_m01_nproc",),
            grid=Domain((450, 450)),
            local_constraints=UM_CONSTRAINTS,
        )
        for nest in ("rs01", "rs02")
    ),
    parsers=UM_SUITE_PARSERS,
    core_sharing=CoreSharing.SHARED,
    experiment_prefix="ram3-layout",
)
"""ACCESS-rAM3's Regional Nesting Suite: two nests of the UM, each on a grid of 450 by 450 points.

Each nest states both extents of its process grid in one comma-separated variable, `rg01_rs01_m01_nproc` and
`rg01_rs02_m01_nproc`, and runs one thread per rank with no I/O server. The nests run as tasks of their own, each a
job of its own, so they share the cores rather than divide them: the suite occupies as many as the larger nest. Its
suites are checked out by hand - `rosie checkout` after `mosrs-auth`, or `git clone` now that the configurations are
moving to git - so a study supplies its own control rather than taking one from here. It states the walltime of its
jobs in `site/nci-gadi/suite-adds.rc` rather than in a variable, so it names no `walltime_variable`. It names no
`run_length_variable` either, so its model years are not read: a study that knows the variable stating the length of
its cycles names it with `dataclasses.replace`.
"""


CM3_O25KM: RoseSuiteConfiguration = RoseSuiteConfiguration(
    name="O25km",
    model_name="ACCESS-CM3",
    components=(
        RoseProcessGrid(
            name="UM", token="atm", variables=("ATM_NPROCX", "ATM_NPROCY"), io_server_variable="FLUME_IOS_NPROC"
        ),
        RoseRanks(name="MOM6", token="ocn", variable="OCN_NPROC"),
        RoseRanks(name="CICE6", token="ice", variable="ICE_NPROC"),
    ),
    parsers=UM_SUITE_PARSERS,
    experiment_prefix="cm3-layout",
)
"""ACCESS-CM3 with its ocean at 25 km: the UM coupled to MOM6 and CICE6 through NUOPC, as a Cylc suite.

Its `suite.rc` asks PBS for `ATM_NPROCX * ATM_NPROCY + OCN_NPROC + ICE_NPROC + FLUME_IOS_NPROC` cores, with one
thread per rank, so the UM's process grid, the ocean's ranks and the sea ice's ranks are its three components, and
the I/O server's ranks are added to the UM's. Its layouts are read but not searched for, since the grid the UM
decomposes is not stated here. The UM's timers are read from the `atmos` task's `job.out`, with `ltimer` on, as for
ACCESS-AM3; the logs the ocean and the sea ice write are not read by the Cylc manager. The older `cm3_O100km` branch
states the ocean's cores as `OCN_NPROCX` and `OCN_NPROCY` instead, and is not described here. It names no
`run_length_variable`, so its model years are not read, as for ACCESS-rAM3.
"""

CM3_CONFIGS_REPOSITORY: str = "git@github.com:ACCESS-NRI/access-cm3-configs.git"
"""The repository holding the ACCESS-CM3 configurations, one per branch, which is restricted like ACCESS-AM3's."""
CM3_O25KM_SOURCE: GitControlSource = GitControlSource(
    repository=CM3_CONFIGS_REPOSITORY,
    start_point="cm3_O25km",
)
"""The standard branch `CM3_O25KM` describes, as a control to profile it against; ACCESS-CM3 has no release yet."""
