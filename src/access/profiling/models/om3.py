# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""ACCESS-OM3 configurations.

ACCESS-OM3 couples MOM6 and CICE6 through the CMEPS mediator, with the data atmosphere and the data runoff Payu
requires, and optionally WW3. Every configuration released or under development runs MOM6, CICE6 and the data
components; the waves are what the MCW configurations add. All of a configuration's components run on one grid,
the sea ice's, which is what the configuration records.

The components are named after their NUOPC realm prefixes in nuopc.runconfig - `cpl`, `atm`, `ice`, `rof`, `ocn`
and `wav` - and the mediator, the data components and the sea ice sit under a parent named `shared`, the range of
cores they take turns on. Those names are the keys of an allocation strategy.

A configuration is put together from the components of `access.profiling.models.components` and of
`access.profiling.payu_configuration`: CICE6 and MOM6 through their components, and the rest as plain components,
since ESMF decomposes the data components' meshes over whatever ranks they are given and WW3 decomposes its own
spectral grid. The arrangement is NUOPC's rather than Payu's,
so the configuration writes and reads the PE layout itself.
"""

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

from access.config import ComponentLayout, CoreSharing, NUOPCParser, ParallelComponent
from ruamel.yaml.scalarstring import DoubleQuotedScalarString

from access.profiling.application import LogSpec, log_at
from access.profiling.control import GitControlSource
from access.profiling.esmf_parser import ESMFSummaryProfilingParser
from access.profiling.experiment import ConfigurationChoice
from access.profiling.models.cice import CICEPartitioning
from access.profiling.models.components import CICEComponent, MOM6Component
from access.profiling.payu_configuration import PayuComponent, PayuConfiguration, PlainComponent, control_name
from access.profiling.run_length import run_length_years

logger = logging.getLogger(__name__)

# NUOPC realm prefixes, as they appear in the PELAYOUT_attributes block of nuopc.runconfig. They are also the
# component names of the tree below, and so the keys a caller uses in an allocation strategy.
OM3_MEDIATOR_NAME: str = "cpl"
"""Component name of the CMEPS mediator."""
OM3_ATMOSPHERE_NAME: str = "atm"
"""Component name of the data atmosphere."""
OM3_SEA_ICE_NAME: str = "ice"
"""Component name of the sea ice."""
OM3_RUNOFF_NAME: str = "rof"
"""Component name of the data runoff."""
OM3_OCEAN_NAME: str = "ocn"
"""Component name of the ocean, MOM6."""
OM3_WAVE_NAME: str = "wav"
"""Component name of the waves, WW3."""
OM3_SHARED_NAME: str = "shared"
"""Component name of the pool of cores the mediator, the data components and the sea ice take turns on.

It is a component of the tree but not of the model, so its name is not a NUOPC realm.
"""

OM3_CICE6_GHOST_WIDTH: int = 1
"""CICE6's ghost width, the floor on how thin the sea ice's blocks may get."""

OM3_CICE6_BLOCKS_PER_RANK_RANGE: tuple[int, int] = (5, 8)
"""How many blocks each CICE6 rank should hold, land blocks included.

Several per rank is how CICE6 balances its work, and the 25 km release holds about 7.5 of its 30 x 27 blocks on
each of its 275 ranks. Every preset chooses its block size from the rank count to fall in this range, with the
distribution and the processor shape its control states.
"""

OM3_MOM6: MOM6Component = MOM6Component(name=OM3_OCEAN_NAME, token=OM3_OCEAN_NAME)
"""MOM6, as every ACCESS-OM3 configuration runs it: decomposing its own grid, and logging its FMS clocks.

MOM6 works its own decomposition out from the ranks it is given, under AUTO_MASKTABLE, so the search chooses its
cores alone, and a generated layout writes AUTO_MASKTABLE into MOM_input and removes any decomposition the control
pins there.
"""

# The name ESMF gives its summary when ESMF_RUNTIME_PROFILE_OUTPUT is SUMMARY, at the top of the output directory
# Payu archives a run to. That is where the ACCESS-OM3 25 km scaling study of access-model-scaling (commit 2108c21)
# read its ESMF timings from. The log is optional, since a run without those settings writes none.
_ESMF_SUMMARY: LogSpec = LogSpec("ESMF", log_at("ESMF_Profile.summary"), ESMFSummaryProfilingParser(), optional=True)

# What turns that summary on, as config.yaml's env states it. The strings are quoted in the YAML Payu reads, since a
# bare on would be read as a boolean and not passed to ESMF as the word it expects.
_ESMF_PROFILING_ENV: dict = {
    "ESMF_RUNTIME_PROFILE": DoubleQuotedScalarString("on"),
    "ESMF_RUNTIME_PROFILE_OUTPUT": DoubleQuotedScalarString("SUMMARY"),
}

# The values of stop_option in the CLOCK_attributes of nuopc.runconfig that state a length, each with the years, the
# months and the seconds one of it is. The others, such as nsteps or date, state no length this package can tell.
_STOP_OPTIONS: dict[str, tuple[int, int, int]] = {
    **dict.fromkeys(("nyears", "nyear"), (1, 0, 0)),
    **dict.fromkeys(("nmonths", "nmonth"), (0, 1, 0)),
    **dict.fromkeys(("ndays", "nday"), (0, 0, 86400)),
    **dict.fromkeys(("nhours", "nhour"), (0, 0, 3600)),
    **dict.fromkeys(("nminutes", "nminute"), (0, 0, 60)),
    **dict.fromkeys(("nseconds", "nsecond"), (0, 0, 1)),
}

# The days in a year of each calendar CMEPS runs: NO_LEAP has none, and GREGORIAN years of two lengths.
_CALENDAR_DAYS_PER_YEAR: dict[str, int | None] = {"NO_LEAP": 365, "GREGORIAN": None}


@dataclass(frozen=True, kw_only=True)
class OM3Configuration(PayuConfiguration):
    """One configuration of ACCESS-OM3: how its sea ice divides its grid, and whether it runs waves.

    The mediator, the data atmosphere and the data runoff are always there, on the range of cores they share with
    the sea ice, and so is the ocean, on a range of its own. MOM6 works its own decomposition out from the ranks
    it is given, under AUTO_MASKTABLE, so the search chooses its cores alone, and config_changes sets
    AUTO_MASKTABLE in MOM_input and removes any LAYOUT and MASKTABLE a control pins there. Every experiment writes
    the ESMF profiling summary, which `control_changes` turns on in the control. Another arrangement - a
    pinned MOM6 layout or a data sea ice - is a subclass returning the components it wants from `shared` and
    `concurrent`. The search starts every component sharing the range at its first core, since the components
    become leaves with no offset. A layout built by hand may start one at an offset, which `config_changes` writes,
    and `layout_key` adds to that component's part of the key.

    Args:
        name (str): Identifies the configuration in the names of the experiments generated for it.
        sea_ice (CICEPartitioning): How CICE6 divides its grid, which is every component's grid. What the search
            may choose about it follows from the partitioning: the presets choose the block size from the rank
            count, so the search chooses that count alone.
        waves (bool): Whether the configuration runs WW3, as the MCW configurations do. WW3 takes a range of
            cores of its own after the ocean's and decomposes its own spectral grid, so the search chooses its
            cores alone.
        model_type (str): The model type identifier, as Payu defines it.
        model_name (str): The model's name, which names the root of the component tree with `name`.
        experiment_prefix (str): Prefix of the key of every layout of this configuration.

    Raises:
        ValueError: If the name is empty.
    """

    name: str
    sea_ice: CICEPartitioning
    waves: bool = False
    model_type: str = "access-om3"
    model_name: str = "ACCESS-OM3"
    experiment_prefix: str = "om3-layout"

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError(
                "OM3Configuration.name must be non-empty: it is what tells one configuration's experiments "
                "from another's, and ACCESS-OM3's differ in their grids and in which components they run."
            )

    @classmethod
    def from_control(cls, directory: Path, name: str | None = None) -> "OM3Configuration":
        """Returns the configuration a control directory holds, read from its own files.

        The realms come from `nuopc.runconfig`, by the rules Payu's own ACCESS-OM3 driver reads them with: a
        realm whose model starts with `s` is a stub and absent, `d` is a data component, and `cice`, `mom` and
        `ww3` are the models. The sea ice is read from `ice_in` with the block size the control pins; a study
        choosing the blocks from the rank count, as the presets do, replaces it:
        `replace(sea_ice, block_shape=None, blocks_per_rank_range=OM3_CICE6_BLOCKS_PER_RANK_RANGE)`. `MOM_input`
        is not read: a decomposition pinned there is removed from every generated layout by `config_changes`.

        Args:
            directory (Path): The control directory, as `clone_control` returns it or as an
                `ExistingDirectoryControlSource` names it.
            name (str | None): The configuration's name. Defaults to the `jobname` of `config.yaml`, unless that
                is the name of the directory, as experiment-generator leaves it in the clone of a generated
                study: such a control has to be given a name.

        Returns:
            OM3Configuration: The configuration.

        Raises:
            ValueError: If `nuopc.runconfig` or `ice_in` is missing, if the ocean is not MOM6, or if the sea ice
                is not CICE - a stub or a data sea ice is a subclass of this class returning its own components.
        """
        runconfig_path = directory / "nuopc.runconfig"
        if not runconfig_path.is_file():
            raise ValueError(f"The control at {directory} has no nuopc.runconfig, so it is not an ACCESS-OM3 control.")
        models = NUOPCParser().load(runconfig_path).get("ALLCOMP_attributes") or {}
        ice_model, ocn_model, wav_model = (models.get(f"{realm}_model") for realm in ("ICE", "OCN", "WAV"))
        if ice_model != "cice":
            raise ValueError(
                f"The sea ice of the control at {directory} is {ice_model!r}, not CICE: a configuration with a data "
                "or a stub sea ice is a subclass of OM3Configuration returning its own components."
            )
        if ocn_model != "mom":
            raise ValueError(f"The ocean of the control at {directory} is {ocn_model!r}, not MOM6.")
        waves = wav_model is not None and not wav_model.startswith("s")
        sea_ice = CICEPartitioning.from_control(directory, "ice_in")
        return cls(name=control_name(directory, name), sea_ice=sea_ice, waves=waves)

    @property
    def shared(self) -> tuple[PayuComponent, ...]:
        """Returns the components taking turns on the shared range of cores, in NUOPC realm order."""
        return (
            PlainComponent(name=OM3_MEDIATOR_NAME, token=OM3_MEDIATOR_NAME),
            PlainComponent(name=OM3_ATMOSPHERE_NAME, token=OM3_ATMOSPHERE_NAME),
            CICEComponent(
                self.sea_ice,
                name=OM3_SEA_ICE_NAME,
                token=OM3_SEA_ICE_NAME,
                log_name="CICE6",
                log_path="log/ice.log",
                optional=True,
            ),
            PlainComponent(name=OM3_RUNOFF_NAME, token=OM3_RUNOFF_NAME),
        )

    @property
    def concurrent(self) -> tuple[PayuComponent, ...]:
        """Returns the components with a range of their own, in the order those ranges follow the shared one."""
        components: list[PayuComponent] = [OM3_MOM6]
        if self.waves:
            components.append(PlainComponent(name=OM3_WAVE_NAME, token=OM3_WAVE_NAME))
        return tuple(components)

    @property
    def parallel_component(self) -> ParallelComponent:
        """Returns the component tree describing how this configuration is parallelised.

        The mediator, the data components and the sea ice draw on one range of cores and run on it in turn, so
        they are sub-components of a shared parent: the range is as large as the largest of them, not as large
        as their total. The ocean and the waves each take a range of their own, so they are siblings of that
        parent and their cores add to it.

        Only the sea ice can carry a domain, where its partitioning gives the search something to choose. The
        other leaves carry none: ESMF decomposes the data components' meshes over the ranks they are given, and
        MOM6 and WW3 work their own decompositions out, so for none of them is there a process grid to choose or
        to write.

        Returns:
            ParallelComponent: Root of the component tree.
        """
        shared = ParallelComponent(
            name=OM3_SHARED_NAME,
            core_sharing=CoreSharing.SHARED,
            subcomponents=tuple(self._leaf(component) for component in self.shared),
        )
        return self._root([shared, *(self._leaf(component) for component in self.concurrent)])

    @property
    def logs(self) -> tuple[LogSpec, ...]:
        """Returns the profiling logs this configuration writes, every one of them optional.

        Besides its components' logs, ACCESS-OM3 writes the ESMF summary when the run asked for it, through
        ESMF_RUNTIME_PROFILE, and that summary covers the whole model rather than any one component of it, so it
        names no realm and has no cores of its own to be read against.
        """
        return (*self._component_logs(self.shared), *self._component_logs(self.concurrent), _ESMF_SUMMARY)

    @property
    def control_changes(self) -> dict:
        """Returns the changes every experiment makes to the control: the environment that turns the ESMF summary on.

        The ESMF summary is the one log that times the whole model, and a control writes it only where
        `config.yaml` sets ESMF_RUNTIME_PROFILE and ESMF_RUNTIME_PROFILE_OUTPUT in its `env`.
        """
        return {"config.yaml": {"env": dict(_ESMF_PROFILING_ENV)}}

    def _realm_layouts(self, layout: ComponentLayout) -> dict[str, ComponentLayout]:
        """Returns what each realm was given, keyed by realm.

        The shared range is a component of the tree and not of the model, so it is its children that name
        realms; everything else is a realm in its own right.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            dict[str, ComponentLayout]: The layout of each realm this configuration runs.

        Raises:
            ValueError: If the layout is not a layout of this configuration.
        """
        realms: dict[str, ComponentLayout] = {}
        for component in layout.sub_layouts:
            for realm in component.sub_layouts if component.name == OM3_SHARED_NAME else (component,):
                realms[realm.name] = realm
        expected = [component.name for component in (*self.shared, *self.concurrent)]
        if sorted(realms) != sorted(expected):
            raise ValueError(
                f"The layout {layout.name!r} has the components {sorted(realms)}, but {self.model_name} "
                f"configuration {self.name!r} runs {sorted(expected)}."
            )
        return realms

    def _core_ranges(self, layout: ComponentLayout) -> dict[str, tuple[int, int]]:
        """Returns the cores each component occupies, as a (rootpe, ntasks) pair per realm.

        The components sharing a range are given that range's first core plus the offset the layout carries
        for each of them; the ocean and the waves follow the shared range in the order the tree declares them.
        A layout states where a shared component starts but not where a concurrent one does, since that
        follows from the sizes of the ones before it, so the running total here is what places those.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            dict[str, tuple[int, int]]: The first core and the number of cores of each realm.

        Raises:
            ValueError: If the layout is not a layout of this configuration.
        """
        self._realm_layouts(layout)
        ranges: dict[str, tuple[int, int]] = {}
        rootpe = 0
        for component in layout.sub_layouts:
            if component.name == OM3_SHARED_NAME:
                for shared in component.sub_layouts:
                    ranges[shared.name] = (rootpe + shared.core_offset, shared.n_cores)
            else:
                ranges[component.name] = (rootpe, component.n_cores)
            rootpe += component.n_cores
        return ranges

    def layout_key(self, layout: ComponentLayout) -> str:
        """Returns the key identifying a given layout.

        The key records the configuration and then what each component received: its process grid where it
        decomposes one, and its cores otherwise. A grid says both, since its product is the component's rank
        count and so its core count too, every component running one thread per rank. A component sharing the
        range of cores at an offset from its first core, as only a layout built by hand does, has the offset added
        after an `@`, so the key of every layout the search finds is the same as without it. The key is therefore
        distinct for every distinct layout - including two that divide the cores the same way and decompose
        them differently - and the same layout always produces the same key. This is what lets a manager tell
        whether it already has an experiment for a layout before building one.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            str: The key.

        Raises:
            ValueError: If the layout is not a layout of this configuration.
        """
        realms = self._realm_layouts(layout)
        shared = {component.name for component in self.shared}
        components = []
        for realm in sorted(realms):
            decomposition = realms[realm].decomposition
            if decomposition is None:
                component = f"{realm}_{realms[realm].n_cores}"
            else:
                component = f"{realm}_" + "x".join(str(ranks) for ranks in decomposition.grid)
            # config_changes writes the offsets of the shared components alone: the others follow from the sizes before.
            offset = realms[realm].core_offset
            components.append(f"{component}@{offset}" if realm in shared and offset else component)
        return f"{self.experiment_prefix}_{self.name}_{'_'.join(components)}"

    def config_changes(self, layout: ComponentLayout) -> dict:
        """Returns the configuration file changes needed to run this configuration with a given layout.

        Every component's cores go into the PELAYOUT_attributes block of nuopc.runconfig, and each component
        additionally has its own files changed as it says: the sea ice's block size, as its partitioning
        realises its rank count, goes into ice_in.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            dict: Changes to apply, keyed by the path of each configuration file relative to the control
                directory.

        Raises:
            ValueError: If the layout is not a layout of this configuration, or cannot be realised by it.
        """
        pelayout: dict[str, int] = {}
        for realm, (rootpe, ntasks) in self._core_ranges(layout).items():
            pelayout[f"{realm}_ntasks"] = ntasks
            pelayout[f"{realm}_rootpe"] = rootpe
        changes: dict = {
            # The whole budget, including any cores left idle: this is what the job occupies.
            "config.yaml": {"ncpus": layout.n_cores},
            "nuopc.runconfig": {"PELAYOUT_attributes": pelayout},
        }
        realms = self._realm_layouts(layout)
        for component in (*self.shared, *self.concurrent):
            changes.update(component.config_changes(realms[component.name]))
        return changes

    def block_size_choices(
        self,
        layouts: Sequence[ComponentLayout],
        blocks_per_rank_ranges: Mapping[str, tuple[int, int]],
        changes: dict | None = None,
        label: str = "blocks per rank",
    ) -> list[ConfigurationChoice]:
        """Returns the configuration choices of a study of CICE6's block size, on each of a number of layouts.

        This configuration chooses the block size from the rank count of its sea ice, so that each rank holds the
        blocks its partitioning asks for. A study of the block size asks for other ranges of blocks per rank
        instead, and the size a range comes to depends on the ranks of the sea ice, which is why each choice names
        its layout as well as its block size. The block size is stated in the sea ice's namelist group, as
        `config_changes` states this configuration's own, so that the choice's wins.

        Args:
            layouts (Sequence[ComponentLayout]): Layouts of this configuration, for example ones that
                `ProfilingManager.select_layouts` returned.
            blocks_per_rank_ranges (Mapping[str, tuple[int, int]]): The fewest and the most blocks each rank should
                hold, both inclusive, keyed by the label of the choices asking for them.
            changes (dict | None): Further changes every choice makes, such as a walltime, keyed by file as the
                changes of a `ConfigurationChoice` are. None (the default) makes none.
            label (str): Key of the label each choice is given. Defaults to "blocks per rank".

        Returns:
            list[ConfigurationChoice]: One choice for each range and each layout, in that order. A layout on which
                no block size gives the ranks of the sea ice so many blocks is left out of that range, and logged
                at INFO.

        Raises:
            ValueError: If the changes set the namelist group of the sea ice, which every choice states, if a
                range is not one, or if a layout is not a layout of this configuration.
        """
        changes = changes if changes is not None else {}
        path, group = self.sea_ice.namelist_path, self.sea_ice.namelist_group
        if group in changes.get(path, {}):
            raise ValueError(
                f"The changes set the {group} group of {path}, which every choice of a block size states. Make "
                "these changes in the control options instead."
            )

        choices = []
        for key, blocks_per_rank_range in blocks_per_rank_ranges.items():
            sea_ice = replace(self.sea_ice, block_shape=None, blocks_per_rank_range=blocks_per_rank_range)
            for layout in layouts:
                n_ranks = self._realm_layouts(layout)[OM3_SEA_ICE_NAME].n_ranks
                if sea_ice.blocks(n_ranks) is None:
                    logger.info(
                        f"No block size gives each of the {n_ranks} ranks of the sea ice {blocks_per_rank_range[0]} "
                        f"to {blocks_per_rank_range[1]} blocks, so '{key}' has no choice on that layout."
                    )
                    continue
                namelist = {**changes.get(path, {}), group: sea_ice.namelist_changes(n_ranks)}
                choices.append(ConfigurationChoice({**changes, path: namelist}, layout=layout, labels={label: key}))
        return choices

    def parse_layout(self, output_dir: Path) -> ComponentLayout | None:
        """Returns the layout an experiment ran, from the PE layout its NUOPC configuration states.

        This is the inverse of what config_changes writes, and reads the same block: every realm the
        configuration has states the first core it runs on and how many it is given. The shape has to come
        back with it, since cores alone do not say it - the realms taking turns on one range belong under the
        parent that holds that range, and the ones running beside it are its siblings - and which realms those
        are is what the configuration being profiled says.

        What comes back carries no decompositions: the PE layout says how many ranks each realm has, not what
        grid they are arranged in.

        Args:
            output_dir (Path): Directory holding the configuration files. Must contain a nuopc.runconfig.

        Returns:
            ComponentLayout | None: The layout, or None if the configuration does not say.

        Raises:
            ValueError: If the cores the configuration states are not a layout of this component tree - a
                shared range left partly idle, or a gap between two ranges. Better said here than quietly
                plotted.
        """
        runconfig_path = output_dir / "nuopc.runconfig"
        ranges = self._parse_core_ranges(runconfig_path)
        if ranges is None:
            return None

        try:
            return self._layout_from_core_ranges(ranges)
        except ValueError as error:
            raise ValueError(f"The PE layout in {runconfig_path} is not a layout of this model: {error}") from error

    def parse_model_years(self, output_dir: Path) -> float:
        """Returns the model years one run simulates, from the clock its NUOPC configuration states.

        CMEPS stops each run after `stop_n` of `stop_option`, in the `CLOCK_attributes` of `nuopc.runconfig`, and Payu
        reads neither. A length in days, hours, minutes or seconds is counted in the calendar of the same block:
        `NO_LEAP` has no leap years, and `GREGORIAN` years of two lengths, so it is refused there.

        Args:
            output_dir (Path): Directory holding the configuration files. Must contain a nuopc.runconfig.

        Returns:
            float: The model years.

        Raises:
            FileNotFoundError: If the directory has no nuopc.runconfig.
            ValueError: If its `CLOCK_attributes` state a `stop_option` that is not a length, such as `nsteps` or
                `date`, no whole `stop_n`, or a calendar other than those above where it is needed, or if the length
                cannot be turned into model years exactly.
        """
        runconfig_path = output_dir / "nuopc.runconfig"
        clock = NUOPCParser().load(runconfig_path).get("CLOCK_attributes") or {}
        option, stop_n = clock.get("stop_option"), clock.get("stop_n")
        if option not in _STOP_OPTIONS or not isinstance(stop_n, int):
            raise ValueError(
                f"The CLOCK_attributes of {runconfig_path} stop a run after {stop_n} {option}, which is not a length "
                f"this package can tell. It reads a whole stop_n of one of {sorted(_STOP_OPTIONS)}."
            )
        years, months, seconds = (stop_n * per_one for per_one in _STOP_OPTIONS[option])
        days_per_year = None
        if seconds:
            calendar = clock.get("calendar")
            if calendar not in _CALENDAR_DAYS_PER_YEAR:
                raise ValueError(
                    f"The CLOCK_attributes of {runconfig_path} state the calendar {calendar}, which is neither NO_LEAP "
                    "nor GREGORIAN, so a run length in days cannot be turned into model years."
                )
            days_per_year = _CALENDAR_DAYS_PER_YEAR[calendar]
        return run_length_years(
            years, months, seconds, days_per_year=days_per_year, source=f"The CLOCK_attributes of {runconfig_path}"
        )

    def _parse_core_ranges(self, runconfig_path: Path) -> dict[str, tuple[int, int]] | None:
        """Returns the first core and the core count of each realm, as nuopc.runconfig states them.

        Args:
            runconfig_path (Path): Path to the experiment's nuopc.runconfig.

        Returns:
            dict[str, tuple[int, int]] | None: The first core and the number of cores of each realm this
                configuration has, or None if the file does not say.
        """
        if not runconfig_path.is_file():
            logger.debug(f"No NUOPC configuration at {runconfig_path}.")
            return None

        pelayout = NUOPCParser().load(runconfig_path).get("PELAYOUT_attributes")
        if not pelayout:
            logger.debug(f"The NUOPC configuration at {runconfig_path} states no PE layout.")
            return None

        ranges = {}
        for component in (*self.shared, *self.concurrent):
            realm = component.name
            rootpe, ntasks = pelayout.get(f"{realm}_rootpe"), pelayout.get(f"{realm}_ntasks")
            if rootpe is None or ntasks is None:
                logger.debug(f"The PE layout in {runconfig_path} does not say what {realm!r} was given.")
                return None
            ranges[realm] = (rootpe, ntasks)
        return ranges

    def _layout_from_core_ranges(self, ranges: dict[str, tuple[int, int]]) -> ComponentLayout:
        """Returns the layout the given core ranges describe, the inverse of _core_ranges.

        Args:
            ranges (dict[str, tuple[int, int]]): The first core and the number of cores of each realm.

        Returns:
            ComponentLayout: The layout those ranges describe.

        Raises:
            ValueError: If they do not describe a layout of this component tree.
        """
        shared_realms = [component.name for component in self.shared]
        # The realms sharing a range are placed within it, so the range starts where the earliest of them
        # does and reaches as far as the furthest of them reaches.
        shared_start = min(ranges[realm][0] for realm in shared_realms)
        shared_end = max(ranges[realm][0] + ranges[realm][1] for realm in shared_realms)
        shared = ComponentLayout(
            name=OM3_SHARED_NAME,
            n_cores=shared_end - shared_start,
            # A shared parent counts the cores its components occupy between them, and they have to occupy
            # all of them, so this is the size of the range itself.
            n_ranks=shared_end - shared_start,
            threads_per_rank=None,
            decomposition=None,
            sub_layouts=tuple(
                _om3_leaf(realm, ranges[realm][1], core_offset=ranges[realm][0] - shared_start)
                for realm in shared_realms
            ),
            core_sharing=CoreSharing.SHARED,
        )

        # The realms with a range of their own follow it, in the order the tree declares them.
        placed = [(shared_start, shared)]
        for component in self.concurrent:
            placed.append((ranges[component.name][0], _om3_leaf(component.name, ranges[component.name][1])))

        # Each range has to start where the one before it ended, and the first of them at the first core. A range
        # starting earlier shares cores with those before it, and one starting later leaves cores between the ranges
        # that no component accounts for. A tree of components running side by side has no way to express either.
        expected = 0
        for rootpe, sub_layout in placed:
            if rootpe < expected:
                raise ValueError(
                    f"{sub_layout.name!r} starts at core {rootpe}, but the components before it end at {expected}, "
                    f"so it would share cores {rootpe} to {min(rootpe + sub_layout.n_cores, expected) - 1} with them."
                )
            if rootpe != expected:
                raise ValueError(
                    f"{sub_layout.name!r} starts at core {rootpe}, but the components before it end at "
                    f"{expected}, so {rootpe - expected} core(s) belong to nothing."
                )
            expected += sub_layout.n_cores

        sub_layouts = tuple(sub_layout for _, sub_layout in placed)
        return ComponentLayout(
            name=f"{self.model_name} {self.name}",
            n_cores=sum(sub_layout.n_cores for sub_layout in sub_layouts),
            n_ranks=sum(sub_layout.n_ranks for sub_layout in sub_layouts),
            threads_per_rank=None,
            decomposition=None,
            sub_layouts=sub_layouts,
        )


def _om3_leaf(name: str, n_cores: int, core_offset: int = 0) -> ComponentLayout:
    """Returns the layout of one ACCESS-OM3 realm, which runs one thread per rank throughout."""

    return ComponentLayout(
        name=name,
        n_cores=n_cores,
        n_ranks=n_cores,
        threads_per_rank=1,
        decomposition=None,
        core_offset=core_offset,
    )


OM3_25KM_GRID: tuple[int, int] = (1440, 1152)
"""The 25 km tripolar grid, as nx_global and ny_global, which every component of the MC_25km configurations runs on."""
OM3_100KM_GRID: tuple[int, int] = (360, 324)
"""The 100 km tripolar grid of the MC_100km and MCW_100km configurations."""
OM3_8KM_GRID: tuple[int, int] = (4320, 3360)
"""The 8 km tripolar grid of the MC_8km configuration."""
OM3_PANAN4KM_GRID: tuple[int, int] = (4320, 1442)
"""The 4 km pan-Antarctic regional grid of the MC_panan4km configurations."""

OM3_25KM_CICE6: CICEPartitioning = CICEPartitioning(
    grid=OM3_25KM_GRID,
    distribution_type="roundrobin",
    processor_shape="square-ice",
    blocks_per_rank_range=OM3_CICE6_BLOCKS_PER_RANK_RANGE,
    nghost=OM3_CICE6_GHOST_WIDTH,
    grid_is_runtime=True,
)
"""CICE6 as the 25 km releases configure it: square-ice blocks distributed roundrobin.

Neither forms a process grid - roundrobin maps blocks to ranks without one, and square-ice is not a shape a
one-dimensional domain could express anyway - so the search chooses how many ranks the sea ice gets and nothing
else. The block size follows from that rank count, so that each rank keeps holding several blocks as the count
changes, and is written into ice_in with max_blocks left for CICE6 to work out. The grid is a namelist entry of
CICE6's, as of every ACCESS-OM3 partitioning, so it is written out with them.
"""

OM3_MC_25KM: OM3Configuration = OM3Configuration(name="MC-25km", sea_ice=OM3_25KM_CICE6)
"""ACCESS-OM3 with MOM6 and CICE6 at 25 km, every component on the same tripolar grid.

Every ACCESS-OM3 configuration released so far is this one, but for the beta release of `MCW_100km_era_iaf` at
100 km. The releases of this one differ in their forcing, their biogeochemistry and the core counts they were run
with, none of which changes how the model is parallelised.

Note what the mask table costs this configuration. Its controls, `OM3_MC_25KM_JRA_RYF_SOURCE` and the other 25 km
releases, pin MOM6's decomposition in
MOM_input with an explicit LAYOUT of 72 x 48 and a MASKTABLE naming a file of 1027 masked blocks, and ocn_ntasks is
the layout's ranks less the masked ones: 2429. This configuration leaves the ocean's decomposition to MOM6, so every
generated layout removes LAYOUT, IO_LAYOUT and MASKTABLE and sets AUTO_MASKTABLE, and the released core counts are
the budget the release occupied rather than a layout to reproduce.
"""
OM3_MC_25KM_CORES: dict[str, int] = {
    OM3_MEDIATOR_NAME: 275,
    OM3_ATMOSPHERE_NAME: 275,
    OM3_SEA_ICE_NAME: 275,
    OM3_RUNOFF_NAME: 275,
    OM3_OCEAN_NAME: 2429,
}
"""Cores each component receives in release-MC_25km_jra_ryf-2.0-beta, keyed by component name.

These build no layout, and are provided as the reference a caller writing an allocation strategy is usually
working from.
"""

OM3_100KM_CICE6: CICEPartitioning = CICEPartitioning(
    grid=OM3_100KM_GRID,
    blocks_per_rank_range=OM3_CICE6_BLOCKS_PER_RANK_RANGE,
    nghost=OM3_CICE6_GHOST_WIDTH,
    grid_is_runtime=True,
)
"""CICE6 as dev-MC_100km_jra_ryf configures it: blocks distributed cartesian with one block row.

The scheme forms a process grid, so the block size chosen from the rank count is one whose blocks split evenly
over it.
"""
OM3_MC_100KM: OM3Configuration = OM3Configuration(name="MC-100km", sea_ice=OM3_100KM_CICE6)
"""ACCESS-OM3 with MOM6 and CICE6 at 100 km: the dev-MC_100km_jra_* configurations, as of November 2026.

They differ in their forcing and their biogeochemistry, none of which changes how the model is parallelised.
MOM_input sets AUTO_MASKTABLE, so a generated ocean core count runs as it is.
"""
OM3_MC_100KM_CORES: dict[str, int] = {
    OM3_MEDIATOR_NAME: 24,
    OM3_ATMOSPHERE_NAME: 24,
    OM3_SEA_ICE_NAME: 24,
    OM3_RUNOFF_NAME: 24,
    OM3_OCEAN_NAME: 288,
}
"""Cores each component receives in dev-MC_100km_jra_ryf, keyed by component name: 3 nodes of 104 cores."""

OM3_MCW_100KM_CICE6: CICEPartitioning = CICEPartitioning(
    grid=OM3_100KM_GRID,
    distribution_type="roundrobin",
    blocks_per_rank_range=OM3_CICE6_BLOCKS_PER_RANK_RANGE,
    nghost=OM3_CICE6_GHOST_WIDTH,
    grid_is_runtime=True,
)
"""CICE6 as dev-MCW_100km_era_iaf configures it: blocks distributed roundrobin, in one block row."""
OM3_MCW_100KM: OM3Configuration = OM3Configuration(name="MCW-100km", sea_ice=OM3_MCW_100KM_CICE6, waves=True)
"""ACCESS-OM3 with MOM6, CICE6 and WW3 at 100 km: the dev-MCW_100km_era_iaf configuration, as of November 2026.

MOM_input sets AUTO_MASKTABLE, so a generated ocean core count runs as it is. The configuration has since been
released as `release-MCW_100km_era_iaf-1.0-beta`, the start point of `OM3_MCW_100KM_ERA_IAF_SOURCE`, which this
preset has not been checked against.
"""
OM3_MCW_100KM_CORES: dict[str, int] = {
    OM3_MEDIATOR_NAME: 56,
    OM3_ATMOSPHERE_NAME: 56,
    OM3_SEA_ICE_NAME: 56,
    OM3_RUNOFF_NAME: 56,
    OM3_OCEAN_NAME: 96,
    OM3_WAVE_NAME: 56,
}
"""Cores each component receives in dev-MCW_100km_era_iaf, keyed by component name: 2 nodes of 104 cores."""

OM3_8KM_CICE6: CICEPartitioning = CICEPartitioning(
    grid=OM3_8KM_GRID,
    distribution_type="roundrobin",
    processor_shape="square-ice",
    blocks_per_rank_range=OM3_CICE6_BLOCKS_PER_RANK_RANGE,
    nghost=OM3_CICE6_GHOST_WIDTH,
    grid_is_runtime=True,
)
"""CICE6 as dev-MC_8km_jra_ryf configures it: square-ice blocks distributed roundrobin, as at 25 km."""
OM3_MC_8KM: OM3Configuration = OM3Configuration(name="MC-8km", sea_ice=OM3_8KM_CICE6)
"""ACCESS-OM3 with MOM6 and CICE6 at 8 km: the dev-MC_8km_jra_ryf configuration, as of November 2026.

Its control pins a LAYOUT of 108 x 96 and a MASKTABLE in MOM_input, which a generated layout removes as for
`OM3_MC_25KM`. Choosing the sea ice's block size on this grid is slow: every candidate block size of a 4320 x 3360
grid is weighed for each rank count the search visits.
"""
OM3_MC_8KM_CORES: dict[str, int] = {
    OM3_MEDIATOR_NAME: 1749,
    OM3_ATMOSPHERE_NAME: 1749,
    OM3_SEA_ICE_NAME: 1749,
    OM3_RUNOFF_NAME: 1749,
    OM3_OCEAN_NAME: 6675,
}
"""Cores each component receives in dev-MC_8km_jra_ryf, keyed by component name: 81 nodes of 104 cores."""

OM3_PANAN4KM_CICE6: CICEPartitioning = CICEPartitioning(
    grid=OM3_PANAN4KM_GRID,
    distribution_type="sectrobin",
    processor_shape="square-ice",
    blocks_per_rank_range=OM3_CICE6_BLOCKS_PER_RANK_RANGE,
    nghost=OM3_CICE6_GHOST_WIDTH,
    grid_is_runtime=True,
)
"""CICE6 as the dev-MC_panan4km_jra_ryf configurations configure it: square-ice blocks distributed sectrobin."""
OM3_MC_PANAN4KM: OM3Configuration = OM3Configuration(name="MC-panan4km", sea_ice=OM3_PANAN4KM_CICE6)
"""The regional pan-Antarctic ACCESS-OM3 at 4 km: the dev-MC_panan4km_jra_ryf configuration, as of November 2026.

Its control pins a LAYOUT of 70 x 35 and a MASKTABLE in MOM_input, which a generated layout removes as for
`OM3_MC_25KM`.
"""
OM3_MC_PANAN4KM_CORES: dict[str, int] = {
    OM3_MEDIATOR_NAME: 256,
    OM3_ATMOSPHERE_NAME: 256,
    OM3_SEA_ICE_NAME: 256,
    OM3_RUNOFF_NAME: 256,
    OM3_OCEAN_NAME: 1408,
}
"""Cores each component receives in dev-MC_panan4km_jra_ryf, keyed by component name: 16 nodes of 104 cores."""
OM3_MC_PANAN4KM_ISF: OM3Configuration = replace(OM3_MC_PANAN4KM, name="MC-panan4km-isf")
"""The pan-Antarctic ACCESS-OM3 at 4 km with ice shelves: archive-MC_panan4km_jra_ryf+isf, its last state.

The same grid and sea ice scheme as `OM3_MC_PANAN4KM`, so the same configuration under another name; its control
pins a LAYOUT of 84 x 49 and a MASKTABLE in MOM_input, which a generated layout removes as for `OM3_MC_25KM`.
"""
OM3_MC_PANAN4KM_ISF_CORES: dict[str, int] = {
    OM3_MEDIATOR_NAME: 364,
    OM3_ATMOSPHERE_NAME: 364,
    OM3_SEA_ICE_NAME: 364,
    OM3_RUNOFF_NAME: 364,
    OM3_OCEAN_NAME: 2626,
}
"""Cores each component receives in archive-MC_panan4km_jra_ryf+isf, keyed by component name.

Its control asks for 2990 cores, which is not a whole number of 104-core nodes.
"""

OM3_CONFIGS_REPOSITORY: str = "git@github.com:ACCESS-NRI/access-om3-configs.git"
"""The repository holding the released ACCESS-OM3 configurations."""
OM3_MC_25KM_JRA_RYF_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="release-MC_25km_jra_ryf-2.0-beta",
)
"""The latest release of `MC_25km_jra_ryf`, which `OM3_MC_25KM` describes."""
OM3_MC_25KM_JRA_IAF_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="release-MC_25km_jra_iaf-2.0-beta",
)
"""The latest release of `MC_25km_jra_iaf`, which `OM3_MC_25KM` describes."""
OM3_MC_25KM_JRA_RYF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="release-MC_25km_jra_ryf+wombatlite-1.0-beta",
)
"""The latest release of `MC_25km_jra_ryf+wombatlite`, which `OM3_MC_25KM` describes."""
OM3_MC_25KM_JRA_IAF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="release-MC_25km_jra_iaf+wombatlite-1.0-beta",
)
"""The latest release of `MC_25km_jra_iaf+wombatlite`, which `OM3_MC_25KM` describes."""
OM3_MC_100KM_JRA_RYF_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="dev-MC_100km_jra_ryf",
)
"""The development branch of `MC_100km_jra_ryf`, which has no release yet, which `OM3_MC_100KM` describes."""
OM3_MC_100KM_JRA_IAF_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="dev-MC_100km_jra_iaf",
)
"""The development branch of `MC_100km_jra_iaf`, which has no release yet, which `OM3_MC_100KM` describes."""
OM3_MC_100KM_JRA_RYF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="dev-MC_100km_jra_ryf+wombatlite",
)
"""The development branch of `MC_100km_jra_ryf+wombatlite`, which has no release yet, which `OM3_MC_100KM` describes."""
OM3_MC_100KM_JRA_IAF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="dev-MC_100km_jra_iaf+wombatlite",
)
"""The development branch of `MC_100km_jra_iaf+wombatlite`, which has no release yet, which `OM3_MC_100KM` describes."""
OM3_MCW_100KM_ERA_IAF_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="release-MCW_100km_era_iaf-1.0-beta",
)
"""The latest release of `MCW_100km_era_iaf`, a beta, whose configuration `OM3_MCW_100KM` describes.

`OM3_MCW_100KM` was read from the configuration's development branch as of November 2026, and has not been checked
against this release.
"""
OM3_MC_8KM_JRA_RYF_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="dev-MC_8km_jra_ryf",
)
"""The development branch of `MC_8km_jra_ryf`, which has no release yet, which `OM3_MC_8KM` describes."""
OM3_MC_PANAN4KM_JRA_RYF_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="dev-MC_panan4km_jra_ryf",
)
"""The development branch of `MC_panan4km_jra_ryf`, which has no release yet, which `OM3_MC_PANAN4KM` describes."""
OM3_MC_PANAN4KM_JRA_RYF_ISF_SOURCE: GitControlSource = GitControlSource(
    repository=OM3_CONFIGS_REPOSITORY,
    start_point="archive-MC_panan4km_jra_ryf+isf",
)
"""The archive tag of `MC_panan4km_jra_ryf+isf`, which holds the configuration's last state now that its development
branch is gone, which `OM3_MC_PANAN4KM_ISF` describes.
"""
