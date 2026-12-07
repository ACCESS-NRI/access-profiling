# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""ACCESS-ESM1.5 configurations.

`access-esm1.5-configs` releases two of these, `preindustrial+concentrations` and `historical+concentrations`, with
the same grids, the same components and the same core counts, so the configuration is part of what names an
experiment, as for ACCESS-ESM1.6.

What sets ACCESS-ESM1.5 apart, for profiling, is its sea ice. It runs CICE4, whose grid, blocks and rank count are
compiled into its executable - `cice_access_360x300_12x1_12p.exe` runs on 12 ranks and nothing else - so the search
can choose nothing about it and nothing is written for it: it is a plain component pinned to the rank count its
executable is built for. The UM and MOM5 are the components ACCESS-ESM1.6 runs, on the same grids, and the coupler
is the slot OASIS takes.
"""

from dataclasses import dataclass, replace
from pathlib import Path

from access.config import Domain, FortranNMLParser

from access.profiling.application import LogSpec, log_at
from access.profiling.cice5_parser import CICE5ProfilingParser
from access.profiling.control import GitControlSource
from access.profiling.models.components import MOM5Component, UMComponent
from access.profiling.payu_configuration import (
    PayuSubmodel,
    PlainComponent,
    SubmodelsConfiguration,
    control_name,
    read_calendar_runtime,
    read_submodels,
)
from access.profiling.run_length import run_length_years

ESM15_UM7_NAME: str = UMComponent.name
"""Component name of the atmosphere, UM7."""
ESM15_MOM5_NAME: str = MOM5Component.name
"""Component name of the ocean, MOM5."""
ESM15_CICE4_NAME: str = "CICE4"
"""Component name of the sea ice, CICE4."""

ESM15_N96_ATMOSPHERE: Domain = Domain(shape=(192, 144))
"""The N96 atmosphere grid, which both released ACCESS-ESM1.5 configurations run the UM on."""
ESM15_1DEG_OCEAN: Domain = Domain(shape=(360, 300))
"""The one-degree tripolar ocean grid, which both released ACCESS-ESM1.5 configurations run MOM5 on."""
ESM15_CICE4_RANKS: int = 12
"""The ranks the released CICE4 executable is built for.

`cice_access_360x300_12x1_12p.exe` divides the ocean's grid into 12 blocks of 30 x 300, one per rank, and runs on
no other number of ranks.
"""

# The sea ice's namelist, whose coupling group Payu's ACCESS-ESM1.5 driver reads the calendar from, and the days in a
# year of each calendar it numbers: 0 has no leap years, and 1, the proleptic Gregorian, has years of two lengths.
_INPUT_ICE: str = "ice/input_ice.nml"
_CALTYPE_DAYS_PER_YEAR: dict[int, int | None] = {0: 365, 1: None}


def _coupling(output_dir: Path) -> dict:
    """Returns the `coupling` group of the sea ice's `ice/input_ice.nml`.

    Args:
        output_dir (Path): Directory holding the configuration files.

    Returns:
        dict: The group.

    Raises:
        FileNotFoundError: If the directory has no `ice/input_ice.nml`.
        ValueError: If the namelist has no `coupling` group.
    """
    coupling = FortranNMLParser().load(output_dir / _INPUT_ICE).get("coupling")
    if coupling is None:
        raise ValueError(f"{output_dir / _INPUT_ICE} has no coupling group, which states the run length and calendar.")
    return coupling


ESM15_PREINDUSTRIAL_CORES: dict[str, int] = {ESM15_UM7_NAME: 240, ESM15_MOM5_NAME: 180, ESM15_CICE4_NAME: 12}
"""Cores each component receives in the released pre-industrial configuration, keyed by component name.

These are not used to build any layout, and are provided as the reference a caller writing an allocation strategy
is usually working from. The historical release runs on the same counts. The release was run on 48-core nodes, 9
of them exactly; on the 104-core nodes of Gadi's Sapphire Rapids queue the same counts leave 88 of 520 idle.
"""


@dataclass(frozen=True, kw_only=True)
class ESM15Configuration(SubmodelsConfiguration):
    """One configuration of ACCESS-ESM1.5: which components it runs, and the grid each one runs on.

    Args:
        name (str): Identifies the configuration in the names of the experiments generated for it. The two
            released configurations have the same grids, components and core counts, so this is what keeps
            their experiments apart.
        atmosphere (Domain | None): The UM's grid, or None if the configuration has no atmosphere. The search
            decomposes it over a two-dimensional process grid, which um_env.yaml states.
        ocean (Domain | None): MOM5's grid, or None if the configuration has no ocean. The search decomposes it
            over a two-dimensional process grid, which input.nml states.
        sea_ice (int | None): The number of ranks CICE4's executable is built for, or None if the configuration
            has no sea ice. The search gives CICE4 that many ranks and chooses nothing else about it, and nothing
            is written for it.
        model_type (str): The model type identifier, as Payu defines it: `access`, the name Payu gives ACCESS-ESM1.5.
        model_name (str): The model's name, which names the root of the component tree with `name`.
        experiment_prefix (str): Prefix of the key of every layout of this configuration.

    Raises:
        ValueError: If the name is empty, if the configuration has no component at all, if a grid is not
            two-dimensional, or if the sea ice is built for no ranks.
    """

    name: str
    atmosphere: Domain | None = None
    ocean: Domain | None = None
    sea_ice: int | None = None
    model_type: str = "access"
    model_name: str = "ACCESS-ESM1.5"
    experiment_prefix: str = "esm1p5-layout"

    @property
    def submodels(self) -> tuple[PayuSubmodel, ...]:
        """Returns the submodels the control declares, in its order, each with the component that runs in it.

        The order is the one both ACCESS-ESM1.5 controls declare: atmosphere, ocean, ice, coupler. OASIS takes
        no cores and changes no layout, so it is a slot marked PRESERVE rather than a component, and it is there
        whenever there is something to couple, that is, more than one component.
        """
        submodels = []
        if self.atmosphere is not None:
            submodels.append(PayuSubmodel("atmosphere", "um", UMComponent(self.atmosphere)))
        if self.ocean is not None:
            submodels.append(PayuSubmodel("ocean", "mom", MOM5Component(self.ocean)))
        if self.sea_ice is not None:
            cice4 = PlainComponent(
                name=ESM15_CICE4_NAME,
                token="ice",
                n_ranks=self.sea_ice,
                logs=(LogSpec("CICE4", log_at("ice/ice_diag.d"), CICE5ProfilingParser(), component=ESM15_CICE4_NAME),),
            )
            submodels.append(PayuSubmodel("ice", "cice", cice4))
        if len(submodels) > 1:
            submodels.append(PayuSubmodel("coupler", "oasis"))
        return tuple(submodels)

    def parse_model_years(self, output_dir: Path) -> float:
        """Returns the model years one run simulates, as Payu's ACCESS-ESM1.5 driver works out its length.

        The driver reads the years, months, days and seconds of `calendar: runtime:` in `config.yaml`. Where that
        states none, or an empty one, it reads `runtime`, in seconds, from the `coupling` group of the sea ice's
        `ice/input_ice.nml`. The years and months are counted exactly, but days are refused. The driver adds them to
        the date the run starts on the proleptic Gregorian calendar, and then leaves out each 29 February they span
        where the calendar has no leap years. How many model years a number of days makes therefore depends on the
        dates of the run, whichever the calendar. A length in seconds is added after that, and is counted in the
        calendar that `caltype` states in the `coupling` group: 0 is one without leap years, and 1 the proleptic
        Gregorian, whose years differ in length, so it is refused there.

        Args:
            output_dir (Path): Directory holding the configuration files. Must contain a `config.yaml`.

        Returns:
            float: The model years.

        Raises:
            FileNotFoundError: If the directory has no `config.yaml`, or no `ice/input_ice.nml` where it is read.
            ValueError: If the calendar runtime of `config.yaml` states days, if `ice/input_ice.nml` has no
                `coupling` group, or it states no `runtime` where it is read or no `caltype` of those above where it
                is needed, or if the length cannot be turned into model years exactly.
        """
        runtime = read_calendar_runtime(output_dir)
        coupling = None
        # Payu's driver tests the runtime for truth, so an empty one falls back on the sea ice as a missing one does.
        if runtime:
            source = f"The calendar runtime of {output_dir / 'config.yaml'}"
            if runtime.get("days"):
                raise ValueError(
                    f"{source} states {runtime['days']} days. Payu adds them to the date the run starts on the "
                    "Gregorian calendar, leaving out each 29 February they span where caltype is 0, so how many model "
                    "years they make depends on the dates of the run. State the run length in whole months or years."
                )
            years, months = runtime.get("years", 0), runtime.get("months", 0)
            seconds = runtime.get("seconds", 0)
        else:
            coupling = _coupling(output_dir)
            if coupling.get("runtime") is None:
                raise ValueError(
                    f"{output_dir / 'config.yaml'} states no calendar runtime, and the coupling group of "
                    f"{output_dir / _INPUT_ICE} states no runtime either, so the length of a run cannot be told."
                )
            years, months, seconds = 0, 0, coupling["runtime"]
            source = f"The coupling runtime of {output_dir / _INPUT_ICE}"

        days_per_year = None
        if seconds:
            caltype = (coupling or _coupling(output_dir)).get("caltype")
            if caltype not in _CALTYPE_DAYS_PER_YEAR:
                raise ValueError(
                    f"{output_dir / _INPUT_ICE} states the calendar as caltype {caltype}, which is neither 0, a "
                    "calendar without leap years, nor 1, the proleptic Gregorian, so a run length in days cannot "
                    "be turned into model years."
                )
            days_per_year = _CALTYPE_DAYS_PER_YEAR[caltype]
        return run_length_years(years, months, seconds, days_per_year=days_per_year, source=source)

    @classmethod
    def from_control(cls, directory: Path, name: str | None = None) -> "ESM15Configuration":
        """Returns the configuration a control directory holds, read from its own files.

        The components are the submodels `config.yaml` declares, by their Payu model types: `um` is the
        atmosphere on the N96 grid, `mom` the ocean on the one-degree grid, `cice` the sea ice, on the ranks the
        control gives it, which its executable is built for, and `oasis` the coupler. The grids are the model's,
        since no ACCESS-ESM1.5 configuration runs others.

        Args:
            directory (Path): The control directory, as `clone_control` returns it or as an
                `ExistingDirectoryControlSource` names it.
            name (str | None): The configuration's name. Defaults to the `jobname` of `config.yaml`, unless that
                is the name of the directory, as experiment-generator leaves it in the clone of a generated
                study: such a control has to be given a name.

        Returns:
            ESM15Configuration: The configuration.

        Raises:
            ValueError: If the control is not an ACCESS-ESM1.5 one: no `config.yaml`, a submodel of a type the
                model does not run, a `cice5` sea ice, which is ACCESS-ESM1.6's, more than one `cice` sea ice, or a
                sea ice given no cores. Also if it does not declare the submodels the configuration writes, in their
                order: those of `atmosphere` (`um`), `ocean` (`mom`) and `ice` (`cice`) it runs, and then `coupler`
                (`oasis`) where there are two.
        """
        submodels = read_submodels(directory)
        types = {submodel.model for submodel in submodels}
        if "cice5" in types:
            raise ValueError(
                f"The control at {directory} runs CICE5 (`model: cice5`), which is ACCESS-ESM1.6's sea ice: read it "
                "with ESM16Configuration.from_control."
            )
        unknown = types - {"um", "mom", "cice", "oasis"}
        if unknown:
            raise ValueError(
                f"The control at {directory} declares submodels of types {sorted(unknown)}, which ACCESS-ESM1.5 "
                "does not run."
            )
        sea_ice = None
        ices = [submodel for submodel in submodels if submodel.model == "cice"]
        if len(ices) > 1:
            raise ValueError(
                f"The control at {directory} declares {len(ices)} submodels of type `cice`, "
                f"{[ice.name for ice in ices]}, but ACCESS-ESM1.5 runs one sea ice, CICE4."
            )
        if ices:
            (ice,) = ices
            if not ice.ncpus:
                raise ValueError(
                    f"The control at {directory} states no core count for its sea ice, which is the one thing "
                    "CICE4's executable fixes."
                )
            sea_ice = ice.ncpus
        configuration = cls(
            name=control_name(directory, name),
            atmosphere=ESM15_N96_ATMOSPHERE if "um" in types else None,
            ocean=ESM15_1DEG_OCEAN if "mom" in types else None,
            sea_ice=sea_ice,
        )
        configuration._refuse_other_submodels(directory, submodels)
        return configuration


ESM15_PREINDUSTRIAL: ESM15Configuration = ESM15Configuration(
    name="preindustrial+concentrations",
    atmosphere=ESM15_N96_ATMOSPHERE,
    ocean=ESM15_1DEG_OCEAN,
    sea_ice=ESM15_CICE4_RANKS,
)
"""The pre-industrial configuration, with concentration-driven greenhouse gases.

CICE4 prints its timers as CICE5 does, so its log is read with the CICE5 parser.
"""
ESM15_HISTORICAL: ESM15Configuration = replace(ESM15_PREINDUSTRIAL, name="historical+concentrations")
"""The historical configuration, with concentration-driven greenhouse gases: the same layout under another name."""

ESM15_CONFIGS_REPOSITORY: str = "git@github.com:ACCESS-NRI/access-esm1.5-configs.git"
"""The repository holding the released ACCESS-ESM1.5 configurations."""
ESM15_PREINDUSTRIAL_SOURCE: GitControlSource = GitControlSource(
    repository=ESM15_CONFIGS_REPOSITORY,
    start_point="release-preindustrial+concentrations-2.0",
)
"""The release `ESM15_PREINDUSTRIAL` describes, as a control to profile it against."""
ESM15_HISTORICAL_SOURCE: GitControlSource = GitControlSource(
    repository=ESM15_CONFIGS_REPOSITORY,
    start_point="release-historical+concentrations-2.0",
)
"""The release `ESM15_HISTORICAL` describes, as a control to profile it against."""
