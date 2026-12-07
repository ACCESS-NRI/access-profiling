# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""ACCESS-OM2 configurations.

`access-om2-configs` releases eighteen of these: three resolutions, `1deg`, `025deg` and `01deg`, each forced by
JRA55 as a repeat year or interannually, and each in three forms: without biogeochemistry, with WOMBAT (`_bgc`), or
with WOMBATlite (`+wombatlite`). The forcing and the biogeochemistry change the core counts a release runs with, and
not how the model is parallelised, so there is one configuration per resolution, and its name is what keeps the
experiments of one release apart from another's.

ACCESS-OM2 couples MOM5 and CICE5 through OASIS3-MCT, built into both as libaccessom2, with YATM, the data
atmosphere, which is serial. The submodels are the three of them, in the order atmosphere, ocean, ice, and there
is no coupler submodel. MOM5 runs on a masked layout: the releases pin a process grid in `ocean/input.nml` and list
a mask table of the land-only ranks among the ocean's inputs, so the ocean's cores are the grid's product less the
masked ranks. The search writes an unmasked process grid, so a study takes the mask table out of the inputs, or
sets the `mask` option of the ocean submodel with a reference table for every layout, before a generated ocean core
count runs. CICE5 is the runtime-grid build of `access-om2/2026.08.002` and later, `cice_auscom.exe`, which reads
its grid and its blocks from `ice/cice_in.nml`; the `-4.1` and `_bgc` releases run executables compiled for their
layout, and a study of one of them loads that module through `control_options`.

No setting in the control of such a release states the grid its CICE5 is compiled for, which only the name of the
executable and the paths of the inputs hint at, so a configuration read from one states none. The logs and the
layouts of its runs are read all the same, since neither depends on the grid, but no layout of it is searched for or
written.
"""

from dataclasses import dataclass
from pathlib import Path

from access.config import ComponentLayout, Domain, FortranNMLParser, ParallelComponent

from access.profiling.control import GitControlSource
from access.profiling.models.cice import CICEPartitioning
from access.profiling.models.components import CICEComponent, MOM5Component
from access.profiling.payu_configuration import (
    PayuSubmodel,
    PlainComponent,
    SubmodelsConfiguration,
    control_name,
    read_submodels,
)
from access.profiling.run_length import run_length_years

OM2_YATM_NAME: str = "YATM"
"""Component name of the data atmosphere, YATM."""
OM2_MOM5_NAME: str = MOM5Component.name
"""Component name of the ocean, MOM5."""
OM2_CICE5_NAME: str = CICEComponent.name
"""Component name of the sea ice, CICE5."""

OM2_1DEG_GRID: Domain = Domain(shape=(360, 300))
"""The one-degree tripolar grid, which the ocean and the sea ice of the 1deg configurations run on."""
OM2_025DEG_GRID: Domain = Domain(shape=(1440, 1080))
"""The quarter-degree tripolar grid of the 025deg configurations."""
OM2_01DEG_GRID: Domain = Domain(shape=(3600, 2700))
"""The tenth-degree tripolar grid of the 01deg configurations."""

OM2_1DEG_CICE5: CICEPartitioning = CICEPartitioning(
    grid=(360, 300),
    block_shape=(15, 300),
    writes_nprocs=True,
    grid_is_runtime=True,
    namelist_path="ice/cice_in.nml",
)
"""How the 1deg configurations' CICE5 divides its grid: 24 blocks of 15 x 300, distributed cartesian in one row.

The block size is the control's, so the search chooses how the 24 block columns are shared out, and a rank count
has to divide 24. The runtime-grid build reads the grid, the blocks and nprocs from the namelist.
"""
OM2_025DEG_CICE5: CICEPartitioning = CICEPartitioning(
    grid=(1440, 1080),
    distribution_type="roundrobin",
    processor_shape="square-ice",
    block_shape=(30, 27),
    writes_nprocs=True,
    grid_is_runtime=True,
    namelist_path="ice/cice_in.nml",
)
"""How the 025deg configurations' CICE5 divides its grid: 30 x 27 blocks distributed roundrobin.

Roundrobin forms no process grid, so the search chooses the rank count and nothing else, up to the 1920 blocks
there are, and max_blocks is left for CICE5 to work out.
"""
OM2_01DEG_CICE5: CICEPartitioning = CICEPartitioning(
    grid=(3600, 2700),
    distribution_type="sectrobin",
    processor_shape="square-ice",
    block_shape=(40, 30),
    writes_nprocs=True,
    grid_is_runtime=True,
    namelist_path="ice/cice_in.nml",
)
"""How the 01deg configurations' CICE5 divides its grid: 40 x 30 blocks distributed sectrobin.

Sectrobin forms no process grid either, so the search chooses the rank count and nothing else, up to the 8100
blocks there are.
"""


@dataclass(frozen=True, kw_only=True)
class OM2Configuration(SubmodelsConfiguration):
    """One configuration of ACCESS-OM2: the grid its ocean and its sea ice run on, and how the sea ice divides it.

    A configuration without the ocean's grid or the sea ice's partitioning is read but neither searched for nor
    written, as one read from a control whose CICE5 is compiled for its grid is: see the module docstring.

    Args:
        name (str): Identifies the configuration in the names of the experiments generated for it.
        ocean (Domain | None): MOM5's grid, or None where it is not known. The search decomposes it over a
            two-dimensional process grid, which input.nml states, unmasked: see the module docstring on the mask
            table. Unlike in the ACCESS-ESM configurations, None keeps MOM5 as a submodel.
        sea_ice (CICEPartitioning | None): How CICE5 divides its grid, the ocean's, or None where it is not known.
            What the search may choose about it follows from the partitioning rather than being assumed here.
            Unlike in the ACCESS-ESM configurations, None keeps CICE5 as a submodel.
        sea_ice_executable (str | None): The executable the sea ice submodel is to run: the runtime-grid build,
            since the partitioning writes the grid and the blocks into the namelist. None leaves the control's own.
        model_type (str): The model type identifier, as Payu defines it.
        model_name (str): The model's name, which names the root of the component tree with `name`.
        experiment_prefix (str): Prefix of the key of every layout of this configuration.

    Raises:
        ValueError: If the name is empty or the ocean's grid is not two-dimensional.
    """

    name: str
    ocean: Domain | None
    sea_ice: CICEPartitioning | None
    sea_ice_executable: str | None = "cice_auscom.exe"
    model_type: str = "access-om2"
    model_name: str = "ACCESS-OM2"
    experiment_prefix: str = "om2-layout"

    @property
    def submodels(self) -> tuple[PayuSubmodel, ...]:
        """Returns the submodels every ACCESS-OM2 control declares, in its order: atmosphere, ocean, ice.

        YATM is serial, so it is pinned to one rank; OASIS is a library of the other two rather than a submodel.
        """
        return (
            PayuSubmodel("atmosphere", "yatm", PlainComponent(name=OM2_YATM_NAME, token="atm", n_ranks=1)),
            PayuSubmodel("ocean", "mom", MOM5Component(self.ocean)),
            PayuSubmodel("ice", "cice5", CICEComponent(self.sea_ice), exe=self.sea_ice_executable),
        )

    @property
    def parallel_component(self) -> ParallelComponent:
        """Returns the component tree describing how this configuration is parallelised.

        Returns:
            ParallelComponent: Root of the component tree, as `SubmodelsConfiguration.parallel_component` builds it.

        Raises:
            ValueError: If the configuration states no grid, as one read from a control whose CICE5 is compiled for
                its grid does.
        """
        self._require_grid()
        return super().parallel_component

    def config_changes(self, layout: ComponentLayout) -> dict:
        """Returns the configuration file changes needed to run this configuration with a given layout.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            dict: Changes to apply, as `SubmodelsConfiguration.config_changes` makes them.

        Raises:
            ValueError: If the configuration states no grid, as one read from a control whose CICE5 is compiled for
                its grid does, or if `SubmodelsConfiguration.config_changes` refuses the layout.
        """
        self._require_grid()
        return super().config_changes(layout)

    def parse_model_years(self, output_dir: Path) -> float:
        """Returns the model years one run simulates, from `restart_period` in `accessom2.nml`.

        libaccessom2 runs each job for `restart_period` of its `date_manager_nml` group: years, months and seconds,
        one of which is not zero. Payu does not read it. The calendar is that of the forcing, which no configuration
        file states, so a length in seconds is refused: how many model years it makes depends on the calendar.

        Args:
            output_dir (Path): Directory holding the configuration files. Must contain an `accessom2.nml`.

        Returns:
            float: The model years.

        Raises:
            FileNotFoundError: If the directory has no `accessom2.nml`.
            ValueError: If the namelist states no `restart_period` of three numbers in its `date_manager_nml` group,
                or if the length is in seconds or simulates no time.
        """
        namelist_path = output_dir / "accessom2.nml"
        restart_period = (FortranNMLParser().load(namelist_path).get("date_manager_nml") or {}).get("restart_period")
        if not isinstance(restart_period, list) or len(restart_period) != 3:
            raise ValueError(
                f"{namelist_path} states the restart_period of its date_manager_nml group as {restart_period}, not "
                "as years, months and seconds, so the length of a run cannot be told."
            )
        years, months, seconds = restart_period
        return run_length_years(
            years, months, seconds, days_per_year=None, source=f"The restart_period of {namelist_path}"
        )

    def _require_grid(self) -> None:
        """Refuses to search for or write a layout of a configuration that states no grid."""
        if self.ocean is None or self.sea_ice is None:
            raise ValueError(
                f"{self.model_name} configuration {self.name!r} states no grid, so its layouts can be neither "
                "searched for nor written. A configuration read from a control whose CICE5 is compiled for its grid, "
                "as in the -4.1 and _bgc releases, states none: such a release is profiled with the preset of its "
                "resolution, loading access-om2/2026.08.002 through control_options."
            )

    @classmethod
    def from_control(cls, directory: Path, name: str | None = None) -> "OM2Configuration":
        """Returns the configuration a control directory holds, read from its own files.

        The submodels `config.yaml` declares have to be YATM, MOM5 and CICE5, by their Payu model types. The sea
        ice comes from `ice/cice_in.nml`, and the ocean runs on the grid it states, as the runtime-grid build's
        does. The namelist of a CICE5 compiled for its grid, as in the `-4.1` and `_bgc` releases, states neither
        `nx_global` nor `ny_global`, and no other setting of the control states the grid. The configuration read from
        it then states neither the ocean's grid nor the sea ice's partitioning, and leaves the control's executable
        alone, so it is read but neither searched for nor written. Such a release is profiled with the preset of
        its resolution, with `access-om2/2026.08.002` loaded through `control_options`.

        Args:
            directory (Path): The control directory, as `clone_control` returns it or as an
                `ExistingDirectoryControlSource` names it.
            name (str | None): The configuration's name. Defaults to the `jobname` of `config.yaml`, unless that
                is the name of the directory, as experiment-generator leaves it in the clone of a generated
                study: such a control has to be given a name.

        Returns:
            OM2Configuration: The configuration.

        Raises:
            ValueError: If the control is not an ACCESS-OM2 one, if it does not declare the submodels `atmosphere`
                (`yatm`), `ocean` (`mom`) and `ice` (`cice5`) in that order, or if its `ice/cice_in.nml` is missing,
                has no `domain_nml` group, states no distribution type or processor shape, or states one extent of
                the grid or of the blocks but not the other.
        """
        submodels = read_submodels(directory)
        types = sorted(submodel.model for submodel in submodels)
        if types != ["cice5", "mom", "yatm"]:
            raise ValueError(
                f"The control at {directory} declares submodels of types {types}, where ACCESS-OM2 runs yatm, mom "
                "and cice5."
            )
        if not CICEPartitioning.states_grid(directory, "ice/cice_in.nml"):
            configuration = cls(name=control_name(directory, name), ocean=None, sea_ice=None, sea_ice_executable=None)
        else:
            sea_ice = CICEPartitioning.from_control(directory, "ice/cice_in.nml")
            configuration = cls(name=control_name(directory, name), ocean=Domain(shape=sea_ice.grid), sea_ice=sea_ice)
        configuration._refuse_other_submodels(directory, submodels)
        return configuration


OM2_1DEG: OM2Configuration = OM2Configuration(name="1deg", ocean=OM2_1DEG_GRID, sea_ice=OM2_1DEG_CICE5)
"""ACCESS-OM2 at one degree: the `1deg_jra55_*` configurations.

`release-1deg_jra55_ryf-4.1` runs MOM5 on a 16 x 15 process grid with 24 ranks masked, 216 cores, and CICE5 on 24;
the `+wombatlite` releases give MOM5 an 18 x 25 grid masked to 390.
"""
OM2_1DEG_CORES: dict[str, int] = {OM2_YATM_NAME: 1, OM2_MOM5_NAME: 216, OM2_CICE5_NAME: 24}
"""Cores each component receives in release-1deg_jra55_ryf-4.1, keyed by component name.

These build no layout, and are provided as the reference a caller writing an allocation strategy is usually working
from. The ocean's count is a masked one: 16 x 15 ranks less the 24 the mask table removes.
"""
OM2_025DEG: OM2Configuration = OM2Configuration(name="025deg", ocean=OM2_025DEG_GRID, sea_ice=OM2_025DEG_CICE5)
"""ACCESS-OM2 at a quarter of a degree: the `025deg_jra55_*` configurations.

`release-025deg_jra55_ryf-4.1` runs MOM5 on a 48 x 40 process grid masked to 1456 cores, and CICE5 on 361; the
`+wombatlite` releases give MOM5 a 48 x 60 grid masked to 2129.
"""
OM2_025DEG_CORES: dict[str, int] = {OM2_YATM_NAME: 1, OM2_MOM5_NAME: 1456, OM2_CICE5_NAME: 361}
"""Cores each component receives in release-025deg_jra55_ryf-4.1, keyed by component name; the ocean's is masked."""
OM2_01DEG: OM2Configuration = OM2Configuration(name="01deg", ocean=OM2_01DEG_GRID, sea_ice=OM2_01DEG_CICE5)
"""ACCESS-OM2 at a tenth of a degree: the `01deg_jra55_*` configurations.

`release-01deg_jra55_ryf-4.1` runs MOM5 on an 80 x 75 process grid masked to 4358 cores, and CICE5 on 722; the
`+wombatlite` releases give MOM5 an 80 x 100 grid masked to 5725.
"""
OM2_01DEG_CORES: dict[str, int] = {OM2_YATM_NAME: 1, OM2_MOM5_NAME: 4358, OM2_CICE5_NAME: 722}
"""Cores each component receives in release-01deg_jra55_ryf-4.1, keyed by component name; the ocean's is masked."""

OM2_CONFIGS_REPOSITORY: str = "git@github.com:ACCESS-NRI/access-om2-configs.git"
"""The repository holding the released ACCESS-OM2 configurations."""
OM2_1DEG_JRA55_RYF_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-1deg_jra55_ryf-4.1",
)
"""The latest release of `1deg_jra55_ryf`, which `OM2_1DEG` describes; its CICE5 is compiled for its grid, so a study
loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_1DEG_JRA55_RYF_BGC_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-1deg_jra55_ryf_bgc-3.0",
)
"""The latest release of `1deg_jra55_ryf_bgc`, which `OM2_1DEG` describes; its CICE5 is compiled for its grid, so a
study loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_1DEG_JRA55_RYF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-1deg_jra55_ryf+wombatlite-3.0",
)
"""The latest release of `1deg_jra55_ryf+wombatlite`, which `OM2_1DEG` describes; it runs the runtime-grid CICE5
already.
"""
OM2_1DEG_JRA55_IAF_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-1deg_jra55_iaf-4.1",
)
"""The latest release of `1deg_jra55_iaf`, which `OM2_1DEG` describes; its CICE5 is compiled for its grid, so a study
loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_1DEG_JRA55_IAF_BGC_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-1deg_jra55_iaf_bgc-3.0",
)
"""The latest release of `1deg_jra55_iaf_bgc`, which `OM2_1DEG` describes; its CICE5 is compiled for its grid, so a
study loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_1DEG_JRA55_IAF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-1deg_jra55_iaf+wombatlite-3.0",
)
"""The latest release of `1deg_jra55_iaf+wombatlite`, which `OM2_1DEG` describes; it runs the runtime-grid CICE5
already.
"""
OM2_025DEG_JRA55_RYF_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-025deg_jra55_ryf-4.1",
)
"""The latest release of `025deg_jra55_ryf`, which `OM2_025DEG` describes; its CICE5 is compiled for its grid, so a
study loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_025DEG_JRA55_RYF_BGC_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-025deg_jra55_ryf_bgc-3.0",
)
"""The latest release of `025deg_jra55_ryf_bgc`, which `OM2_025DEG` describes; its CICE5 is compiled for its grid, so a
study loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_025DEG_JRA55_RYF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-025deg_jra55_ryf+wombatlite-3.0",
)
"""The latest release of `025deg_jra55_ryf+wombatlite`, which `OM2_025DEG` describes; it runs the runtime-grid CICE5
already.
"""
OM2_025DEG_JRA55_IAF_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-025deg_jra55_iaf-4.1",
)
"""The latest release of `025deg_jra55_iaf`, which `OM2_025DEG` describes; its CICE5 is compiled for its grid, so a
study loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_025DEG_JRA55_IAF_BGC_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-025deg_jra55_iaf_bgc-3.0",
)
"""The latest release of `025deg_jra55_iaf_bgc`, which `OM2_025DEG` describes; its CICE5 is compiled for its grid, so a
study loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_025DEG_JRA55_IAF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-025deg_jra55_iaf+wombatlite-3.0",
)
"""The latest release of `025deg_jra55_iaf+wombatlite`, which `OM2_025DEG` describes; it runs the runtime-grid CICE5
already.
"""
OM2_01DEG_JRA55_RYF_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-01deg_jra55_ryf-4.1",
)
"""The latest release of `01deg_jra55_ryf`, which `OM2_01DEG` describes; its CICE5 is compiled for its grid, so a study
loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_01DEG_JRA55_RYF_BGC_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-01deg_jra55_ryf_bgc-3.0",
)
"""The latest release of `01deg_jra55_ryf_bgc`, which `OM2_01DEG` describes; its CICE5 is compiled for its grid, so a
study loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_01DEG_JRA55_RYF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-01deg_jra55_ryf+wombatlite-3.0",
)
"""The latest release of `01deg_jra55_ryf+wombatlite`, which `OM2_01DEG` describes; it runs the runtime-grid CICE5
already.
"""
OM2_01DEG_JRA55_IAF_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-01deg_jra55_iaf-4.1",
)
"""The latest release of `01deg_jra55_iaf`, which `OM2_01DEG` describes; its CICE5 is compiled for its grid, so a study
loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_01DEG_JRA55_IAF_BGC_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-01deg_jra55_iaf_bgc-3.0",
)
"""The latest release of `01deg_jra55_iaf_bgc`, which `OM2_01DEG` describes; its CICE5 is compiled for its grid, so a
study loads `access-om2/2026.08.002` through `control_options`.
"""
OM2_01DEG_JRA55_IAF_WOMBATLITE_SOURCE: GitControlSource = GitControlSource(
    repository=OM2_CONFIGS_REPOSITORY,
    start_point="release-01deg_jra55_iaf+wombatlite-3.0",
)
"""The latest release of `01deg_jra55_iaf+wombatlite`, which `OM2_01DEG` describes; it runs the runtime-grid CICE5
already.
"""
