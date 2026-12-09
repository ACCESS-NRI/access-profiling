# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""What a Payu-driven application states about itself.

Everything here knows that Payu is the runner: that it archives a run under `config.yaml`, that it names the
model's standard output after the `model` key that file states, that the components of a coupled model are the
`submodels` that file declares, each given its cores outright, and that `ncpureq` is what the job asks for. None of
it belongs in the generic contract, which must hold for a runner that does none of those things.

It is kept apart from `payu_manager` deliberately. That module reaches for the experiment generator and the
experiment runner, and so for Payu itself; an application only describes what is to be profiled and should
not have to import a job-submission stack to do it.

A Payu application is put together from components, one per code the model runs, so that a configuration
arranges components rather than restating what each one decomposes, writes and logs. The arrangement is the
configuration's: `SubmodelsConfiguration` runs its components side by side, one per submodel, which is how Payu
couples ACCESS-ESM1.5, ACCESS-ESM1.6 and ACCESS-OM2; ACCESS-OM3's realms share a range of cores and are laid out by
NUOPC, which its own configuration class describes. The components of the ACCESS codes are in
`models.components`; the one here, `PlainComponent`, names no code.
"""

import logging
from abc import ABC, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from access.config import (
    ComponentLayout,
    Domain,
    FixedThreadsPerRankConstraint,
    LocalConstraint,
    ParallelComponent,
    YAMLParser,
)

from access.profiling.application import Application, LogLocator, LogSpec

logger = logging.getLogger(__name__)

# The marker the experiment generator reads as "leave this slot as the control has it".
_PRESERVE: str = "PRESERVE"


def payu_model_stdout() -> LogLocator:
    """Returns a locator for the standard output Payu captured from the model.

    Payu names it after the model it ran, which the archived `config.yaml` records, so the name is read from
    there rather than assumed.

    Returns:
        LogLocator: The locator.
    """

    def locate(output_dir: Path) -> Path | None:
        config_path = output_dir / "config.yaml"
        if not config_path.is_file():
            return None
        payu_config = YAMLParser().load(config_path)
        model = payu_config.get("model")
        return None if model is None else output_dir / f"{model}.out"

    return locate


@dataclass(frozen=True)
class FixedRanksConstraint(LocalConstraint):
    """A component's rank count must be the one the model fixes.

    For a component that can run on one rank count alone: a serial one, such as ACCESS-OM2's data atmosphere, or
    one whose decomposition is compiled into its executable, such as ACCESS-ESM1.5's CICE4. Reads the rank count
    alone, so it applies to a component that carries no domain.

    Args:
        n_ranks (int): The rank count. Must be positive.

    Raises:
        ValueError: If the rank count is not positive.
    """

    n_ranks: int

    def __post_init__(self) -> None:
        if self.n_ranks < 1:
            raise ValueError(f"FixedRanksConstraint.n_ranks must be positive. Got {self.n_ranks}.")

    def is_satisfied(self, layout: ComponentLayout) -> bool:
        return layout.n_ranks == self.n_ranks


class PayuComponent(ABC):
    """Abstract base class for one component of a Payu model: one of the codes it runs.

    A component states what the generic contract asks for per component, so that a configuration is put together
    from components rather than restating them: the grid the search decomposes for it, if any, the requirements
    every layout of it must meet, the profiling logs it writes, and what its own files have to say for a given
    layout. The components of the ACCESS codes are in `models.components`.

    Attributes:
        name (str): How the component tree names it, and so the key a caller uses for it in an allocation strategy
            or a Region.
        token (str): How `layout_key` abbreviates it, where a configuration states what each component received.
            Changing it changes the key of every layout, so that the experiments on disk are no longer recognised
            as the experiments of their layouts.
        logs (tuple[LogSpec, ...]): The profiling logs it writes, each naming it as the component its regions ran
            on.

    These three are declared as attributes rather than abstract properties, for the reason `Application` gives:
    a subclass satisfies them with a dataclass field, a class attribute or a property, whichever it has.
    """

    name: str
    token: str
    logs: tuple[LogSpec, ...]

    @property
    @abstractmethod
    def domain(self) -> Domain | None:
        """Returns the grid the search decomposes for this component.

        Returns:
            Domain | None: The grid, or None where the component decomposes nothing the search can choose.

        Raises:
            ValueError: Where the component decomposes a grid it does not know, so that it is read but not searched
                for.
        """

    @property
    @abstractmethod
    def local_constraints(self) -> tuple[LocalConstraint, ...]:
        """Returns the requirements every layout of this component must meet, whatever the study.

        One thread per rank is not among them: the configuration adds that to every component.

        Returns:
            tuple[LocalConstraint, ...]: The constraints.

        Raises:
            ValueError: Where the component decomposes a grid it does not know, so that it is read but not searched
                for.
        """

    @abstractmethod
    def config_changes(self, layout: ComponentLayout) -> dict:
        """Returns the changes to this component's own files that run a given layout of it.

        Args:
            layout (ComponentLayout): What the component was given, as the layout search returned it.

        Returns:
            dict: Changes to apply, keyed by the path of each configuration file relative to the control
                directory, in the format of experiment-generator. Empty where the files state nothing the layout
                decides.

        Raises:
            ValueError: If the layout cannot be realised by this component.
        """


@dataclass(frozen=True, kw_only=True)
class PlainComponent(PayuComponent):
    """A component the search chooses a rank count for and nothing else, and whose files state nothing of it.

    What such a component receives is cores. A data component's mesh is decomposed by ESMF over whatever ranks it
    is given, and MOM6 works its own decomposition out under AUTO_MASKTABLE, so there is no process grid to choose
    or to write. A serial component, or one whose decomposition is compiled into its executable, takes the one rank
    count it can, which `n_ranks` pins.

    Args:
        name (str): How the component tree names it.
        token (str): How `layout_key` abbreviates it.
        n_ranks (int | None): The rank count the model fixes, or None where the search chooses it.
        logs (tuple[LogSpec, ...]): The profiling logs it writes, if any.

    Raises:
        ValueError: If the rank count is fixed to something nothing could run on.
    """

    name: str
    token: str
    n_ranks: int | None = None
    logs: tuple[LogSpec, ...] = ()

    def __post_init__(self) -> None:
        # Checked here rather than when the constraint is built, so that a configuration pinning a component
        # to no ranks is refused when it is built instead of once the search reads its tree.
        if self.n_ranks is not None and self.n_ranks < 1:
            raise ValueError(
                f"PlainComponent {self.name!r} is pinned to {self.n_ranks} rank(s), which nothing could run "
                "on: n_ranks must be positive."
            )

    @property
    def domain(self) -> None:
        return None

    @property
    def local_constraints(self) -> tuple[LocalConstraint, ...]:
        return () if self.n_ranks is None else (FixedRanksConstraint(n_ranks=self.n_ranks),)

    def config_changes(self, layout: ComponentLayout) -> dict:
        return {}


def require_process_grid(name: str, layout: ComponentLayout) -> tuple[int, int]:
    """Returns the process grid a component was given, refusing a layout that states none.

    Only a layout the search produced carries a decomposition. One read back from a configuration states what
    each component was given and not how it divided its domain, so it cannot be written out again - see
    `Application.parse_layout`. Saying so here keeps `config_changes` raising the ValueError its docstring
    promises rather than an AttributeError from deep inside it.

    Args:
        name (str): The component, for the error message.
        layout (ComponentLayout): What that component was given.

    Returns:
        tuple[int, int]: The two extents of its process grid.

    Raises:
        ValueError: If the layout states no decomposition for this component.
    """
    if layout.decomposition is None:
        raise ValueError(
            f"The layout of {name!r} states no decomposition, so there is no process grid to write into its "
            "configuration files. Only a layout the search produced carries one; a layout read back from a "
            "configuration does not."
        )
    nx, ny = layout.decomposition.grid
    return nx, ny


@dataclass(frozen=True)
class ControlSubmodel:
    """One submodel as a control's `config.yaml` declares it: what a reader of the control needs of it.

    Args:
        name (str): The submodel's name.
        model (str): Its `model`, the Payu model type that runs it.
        ncpus (int | None): The cores the control gives it, where it states them.
        exe (str | None): The executable the control names for it, where it names one.
    """

    name: str
    model: str
    ncpus: int | None = None
    exe: str | None = None


def _payu_config(directory: Path) -> dict:
    """Returns the `config.yaml` of a control directory, parsed.

    Args:
        directory (Path): The control directory.

    Returns:
        dict: The configuration.

    Raises:
        ValueError: If the directory holds no `config.yaml`.
    """
    config_path = directory / "config.yaml"
    if not config_path.is_file():
        raise ValueError(f"The control at {directory} has no config.yaml, so it is not a Payu control.")
    return YAMLParser().load(config_path)


def read_submodels(directory: Path) -> tuple[ControlSubmodel, ...]:
    """Returns the submodels a control's `config.yaml` declares, in its order.

    The readers of the models build a configuration from these, by the Payu model type each submodel names,
    which is the vocabulary `config.yaml` and Payu share.

    Args:
        directory (Path): The control directory.

    Returns:
        tuple[ControlSubmodel, ...]: The submodels.

    Raises:
        ValueError: If the directory holds no `config.yaml`, if it declares no submodels, or if a submodel
            states no name or no model.
    """
    submodels = _payu_config(directory).get("submodels")
    if not submodels:
        raise ValueError(f"The config.yaml of the control at {directory} declares no submodels.")
    declared = []
    for submodel in submodels:
        name, model = submodel.get("name"), submodel.get("model")
        if name is None or model is None:
            raise ValueError(f"A submodel of the control at {directory} states no name or no model: {submodel}.")
        declared.append(ControlSubmodel(name, model, submodel.get("ncpus"), submodel.get("exe")))
    return tuple(declared)


def control_name(directory: Path, name: str | None = None) -> str:
    """Returns the name a configuration read from a control takes: the one given, else `config.yaml`'s jobname.

    A jobname that is the name of the control directory is not taken. experiment-generator writes the name of the
    clone's directory, `config` by default, into the jobname of every `config.yaml` it updates, and generating a study
    updates every branch of the clone. Read from the clone in a later session, the jobname would name the
    configuration otherwise than in the session that generated the study, whose manager then refuses it as another
    application. A control that names its jobname after its directory cannot be told from such a clone.

    Args:
        directory (Path): The control directory.
        name (str | None): The name the caller chose, if any.

    Returns:
        str: The name.

    Raises:
        ValueError: If no name is given and the control states no jobname either, or states the name of its
            directory as its jobname.
    """
    if name is not None:
        return name
    jobname = _payu_config(directory).get("jobname")
    if not jobname:
        raise ValueError(
            f"The config.yaml of the control at {directory} states no jobname, so the configuration has to be "
            "given a name."
        )
    if str(jobname) == directory.resolve().name:
        raise ValueError(
            f"The config.yaml of the control at {directory} states its jobname as {jobname!r}, the name of its "
            "directory, as experiment-generator leaves it in the clone of a generated study, so it cannot be told "
            "from the control's own. Give the configuration a name: the one the study was made with, if it has been "
            "generated."
        )
    return str(jobname)


def read_calendar_runtime(directory: Path) -> dict | None:
    """Returns the length of each run that the `calendar: runtime:` of a Payu `config.yaml` states.

    Payu's drivers of ACCESS-ESM1.5 and ACCESS-ESM1.6 read it, and write it into the namelists of every submodel when
    a run starts, so the namelists of the experiment directory may state another length, which the run does not use.
    Payu's driver of ACCESS-OM3 does not read it. For ACCESS-OM2, Payu's MOM driver writes it into the `ocean_solo_nml`
    group of `ocean/input.nml`, as `years`, `months`, `days` and `seconds`. The MOM5 of ACCESS-OM2 does not declare
    them in that group, which it reads with no `iostat=`, so by its sources MOM5 should stop when it reads the
    namelist. Without it, MOM5 runs for the length that libaccessom2 gives every submodel, the `restart_period` of
    `accessom2.nml`, and the released configurations of ACCESS-OM2 state no `calendar: runtime:`.

    Args:
        directory (Path): Directory holding the `config.yaml`.

    Returns:
        dict | None: The `years`, `months`, `days` and `seconds` it states, as it states them, or None where it states
            no runtime.

    Raises:
        FileNotFoundError: If the directory holds no `config.yaml`.
    """
    calendar = YAMLParser().load(directory / "config.yaml").get("calendar") or {}
    return calendar.get("runtime")


@dataclass(frozen=True)
class PayuSubmodel:
    """One of the submodels a Payu control declares, paired with the component that runs in it.

    Args:
        name (str): The submodel's name in `config.yaml`, which the control chose: `atmosphere`, `ocean`, `ice`.
        model (str): The submodel's `model`, the Payu model type that runs it: `um`, `mom`, `cice5`, `oasis`.
        component (PayuComponent | None): The component it runs, or None for a submodel this package sets nothing
            in, such as the OASIS coupler, whose slot is marked PRESERVE.
        exe (str | None): The executable to run it with, where the configuration names one other than the
            control's.
    """

    name: str
    model: str
    component: PayuComponent | None = None
    exe: str | None = None


class PayuConfiguration(Application):
    """Abstract base class for a configuration of a model driven by Payu.

    Attributes:
        model_type (str): The model type identifier, as Payu defines it, e.g. "access-esm1.6". Declared as an
            attribute for the same reason as Application's own two.
        model_name (str): The model's name, which names the root of the component tree together with `name`:
            `ACCESS-ESM1.6 piControl` is the root of the pre-industrial control's tree, and so the component a
            Region names for a region plotted against the cores of the whole job.
    """

    model_type: str
    model_name: str

    def parse_model_years(self, output_dir: Path) -> float | None:
        """Returns the model years one run of an experiment simulates, read out of its configuration files.

        This is what an experiment's model years per day and its cost per model year are computed from, by
        `access.profiling.model_years` and `access.profiling.nci`. `PayuManager` reads it when the experiment is
        parsed, and keeps it in the experiment's attributes, under `access.profiling.run_length.MODEL_YEARS`. The files
        state a run length in the model's own words, which `run_length_years` turns into model years, exactly or not
        at all.

        The default states no run length, and returns None: the experiments of such a configuration are given the time
        and the cost of their jobs alone. It is not abstract, so that a configuration written before it keeps working.
        A configuration that states a run length overrides it, and raises where an experiment's files lack one, so that
        the warning of the functions computing from it says why.

        Args:
            output_dir (Path): Directory holding the configuration files the experiment ran with.

        Returns:
            float | None: The model years, or None if this configuration states no run length anywhere.

        Raises:
            ValueError: If the files state no run length, or one that cannot be turned into model years exactly.
        """
        return None

    @staticmethod
    def _leaf(component: PayuComponent) -> ParallelComponent:
        """Returns the leaf of the component tree a component becomes.

        Every component of the models Payu runs takes one thread per rank, which is what lets `parse_layout`
        read cores back as ranks.

        Args:
            component (PayuComponent): The component.

        Returns:
            ParallelComponent: The leaf, carrying the component's grid and its requirements.
        """
        return ParallelComponent(
            name=component.name,
            domain=component.domain,
            local_constraints=(FixedThreadsPerRankConstraint(n_threads=1), *component.local_constraints),
        )

    def _root(self, subcomponents: Iterable[ParallelComponent]) -> ParallelComponent:
        """Returns the root of the component tree, named after the model and the configuration.

        The root sets no limit on how many cores a layout leaves idle. That is a study's choice rather than a
        requirement of the model: a study that keeps the other components fixed while one grows leaves cores idle
        on purpose. A study that wants a limit states it in its allocation strategy, with a
        `MaxWastedCoreFractionConstraint`.

        Args:
            subcomponents (Iterable[ParallelComponent]): The components, in the order the tree declares them.

        Returns:
            ParallelComponent: The root.
        """
        return ParallelComponent(name=f"{self.model_name} {self.name}", subcomponents=tuple(subcomponents))

    @staticmethod
    def _component_logs(components: Iterable[PayuComponent]) -> tuple[LogSpec, ...]:
        """Returns the profiling logs the given components write, in their order.

        Args:
            components (Iterable[PayuComponent]): The components.

        Returns:
            tuple[LogSpec, ...]: Their logs.
        """
        return tuple(spec for component in components for spec in component.logs)


class SubmodelsConfiguration(PayuConfiguration):
    """Abstract base class for a Payu model whose components run side by side, each a submodel of `config.yaml`.

    This is how Payu couples ACCESS-ESM1.5, ACCESS-ESM1.6 and ACCESS-OM2: the control declares its submodels in
    order, each with its cores, and the job asks for their sum. A subclass says which submodels a configuration
    declares and which component runs in each, as a frozen dataclass whose fields are what varies between the
    configurations of the model; everything else follows from that.

    The experiment generator merges a list by position: each item of the edit changes the control's item in the
    same position, and the control's items past the end of the edit are kept as they are. The submodels are
    therefore written with a slot for every one the control declares, in its order, so that each component's cores
    reach its own submodel. A submodel this package sets nothing in, the OASIS coupler for one, is marked PRESERVE,
    which keeps the control's item. The generator raises on a PRESERVE past the end of the control's list, so a
    control without a last submodel marked so, such as a coupled control without its coupler, is refused there.
    """

    @property
    @abstractmethod
    def submodels(self) -> tuple[PayuSubmodel, ...]:
        """Returns the submodels the control declares, in its order, each with the component that runs in it.

        Both the order and the length matter: they are what a layout's core counts are merged against.

        Returns:
            tuple[PayuSubmodel, ...]: The submodels.
        """

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError(
                f"{type(self).__name__}.name must be non-empty: it is what tells one configuration's experiments "
                "from another's, and two configurations of a model can have identical layouts."
            )
        # Also what makes a component that cannot be built, over a grid it cannot write out, fail here rather
        # than once a layout has been found for it.
        if not self.components:
            raise ValueError(
                f"{self.model_name} configuration {self.name!r} runs no component. There is nothing to profile."
            )

    @property
    def components(self) -> tuple[PayuComponent, ...]:
        """Returns the components this configuration runs, in the order the submodels declare them."""
        return tuple(submodel.component for submodel in self.submodels if submodel.component is not None)

    @property
    def parallel_component(self) -> ParallelComponent:
        """Returns the component tree describing how this configuration is parallelised.

        The components run side by side, each on a range of cores of its own, so they are siblings and their
        cores add up. Only the ones the configuration runs are there.

        The tree carries only the requirements that hold for every layout of this configuration, whatever is
        being studied. Constraints are cumulative and cannot be relaxed by a caller, so anything that is a
        choice rather than a requirement belongs in the allocation strategy instead.

        Returns:
            ParallelComponent: Root of the component tree.
        """
        return self._root(self._leaf(component) for component in self.components)

    @property
    def logs(self) -> tuple[LogSpec, ...]:
        """Returns the profiling logs this configuration writes, those of each component that writes one."""
        return self._component_logs(self.components)

    def _component_layouts(self, layout: ComponentLayout) -> tuple[tuple[PayuComponent, ComponentLayout], ...]:
        """Returns what each component was given, paired with the component.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            tuple[tuple[PayuComponent, ComponentLayout], ...]: Each component and its layout, in tree order.

        Raises:
            ValueError: If the layout is not a layout of this configuration.
        """
        components = self.components
        if len(layout.sub_layouts) != len(components):
            raise ValueError(
                f"The layout {layout.name!r} has {len(layout.sub_layouts)} component(s), but {self.model_name} "
                f"configuration {self.name!r} runs {len(components)}: {[component.name for component in components]}."
            )
        # ComponentLayout.sub_layouts is documented to come in the order of ParallelComponent.subcomponents,
        # which is the order of the components, so zipping is the inverse of how the tree was built.
        return tuple(zip(components, layout.sub_layouts, strict=True))

    def layout_key(self, layout: ComponentLayout) -> str:
        """Returns the key identifying a given layout.

        The key records the configuration and then what each component received: its process grid where it
        decomposes one, and its ranks otherwise. It is therefore distinct for every distinct layout, and the
        same layout always produces the same key, which is what lets a manager tell whether it already has
        an experiment for a layout before building one. The configuration is part of it because the layout is
        not enough: two configurations of a model can run the same components, on the same grids, on the same
        number of cores.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            str: The key.

        Raises:
            ValueError: If the layout is not a layout of this configuration.
        """
        parts = []
        for component, sub_layout in self._component_layouts(layout):
            if sub_layout.decomposition is None:
                parts.append(f"{component.token}_{sub_layout.n_ranks}")
            else:
                parts.append(f"{component.token}_" + "x".join(str(ranks) for ranks in sub_layout.decomposition.grid))
        return f"{self.experiment_prefix}_{self.name}_{'_'.join(parts)}"

    def config_changes(self, layout: ComponentLayout) -> dict:
        """Returns the configuration file changes needed to run this configuration with a given layout.

        Every component's cores go into `config.yaml`'s submodels, in the order the control declares them and
        with a slot for every one of them, and each component additionally has its own files changed as it says.

        The job is asked for the whole budget of the layout, idle cores included, through `ncpureq`. Payu would
        otherwise request what the submodels sum to, and only rounds that up to whole nodes past the first one:
        two layouts of the same single node budget would then run as jobs of different sizes, and `parse_ncpus`,
        which reads back what the job was given, would set them apart. Asking for the budget is what makes the
        job occupy what the study meant it to.

        Args:
            layout (ComponentLayout): Layout of the components, as returned by the layout search.

        Returns:
            dict: Changes to apply, keyed by the path of each configuration file relative to the control
                directory.

        Raises:
            ValueError: If the layout is not a layout of this configuration, or if a component that writes
                a process grid carries no decomposition - which is what a layout read back from a
                configuration looks like, since those state cores and not grids.
        """
        given = {component.name: sub_layout for component, sub_layout in self._component_layouts(layout)}
        slots: list = []
        changes: dict = {}
        for submodel in self.submodels:
            if submodel.component is None:
                slots.append(_PRESERVE)
                continue
            sub_layout = given[submodel.component.name]
            slot: dict = {"ncpus": sub_layout.n_cores}
            if submodel.exe is not None:
                slot["exe"] = [submodel.exe]
            slots.append(slot)
            changes.update(submodel.component.config_changes(sub_layout))
        return {"config.yaml": {"ncpureq": layout.n_cores, "submodels": [slots]}, **changes}

    def _refuse_other_submodels(self, directory: Path, declared: tuple[ControlSubmodel, ...]) -> None:
        """Refuses a control that does not declare the submodels this configuration writes, in their order.

        A reader of a control builds the configuration from the types of the submodels it declares, but
        `config_changes` writes a slot for each submodel of `submodels`, which the experiment generator merges with
        the control's by position, and `parse_layout` reads a run's cores back by the submodels' names. A control
        declaring them in another order, or with others among them, would give a component the cores of another
        submodel. One declaring them under other names, in the same order, would give each component its own cores,
        but the layout of its runs would not be read back.

        Args:
            directory (Path): The control directory.
            declared (tuple[ControlSubmodel, ...]): The submodels it declares, as `read_submodels` returns them.

        Raises:
            ValueError: If their names and types, in order, are not those of `submodels`.
        """
        found = [(submodel.name, submodel.model) for submodel in declared]
        written = [(submodel.name, submodel.model) for submodel in self.submodels]
        if found != written:
            raise ValueError(
                f"The control at {directory} declares the submodels {found}, as (name, model), but "
                f"{self.model_name} configuration {self.name!r} writes {written}: the experiment generator merges "
                "them by position and a run's layout is read back by their names, so a component would be given the "
                "cores of another submodel, or the layout of a run would not be read back."
            )

    def parse_layout(self, output_dir: Path) -> ComponentLayout | None:
        """Returns the layout an experiment ran, from the Payu submodels its `config.yaml` declares.

        Payu gives each submodel its cores outright, so the configuration states this directly. What it does
        not state is how a component divides its domain, so the layout that comes back carries no
        decompositions.

        A submodel this configuration does not declare is left out rather than guessed at, and a file naming
        none of them produces nothing at all.

        Args:
            output_dir (Path): Directory holding the configuration files. Must contain a `config.yaml`.

        Returns:
            ComponentLayout | None: The layout, or None if `config.yaml` names no component of this
                configuration.
        """
        config_path = output_dir / "config.yaml"
        payu_config = YAMLParser().load(config_path)
        components = {
            submodel.name: submodel.component for submodel in self.submodels if submodel.component is not None
        }

        sub_layouts = []
        for submodel in payu_config.get("submodels", []):
            component = components.get(submodel.get("name"))
            if component is None:
                logger.debug(f"Submodel {submodel.get('name')!r} of {config_path} is not a component of this model.")
                continue
            n_cores = submodel.get("ncpus")
            if not n_cores:
                logger.debug(f"Submodel {submodel.get('name')!r} of {config_path} states no core count.")
                continue
            # One thread per rank throughout, as the tree requires, so ranks are cores.
            sub_layouts.append(
                ComponentLayout(
                    name=component.name, n_cores=n_cores, n_ranks=n_cores, threads_per_rank=1, decomposition=None
                )
            )

        if not sub_layouts:
            logger.debug(f"No component of this model is named among the submodels of {config_path}.")
            return None

        # The components run side by side, so the root spends what they spend between them. Any cores left
        # idle to fill a node are not the layout's; the manager's parse_ncpus is what reports those.
        used = sum(sub_layout.n_cores for sub_layout in sub_layouts)
        return ComponentLayout(
            name=f"{self.model_name} {self.name}",
            n_cores=used,
            n_ranks=used,
            threads_per_rank=None,
            decomposition=None,
            sub_layouts=tuple(sub_layouts),
        )
