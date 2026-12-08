# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""Where a profiling study's control comes from.

A study perturbs a control: one setup of one application, from which every experiment is derived. Which
control that is belongs neither to the application being profiled nor to the engine running it. The same
setup can be profiled from a released tag, from a fork, or from a directory already on disk, and none of
those change what the application is or how it is run.

So a control is its own thing, and the axis it varies on is how it is *retrieved* rather than which runner
uses it. Two studies of the same application may take their controls from different places, and one runner
may drive both; retrieval and runner vary independently, so every runner accepts every source here.

A control source records coordinates; it does not fetch anything. Some runners fetch for themselves, and
others expect the directory to be there already. Keeping the fetch out of this package keeps credentials -
ssh keys, repository passphrases - out of it too, where a prompt cannot hang a notebook kernel waiting for
input nobody can give it.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path


class ControlSource(ABC):
    """Abstract base class for the control configuration a profiling study perturbs.

    `directory`, `label` and `start_point` are declared as attributes rather than abstract properties, so that a
    subclass can satisfy them with plain dataclass fields.
    """

    directory: str
    """The name the control takes under the working directory, relative to it."""

    label: str
    """A short human-readable identifier for this control.

    Used where a manager says what its study is run against: in the summary that printing the manager gives, and in
    its messages. The history of the study records the control's `provenance` instead.
    """

    @property
    @abstractmethod
    def origin(self) -> str:
        """Returns where the control is obtained from.

        A repository URL or a path on disk, depending on how the control is retrieved. A runner that fetches
        the control itself is given this; one that expects it to be there already ignores it and keeps it
        only as provenance.

        Returns:
            str: The origin.
        """

    start_point: str | None
    """The revision of the control to start the experiments from: a tag, a branch, a commit or a revision.

    None means the control is taken as it stands, which is what an already checked-out directory of unknown
    revision amounts to; a runner that has to start branches from somewhere needs a value here and should say so
    rather than guess one.
    """

    @abstractmethod
    def provenance(self) -> dict[str, str]:
        """Returns what this control was, as a record to keep beside the results.

        Returns:
            dict[str, str]: The coordinates, keyed by name. What the keys are depends on how the control is
                retrieved, so a reader should treat this as a record rather than something to act on.
        """


@dataclass(frozen=True, init=False)
class GitControlSource(ControlSource):
    """A control held in a git repository.

    This is what a published setup normally uses, whichever runner drives it: its releases are tags, and a
    study names the tag it was run against.

    Args:
        repository (str): Repository URL, or the path of one on disk.
        start_point (str): What to start the experiments from: a tag, a branch or a commit. Published setups
            are tagged, so this is usually a tag.
        directory (str): The name the clone takes under the working directory. Defaults to "config", which is
            the name studies in this package conventionally use.
        label (str | None): A short identifier for this control. Defaults to the start point, which for a
            published setup is the release. An empty label is kept as it is.

    Raises:
        ValueError: If the repository or the start point is empty.
    """

    repository: str
    # Narrower than the str | None the base class declares, because a git control always has one. Narrowing a
    # mutable attribute is unsound in general, since a writer holding the base type could assign None through
    # it, but this class is frozen so there is no such writer.
    start_point: str  # pyright: ignore[reportIncompatibleVariableOverride]
    directory: str
    label: str

    # Written out rather than generated, so that the label can default to the start point, which a field default
    # cannot refer to. Equality, hashing and the repr are still generated from the fields.
    def __init__(self, repository: str, start_point: str, directory: str = "config", label: str | None = None):
        if not repository:
            raise ValueError("GitControlSource.repository must be non-empty.")
        if not start_point:
            raise ValueError(
                "GitControlSource.start_point must be non-empty: a control is a particular state of a "
                "repository, so a tag, branch or commit is needed to say which."
            )
        object.__setattr__(self, "repository", repository)
        object.__setattr__(self, "start_point", start_point)
        object.__setattr__(self, "directory", directory)
        object.__setattr__(self, "label", label if label is not None else start_point)

    @property
    def origin(self) -> str:
        return self.repository

    def provenance(self) -> dict[str, str]:
        return {"repository": self.repository, "start_point": self.start_point}


@dataclass(frozen=True, init=False)
class ExistingDirectoryControlSource(ControlSource):
    """A control already checked out on disk.

    The control is wherever the caller put it, and this package does not put it there. That is what a
    credential-protected repository needs: the checkout runs in a terminal, where whatever it asks for can be
    answered, and the directory is on disk before any manager is built. The revision is recorded rather than
    acted on, so that a study can still say which control it used.

    Args:
        path (Path | str): The control directory, which must already exist when a study runs. Its name is the
            control's `directory`. A `~` is expanded to the home directory.
        label (str | None): A short identifier for this control. Defaults to the directory's own name. An empty
            label is kept as it is.
        revision (str | None): The revision the directory holds, if it is known. Nothing here checks it out -
            the directory is taken as it stands - but it is what a runner that has to start branches from
            somewhere is given, and it is recorded as provenance either way.

    Raises:
        ValueError: If the path is not absolute, since a control outlives the working directory a study runs
            in and a relative path would mean different things from different places.
    """

    path: Path
    label: str
    revision: str | None
    # Derived rather than taken from the caller: nothing clones the directory into place, so its name is whatever
    # it is on disk, and for a directory that is already checked out, the revision it holds is the only thing a
    # runner could start from.
    directory: str
    start_point: str | None

    # Written out rather than generated, so that the label can default to the directory's name, which a field
    # default cannot refer to. Equality, hashing and the repr are still generated from the fields.
    def __init__(self, path: Path | str, label: str | None = None, revision: str | None = None):
        path = Path(path).expanduser()
        if not path.is_absolute():
            raise ValueError(
                f"ExistingDirectoryControlSource.path must be absolute, got {str(path)!r}. The control is "
                "found again from wherever a study runs, so a relative path would name different directories "
                "at different times."
            )
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "label", label if label is not None else path.name)
        object.__setattr__(self, "revision", revision)
        object.__setattr__(self, "directory", path.name)
        object.__setattr__(self, "start_point", revision)

    @property
    def origin(self) -> str:
        return str(self.path)

    def provenance(self) -> dict[str, str]:
        record = {"path": str(self.path)}
        if self.revision is not None:
            record["revision"] = self.revision
        return record
