# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

import ast
import builtins
import inspect
import json
import os
import re
import runpy
import sys
from importlib.resources import files
from pathlib import Path
from types import FunctionType
from unittest import mock

import pytest

import access.profiling
from access.profiling.__main__ import _main
from access.profiling.cylc_manager import CylcRoseManager
from access.profiling.experiment import StudyPlan
from access.profiling.model_years import model_years_per_day
from access.profiling.models.om3 import OM3Configuration
from access.profiling.nci import service_units_per_model_year
from access.profiling.payu_manager import PayuManager
from access.profiling.results import ProfilingResults

GUIDE = files("access.profiling").joinpath("guide.md").read_text(encoding="utf-8")

# The page of the user guide, which the sdist leaves out with the rest of the documentation.
PAGE = Path(__file__).parents[1] / "documentation/docs/pages/user-guide/writing-a-notebook.md"

# The ESMF summary of a run of ACCESS-OM3, as its ESMF writes it, with the regions the guide reads.
ESMF_SUMMARY = """\
Region                         PETs   PEs    Count    Mean (s)    Min (s)     Min PET Max (s)     Max PET
  [ESMF]                       {pets}    {pets}    1        {total:.4f}    {total:.4f}    0       {total:.4f}    0
    [ensemble] RunPhase1       {pets}    {pets}    1        {whole:.4f}    {whole:.4f}    0       {whole:.4f}    0
      [OCN] RunPhase1          {pets}    {pets}    48       {ocean:.4f}    {ocean:.4f}    0       {ocean:.4f}    0
      [ICE] RunPhase1          {pets}    {pets}    48       {ice:.4f}    {ice:.4f}    0       {ice:.4f}    0
"""


def code_cells():
    """The Python blocks of the guide, in order: the code cells of its notebook."""
    return re.findall(r"```python\n(.*?)```", GUIDE, flags=re.DOTALL)


def prose():
    """The guide without its code blocks."""
    return re.sub(r"```.*?```", "", GUIDE, flags=re.DOTALL)


def api_names():
    """Every name the guide could mean by an identifier: what the package exports, the members of the types a study
    calls, and the arguments of their methods."""
    names = set(dir(access.profiling)) | set(dir(builtins))
    for kind in (PayuManager, CylcRoseManager, ProfilingResults, StudyPlan, OM3Configuration):
        names |= set(dir(kind))
        for base in kind.__mro__:
            for member in vars(base).values():
                function = member.fget if isinstance(member, property) else member
                if inspect.isfunction(function):
                    names |= set(inspect.signature(function).parameters)
    # The names the guide's own notebook gives its values.
    return names | {"manager", "plan"}


def api_signatures():
    """The signatures of what the guide could call, by name: the callables the package exports, and the methods of the
    types a study calls, without their `self`."""
    signatures = {}
    for name in access.profiling.__all__:
        value = getattr(access.profiling, name)
        if callable(value):
            signatures.setdefault(name, []).append(inspect.signature(value))
    for kind in (PayuManager, CylcRoseManager, ProfilingResults, StudyPlan, OM3Configuration):
        for name in dir(kind):
            member = inspect.getattr_static(kind, name)
            if name.startswith("_") or not isinstance(member, (FunctionType, classmethod, staticmethod)):
                continue
            signature = inspect.signature(getattr(kind, name))
            if isinstance(member, FunctionType):
                signature = signature.replace(parameters=list(signature.parameters.values())[1:])
            signatures.setdefault(name, []).append(signature)
    return signatures


def binds(signature, call, *, partial):
    """Whether the arguments of a call, whatever their values, are ones the signature takes by those names: all that it
    needs, or some of them if partial."""
    named = {keyword.arg for keyword in call.keywords}
    try:
        (signature.bind_partial if partial else signature.bind)(*call.args, **dict.fromkeys(named))
    except TypeError:
        return False
    return named <= set(signature.parameters)


def finish_runs(manager, plan):
    """Writes what Payu leaves of a finished run of every experiment of the plan, so that the real parsing reads it.

    Each experiment gets the job file of a run that succeeded, charged for the budget of its size, and the ESMF summary
    of the run in its first output directory. Each time comes from the layout of its experiment, so that no two
    experiments tie. Its directory gets the clock of the nuopc.runconfig that generation leaves there, which runs a
    year at a time, as the release's does.
    """
    for index, ((name, experiment), budget) in enumerate(
        zip(manager.experiments.items(), plan.table["cores"], strict=True)
    ):
        job_id = f"{index}.gadi-pbs"
        job = {
            "stage": "archive",
            "payu_run_status": 0,
            "scheduler_type": "pbs",
            "scheduler_job_id": job_id,
            "scheduler_job_info": {"Jobs": {job_id: {"Resource_List": {"ncpus": int(budget)}}}},
            "timings": {"payu_total_duration_seconds": 2e5 / experiment.layout.n_cores},
        }
        job_file = experiment.path / "archive" / "payu_jobs" / "0" / "run" / f"{job_id}.json"
        job_file.parent.mkdir(parents=True)
        job_file.write_text(json.dumps(job))
        cores = experiment.layout.n_cores
        whole = 1e5 / cores + index * 1e-3
        summary = ESMF_SUMMARY.format(pets=cores, total=whole + 1, whole=whole, ocean=0.9 * whole, ice=0.1 * whole)
        output = experiment.path / "archive" / "output000"
        output.mkdir(parents=True)
        (output / "ESMF_Profile.summary").write_text(summary)
        clock = "CLOCK_attributes::\n     calendar = NO_LEAP\n     stop_n = 1\n     stop_option = nyears\n::\n"
        (experiment.path / "nuopc.runconfig").write_text(clock)
        assert name == f"exp-{index + 1:04d}", "the experiments are in the order of the plan"


def run_cell(cell, namespace):
    """Runs a code cell as a notebook does, and returns how it shows the value of its last line, if any.

    A notebook shows the value of a cell that ends with an expression, so its repr is taken here as the notebook takes
    it, which exec alone would not. A semicolon at the end of the cell keeps the notebook from showing it.
    """
    tree = ast.parse(cell)
    last = tree.body.pop() if tree.body and isinstance(tree.body[-1], ast.Expr) else None
    exec(compile(tree, "guide.md", "exec"), namespace)
    if last is None:
        return None
    value = eval(compile(ast.Expression(last.value), "guide.md", "eval"), namespace)
    return None if cell.rstrip().endswith(";") else repr(value)


class TestPrintingTheGuide:
    """`python -m access.profiling guide` prints the guide that ships with the package."""

    def test_the_command_prints_the_guide(self, capsys):
        assert _main(["guide"]) == 0

        assert capsys.readouterr().out == GUIDE
        assert GUIDE.startswith("# Writing a study notebook\n")

    @pytest.mark.parametrize("arguments", [[], ["help"], ["guide", "again"]])
    def test_any_other_command_prints_the_usage(self, capsys, arguments):
        assert _main(arguments) == 2

        captured = capsys.readouterr()
        assert (captured.out, captured.err) == ("", "Usage: python -m access.profiling guide\n")

    def test_the_module_runs_as_a_program(self, capsys):
        with (
            mock.patch.object(sys, "argv", ["access.profiling", "guide"]),
            mock.patch.dict(sys.modules),
            pytest.raises(SystemExit, match="^0$") as exit_,
        ):
            # As `python -m` runs it: the module this test imported is not the one run.
            del sys.modules["access.profiling.__main__"]
            runpy.run_module("access.profiling", run_name="__main__")

        assert exit_.value.code == 0
        assert capsys.readouterr().out == GUIDE

    @pytest.mark.skipif(not PAGE.exists(), reason="the documentation is not part of the sdist")
    def test_the_documentation_includes_it(self):
        """The page of the user guide is the file itself, so that the two cannot say different things."""
        assert 'include-markdown "../../../../src/access/profiling/guide.md"' in PAGE.read_text()


class TestTheNotebookOfTheGuide:
    """The code cells of the guide run, in order, with the workflow engine faked and the runs written as Payu leaves
    them.

    The analysis cells parse those runs as a notebook would, with the logs and the parsers of the application, and
    each cell's last value is shown as a notebook shows it. A name the guide imports, a method it calls, an argument it
    passes, or a component, a log or a region it names, that the package or the application no longer has, fails here.
    """

    @mock.patch("access.profiling.payu_manager.ExperimentRunner")
    @mock.patch("access.profiling.payu_manager.ExperimentGenerator")
    def test_the_cells_run_in_order(self, mock_experiment_generator, mock_experiment_runner, tmp_path):
        namespace = {}
        shown = []
        environment = {name: value for name, value in os.environ.items() if name != "PAYU_LAB_PATH"}
        with mock.patch.dict(os.environ, environment, clear=True):
            for cell in code_cells():
                # The directories of the guide are examples on Gadi, which the test keeps under tmp_path.
                cell = cell.replace('"/scratch/tm70/', f'"{tmp_path}/scratch/').replace(
                    '"/g/data/tm70/', f'"{tmp_path}/'
                )
                assert not re.search(r'"/(scratch|g/data)/', cell), "a directory of the guide was left on Gadi"
                if "parse_profiling_data" in cell:
                    finish_runs(namespace["manager"], namespace["plan"])
                shown.append(run_cell(cell, namespace))

        manager, plan = namespace["manager"], namespace["plan"]
        assert "<StudyPlan of plan_scaling_experiments:" in "".join(filter(None, shown)), "ending a cell with the plan"
        plots = [value for cell, value in zip(code_cells(), shown, strict=True) if ".plot_" in cell]
        assert set(plots) == {None}, "a cell that plots shows the figure alone, not what its last line returns"
        best = namespace["best"]
        assert sorted(e.ncpus for e in best.experiments.values()) == sorted(set(plan.table["cores"])), "one per size"
        assert set(manager.status()["status"]) == {"ARCHIVED"}, "the runs finished, were parsed and were archived"
        assert set(plan.table["nodes"]) == {1, 2, 3, 4}, "the strategy of the guide finds layouts at every size"
        assert list(manager.experiments) == [f"exp-{number:04d}" for number in range(1, len(plan.experiments) + 1)]
        mock_experiment_generator.return_value.run.assert_called_once_with()
        mock_experiment_runner.return_value.run.assert_called_once_with()
        assert namespace["ax"].get_xlabel() == "Cores of the component"
        assert len(namespace["ax"].lines) > 0
        costed = namespace["costed"]
        assert all(service_units_per_model_year in data["cost"] for data in costed.data.values()), "a year per run"
        assert all(model_years_per_day in data["throughput"] for data in costed.data.values()), "the years per day"

    def test_every_call_the_prose_gives_is_one_the_package_takes(self):
        """A call outside the code, such as `select_experiments("dt", 900)`, binds to a function or a method of that
        name, and does so where a method differs between the managers, as `run_experiments(nruns=3)` does to Payu's. An
        argument given on its own, such as `series="dt"`, is a parameter of one of them. The names alone are checked
        by the test below, which leaves out any text with a space in it."""
        signatures = api_signatures()
        known = api_names()
        refused = []
        for token in re.findall(r"`([^`]+)`", prose()):
            alone = re.match(r"\w+=", token) is not None
            try:
                call = ast.parse(f"_({token})" if alone else token, mode="eval").body
            except SyntaxError:  # Text that is not code: a name of an experiment, a magic, a command.
                continue
            if not isinstance(call, ast.Call):
                continue
            name = call.func.attr if isinstance(call.func, ast.Attribute) else getattr(call.func, "id", None)
            if not alone and name not in signatures and name in known:
                continue  # A call of Python or of another library, such as `print(plan)` or `ax.set(...)`.
            if alone:
                callables = [signature for found in signatures.values() for signature in found]
            else:
                callables = signatures.get(name, [])
            if not any(binds(signature, call, partial=alone) for signature in callables):
                refused.append(token)
        assert refused == []

    def test_the_cells_name_no_experiment(self):
        """As the guide asks: an experiment is picked out by a coordinate, never by its name."""
        assert not any(re.search(r"exp-\d{4}", cell) for cell in code_cells())

    def test_every_name_the_prose_gives_is_one_the_package_has(self):
        """A method or an argument the guide names outside its code, such as `nruns`, is checked too."""
        known = api_names()
        unknown = set()
        for token in re.findall(r"`([^`]+)`", prose()):
            # Text that is not code: a name of an experiment, a string, a magic, a command.
            if re.search(r"[\s%-]", token) or token.startswith(('"', "'")):
                continue
            unknown |= set(re.findall(r"[A-Za-z_]\w*", re.sub(r"\"[^\"]*\"", "", token))) - known
        assert unknown == set()
