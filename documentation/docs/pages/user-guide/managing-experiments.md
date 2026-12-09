# Managing experiments

Once the experiments of a study have been submitted, there are still a few things to do. In this tutorial we check how
the experiments are going, see which experiment is which, come back to a study in a later session, rerun the experiments
that failed, and archive and delete experiments. All of this works in the same way for every workflow engine. We use the
`manager` and the `allocations` of [Generating and running experiments](experiments.md). The details that are specific
to one workflow engine are on its own page: [Experiments with Payu](../access/payu.md) and [Cylc Rose
suites](../access/cylc-rose-suites.md).

The manager tells you what it is doing through Python's `logging` module. By default you only see the warnings.
To see more, turn on the INFO messages:

```python
import logging

logging.basicConfig(level=logging.INFO)
```

## Following the experiments

To see how the experiments are going, call [`status`][access.profiling.manager.ProfilingManager.status], which
checks how each run went:

```python
manager.status()
```

This returns a table with one row for each experiment, under its name. The columns are its status, the number of CPUs
its job occupied, the key of its layout, and one column for each of its labels. A label named as a column, such as
`status`, is shown under `status (label)`, and a label named `status (label)` under `status (label) (label)`, so that no
column replaces another. A label that an older record names `ncpus` or `experiment` is read as `ncpus (label)` or
`experiment (label)`, as the [troubleshooting table](#troubleshooting) says, and is shown under that name. A value that
is not known, such as the number of CPUs of a job that has not run, or a label the experiment does not have, shows as
`<NA>` in a column of numbers and as an empty cell in a column of text. The numbers keep their type, so you can still
sort and compare them. An experiment created from a [configuration choice](configuration-choices.md) without a layout
has `keeps the layout of the control` as its layout. The status always refers to the latest run:

| Status | Meaning |
|---|---|
| NEW | The manager has not submitted the experiment, and the workflow engine has no record of a run. |
| RUNNING | The experiment was submitted, and its latest run has not recorded an outcome yet. |
| DONE | The latest run succeeded. Only DONE and ARCHIVED experiments are parsed. |
| FAILED | The latest run failed, or its job ended before Payu could record an outcome. A Cylc suite fails as soon as one of its tasks fails and Cylc does not run it again. |
| ARCHIVED | The experiment has been archived, and is read from its archive from then on. |

The manager gets this information from the workflow engine. Payu keeps it in
[a job file for every run](../access/payu.md#following-the-experiments), and Cylc in the database of each suite.

## Telling the experiments apart

The experiments that the manager creates are numbered, `exp-0001` onwards, in the order they were created. The
name of an experiment therefore says nothing about it. To see which parallelisation layout each experiment runs,
ask the manager for the key of its layout:

```python
for name in manager.experiments:
    print(name, manager.layout_key(name))
```

For the ACCESS-ESM1.6 study of [Generating and running experiments](experiments.md), the first lines are:

```text
exp-0001 esm1p6-layout_piControl_atm_10x5_mom_7x7_ice_4
exp-0002 esm1p6-layout_piControl_atm_10x5_mom_8x6_ice_4
exp-0003 esm1p6-layout_piControl_atm_10x5_mom_7x7_ice_3
```

The key says how each component divides its cores. The layout itself is also there, as
`manager.experiments[name].layout`. The table of `status` and the printed manager show the keys too.

## What the manager keeps on disk

The manager writes two kinds of files, and it is from them that it knows what each experiment is.

The first is the record of an experiment, `<work_dir>/<experiment>/access-profiling.json`. It is written when the
experiment is created or added. It holds the version of its format, and what differs from one experiment to the
next:

| Entry | What it holds |
|---|---|
| `version` | The version of the format of the record. |
| `path` | Where the experiment is, relative to the working directory. |
| `run_path` | Where its runs are, when they are kept somewhere else, as the runs of a Cylc suite are. |
| `complete` | Whether the experiment was added as one that had already finished. |
| `layout` | The layout the experiment was created with, process grids included. |
| `changes` | What the study changed in the control beyond the layout: the changes of a [configuration choice](configuration-choices.md), or those given to `plan_scaling_experiments`, which are none by default. |
| `labels` | Keys and values of your own, which you can give in a configuration choice, to `plan_scaling_experiments`, or when you add an experiment. |
| `ncpus` | The number of CPUs the job was charged for. It stays `null` in the working directory, and is filled in only in the copy of the record that goes into the archive. |

An entry that is not known is `null`. This is the case for the layout and the changes of an experiment that you
added yourself.

The second is the study file, `<work_dir>/access-profiling-study.json`. It holds the version of its format, the
highest number given to an experiment so far, and the history of the study. The history has one entry for each call
that created, added, deleted or forgot experiments:

| Entry | What it holds |
|---|---|
| `when` | When the call was made, in UTC. |
| `call` | The method that was called. |
| `access_profiling_version` | The version of the package that made the call. |
| `manager`, `application` | The class of the manager, and the class and the name of the application. |
| `control` | The control that the experiments were created from. It is `null` for a call that added, deleted or forgot experiments. |
| `engine` | What the workflow engine adds. For Payu, this is the laboratory and the control options, and for Cylc, the control options. For an experiment that was added, it is the versions that its runs used, as the engine recorded them. |
| `experiments` | The names of the experiments that the call created, added, deleted or forgot. |

Note that neither file holds a status. The status of an experiment changes, so the manager always reads it from the
workflow engine.

Each file states the version of its own format, because a record can be read from an archive long after it was
written. The manager checks the version when it reads a file. If the file is in another format, is not a JSON
object or lacks one of its entries, the manager raises a `ValueError` that names the file.

The manager writes both files whole. It writes the new content to a temporary file beside the old one, and then puts
it in its place. This means that a session stopped part way through a write, for example because the disk is full,
leaves the file as it was.

## Picking a study up in a later session

A study often takes longer than one Python session. When you create the manager again in a new session, it finds
your experiments by itself. It registers every experiment of the working directory that has a record, and every
archive of the archive directory. The statuses are only kept in memory, so the experiments of the working directory
come back with the status NEW, and the manager then checks how their runs went. This is done by `update_statuses`,
which `run_experiments` and `parse_profiling_data` also call first. The exception is an experiment that you added as
a finished run, which comes back DONE, as its record says.

You can also plan and generate the study again with the same arguments. Do not worry, nothing is created or
submitted twice. The manager recognises the layouts and the configuration choices that
already have an experiment from the records, not from the names of the experiments. The tables that `generate` and
`run_experiments` return say what they skipped and why. For example, an experiment that the study already has is
`skipped: already in the study`, and one that has run is `skipped: already run`.

Note that a study has one application. The study file records the application of every call, so the manager
refuses, with a `ValueError`, a study made with another one. Two configurations of a model can run the same
components on the same grids, as the pre-industrial and historical configurations of ACCESS-ESM1.5 do. Without this
check, a manager of one would take the experiments of the other for its own.

It is also possible to add an existing experiment that was created in some other way, with
[`add_experiment_from_directory`][access.profiling.manager.ProfilingManager.add_experiment_from_directory]. The
directory of the experiment must be inside the working directory, and the manager assumes that the experiment has
finished. For example, to add an experiment that was set up by hand:

```python
from pathlib import Path

manager.add_experiment_from_directory(
    "piControl-by-hand",
    Path("/scratch/tm70/model_scaling/ACCESS-ESM1.6/piControl/piControl-by-hand"),
    labels={"set up": "by hand"},
)
```

Adapt the name and the path to your own experiment. The experiment keeps the name you give it. The name is also the
name of a directory, so it cannot contain a `/`. It can be anything else except a name of the form `exp-<digits>`,
which is how the manager names the experiments it creates. The
`labels` are optional. They must be JSON values, such as strings, numbers and lists, since they are kept in the
record. The manager writes a record for the experiment, in `<work_dir>/<name>`, so you only add it once. Adding
an experiment under a name that the study already has raises a `ValueError`. The manager also
writes into the history of the study which versions the runs of the experiment used, as Payu recorded them. You can
find what these are in [Experiments with Payu](../access/payu.md#experiments-added-from-existing-runs). On a
working directory that you cannot write to, such as a colleague's, the manager adds the experiment in this session
only, with a warning. You then add it again in each session, until you archive it into an archive directory of
your own. After that, stop adding it: a manager created later finds it from its archive, and refuses to add it
again. You can then compare these experiments with
each other, and with the ones the manager created, as shown in [Comparing experiments](comparing-experiments.md).

!!! note
    Experiments created with an earlier version of the package have no record. Their archives are still found,
    parsed and plotted. Those that are still in the working directory have to be added once, with
    `add_experiment_from_directory`. The manager does not recognise either as the experiment of a layout, so
    `plan_scaling_experiments` plans their layouts again, under new names.

## Running failed experiments again

Sometimes experiments fail. Once you know why, fix the problem and create the failed experiments again:

```python
plan = manager.plan_scaling_experiments(
    num_nodes_list=[1, 2, 3, 4, 5, 6, 8],
    cores_per_node=104,
    walltime=lambda num_nodes: 4 * 4 / num_nodes,  # a longer walltime than the first time
    allocations=allocations,
    regenerate_failed=True,
)
manager.generate(plan)
manager.run_experiments(retry_failed=True)
```

With `regenerate_failed=True`, the plan updates the failed experiments using the new arguments, and its column
`regenerates` names each of them, leaving the cell empty for a new experiment. The manager first asks the workflow
engine how each run went, so this also finds the experiments that failed in an earlier session. The experiments that are
running or that have finished are not touched. In the table that `generate` returns, an updated experiment is
`regenerated`, and one that has run again since the plan was made is `skipped: no longer failed`. Note that an updated
experiment keeps the status FAILED until it runs again. `run_experiments(retry_failed=True)` then submits the failed
experiments, together with any new ones. With Payu, pass the `nruns` the study first ran with too, since it is 1 by
default. See [Experiments with Payu](../access/payu.md#running-failed-experiments-again) to find out where Payu leaves
the outputs of a failed run, and how it cleans up before running again. For a Rose suite, see [Cylc Rose
suites](../access/cylc-rose-suites.md#running-failed-suites-again).

If the failure had nothing to do with the experiment itself, such as a node failure, there is nothing to fix. In
that case you only need `run_experiments(retry_failed=True)`.

Note that `regenerate_failed` is only for the experiments of a scaling study. An experiment created from a
[configuration choice](configuration-choices.md) is what its changes say, so corrected changes are another
experiment. Delete the failed experiment and create the corrected one with `plan_experiments`.

## Archiving

When an experiment has finished, you can archive it. This keeps its results in a safe place, and lets you find
them again in a later session.
[`archive_experiments`][access.profiling.manager.ProfilingManager.archive_experiments] writes every DONE
experiment to a `<experiment>.tar.gz` file in the archive directory and marks it ARCHIVED. It returns a table of
every experiment, whose column `outcome` says `archived` for those it archived. From then on, the manager reads the
experiment from its archive. Note that the directory of the experiment is not deleted.

The archive starts with the record of the experiment, now with its number of CPUs, so the manager reads both
without extracting the archive. If the number of CPUs cannot be read, the record leaves it `null`, with a warning,
and the experiment is archived all the same. The study file is copied into the archive directory as well. This
means that the history of a study is still there once its working directory is gone. It is also why the archive
directory has to be another directory than the working directory: `archive_experiments` refuses to archive anything
otherwise.

Each study needs an archive directory of its own, too. Every study numbers its experiments from `exp-0001`, so a
manager would take the archives of another study for its own experiments, and archiving with `overwrite=True` could
replace them. A manager therefore checks the two study files, when it is created and again before it archives
anything. The history in the study file of the working directory has to begin with the history in the study file of
the archive directory. Otherwise the manager refuses the archive directory, with a `ValueError`. This is always so
for the working directory that archived last, since archiving copies its study file.

A manager created with a new working directory and the archive directory of a study takes that study up again, as it
should. Once that manager has generated, added, deleted or forgotten experiments and then archived, a manager of the
working directory it took the study up from refuses the archive directory. Archiving from there would put back a
history without the calls made since. The same goes for a working directory whose study file you restored from an
earlier copy. To go on with the study in such a working directory rather than the new one, copy the study file of the
archive directory into it.

An archive is written whole, to a temporary file that takes the name of the archive only once it is complete. If
archiving stops part way, no archive is left, and you can simply archive the experiment again. You can also call
`archive_experiments` again at any time: an experiment that is already archived is passed over with an INFO
message, while one that is not yet DONE is passed over with a warning. The table says why it skipped each of them:
`skipped: already archived`, `skipped: not yet run`, `skipped: still running`, or `skipped: its run failed`. An
archive that cannot be read at all, such as an empty file, is skipped with a warning when the manager is created.

You can choose what goes into the archive. `exclude_dirs` and `exclude_files` leave out the directories and files
inside the experiment that match the given patterns. `follow_symlinks` decides what happens with symlinks. A
symlink that points to something inside the experiment is always kept as a symlink, so its target is only archived
once. A symlink that points to something outside the experiment is replaced by its target when symlinks are
followed. Otherwise it is left out, with an INFO message, because the archive could not be extracted with it.
Archiving also leaves out, with an INFO message, what it could not keep or extract:

- a symlink that is followed, but whose target does not exist
- a symlink that points to a directory holding it, or holding a symlink followed on the way to it, since it would be
  followed for ever. Only the parts of that directory that the archive reaches another way are archived.
- a symlink in a loop of symlinks, such as `a` linking to `b` and `b` to `a`, or a symlink that leads into one
- anything that is not a file, a directory or a symlink, such as a named pipe

The archive still holds the directory of the experiment when every file in it is left out. Each manager has its own
defaults, which you can find on its page: [Payu](../access/payu.md#archiving) and
[Cylc Rose suites](../access/cylc-rose-suites.md#archiving).

## Deleting experiments

There are two ways of removing experiments.
[`forget_experiment`][access.profiling.manager.ProfilingManager.forget_experiment] only makes the manager forget
an experiment. It removes the record of the experiment and adds the call to the study file, but
deletes none of the files of the experiment. Note that the archive of an archived experiment therefore stays, and a
manager that you create later finds the experiment again from it. On a study that you cannot write to, such as a
colleague's, the manager forgets the experiment in this session only, with a warning.
[`delete_experiments`][access.profiling.manager.ProfilingManager.delete_experiments] really deletes the
experiments, including what their workflow engine keeps for them. Since this cannot be undone, we recommend trying
it first with `dry_run=True`, which only shows what would be deleted:

```python
manager.delete_experiments(experiments=["exp-0001"], dry_run=True)
manager.delete_experiments(all_experiments=True)
```

The number of a deleted experiment is not given to another one. If you create its layout again, the new experiment
gets the next number.

Note that `delete_experiments` does not delete archives, so it refuses an archived experiment with a `ValueError`,
and deletes nothing. A manager created later would otherwise find the experiment again from its archive. To delete an
archived experiment, remove its archive, `<experiment>.tar.gz`, from the archive directory by hand. Then create the
manager again. If the experiment is still in the working directory, the manager finds it there, and you can delete
it with `delete_experiments`.

You can also free the space that an archived experiment takes in the working directory, and keep its archive. The
manager reads an archived experiment from its archive, so it needs none of the other files. Delete them by hand. With
Payu, first run `payu sweep --hard` in the directory of the experiment, `<work_dir>/<experiment>/<directory>`, as
described in [Experiments with Payu](../access/payu.md#deleting-experiments). This removes what Payu keeps for the
experiment in its laboratory. Then delete `<work_dir>/<experiment>`. For a Rose suite, delete
`<work_dir>/<experiment>` and the run directory of the suite, usually `~/cylc-run/<suite name>`. Where the run
directory is a link, delete the directory that it leads to as well. The manager still holds the experiment as
ARCHIVED, and a manager created later finds it again from its archive.

See [Experiments with Payu](../access/payu.md#deleting-experiments) for what exactly is deleted with Payu, and
[Cylc Rose suites](../access/cylc-rose-suites.md#deleting-experiments) for a Rose suite.

## Troubleshooting

If something does not work as expected, the manager usually tells you why. These are the messages you may see,
and what they mean:

| Message | What it means |
|---|---|
| `No layouts found for N nodes (C cores). Check the bounds and the constraints of the allocation strategy.` | The strategy admits no parallelisation layout at that size. Loosen its bounds or constraints, which [Counting the layouts](experiments.md#counting-the-layouts) shows how to check. |
| `N nodes of P cores are C cores, which is not a whole number of them. ...` | A size of `num_nodes_list` is a fraction of a node that makes no whole number of cores. Give the number of cores over the size of a node, such as `60 / 104`. |
| `K of the L layouts found for N nodes (C cores) were already planned for M nodes, ...` | A layout was found for two sizes of the plan, which plans it once, for the first of them. Its job is of that size where the application asks for the whole budget, as the Payu models do. The layouts of experiments that the study already has are not counted. Limit the idle cores in the strategy, as `MaxWastedCoreFractionConstraint` does, so that each layout fits one size only. |
| `More than M layouts found for C cores. Only the first M enumerated will be used, ...` | `max_layouts` truncated the search, keeping the first layouts found rather than the best ones. Tighten the strategy instead. |
| `Experiment <name> already exists for layout <key>. Skipping addition.` | Planning found a layout the manager already has an experiment for. Expected when planning a study again. The experiment keeps the size it was made for, which may differ from the size the layout was found for. |
| `Experiment <name> already exists for this configuration choice. Skipping addition.` | `plan_experiments` found a choice the manager already has an experiment for. Expected when planning a study again. |
| `Experiment <name> has been created for this configuration since the plan was made.` | A plan was generated after the study had come to have one of its experiments, for example because the plan was generated twice. That experiment is not created again. |
| `The plan regenerates experiment <name>, which this study no longer holds. ...` | The experiment was forgotten or deleted after the plan was made. Make the plan again. |
| `The plan was made by the study of <class> '<name>' in '<work_dir>', and this manager's is that of ...` | The plan was made by a manager with another application or another working directory. Generate it with the manager that made it, or make the plan again with this one. |
| `Experiment <name> keeps the labels it has, ...` | A plan found an experiment that the manager already has, or regenerates one, and gave it other labels. The experiment keeps its own. |
| `Two of the configuration choices are the same configuration: ...` | Two choices of one call have the same layout and the same changes. Give each configuration once. |
| `Both the layout and the configuration choice give a list for <file> > <key>, ...` | A choice with a layout gives a list for a key the application also gives a list for. Leave the list out of the choice. |
| `The changes of a configuration choice must be JSON values...` | The changes or the labels of a choice hold something a record cannot, such as a tuple, a path or NaN. Use lists, strings and finite numbers. |
| `The labels of an experiment must be JSON values...` | The labels of an experiment that you are adding hold something a record cannot, such as a tuple, a path or NaN. Use lists, strings and finite numbers. The experiment is not added. |
| `The study of the working directory '<work_dir>' and the archive directory '<archive_dir>' was made with <class> '<name>', ...` | The manager was created with another application than the one the study was made with. Create the manager with that application, or give it directories of its own. |
| `Experiment '<name>' was given a layout that is not a layout of '<application>', ...` | The manager was created with another application than the one its experiments were generated with, and the study file does not say so, for example because it is missing. Printing the manager shows `Layout: not a layout of <application>` for them. Create the manager with their application, or give it directories of its own. |
| `The record '<file>' states the format version <N>, and this version of access-profiling reads version <M>. ...` | A record or the study file was written in a format that the installed version of the package does not read. Update the package if a later version of it wrote the file. The message begins `The study file` for the study file, and `The record in the archive` for the record of an archive. |
| `The record '<file>' cannot be read, since ...` | A record or the study file is damaged, or was not written by the package. The message begins `The study file` for the study file, and `The record in the archive` for the record of an archive. Restore the file. Without its record, an experiment is no longer known to the manager, so it has to be added or generated again. Do not remove the study file: the highest number it records is what keeps the numbers of deleted experiments from being given again. |
| `The archive directory '<archive_dir>' holds the archives of another study than that of the working directory '<work_dir>': ...` | The study files of the two directories record different histories, so the archive directory belongs to another study. Nothing is archived. Create the manager with an archive directory of its own. |
| `The study file of the working directory '<work_dir>' records only the beginning of the history that the study file of the archive directory '<archive_dir>' records: ...` | Another working directory took the study up and has archived since, or the study file of this one is an earlier copy. Nothing is archived. Go on with the study in one working directory. To go on in this one, copy the study file of the archive directory into it. |
| `The archive directory '<archive_dir>' is the working directory '<work_dir>'. ...` | The manager was created with one directory as both. Nothing is archived. Create the manager with an archive directory of its own. |
| `Skipping the archive '<file>', which cannot be read: ...` | An archive is damaged, for example because an archiving with an earlier version of the package stopped part way. Archive the experiment again with `overwrite=True`, or remove the file. |
| `The number of CPUs of experiment '<name>' could not be read (...), ...` | The experiment was archived without its number of CPUs. The manager reads it from the archive when the experiment is parsed. |
| `The number of CPUs of experiment '<name>' is not known: ...` | The number of CPUs could not be read when the experiment was parsed, for the reason given. A selection or a plot that needs it raises this, and the others work. |
| `The layout of experiment '<name>' could not be read: ...` | The layout could not be read back when the experiment was parsed, for the reason given. A table or a plot that needs it raises this. |
| `These results hold no experiments. ...` | No experiment had finished when the logs were parsed, or a selection matched none of them. The message lists the experiments that were passed over, with their statuses. |
| `These results hold no experiment named [...]. ...` | `select_experiments("experiment", ...)`, or the `experiment_relabel_map` of `plot_bar_chart`, was given a name the results do not hold, such as a misspelt name, or an experiment that was not parsed, whose reason the message gives. For `select_experiments`, give each name as a value of its own, not a list of them. |
| `The record of the experiment at '<path>' has a label '<key>', which is now a coordinate every experiment has. ...` | The record was written before `ncpus` and `experiment` were reserved for coordinates. A label `run` gives the same message, saying that `run` is now the label `split_runs` gives each run. The label is read under the key `<key> (label)`. |
| `Could not update the working directory '<work_dir>' (...), so experiment '<name>' is forgotten in this session only, ...` | `forget_experiment` could not write the history or remove the record, because you cannot write to the study. A manager created later finds the experiment again, from its record or its archive. |
| `Could not update the working directory '<work_dir>' (...), so the history does not say that experiment '<name>' was forgotten. ...` | `forget_experiment` could not write the history, because you cannot write to the study. The experiment has neither a record nor an archive that can be read, as one added in this session only has neither, so a manager created later does not find it. |
| `Could not update the working directory '<work_dir>' (...), so experiment '<name>' is added in this session only, ...` | `add_experiment_from_directory` or `add_rose_experiment` could not write the history or the record, because you cannot write to the study. Add the experiment again in each session, until you archive it. Where it already had a record, or an archive that can be read, a manager created later finds it as that states it. |
| `Experiment name '<name>' is not the name of a single directory, ...` | An experiment was added under a name with a `/`, or under `.` or `..`. Its record is kept in a directory of that name in the working directory, so add it under a name without a `/`. |
| `Experiment name '<name>' is of the form this manager gives the experiments it generates. ...` | An experiment was added under a name such as `exp-0003`. Add it under another name. |
| `Experiments [...] are archived, and delete_experiments does not delete archives, ...` | `delete_experiments` was asked to delete an archived experiment, for example with `all_experiments=True`. Nothing was deleted. Leave the archived experiments out, or remove their archives by hand first, as described in [Deleting experiments](#deleting-experiments). |
| `The study already holds an experiment named '<name>' (<status>), ...` | An experiment was added under the name of one that the study already has, for example by adding it again in a later session. The manager finds it from its record or its archive, so leave the call out. Add another experiment under a name of its own. |
| `No new experiments to run. Will skip execution.` | Every experiment has been submitted or has finished. Pass `retry_failed=True` to run the failed ones. |
| `Experiment '<name>' is not completed (status: RUNNING). Skipping parsing profiling data.` | Only finished experiments are parsed. Wait for the run to finish. |
| `<Parser> read <what> in the regions [...] of '<log>', which no log of timers has, ...` | The parser misread the log, since the values it read break a rule that every log of timers keeps. For example, no minimum time is above the maximum. This can happen to a log in a format close to that of the parser. A log that is not optional stops `parse_profiling_data`, with a note that names the experiment. An optional log is skipped with an INFO message. [Logs and metrics](logs-and-metrics.md#things-to-watch-for) lists the rules. |
| `The profiling data of experiments [...] still has a 'run' dimension, ...` | The experiments ran several times. See [Reducing the runs](run-to-run-variability.md#reducing-the-runs). |
| `The log '<log>' of experiment '<name>' was written by one of its runs only, ...` | `select_best_run` was given a region of a log that only one run of the experiment wrote, while its other logs have several runs. That log belongs to no run, so it cannot choose one. Rank the runs by a region of a log that every run wrote. |
| `The region '<region>' of log '<log>' has no value of <metric> in any run of experiment '<name>', ...` | `select_best_run` was given a region that none of the runs of the experiment has a value for. Rank the runs by a region that every run has. |
| `Run <run> of experiment '<name>' is its best by the region '<region>' of log '<log>', but it did not write its logs [...], ...` | The best run did not write some logs that other runs of the experiment wrote, so no run could be kept in every log. Rank the runs by a region of one of those logs, or use `aggregate_runs` or `split_runs`. |
| `The bars of each experiment need a name of their own, but the experiments [...] would all be '<name>'. ...` | `plot_bar_chart` would show two experiments under one name, so the bars of one would replace those of the other. With `label`, select experiments that differ in it. With `experiment_relabel_map`, give each experiment a name of its own. |
| `The bars of each experiment need a name that the legend shows, but matplotlib leaves out of the legend a name that starts with '_', ...` | `plot_bar_chart` would name the bars of an experiment with a leading `_`, which matplotlib leaves out of the legend. The name is that of the experiment, one that `experiment_relabel_map` gives, or that of the coordinate given as `label`. Give each experiment a name in `experiment_relabel_map` that does not start with `_`, or name the bars by another coordinate. |
| `Several experiments use the same number of CPUs ...` | See [Selecting the best layouts](scaling-studies.md#selecting-the-best-layouts). |
| `The region '<region>' has no timing, or a timing of zero, at the smallest value of 'ncpus', ...` | `plot_scaling_data` reads the speedup of a region relative to its smallest size, where the region has no value or took no time. Leave that size out, with `select_experiments`, or leave the region out. |
| `The region '<region>' has no time, or a time of zero, at the fewest cores it was given, ...` | `plot_component_scaling_data` starts the ideal line of a region at the fewest cores of its component, where the region has no value or took no time. Leave those experiments out, or leave the region out. |
| `Experiment '<name>' has no label '<key>'. ...` | A table or a plot was asked for a label that one of its experiments does not have. Select the experiments that have it first, with `select_experiments`. |
| `Several regions are labelled [...], so a table or a plot could not tell them apart. ...` | Two regions have the same label, such as two regions named `Total` in two logs. Give each a `label` of its own. |
| `The log '<log>' of experiment '<name>' has no metric '<metric>'. ...` | The log does not provide the metric, which is `tmax` by default. Pass one of the metrics that the message lists as `metric`. |
| `None of the experiments [...] has a label '<key>'. ...` | `select_experiments` was asked for a label that no experiment has, as with a misspelt key. Check the key against the labels that the message lists. |
| `The metric '<name>' has the dimensions [...] besides the experiments and the regions, ...` | A table, a plot or a ranking of experiments or of runs was given a metric with more than one value for each region, such as a value for each PE. Choose a metric with one value for each region. |
| `Experiment '<name>' has the value <value> for '<coordinate>', which is not a number, ...` | `plot_metric` places the experiments along the x-axis by a number. Use the coordinate as the `series`, or draw a bar chart. |

Some messages are specific to one workflow engine. You can find them on its page, such as
[Experiments with Payu](../access/payu.md#troubleshooting).
