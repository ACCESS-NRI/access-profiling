# Experiments with Payu

[`PayuManager`][access.profiling.payu_manager.PayuManager] is the manager for applications that are run with
[Payu](https://payu.readthedocs.io/en/stable/), such as ACCESS-ESM1.5, ACCESS-ESM1.6, ACCESS-OM2 and ACCESS-OM3. It
creates the experiments with [experiment-generator](https://access-experiment-generator.access-hive.org.au/), and
submits them on NCI's Gadi with [experiment-runner](https://access-experiment-runner.access-hive.org.au/). It then
uses the records that Payu keeps of every run. If you are new to the package, start with
[Generating and running experiments](../user-guide/experiments.md) and
[Managing experiments](../user-guide/managing-experiments.md), which go through a whole study with Payu. Here you
will find the details that are specific to Payu. The examples below are based on the `manager` of the first of those
pages.

## Before you start

To run a study, you need:

- An NCI project with enough compute allocation for every experiment of the study. Each experiment is a PBS job,
  and a study easily has hundreds of them.
- Three directories. The working directory is where the experiments are generated. The directory for the
  laboratories, on `/scratch`, is where Payu runs them (see [The laboratory](#the-laboratory)). The archive
  directory, on `/g/data`, is where the finished experiments are kept.
- Access to the control's repository. The presets name their releases by `git@github.com:` URLs, which need an
  SSH key registered with GitHub on Gadi. If you have none, pass a control with the repository's HTTPS URL instead:
  `GitControlSource("https://github.com/ACCESS-NRI/access-esm1.6-configs.git", "release-piControl-2.1")`.
- An environment with access-profiling installed, as described in [Getting started](../getting-started.md#on-gadi),
  on a login node or in an ARE session.

## Generating the experiments

The control options of a study are given to the manager, as its `control_options`. These are changes that are applied
to the control before the experiments are created, given for each file. They use the format of
[experiment-generator](https://access-experiment-generator.access-hive.org.au/), where `"REMOVE"` deletes a key.
[Creating the manager](../user-guide/experiments.md#creating-the-manager) shows the options the releases of
ACCESS-ESM1.6 and ACCESS-OM3 need.

The application can also need changes of its own, which it applies to the control whatever the study, as its
[`control_changes`][access.profiling.application.Application.control_changes]. ACCESS-OM3 turns on the ESMF profiling
summary in this way, through two environment variables of `config.yaml`. The control options are merged over these
changes, key by key, so where both change the same setting, the control options win. Printing the manager shows both.
In both, the changes to `config.yaml` are given as a dictionary of its keys and their values, such as
`{"queue": "normalsr"}`. Anything else, even a mapping of another type, is refused with a `ValueError` before any
experiment is created.

The releases of ACCESS-OM2 need two more options. The first one concerns the ocean. In the releases, MOM5 runs a
parallelisation layout with a mask. A mask table, which is one of the inputs of the ocean submodel, lists the ranks
that only hold land, so that they are not run. The table is named after the process grid it was made for, and MOM5
refuses to run any other process grid with it. The generated layouts run without a mask, so the table has to be
removed from the inputs.

experiment-generator merges a list of the control options into the list of the control by position. The first item
changes the first item of the control, the second item changes the second, and so on. The items of the control after
the end of the list are kept. Two words have a meaning of their own as items. `"PRESERVE"` keeps the item of the
control in that position, and `"REMOVE"` deletes it. In the control options, a list is given as it is, and not
wrapped in another list as in [the changes of a choice](#the-changes-of-a-choice).

The option therefore names the position of the table among the inputs of the ocean, which is the second submodel. In
`release-1deg_jra55_ryf-4.1`, the table is the seventh input of the ocean. The option keeps the atmosphere and the
first six inputs, and removes the seventh. This is the dictionary that you give the manager as `control_options`:

```python
control_options = {"config.yaml": {"submodels": ["PRESERVE", {"input": ["PRESERVE"] * 6 + ["REMOVE"]}]}}
```

Check the position of the table in the `config.yaml` of your control first. The table is the seventh input in the
`-4.1` and `+wombatlite-3.0` releases of every resolution, but the 13th in `release-1deg_jra55_ryf_bgc-3.0`. Note
that giving the inputs again without the table is not enough. That list is one item shorter than the list of
the control, so the last input of the control is kept after it. The last input then appears twice, and a table that
is the last input stays.

The alternative is the `mask: true` option of Payu on the ocean submodel. It needs a reference table,
`mask_table.<masked>.<nx>x<ny>`, among the inputs for every layout of the study.

The second option concerns the sea ice. The presets write the grid and the blocks of CICE5 for `cice_auscom.exe`.
This is the executable of `access-om2/2026.08.002` and later, and it reads its grid when it runs. The `+wombatlite`
releases already run it. The `-4.1` and `_bgc` releases run a CICE5 that is compiled for their layout instead. For
these, the control options also load that module:

```python
control_options["config.yaml"]["modules"] = {"use": ["/g/data/vk83/modules"], "load": ["access-om2/2026.08.002"]}
```

So what happens when the experiments are created? First, the control is cloned into the working directory, under
`config`. The control changes of the application and the control options are committed there on a branch named `ctrl`,
together with the laboratory of the study and an experiment name, also `ctrl`. Then one branch is created from `ctrl`
for each experiment. The branch has the name of the experiment, such as `exp-0001`. It contains the changes for its
parallelisation layout, the changes of its configuration choice, its walltime and its name.

### The changes of a choice

The `changes` of a [`ConfigurationChoice`][access.profiling.experiment.ConfigurationChoice] are handed to
experiment-generator as they are. They are what one experiment changes in the control, given for each file.
[Configuration choices](../user-guide/configuration-choices.md) shows them in use. These are the rules of the
generator that you need most often:

| What you write | What it does |
|---|---|
| A mapping | It is merged into the file key by key. The keys you do not name keep the value of the control. |
| A number or a string | It replaces the value of the control. |
| `"REMOVE"` | It deletes the key. As an item of a list inside another list, it deletes the item that the control has in that position. |
| A list inside another list, such as `[["a", "b"]]` | The inner list is merged into the list of the control, item by item. The items of the control after its end are kept. A list that is not wrapped is read as one value for each experiment. |
| `"PRESERVE"` as an item of such a list | It keeps the item that the control has in that position. The generator raises an error if the control has no item there. |
| A string with its own quotes, such as `"'roundrobin'"` | It is written with its quotes. A string of a Fortran namelist needs them, since the generator adds none. |

For example, this choice sets a walltime, changes a string of CICE6's namelist and removes a key of `MOM_input`:

```python
from access.profiling import ConfigurationChoice

choice = ConfigurationChoice(
    {
        "config.yaml": {"walltime": "2:00:00"},
        "ice_in": {"domain_nml": {"distribution_type": "'roundrobin'"}},
        "MOM_input": {"IO_LAYOUT": "REMOVE"},
    }
)
```

The walltime of an experiment is the `walltime` of its `config.yaml`, as a string. A choice that gives none keeps the
walltime of the control. A choice cannot set the `laboratory` or the `experiment` of `config.yaml`. The manager sets
both itself, and raises a `ValueError` if a choice names one of them. Name the file `config.yaml`: the manager refuses
another spelling of its path, such as `./config.yaml`, in the changes of a choice. The same rules hold for the
`changes` of [`plan_scaling_experiments`][access.profiling.manager.ProfilingManager.plan_scaling_experiments], which
may not set the walltime either, since its `walltime` argument gives the walltime of each size. In the control options,
the manager refuses a file named by a path that is absolute, or not written as Git writes it, such as `./input.nml`.
Such a change to the control would be dropped by experiment-generator without a word, and the experiments would run
without it.

If the choice has a layout, its changes are merged over the changes that the application makes for the layout.
Mappings are merged key by key, and where both give a value, the value of the choice is used. If both give a list
for the same key, the manager raises a `ValueError`, because only the generator knows how to merge two lists.

### The laboratory

Payu runs every experiment in a laboratory. During a run, the files of the experiment are in
`<laboratory>/work/<experiment>`. When the run is over, Payu moves its outputs and the records of its jobs to
`<laboratory>/archive/<experiment>`. The directory of the experiment links to both, as `work` and `archive`, and the
manager reads everything through these links.

Each study has a laboratory of its own, in the directory that you give the manager as `lab_dir`. The laboratory is
named after the model and 8 hexadecimal digits that identify the working directory of the study, for example
`/scratch/tm70/model_scaling/access-esm1.6-763e5952`. This means that one `lab_dir` can hold the laboratories of all
your studies. The manager writes the laboratory into the `config.yaml` of the control, so that every experiment and
every Payu command uses it. It also logs it when it creates the experiments, and you can find it in its
[`laboratory`][access.profiling.payu_manager.PayuManager.laboratory] property. Put `lab_dir` on `/scratch`, which is
meant for the large files that the runs write.

Why does each study need its own laboratory? Without one, Payu uses its default,
`/scratch/<project>/<user>/<model>`, which every study of the model and all your other Payu experiments share. Every
study numbers its experiments in the same way, from `exp-0001`, so two studies would share directories. A study
would then skip the experiments that another study has already run, and read their results instead. Deleting an
experiment would also delete the runs of the other study. For this reason, a manager without a `lab_dir` refuses to
create experiments, and the control options cannot name a laboratory. A manager that only reads, archives or deletes
experiments needs no `lab_dir`. The experiments created before the study had a laboratory keep the one that their
branch states.

The `PAYU_LAB_PATH` environment variable would get in the way. When it is set, Payu uses it instead of the laboratory
in `config.yaml`, but only on the login node: experiment-runner submits `payu run` without a laboratory, so the PBS
job never receives it. The experiments would then run in one laboratory while the manager reads another. For this
reason, the manager refuses to create, run or delete experiments while `PAYU_LAB_PATH` is set.

Note that the first clone of the control still uses the control's own laboratory, as it is made before the laboratory
of the study is written into the control. Payu leaves a few empty directories there, and a `metadata.yaml` under
`archive/config-ctrl-<id>`. This is why the manager names the experiment of `ctrl`. Every later call of the generator
checks `ctrl` out again. Without a name, Payu would look for its archive in the laboratory of the study, find none,
and refuse. The control options and the control changes of the application cannot name an `experiment`, since the
manager's own name would replace it. Each experiment is branched from `ctrl` before its own name is written into it,
so Payu also leaves a `metadata.yaml` under `archive/ctrl` in the laboratory of the study. Deleting experiments
does not remove it.

## Reading a configuration from its control

The presets describe the configurations as their controls were when the package was released. If your configuration
is on another branch, a fork or a commit, you can read it from the files of the control instead, with the
`from_control` of its model:
[`ESM16Configuration.from_control`][access.profiling.models.esm16.ESM16Configuration.from_control],
[`ESM15Configuration.from_control`][access.profiling.models.esm15.ESM15Configuration.from_control],
[`OM2Configuration.from_control`][access.profiling.models.om2.OM2Configuration.from_control] and
[`OM3Configuration.from_control`][access.profiling.models.om3.OM3Configuration.from_control]. Each one reads the
files in which its model states the layout. For the models with submodels, these are `config.yaml` and, where the
control runs CICE5, its namelist `ice/cice_in.nml`. ACCESS-ESM1.5 runs CICE4, whose executable is built for the
number of ranks the control gives it, so its reader reads `config.yaml` alone. For ACCESS-OM3, they are
`nuopc.runconfig` and `ice_in`. The configuration is named after the `jobname` of `config.yaml`, unless you give it a
name. A control of another model is refused.

For the models with submodels, a control whose submodels are not those of the releases, in their order and under
their names, is refused too. These are `atmosphere`, `ocean` and `ice`, of those the control runs. ACCESS-ESM1.5 and
ACCESS-ESM1.6 then add `coupler` when there is more than one. experiment-generator merges the submodels of a change
with those of `config.yaml` by position, so a component would otherwise be given the cores of another submodel. The
layout of a run is read back by the names of its submodels, so under other names it would not be read back.

The name of the configuration is part of the study, so it has to be the same in every session. This is why a
`jobname` that is the name of the control directory is refused, and the configuration then needs a name. Once a
study has generated experiments, experiment-generator has replaced the `jobname` of the clone with the name of the
clone's directory, `config` by default. Read in a later session, it would give the configuration another name, and
the manager would refuse the study as made with another application. Give the configuration the name that the study
was made with, as the example below does.

The files have to be on disk, but the manager that would clone them cannot be created before the configuration.
This is what [`clone_control`][access.profiling.payu_manager.clone_control] is for. It clones the control first, in
the same way as generating the study does: into the working directory, under the directory of the control, at its
start point, with experiment-generator. When the study is generated later, the clone is found there and reused, so
nothing is fetched twice. A control that is already cloned is left alone.

This is the only place where the package fetches anything, and it is an explicit call. If the repository of the
control asks for credentials, it does so here, from a terminal, and never while a configuration is being created.

In this example we read the 100 km configuration of ACCESS-OM3 from its development branch, and then create the
manager with it. `work_dir`, `archive_dir` and `lab_dir` are the three directories of your study:

```python
from access.profiling import GitControlSource, OM3Configuration, PayuManager
from access.profiling.models.om3 import OM3_CONFIGS_REPOSITORY
from access.profiling.payu_manager import clone_control

control = GitControlSource(OM3_CONFIGS_REPOSITORY, "dev-MC_100km_jra_ryf")
om3 = OM3Configuration.from_control(clone_control(work_dir, control, OM3Configuration.model_type), name="MC-100km")
manager = PayuManager(work_dir, archive_dir, om3, control, lab_dir=lab_dir)
```

An [`ExistingDirectoryControlSource`][access.profiling.control.ExistingDirectoryControlSource] needs no clone:
read the configuration from its `path`. A configuration that is read in this way is what its control states. For
ACCESS-OM3, this means the block size that the control fixes for CICE6. The search then gives CICE6 no more ranks
than there are blocks of that size, since a rank without a block aborts the run. The presets choose the block size
from the number of ranks instead, so that every rank holds 5 to 8 blocks at any number of cores
([`OM3_CICE6_BLOCKS_PER_RANK_RANGE`][access.profiling.models.om3.OM3_CICE6_BLOCKS_PER_RANK_RANGE]). If you want the
same for a configuration read from a control, replace the partitioning:

```python
from dataclasses import replace

from access.profiling.models.om3 import OM3_CICE6_BLOCKS_PER_RANK_RANGE

om3 = replace(
    om3,
    sea_ice=replace(om3.sea_ice, block_shape=None, blocks_per_rank_range=OM3_CICE6_BLOCKS_PER_RANK_RANGE),
)
```

The reader of ACCESS-OM3 does not read `MOM_input`: a `LAYOUT` or a `MASKTABLE` that the control fixes there is
removed from every layout of a study. The reader of ACCESS-OM2 also reads a control whose CICE5 is compiled for its
grid, as in the `-4.1` and `_bgc` releases. No setting of such a control states the grid, so the configuration states
none either. Its CICE namelist states neither `nx_global` nor `ny_global`, and a namelist that states one without the
other is refused. The logs and the layouts of its runs are read as for any other configuration, since neither depends
on the grid. Its layouts are neither searched for nor written, though. Planning a scaling study with it raises a
`ValueError`, and so does a configuration choice with a layout. These releases are profiled with the preset of their
resolution instead.

## Running the experiments

[`run_experiments`][access.profiling.payu_manager.PayuManager.run_experiments] submits every NEW experiment with
experiment-runner. The branch of each experiment is cloned into its own directory,
`<work_dir>/<experiment>/<directory>`, where `<directory>` is the name of the clone of the control, `config` by
default. Payu runs the experiment from there, and `payu run` submits the PBS job. Payu keeps the outputs of each run
in the archive of the experiment, under `archive/outputNNN`, and the records of its jobs under `archive/payu_jobs`.

experiment-runner counts the runs that an experiment has done by the entries of its archive whose names start with
`output` and three digits, and it submits only the runs still to do. This means that a copy you make in the archive,
such as `output000-old`, would be counted as a run. If the experiment failed after archiving some output, the copy
would be deleted instead, since its archive is cleaned before it is submitted again, as described in
[Running failed experiments again](#running-failed-experiments-again). The manager therefore refuses an experiment
whose archive holds such an entry, with a `ValueError`, and submits nothing. Move the entry out of the archive first.

A manager created without a control reads `<directory>` from the records of the experiments it submits, since a study
can clone its control under any name. experiment-runner takes one name for the whole call, so the manager takes it
from the first experiment the study generated among them, or from the first experiment where it generated none. This
is because an added experiment can be anywhere. Where another experiment is not at
`<work_dir>/<experiment>/<directory>`, the call is refused with a `ValueError`, and nothing is submitted. Create the
manager with the control the experiments were generated from instead.

By default, the experiments start from the initial conditions of the control. It is also possible to start them
from the restart files of another experiment. To do this, run them with `startfrom_restart` set to
`"<experiment>/restartNNN"`. Its default value is `"cold"`:

```python
manager.run_experiments(startfrom_restart="exp-0001/restart000")
```

### Running an experiment several times

You can run each experiment more than once with the `nruns` argument of `run_experiments`, which is 1 by default.
It applies to the experiments that the call submits: the NEW ones, and the FAILED ones when `retry_failed=True`. An
experiment that has run is DONE, and no later call submits it again: the table that the call returns says
`skipped: already run`. So ask for the runs when the experiments first run:

```python
manager.run_experiments(nruns=3)
```

The runs are submitted together, as one `payu run -n <runs>`. By default, Payu runs them one after the other, and each
run continues the simulation from the restart files of the previous one. This means that the runs simulate consecutive
periods of the same length. They are not exactly the same simulation.

If you want all the runs to time exactly the same simulation, use the `repeat` option of Payu. Every run then
starts from the same initial conditions as the first one. This is a setting of `config.yaml`, so it goes in the
control options that you give the manager. To turn it on:

```python
control_options = {"config.yaml": {"repeat": True}}
```

Note that a repeat run does not keep restart files. Its outputs are still numbered `output000`, `output001` and so
on.

!!! warning "Set `repeat` when the study is first generated"
    Changing the control options later has no effect on the experiments that already exist. You therefore have
    to set `repeat` the first time you generate the study. Payu also refuses to start a repeat run if there are
    archived restart files, so keep `startfrom_restart` at its default value, `"cold"`.

The first run of a model is often not like the ones that follow. For example, a model that starts without sea ice
does less work in the sea ice in its first year. To time a later part of the simulation instead, run the control
once to spin the model up, and start every repeat from the restart files of that run. This is the `restart`
setting of `config.yaml`, which names a directory of restart files outside the archive of the experiment:

```python
control_options = {"config.yaml": {"repeat": True, "restart": "/scratch/tm70/spinup/archive/restart000"}}
```

The path is only an example, so adapt it to the restart files of your own spin-up run. Every run of every experiment
then starts from these restart files, so all the runs time the same period of the same simulation. There are a few
things to keep in mind:

- The spin-up run must have finished before the experiments run, since Payu reads the restart files at the start of
  every run.
- Every experiment reads the same restart files, whatever its layout. The model must therefore be able to read
  them with every layout of the study.
- The spin-up run is not part of the study. Run it with a manager of its own, so that it is not parsed or plotted
  with the experiments.

See [Run-to-run variability](../user-guide/run-to-run-variability.md) to find out how much the timings of the
runs vary, and how to get one value per experiment.

## Following the experiments

How does the manager know the status of an experiment? Payu writes a job file for every run, under
`archive/payu_jobs`, and when the run finishes it records there whether the run succeeded. The manager looks at
the job file of the latest run. If there is none, the experiment is NEW. If the run has not finished and PBS still
has its job, the experiment is RUNNING. Otherwise it is DONE or FAILED.

There is one special case. If PBS kills a run, for example because it ran out of walltime or lost a node, the run
never gets the chance to record that it failed. When a job file has no result, the manager therefore asks PBS
about the job, with `qstat -x`. If PBS says that the job has finished, or does not know the job any more, the job
was killed, and the experiment is FAILED. Note that if PBS cannot be asked, for example because `qstat` is not
available or does not answer, or if its answer cannot be read, the experiment stays RUNNING.

An experiment run with `nruns` greater than 1 is a second special case. Payu submits one run at a time: the job of
each run records its result, and then submits the next run. The next job file only appears at that point. When a
run has succeeded and more runs are to follow, the manager therefore asks PBS about its job too. While PBS still has
the job, the experiment is RUNNING. By the time the job is over, the job file of the next run is written, and the
manager reads that one instead. If there is still no next job file, Payu stopped early, for example because of a
`stop_run` file in the control directory, and the experiment is DONE. Here too, if PBS cannot be asked, or if its
answer cannot be read, the experiment stays RUNNING.

In a later session, the manager finds your experiments again from their records, as described in
[Managing experiments](../user-guide/managing-experiments.md#picking-a-study-up-in-a-later-session). You can also
plan and generate the study again with the same arguments. This is safe: the layouts that already have an experiment
are skipped, so the generator is not called for them.

## Experiments added from existing runs

An experiment that was run some other way is added with
[`add_experiment_from_directory`][access.profiling.manager.ProfilingManager.add_experiment_from_directory], as
described in [Managing experiments](../user-guide/managing-experiments.md#picking-a-study-up-in-a-later-session). It
was not created from the control of the study, so the history of the study cannot name a control for it. Instead, the
manager reads which versions its runs used from the job files that Payu wrote for them, under `archive/payu_jobs`. It
reads the job file of the latest attempt at each run. The history entry of the call then has a list, `runs`, in its
`engine`, with these entries for each run:

| Entry | What it holds |
|---|---|
| `run` | The number of the run. |
| `repository` | The repository of the control, which Payu writes as `url` in the experiment's `metadata.yaml`. |
| `commit` | The commit that the run started from. |
| `modules` | The `modules` of the `config.yaml` that the run used, which say which build of the model it loaded. |
| `payu_version` | The version of Payu that ran it. |

An entry is `null` where the job file does not record it. Note that Payu only records the commit when its run log is
on, which it is by default. Before each run, the run log commits the configuration files that changed, and this is
the commit that the history records. The run log only commits the files that Payu lists for the model, so the commit
may not hold every file that the run used. A job file that cannot be read is left out, and nothing is recorded for an
experiment that has no job file.

## Running failed experiments again

To find out why a run failed, look at its outputs. They are in the directory of the experiment,
`<work_dir>/<experiment>/<directory>`, and in its PBS output files. When you create a failed experiment again, its
changes are applied to its branch once more. If the failed experiment had already archived some output, it is
cleaned with `payu sweep --hard` before it is submitted again. This removes everything that its earlier runs
archived, so the experiment starts again from the beginning. It then has as many runs as `nruns` asks for, which is 1
by default, so pass the same `nruns` as when the study first ran, for example
`run_experiments(retry_failed=True, nruns=3)`.

## Archiving

By default, the Payu manager does not archive `.git` and `restart*` directories and `*.nc` files. It follows symlinks,
so that the outputs that Payu keeps in its laboratory are archived together with the experiment. Note that if you pass
`exclude_files` or `exclude_dirs`, they replace the defaults. If you only want to add to the defaults, you have to
repeat them. The ACCESS-ESM1.6 study of [access-model-scaling](https://github.com/ACCESS-NRI/access-model-scaling), for
example, also leaves out the UM's output files:

```python
manager.archive_experiments(exclude_files=["*.nc", "aiihca*"])
```

## Deleting experiments

For each experiment it deletes,
[`delete_experiments`][access.profiling.payu_manager.PayuManager.delete_experiments] first runs
`payu sweep --hard` in the directory of the experiment, which removes what Payu keeps for the experiment in its
laboratory. It then deletes the whole of `<work_dir>/<experiment>`, which holds that directory and the record of the
experiment. The branch of the experiment stays in the clone of the control. This is why the number of a deleted
experiment is not given to another one: a new experiment would be created on top of that branch.

The directory of an experiment is `<work_dir>/<experiment>/<directory>`, where `<directory>` is the name that the
clone of the control has in the working directory. A manager created without a control reads this name from the
records of the experiments it deletes, from one that was generated where there is one. An experiment that is not in
such a directory, such as one added from another directory, is refused with a `ValueError`, and nothing is deleted.
Delete its directory by hand instead, and forget the experiment with
[`forget_experiment`][access.profiling.manager.ProfilingManager.forget_experiment]. The same happens to an
experiment created from a control that was cloned under another name. Delete such experiments in a call of their own,
with a manager created without a control.

An experiment is also refused when `<work_dir>/<experiment>` holds anything other than its directory and its record.
This is because experiment-runner would delete it together with the experiment. Move it out of
`<work_dir>/<experiment>` first.

With `remove_repo_dir=True`, the clone of the control in the working directory is also deleted, but only when it
is safe to do so. This clone has the branches of all the experiments of the study, and the experiments are cloned
from it. For this reason it is kept as long as there are experiments that may still be run, which are the ones
that are NEW, RUNNING or FAILED. It is also kept while an experiment is inside it, such as one added from the clone
itself. When this happens, the manager tells you which experiments they are, in an INFO message. A manager created
without a control deletes the clone only in a call that deletes a generated experiment. Otherwise, the name it reads
from an added experiment could be that of any directory in the working directory.

## Troubleshooting

These are the messages of Payu and of experiment-runner you may see, and what they mean:

| Message | What it means |
|---|---|
| `-- You have duplicated runs for ... hence not submitting this job!` | A job of that experiment is still queued or running, so experiment-runner does not submit another. |
| `The control '<label>' states no start point. ...` | The Payu manager branches every experiment from a particular revision of the control. Give an `ExistingDirectoryControlSource` its `revision`. |
| `Cannot create experiments without a lab_dir: ...` | The manager has nowhere to put the laboratory of the study. Create it again with a `lab_dir` on `/scratch`. |
| `PAYU_LAB_PATH is set, to '...'. ...` | Payu would run the experiments in another laboratory than the one the manager reads. Unset the variable, for example with `del os.environ["PAYU_LAB_PATH"]`, and try again. |
| `The control options name a Payu laboratory, ...` | The laboratory of a study is the manager's to choose. Remove `laboratory` from the control options, and give the manager the directory that is to hold it as `lab_dir`. |
| `The changes made to the control name a Payu experiment, ...` | The experiment of the control is the manager's to name. Remove `experiment` from the control options, or from the control changes of the application. |
| `No archive matching current branch found in: ...` | The study was first generated by version 0.3, whose `ctrl` branch names no experiment. In the clone of the control, under the working directory (`config`, unless the control source names another `directory`), check out `ctrl`, add `experiment: ctrl` to its `config.yaml`, and commit it. Payu's advice to use `--new-uuid` does not apply. |
| `The changes of an experiment set ['laboratory'] in config.yaml, which the manager sets itself: ...` | A configuration choice names the `laboratory` or the `experiment` of `config.yaml`. Remove it from the changes of the choice. |
| `The changes of an experiment name config.yaml as './config.yaml'. ...` | A configuration choice names `config.yaml` by another spelling of its path. Write the key as `config.yaml`. |
| `The changes made to the control name the file './input.nml'. ...` | The control options, or the control changes of the application, name a file by a path that is absolute or not normalised. Write the key as the path of the file relative to the control, such as `input.nml`. |
| `The changes of a scaling study set the walltime in config.yaml, ...` | The `changes` of `plan_scaling_experiments` set the walltime, which its `walltime` argument gives. Remove it from the changes. |
| `The size of a node of the queue '<queue>' is not known, and config.yaml states no platform.nodesize. ...` | Payu's job files do not record the number of CPUs of the experiment, so the manager works it out from its `config.yaml`, as Payu does under PBS. It knows the size of the nodes of the queues that Payu knows on Gadi, and the queue named is not one of them. Add `platform.nodesize` to that `config.yaml`. |
| `Experiments [...] are not where experiment-runner would run the experiments of this call from, ...` | `run_experiments`, on a manager created without a control, was to submit experiments that are not all in `<work_dir>/<experiment>/<directory>`, for the directory of the first generated one, or of the first one where none was generated. Nothing was submitted. Create the manager with the control the experiments were generated from. See [Running the experiments](#running-the-experiments). |
| `Experiments [...] are not where experiment-runner deletes the experiments of this call from, ...` | `delete_experiments` was given an experiment that is not in `<work_dir>/<experiment>/<directory>`, or whose `<work_dir>/<experiment>` holds something else, which experiment-runner would delete with it. The first is the case for one added from another directory, or one created from a control cloned under another name. Nothing was deleted. See [Deleting experiments](#deleting-experiments). |
