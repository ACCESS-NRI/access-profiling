# Cylc Rose suites

ACCESS-AM3, ACCESS-rAM3 and ACCESS-CM3 are run as Cylc suites configured with Rose. The manager for such suites is
[`CylcRoseManager`][access.profiling.cylc_manager.CylcRoseManager]. As with Payu, the package creates the
experiments for you. Each experiment is a copy of a control suite, with its own parallelisation layout written into
its files. The package then runs the suites, reads their logs and plots the results. In this tutorial we go through
all the steps for ACCESS-AM3, and point out where ACCESS-rAM3 is different. If you want to profile another suite,
see [Other suites](#other-suites).

## What is supported

With [`CylcRoseManager`][access.profiling.cylc_manager.CylcRoseManager] you can generate experiments, run them, read
their logs, plot and compare them, and archive and delete them. Both ways of planning experiments work:
[`plan_scaling_experiments`][access.profiling.manager.ProfilingManager.plan_scaling_experiments] and
[`plan_experiments`][access.profiling.manager.ProfilingManager.plan_experiments]. A suite that failed can be
created again with corrected changes, and run again from the beginning. The package can search for the layouts of
ACCESS-AM3 and ACCESS-rAM3. It also reads the layout of each suite from its configuration. This means that the
component scaling plot works, and that tables and plots can use a quantity of the layout as a coordinate.

You can also register suites that you have prepared yourself, as [Suites prepared by hand](#suites-prepared-by-hand)
shows. Note that each suite runs once: there are no repeated runs of a suite, as there are of a Payu experiment.

The manager works with Cylc 7 suites that are run with `rose suite-run`. It expects to find a `cylc-suite.db`
database, the suite log in `log/suite/log`, and the job logs of every task in
`log/job/<cycle>/<task>/NN/job.out`.

## Getting the control suite

On Gadi, Cylc suites are run from a persistent session, and Cylc is available as a module of the `hr22` project.
Start a session and load Cylc:

```bash
persistent-sessions start -p $PROJECT am3-scaling
echo "am3-scaling.${USER}.${PROJECT}.ps.gadi.nci.org.au" > ~/.persistent-sessions/cylc-session
module use /g/data/hr22/modulefiles
module load cylc7
```

The control suite is the suite that every experiment is a copy of. The package never fetches it, so that it never
asks for your credentials. You check it out yourself, in a terminal, where you can answer such a prompt. Get the
suite as follows:

=== "ACCESS-AM3"

    ```bash
    mkdir -p /scratch/$PROJECT/model_scaling/ACCESS-AM3/release-n96e-3.0
    cd /scratch/$PROJECT/model_scaling/ACCESS-AM3/release-n96e-3.0
    git clone git@github.com:ACCESS-NRI/ACCESS-AM3-configs.git -b release-n96e-3.0 config
    ```

    This clones the release into the working directory of the study, under the name `config`, which is where the
    manager looks for it. The working directory used here is only an example, so adapt it to your own setup. Note
    that access to the ACCESS-AM3 configurations repository is restricted.

=== "ACCESS-rAM3"

    ```bash
    mosrs-auth
    rosie checkout u-by395/nci_access_ram3
    ```

    `rosie checkout` puts the suite in `~/roses/u-by395`. The manager copies it from there.

## Reading a configuration from its control

The presets describe the released suites. If your ACCESS-AM3 suite is on a branch or a fork that they do not
describe, you can read its configuration from the suite itself with
[`am3_from_control`][access.profiling.models.um_suites.am3_from_control]. It reads the grid of the UM from the
sizes that the UM reads itself, `global_row_length` and `global_rows` in the `[namelist:nlsizes]` section of
`app/um/rose-app.conf`. A suite can change these sizes in an optional configuration, which is a file of settings that
Rose applies over `rose-app.conf` when the suite asks for it. The suite picks the one of its resolution by the
variable `EXPT_HORIZ_ATM` of `rose-suite.conf`, as `app/um/opt/rose-app-<resolution>.conf`. The N512e release states
its grid there, so `am3_from_control` reads that file too, where it exists.

A Rose configuration file can also name optional configurations of its own, in an `opts=` setting before its first
section. Rose applies those first, from `app/um/opt/rose-app-<key>.conf` for `rose-app.conf`, and then that of the
resolution. `am3_from_control` reads them in the same order. It also reads `EXPT_HORIZ_ATM` with the optional
configurations that the `opts=` of `rose-suite.conf` names, from `opt/rose-suite-<key>.conf`. A key of `opts=` must
have its file, unless it is written in brackets, as `(key)`. Otherwise Rose stops with an error, and
`am3_from_control` raises `FileNotFoundError`. Rose splits `opts=` into keys as a shell splits words, so a quote left
open stops it with an error too, and `am3_from_control` raises `ValueError`. It also raises `ValueError` for a file
that the package cannot read, such as one with an empty header `[]`, which Rose reads. The message names the file and
the line.

A Rose configuration file can import other configurations too, in an `import=` setting before its first section.
Rose then reads their settings where the file itself states none. For example, an imported `rose-suite.conf` can state
the resolution that selects the optional configuration of the UM. `am3_from_control` does not read imported
configurations, so it raises `ValueError` where `rose-suite.conf` or `app/um/rose-app.conf` imports others, rather
than reading another grid than the one the suite runs. An optional configuration can set `import=` or ignore it, and
`am3_from_control` reads it as Rose does.

`am3_from_control` reads the files as Rose applies them, as if each optional configuration were written after the
files before it. This means that a section or a size that an optional configuration ignores is ignored, even where a
file before it uses it. `am3_from_control` then raises `ValueError`, because it finds no `[namelist:nlsizes]` section
in use, or no value in use for a size. The reverse holds too: a section or a size that a file ignores is read where an
optional configuration after it uses it. For example, we read the configuration of the release that we cloned above:

```python
from pathlib import Path

from access.profiling.models.um_suites import am3_from_control

control_dir = Path("/scratch/tm70/model_scaling/ACCESS-AM3/release-n96e-3.0/config")
application = am3_from_control(control_dir)
print(application.name, application.components[0].grid.shape)
```

Remember to adapt the path to where you cloned the suite. This prints:

```
n96e (192, 144)
```

The configuration is named after its resolution, `n96e` for a grid of 192 longitudes, so the suite of a release
gives back its preset. To give it another name, pass `name`, as in `am3_from_control(control_dir, name="n96e-amip")`.
Nothing is fetched: the suite has to be on disk already.

## Creating the manager

The manager is created like any other manager, with the configuration of the suite, its control, and the control
options of the study:

```python
from access.profiling import CylcRoseManager
from access.profiling.models.um_suites import AM3_N96E, AM3_N96E_SOURCE

manager = CylcRoseManager(
    work_dir=Path("/scratch/tm70/model_scaling/ACCESS-AM3/release-n96e-3.0"),
    archive_dir=Path("/g/data/tm70/model_scaling/ACCESS-AM3/release-n96e-3.0"),
    application=AM3_N96E,
    control=AM3_N96E_SOURCE,
    control_options={
        "rose-suite.conf": {
            "jinja2:suite.rc": {
                "STORAGE_PROJECT": "'tm70'",
                "COMPUTE_PROJECT": "'tm70'",
                "EXPT_RUNLEN": "'P1M'",
            },
        },
        "site/nci_gadi.rc": {"per_cpu=2": "per_cpu=4"},
    },
)
```

As before, adapt the working directory and the archive directory to your own setup, and replace `tm70` with your own
project. A study usually changes a few things in every suite, such as the project that the jobs are charged to and
the length of the run. These changes are the control options, and are made to every copy before its own changes.
The change to `site/nci_gadi.rc` raises the memory that each job asks for per CPU.
[The changes of an experiment](#the-changes-of-an-experiment) describes what you can give. The control tells the
manager where the control suite is. For a [`GitControlSource`][access.profiling.control.GitControlSource], such as
`AM3_N96E_SOURCE`, this is its `directory` in the working directory, `config` by default. Its repository and its
release are only kept as a record of what the study was based on: nothing is cloned.

For ACCESS-rAM3, use [`RAM3`][access.profiling.models.um_suites.RAM3] as the application. It has no preset control,
so pass an [`ExistingDirectoryControlSource`][access.profiling.control.ExistingDirectoryControlSource] with the path
of the suite that you checked out, such as `ExistingDirectoryControlSource(Path.home() / "roses" / "u-by395")`.

## Searching for layouts

The manager searches for the layouts of a study with
[`select_layouts`][access.profiling.manager.ProfilingManager.select_layouts], as
[Finding the best layout](../user-guide/best-layout.md) describes. The UM of ACCESS-AM3 needs an even number of
processes along x, and subdomains no more than four times as long as they are wide. An allocation strategy that
gives the UM every core then leaves the process grid as the only choice. We search for the process grids of 576
cores:

```python
from access.config import FixedAllocation, RootAllocation

allocations = RootAllocation(subcomponents={"UM": FixedAllocation(core_fraction=1.0)})
layouts = manager.select_layouts(576, allocations=allocations)
for layout in layouts:
    print(manager.application.layout_key(layout))
```

This prints:

```
am3-layout_n96e_atm_16x36
am3-layout_n96e_atm_18x32
am3-layout_n96e_atm_24x24
am3-layout_n96e_atm_32x18
am3-layout_n96e_atm_36x16
am3-layout_n96e_atm_48x12
```

Each key names the process grid of the UM, and its threads where it runs more than one a rank. To run the UM with
two threads a rank, give the allocation `thread_range=(2, 2)`. The values that a layout writes into its copy of the
suite are given by [`config_changes`][access.profiling.rose_configuration.RoseSuiteConfiguration.config_changes]:

```python
print(manager.application.config_changes(layouts[0]))
```

This prints:

```
{'rose-suite.conf': {'jinja2:suite.rc': {'MAIN_ATM_PROCX': '16', 'MAIN_ATM_PROCY': '36', 'MAIN_OMPTHR_ATM': '1'}}}
```

The ranks of the I/O server are never part of a layout, so every copy keeps those of the control. For ACCESS-rAM3,
each of the two nests is a component of its own, `UM rs01` and `UM rs02`. Each nest runs as a job of its own, so
each can take every core. The two nests share the cores of the suite. A nest that an allocation strategy does not
name takes all of them, so the search needs no strategy at all. The layouts of ACCESS-CM3 cannot be searched for,
since its preset does not state the grid of its UM.

## Generating the experiments

We now plan the experiments of a scaling study on 3, 6 and 12 nodes of 48 cores, with
[`plan_scaling_experiments`][access.profiling.manager.ProfilingManager.plan_scaling_experiments], and generate them
with [`generate`][access.profiling.manager.ProfilingManager.generate], as
[Generating and running experiments](../user-guide/experiments.md#planning-the-experiments) describes:

```python
plan = manager.plan_scaling_experiments([3, 6, 12], cores_per_node=48, walltime=2.0, allocations=allocations)
manager.generate(plan)
print(len(manager.experiments))
print(manager.experiments["exp-0001"].path)
```

This prints the number of experiments, and where the first of them is:

```
17
/scratch/tm70/model_scaling/ACCESS-AM3/release-n96e-3.0/exp-0001/n96e-541dd259-exp-0001
```

There is one experiment for each layout: five of 144 cores, and six each of 288 and 576 cores. Each copy of the
suite states its process grid in `MAIN_ATM_PROCX` and `MAIN_ATM_PROCY`, and the walltime of two hours in
`MAIN_CLOCK`, as `'PT2H00M'`. As for any manager, you can plan and generate the study again safely: the layouts that
already have an experiment are skipped.

### The changes of an experiment

The control options, like the changes of a
[configuration choice](../user-guide/configuration-choices.md), are given for each file of the suite. The file is
named by its path relative to the directory of the suite. Name each file in one way: `rose-suite.conf` and
`./rose-suite.conf` are the same file, and changes that name it in both ways are refused. The changes that the
package makes for a layout name it `rose-suite.conf`. What you give for a file depends on the kind of file:

| File | What you give | Example |
|---|---|---|
| A Rose configuration, whose name ends in `.conf`, such as `rose-suite.conf` or `app/um/rose-app.conf` | The settings of each section: `{section: {setting: value}}`. The settings before the first section go under `""`. | `{"jinja2:suite.rc": {"EXPT_RUNLEN": "'P1M'"}}` |
| Any other file, such as `suite.rc` or a file of `site/` | The texts to replace: `{old text: new text}` | `{"per_cpu=2": "per_cpu=4"}` |

A section is named as in its header, without the brackets. A value is always a string, written as the file is to
state it. The variables of `[jinja2:suite.rc]` are Jinja2 values, which the `suite.rc` of the suite is written
with, so a string carries its own quotes, as in `"'tm70'"`. These are the rules of a Rose configuration:

- A setting that the section does not have is added at the end of the section. This is refused where the file
  writes the header of the section in use more than once, since the package cannot add a setting to such a section.
  Write the setting in the control under one of the headers instead, with any value, and the change then sets it.
- A setting that the suite ignores, written `!KEY=` or `!!KEY=`, is enabled where it stands. This is what
  `rose suite-run -D` does with such a setting.
- A setting written more than once, such as under two headers of its section, is set where it is written last.
  This is the line that Rose reads. The lines that write it in another state than that line, such as `!KEY=` above
  `KEY=`, are deleted. The others keep their values, which the line written last overrides.
- A setting named with its marks, such as `!KEY`, is refused. Name the setting without them.
- A section that the file does not have is refused, and so is one that the file ignores. Where the header of a
  section is written more than once, the header written last says whether the file ignores the section.
- The rest of the file is kept as it is, comments included.

For example, the setting `root-dir` of `rose-suite.conf` says where Rose puts the run directory of a suite. It
comes before the first section. To put the runs of a study in a directory of your project on `/scratch`, the
control options for `rose-suite.conf` include this setting:

```python
{"rose-suite.conf": {"": {"root-dir": "*=/scratch/tm70/model_scaling"}}}
```

Adapt the directory to your own project. In any other file, a text is replaced wherever it occurs. The changes are
made in this order: the control options, then the changes of the experiment, then its walltime. Each change is made
in the file as the changes before it left it, so where two of them set the same setting, the later one wins. The
`changes` of `plan_scaling_experiments` may not set the variable that states the walltime, which its `walltime`
argument gives.

Rose applies the optional configurations of a Rose configuration over it when it runs the suite, as in
[Reading a configuration from its control](#reading-a-configuration-from-its-control). A change that they would undo is
refused, because the experiment would not run with the value that it records. The optional configurations checked are
those that the `opts=` setting of the file names. For the `rose-app.conf` of an app, they also include the one that the
app's task applies, which a variable of `rose-suite.conf` selects. This holds where the configuration names that
variable, as [Other suites](#other-suites) describes. The ACCESS-AM3 presets name `EXPT_HORIZ_ATM`, the resolution, for
the UM's `app/um/rose-app.conf`. Rose applies the optional configurations in that order, so the last of them to write a
setting decides the value that the suite runs with. That one undoes a change where it writes the setting ignored, or in
use with another value. It undoes nothing where it writes the value of the change, in use. The last of them to write the
header of a section also decides whether the section is ignored, which undoes every setting of it. Where one of them
writes the header more than once, the header written last decides. The message names the optional configuration that
undoes each change, and the variable that selects it where one does. To make such a change, make it in that optional
configuration instead, in the control. Where `opts=` names every optional configuration that the message names, you can
instead remove their keys from `opts=`. An `import=` setting undoes nothing, since Rose reads an imported setting only
where the file itself has none.

An optional configuration that cannot be read is refused, since whether it undoes a change cannot be told. So is a
Rose configuration that you change, if it cannot be read. Rose reads some files that the package cannot. One is a file
with an empty header `[]`, which takes Rose back to the settings of no section. Others have a header with blanks before
it or inside its brackets, or a setting whose name starts with `[`, such as `[a]=1`.

The other keys given when the suite runs are not known when the experiments are generated. These are the keys of
`rose suite-run -O`, of the variables `ROSE_SUITE_OPT_CONF_KEYS` and `ROSE_APP_OPT_CONF_KEYS`, and of the variables of
the suite that the configuration does not name. For example, the ACCESS-AM3 suites select other optional configurations
of the UM through variables other than its resolution. Their optional configurations are not checked. The manager never
passes `-O`, and it refuses to run the suites while `ROSE_SUITE_OPT_CONF_KEYS` or `ROSE_APP_OPT_CONF_KEYS` names a key,
as [Running the suites](#running-the-suites) describes. The `opts=` setting is read as the changes leave it, so a key
that they add to it is checked, and one that they take out of it is not. The variable that selects the optional
configuration of an app is also read as the changes leave `rose-suite.conf`. The optional configurations themselves are
checked as the suite has them before the changes. This means that a change to an optional configuration is not taken
into account, and is not checked against those that Rose applies after it either.

A file that you change can be a symbolic link, as `rose-suite.conf` is in the suites of ACCESS-AM3. The file is read
through the link, and the copy has the changed file in place of the link, with the permissions of the file that the
link leads to. That file is left as it was. This means that another name for it does not see the change.

A change that cannot be made is refused before anything is written, and the study takes no number for it. This is the
case for a section that the file does not have, for a value that is not one line of text, for a text that does not
occur, and for a setting that an optional configuration would undo. It is also the case for a file that is not in the
suite, or that is reached through a symbolic link to a directory, since writing it would change a file in the directory
that the link leads to.
[Troubleshooting](#troubleshooting) lists the messages.

ACCESS-rAM3 states the walltime of its jobs in `site/nci-gadi/suite-adds.rc`, and not in a variable of
`rose-suite.conf`. A scaling study of it therefore cannot be given a walltime. Instead, you plan its experiments
with [`plan_experiments`][access.profiling.manager.ProfilingManager.plan_experiments], with one
[`ConfigurationChoice`][access.profiling.experiment.ConfigurationChoice] for each layout that `select_layouts`
returns. The walltime is then a text to replace, among the control options. For example, with the suite checked out
as in [Getting the control suite](#getting-the-control-suite):

```python
from access.profiling import ConfigurationChoice, ExistingDirectoryControlSource
from access.profiling.models.um_suites import RAM3

ram3 = CylcRoseManager(
    work_dir=Path("/scratch/tm70/model_scaling/ACCESS-rAM3"),
    archive_dir=Path("/g/data/tm70/model_scaling/ACCESS-rAM3"),
    application=RAM3,
    control=ExistingDirectoryControlSource(Path.home() / "roses" / "u-by395"),
    control_options={"site/nci-gadi/suite-adds.rc": {"-l walltime = 3600": "-l walltime = 6:0:0"}},
)
layouts = ram3.select_layouts(576)
ram3.generate(ram3.plan_experiments([ConfigurationChoice(layout=layout) for layout in layouts]))
```

Adapt the two directories to your own setup. The walltime is in the control options, and not in the choices, so
these experiments are those of their layouts, as the experiments of a scaling study are. Planning the same layouts
again, with either method, plans nothing new.

### Where the experiments are

Each experiment is a directory of the working directory, named after the experiment. It holds the record of the
experiment and its copy of the suite. This is how the working directory of our study looks:

```
/scratch/tm70/model_scaling/ACCESS-AM3/release-n96e-3.0/
├── access-profiling-study.json      the study file
├── config/                          the control suite
├── exp-0001/
│   ├── access-profiling.json        the record of the experiment
│   └── n96e-541dd259-exp-0001/      its copy of the suite
└── exp-0002/
    └── ...
```

The suite of each experiment is named after the application, `n96e`, 8 hexadecimal digits that identify the working
directory, and the experiment. Why such a long name? `rose suite-run` names a suite after the directory it is run
from, and Cylc runs all your suites in `~/cylc-run/<suite>`. Every study numbers its experiments from `exp-0001`, so
the digits keep two studies from running in the same directory. They are the same in every session of a study.
This is also why the name of an application has to be made of letters, digits, `_`, `.` and `-`.

The run directory of each experiment is `~/cylc-run/<suite>`, as for any suite. Where the suite sets a `root-dir`,
Rose puts the run there, and makes `~/cylc-run/<suite>` a link to it. The copy leaves out the directories of the
version control system, `.git` and `.svn`. It keeps the symbolic links of the suite as links, other than those of
the files that the changes name, and the files keep their permissions.

Generation refuses an experiment whose run would share a directory with the run of an experiment that the study holds,
as [Deleting experiments](#deleting-experiments) describes. Deleting either experiment would otherwise leave its run
directory. This happens, for example, where you registered a suite with `~/cylc-run` itself as its run directory,
which [Suites prepared by hand](#suites-prepared-by-hand) advises against. Nothing is generated then, and the study
takes no number. An experiment that `regenerate_failed` creates again, as
[Running failed suites again](#running-failed-suites-again) describes, keeps its run directory, so it is not compared.

The run directory of a new experiment is compared where it leads when the experiment is generated, before its suite
has run. Where a `root-dir` is set, Rose makes `~/cylc-run/<suite>` a link to `<root-dir>/cylc-run/<suite>` only when
the suite runs. Generation does not read the `root-dir`, which can also be set in the site or user `rose.conf`. This
means that it cannot tell that a run directory such as `<root-dir>/cylc-run` holds the new runs. Deleting such an
experiment still leaves its run directory, with a warning.

## Running the suites

[`run_experiments`][access.profiling.cylc_manager.CylcRoseManager.run_experiments] runs every NEW suite with
`rose suite-run`, from the directory of its copy. We run the suites of our study:

```python
manager.run_experiments()
```

This returns a table of the experiments, as
[Running the experiments](../user-guide/experiments.md#running-the-experiments) describes, which says `submitted` for
each suite it ran.

The manager then checks how each suite is going by reading the database in its run directory, as described in
[Experiments and their statuses](../user-guide/index.md#experiments-and-their-statuses). A suite fails as soon as
one of its tasks fails and Cylc does not run it again. Some suites retry a task that failed, as those of ACCESS-AM3
retry the UM once: the suite is RUNNING until the retry ends. A suite is DONE only once each of its tasks has
succeeded or expired, which is what Cylc does with a task that is too late to run. This means that a suite between
two tasks, or one stopped before its last task, is RUNNING. Its task pool, in the suite database, still holds the
tasks that are to run, as `waiting`, `queued` or `held`. A task that Cylc removed from the pool, as a suicide trigger
does, keeps no suite running. Note that Cylc 7 shuts a suite down while its pool still holds a task whose future
trigger points past the final cycle point, as `held`. The manager cannot tell this task from one that is still to run,
so such a suite stays RUNNING. You can also run a suite by hand, with `rose suite-run` in its directory, and the
manager follows it in the same way.

`run_experiments` runs `rose suite-run` in the environment of your notebook. There, the variable
`ROSE_SUITE_OPT_CONF_KEYS` can name keys of optional configurations. Rose applies these over the `rose-suite.conf` of
every suite, after those of its `opts=`. Generation does not check them, so the suites would not run as their
experiments record. For this reason, `run_experiments` refuses to run any suite while the variable names a key. Unset
it, for example with `del os.environ["ROSE_SUITE_OPT_CONF_KEYS"]`, or add its keys to the `opts=` setting of
`rose-suite.conf`, in the control or in the changes, where they are checked.

The variable `ROSE_APP_OPT_CONF_KEYS` is refused in the same way. Its keys select optional configurations of the
`rose-app.conf` of an app, which `rose task-run` applies when a task of the app runs, if the variable reaches the task.
Unset it too, or add its keys to the `opts=` setting of the app's `rose-app.conf`.

## Running failed suites again

To run the failed suites again, use `run_experiments(retry_failed=True)`. Without it, the table that
`run_experiments` returns says `skipped: its run failed (retry_failed=False)` for each failed suite. A failed suite is
run with `rose suite-run --new`, which first deletes its run directory, as `rose suite-clean` does. This means that the
suite starts again from the beginning, and that the logs and the database of the failed run are lost. Look at them
before you run the suite again.

A suite whose task failed is usually still running: Cylc keeps it going, and waits for the task to be triggered
again. Rose refuses to run such a suite again. `run_experiments` then logs the message of Rose, which says that the
suite `appears to be running`, and raises `CalledProcessError`. The suites after it are not run either, and a later
call runs them. So stop each failed suite first, and wait until `cylc scan` no longer lists it. For example, for the
first suite of our study:

```bash
cylc stop --kill n96e-541dd259-exp-0001
cylc scan
```

The `--kill` option also kills the jobs of the suite that are still queued or running.

If a run failed because of one of its changes, such as a walltime that was too short, correct it and create the
failed experiments again, as
[Managing experiments](../user-guide/managing-experiments.md#running-failed-experiments-again) describes. For
example, we give every suite twice as long:

```python
plan = manager.plan_scaling_experiments(
    [3, 6, 12], cores_per_node=48, walltime=4.0, allocations=allocations, regenerate_failed=True
)
manager.generate(plan)
manager.run_experiments(retry_failed=True)
```

The changes are written into the copy that each failed experiment already has. Its Rose configurations are edited
where they are, so a correction that you made there by hand is kept. Its other files are copied from the control
again before their texts are replaced. This is because replacing a text a second time can change it twice: for
example, replacing `3600` by `36000` a second time gives `360000`.

## Parsing and plotting

[`parse_profiling_data`](../user-guide/analysing-data.md#parsing-the-logs) reads three kinds of log from every suite's
run directory:

| Log | Read from | Regions |
|---|---|---|
| `cylc_suite_log` | `log/suite/log` | `pipeline_elapsed_time`, the time from the first line of the suite log to the last |
| `cylc_tasks` | `cylc-suite.db` | `<task>_cycle<cycle>`, the run time of every task of every cycle that succeeded. A task whose start or end Cylc did not record is left out, with a warning |
| `<task>_cycle<cycle>_UM_regions` and `<task>_cycle<cycle>_UM_total` | the task's `job.out` | The UM's timer regions, and its total walltime, for the tasks that run the UM |

How many CPUs did each experiment use? As for Payu, the answer is the number of CPUs that the job requested from
PBS. This includes the cores that are left idle to fill whole nodes. To find it, the manager first works out how
many CPUs the layout needs, from the `[jinja2:suite.rc]` section of the configuration that the run used. This is
the copy that `rose suite-run` keeps in the run directory, `log/rose-suite-run.conf`, or the `rose-suite.conf` of
the suite if there is no such copy. The copy has the optional configurations that Rose applied over the file. The
`rose-suite.conf` of the suite is read with those that its `opts=` names, as Rose applies them, and is refused where
its `import=` names other configurations, which are not read. The layout of the suite is read from the same file. For
the UM, this is the product of the two extents of its process grid, plus the ranks of the I/O server, times the
OpenMP threads of each rank. The ranks of any other component that the suite runs are then added, such as those of
the ocean and the sea ice of ACCESS-CM3. The two nests of ACCESS-rAM3 run as jobs of their own, so that suite needs
the CPUs of the larger nest. Next, the manager looks at the job scripts that Cylc submitted,
`log/job/<cycle>/<task>/NN/job`, and takes the smallest `#PBS -l ncpus` request that is large enough for the
layout. If no job requested that many CPUs, the number of CPUs of the layout is used.

The scaling plot then works as for any other study, as described in
[Scaling studies](../user-guide/scaling-studies.md). Our study has several suites for each number of CPUs, so we
first keep the best of them with
[`select_best_experiments`](../user-guide/scaling-studies.md#selecting-the-best-layouts). For example, we plot the
time that the `atmos_main` task of ACCESS-AM3 took for the first cycle of the run:

```python
from access.profiling import Region

results = manager.parse_profiling_data()
um = Region("cylc_tasks", "atmos_main_cycle19820101T0000Z", label="UM", component="UM")
best = results.select_best_experiments(by=um)
speedup, efficiency = best.plot_scaling_data(um, xlabel="Cores")
```

The region names its component, the UM. The logs of a suite do not say which component they belong to, so only the
region can say it. The scaling plot does not need it, but the component scaling plot does: it plots each region
against the cores of its component, which the manager reads from the layout of each suite when it parses the logs. Where
several suites give the UM the same number of cores, the plot keeps the fastest of them. We plot the same task against
the cores of the UM:

```python
ax = results.plot_component_scaling_data(um, xlabel="Cores of the UM")
```

The UM is the only component of ACCESS-AM3, so the two plots differ only where a job asked PBS for more cores than
the UM puts to work. This is the case for a suite with an I/O server, and for a job that asked for whole nodes.
For example, a process grid of 16 by 16 puts 256 cores to work, which are not a whole number of Gadi's nodes, of
48 or 104 cores. A job of that suite that asked for whole nodes therefore asked for more.

You can also compare suites that differ in something other than their layout, such as their OpenMP threads or
their I/O server. Plan them with `plan_experiments`, with one configuration choice for each, generate the plan, and
compare them region by region, as in [Comparing experiments](../user-guide/comparing-experiments.md).

Tables and plots can also use a quantity of the layout of each suite as a coordinate. To plot the time against the
cores of the UM, we pass [`component_cores("UM")`][access.profiling.experiment.component_cores] to
[`plot_metric`][access.profiling.results.ProfilingResults.plot_metric]:

```python
from access.profiling import component_cores

ax = results.plot_metric(um, component_cores("UM"), xlabel="Cores of the UM")
```

The labels of the suites work in the same way: pass the key of a label in place of `component_cores("UM")`.
[Configuration choices](../user-guide/configuration-choices.md#plotting-against-a-setting) describes this plot, and
the tables that [`gather`][access.profiling.results.ProfilingResults.gather] makes from the same coordinates.

The cost of each suite and its model years per day are computed with
[`with_cost`][access.profiling.nci.with_cost] and
[`with_model_years_per_day`][access.profiling.model_years.with_model_years_per_day], as
[Cost and model years per day](../user-guide/scaling-studies.md#cost-and-model-years-per-day) shows. Each cycle runs
the UM's task once, so the model years of a task are the length of a cycle. For ACCESS-AM3, the manager reads it from
the variable `EXPT_RESUB`, in the same file as the layout. A length in days is counted in the calendar of
`EXPT_CALENDAR`, and refused in `'gregorian'`, whose years differ in length.

The number of CPUs of a suite is that of the UM's task, so the time charged is that of one of its tasks. We give
`with_cost` the queue that the jobs ran in and the region `um` as the job, and `with_model_years_per_day` the same
region. We then print the cost and the model years per day of the UM's task in the first cycle:

```python
from access.profiling import Region
from access.profiling.model_years import model_years_per_day, with_model_years_per_day
from access.profiling.nci import service_units, with_cost

costed = with_model_years_per_day(with_cost(best, "normal", job=um), job=um)
print(costed.table(Region("cost", "job"), "ncpus", metric=service_units))
print(costed.table(Region("throughput", "job"), "ncpus", metric=model_years_per_day))
```

The other tasks of the suite are jobs of their own, which ask for CPUs of their own, so the cost leaves them out.
ACCESS-rAM3 runs each of its two nests as a job of its own, and its number of CPUs is that of the larger nest. Its
cost is therefore that of the task of the larger nest alone. The suite log's `pipeline_elapsed_time` is not a region to
name, since it spans every task of every cycle.

ACCESS-rAM3 and ACCESS-CM3 name no variable for the length of a cycle. They therefore get no cost per model year and
no model years per day, with a warning. If your suite states the length in a variable, you can name it in a copy of
the configuration. Replace `CYCLE_LENGTH` and `CALENDAR` with the variables of your suite:

```python
from dataclasses import replace

from access.profiling.models.um_suites import RAM3

ram3 = replace(RAM3, run_length_variable="CYCLE_LENGTH", calendar_variable="CALENDAR")
```

The length must be a quoted ISO 8601 duration of whole numbers, such as `'P1M'`, and the calendar one of `'360day'`,
`'365day'`, `'366day'` and `'gregorian'`. The calendar is read only for a length in days or shorter units.

## Archiving

[`archive_experiments`][access.profiling.cylc_manager.CylcRoseManager.archive_experiments] puts each suite and its
run directory in the same archive, under `experiment/` and `runs/`. By default, `.svn` and `share` directories and
`*.nc` files are not archived. Symlinks are not followed either. This means that a symlink that points outside the
directory of the suite, or outside its run directory, is left out.

## Deleting experiments

[`delete_experiments`][access.profiling.manager.ProfilingManager.delete_experiments] deletes the copy of each suite
and its run directory, together with its record. The control suite is never deleted.
[Managing experiments](../user-guide/managing-experiments.md#deleting-experiments) describes the rest.

Where a `root-dir` is set, Rose puts the run at `<root-dir>/cylc-run/<suite name>` and makes the run directory a
link to it. The directory that the link leads to is deleted, and then the link. A `root-dir` can be set in
`rose-suite.conf`, as in [The changes of an experiment](#the-changes-of-an-experiment). It can also be set in the
`[rose-suite-run]` section of the site or user `rose.conf`, which configures Rose itself.

The same goes for the `share`, `share/cycle` and `work` directories of a run. Where an absolute `root-dir` is set for
one of them, such as `root-dir{share}`, Rose puts it at `<root-dir>/cylc-run/<suite name>/share` and links to it
from the run directory. These directories hold the output of the run, so they are deleted with it.

A link that leads anywhere else is deleted without what it leads to, with a warning, since that may not be the run's
alone. This keeps, for example, the inputs that several runs share. It also keeps the directory of a relative
`root-dir` for `share`, `share/cycle` or `work`, which Rose uses as the directory itself, rather than putting the
directory in it. Where the run directory is such a link, nothing in the directory that it leads to is deleted. A link
that leads to no directory, such as one to a directory on `/scratch` that has since been removed, is deleted alone.

A run directory is left, with a warning, where its run shares a directory with the run of an experiment that you do
not delete in the same call. This means that a directory of one run is, holds or is in a directory of the other, once
every link is followed. The directories of a run are its run directory and the directories of the run that Rose put
elsewhere, such as a `share` directory on `/scratch`. They are compared before anything is deleted, so what is left
does not depend on the order in which you name the experiments.

A run directory that does not end in the name of a directory is left too, such as `/`. So is one whose path ends in
`..`, since it names the directory that holds it, such as `~/cylc-run`, which holds every suite's run. The copy of the
suite and its record are deleted all the same.

A suite whose directory in the working directory is a link, such as one that you registered by hand, is refused,
since deleting it would delete the suite that it leads to. Nothing is deleted then. Remove the link by hand instead.

## Suites prepared by hand

You can also register a suite that you have prepared yourself, such as a copy of the control that you changed by
hand. Put it in the working directory, and register it with
[`add_rose_experiment`][access.profiling.cylc_manager.CylcRoseManager.add_rose_experiment]. It needs the name of
the directory of the suite in the working directory, and the directory where Cylc runs the suite. This is usually
`~/cylc-run/<suite>`, as in the example, so adapt it if Cylc runs your suites somewhere else. A relative path is
taken from the current directory, and the manager records it as an absolute one. This means that a later session
finds the run directory wherever it runs. The path has to end in the name of the directory, since deleting the suite
deletes the directory. A path that ends in `..`, such as `~/cylc-run/<suite>/..`, names the directory of every
suite's run, so it is refused, and so are `.` and `/`. Cylc runs each suite in directories of its own, so a path whose
run shares a directory with the run of another experiment of the study is refused as well, as
[Deleting experiments](#deleting-experiments) describes. For example, a link to the run directory of another suite is
refused, and so is the `share` directory of another suite, even where Rose put it on `/scratch`. Generating
experiments later refuses those whose runs would share a directory with it, as
[Where the experiments are](#where-the-experiments-are) describes. That check cannot foresee where a `root-dir` puts
their runs. For this reason, name the run directory of the suite itself, rather than a directory that holds it, such
as `~/cylc-run`, or `<root-dir>/cylc-run` on `/scratch`. The directory does not have to exist yet:

```python
suite = "am3-n96e-24x24-io0"
manager.add_rose_experiment(suite, run_path=Path.home() / "cylc-run" / suite, labels={"io_ranks": 0})
```

The `labels` are optional. They are keys and values of your own, which say what each suite is. They must be JSON
values, such as strings, numbers and lists, since they are kept in the record of the suite. Here we record the
number of ranks of the I/O server, which a table or a plot can use as a coordinate.

The status of each suite is read from its run directory. A suite is DONE if all its tasks succeeded, FAILED if
one of them failed and is not run again, RUNNING if some tasks are still going or still to run, and NEW if it has
not run. Note that if you register a suite without its run directory, it stays NEW, because the manager has nowhere
to read its status from.

The manager also records which version of the suite ran, in the history of the study. When `rose suite-run` runs a
suite, it writes the version control information of the suite into `log/rose-suite-run.version`, in the run
directory. The manager reads this file, and the history entry of the call then has `suite` in its `engine`, with
these entries:

| Entry | What it holds |
|---|---|
| `source` | The directory that the suite was run from. |
| `url`, `revision` | For a Subversion working copy, its URL and its revision, as `svn info` printed them. |
| `describe` | For a git repository, what `git describe` printed. |
| `uncommitted_changes` | Whether the suite had changes that were not committed, as `svn status` or `git status` listed them. It covers staged changes and files not under version control, which a diff does not show. |

The manager reads `uncommitted_changes` so as never to miss a change. This means that it is `true` wherever the
status does not show the suite clean. A Subversion working copy with externals reads as changed, since `svn status`
lists them. So does a git repository whose `git status` is not in English, since the manager looks for the words
`nothing to commit`. Rose asks for English with `LANG=C`, but an `LC_ALL` that you set overrides it. A git
repository whose `git status` prints its short format, as the git setting `status.short` asks for, reads as changed
too, since that format prints nothing for a clean suite.

Note that Rose runs no other git command once `git describe` fails, as it does in a repository without an annotated
tag. The history then only has the directory. Nothing is recorded for a suite that you register without its run
directory, or before it has run.

The experiment has the name of the suite, which is the name of its directory in the working directory. It can be
anything without a `/`, except a name of the form `exp-<digits>`, which is how generated experiments are named. The
manager writes a record into the directory of the suite, with the run directory you gave. You therefore register
each suite only once: a manager created in a later session finds the suites again from their records. On a suite
or a working directory that you cannot write to, such as a colleague's, the manager registers the suite in this
session only, with a warning. You then register it again in each session, until you archive it. After that, stop
registering it, since a manager created later finds it from its archive, and refuses to register it again.
[Managing experiments](../user-guide/managing-experiments.md#what-the-manager-keeps-on-disk) describes the record.
Note that a suite prepared by hand is never created again by `regenerate_failed`, since the manager does not know
what changes it has.

## Troubleshooting

These are the messages you may see when you generate and run the experiments of a suite, and what they mean:

| Message | What it means |
|---|---|
| `The control suite is not in ...: there is no rose-suite.conf there. ...` | The manager has no suite to copy. Check the suite out into the directory that the message names, and try again. |
| `... states its walltime in no variable of rose-suite.conf, ...` | The suite states its walltime in another file, as ACCESS-rAM3 does. Plan its experiments with `plan_experiments`, as in [The changes of an experiment](#the-changes-of-an-experiment). |
| `The changes of a scaling study set <variable> in rose-suite.conf, ...` | The `changes` of `plan_scaling_experiments` set the variable that states the walltime, which its `walltime` argument gives. Remove it from the changes. |
| `The changes to ... set ..., which ... writes ignored or with another value. ...` or `..., whose section ... ignores. ...` | The optional configurations that the `opts=` of the file names, or the one that the app's task applies, would undo the change when Rose runs the suite. The message names the one that undoes each change, and the variable that selects it where one does. Make the change in it instead, in the control. Where `opts=` names every one that the message names, you can instead remove their keys from `opts=`. |
| `The variable ... of ... is ..., which is not a quoted string. It names the optional configuration that the task of the app of ... applies, ...` | The variable that selects the optional configuration of an app is a Jinja2 expression, so the configuration cannot be told, and the changes to the app cannot be checked against it. State the variable as a string, such as `'n512e'`, in the control or in the changes. |
| `... cannot be read (...). Rose reads some files that cannot be read here: ...` | The Rose configuration holds what the package cannot read, at the line that the message gives. This can be an empty header `[]`, a header with blanks before it or inside its brackets, or a setting whose name starts with `[`. Write the file without them, in the control. Where the message says that the file is an optional configuration that `opts=` names, you can also remove its key from `opts=`. |
| `There is no ..., the optional configuration of the key '...' for .... ...` | The `opts=` of a file of the control names a key whose optional configuration does not exist. Rose refuses to run the suite too. Add the file, or write the key in brackets, as `(key)`, where the file may be missing. |
| `Cannot add ... to [...] of ..., which writes the section under ... headers: ...` | The file writes the header of the section more than once, and the setting is not in the section, so it cannot be added. Write the setting in the control under one of the headers, with any value, or write the section under one header. |
| `... has no section [...] in use, ...` | The file has no such section, or ignores it where it writes its header last. Check the name of the section in the file. |
| `The changes to ... replace '...', which does not occur in it. ...` | The control writes the text in another way, or an earlier change has replaced it already. Copy the text from the file. |
| `The changes name the file ... in two ways, ...` | The changes name one file in two ways, such as `./rose-suite.conf` and `rose-suite.conf`, or the changes of a choice name it in another way than those of its layout. Name it as the message says, in every change. |
| `The changes set ... to ..., which is not a string. ...` | A value of a Rose configuration is given as a number. Give it as a string, as the file is to state it. |
| `The changes name the file ..., which is reached through the symbolic link ... to a directory. ...` | Writing the file would change a file in the directory that the link leads to. Name the file through that directory instead, if it is in the suite. |
| `The name of the application, '...', cannot begin the name of a suite, ...` | The name has a character that the name of a directory of a suite cannot have. Give the configuration another name. |
| `The runs of the experiments [...], in '.../<suite name>', would share a directory with the runs of the experiments [...], ...` | A suite that you registered has a run directory that is, holds or is in the run directory of an experiment to generate, once the links are followed. For example, `~/cylc-run` holds them all. Forget it with `forget_experiment`, and register it again with the run directory of the suite itself, as in [Suites prepared by hand](#suites-prepared-by-hand). |
| `ROSE_SUITE_OPT_CONF_KEYS is set, to '...'. ...` | Rose would apply the optional configurations of these keys over every suite, and generation did not check them. Unset the variable, or add its keys to `opts=`, as in [Running the suites](#running-the-suites). |
| `ROSE_APP_OPT_CONF_KEYS is set, to '...'. ...` | Rose would apply the optional configurations of these keys over the app of each task that the variable reaches, and generation did not check them. Unset the variable, or add its keys to the `opts=` of the app's `rose-app.conf`, as in [Running the suites](#running-the-suites). |
| `[exp-...] [FAIL] Suite "..." appears to be running` | Cylc is still running the failed suite that you asked to run again. Stop it with `cylc stop --kill`, as in [Running failed suites again](#running-failed-suites-again). |

## Other suites

You can profile other suites without writing any code. All the package needs to know is which codes the suite
runs, which variables of its `rose-suite.conf` set the layout of each, and which parsers read the logs of its
tasks. This is given as a [`RoseSuiteConfiguration`][access.profiling.rose_configuration.RoseSuiteConfiguration],
put together from one component for each code. For example, for a suite that runs one UM over a grid of 192 by 144
points, and sets its process grid with `ATM_PROCX` and `ATM_PROCY`, its OpenMP threads with `ATM_OMPTHR` and its
walltime with `ATM_CLOCK`:

```python
from access.config import Domain

from access.profiling import RoseProcessGrid, RoseSuiteConfiguration
from access.profiling.models.components import UM_CONSTRAINTS
from access.profiling.models.um_suites import UM_SUITE_PARSERS

MY_SUITE = RoseSuiteConfiguration(
    name="my-suite",
    model_name="My model",
    components=(
        RoseProcessGrid(
            name="UM",
            token="atm",
            variables=("ATM_PROCX", "ATM_PROCY"),
            grid=Domain((192, 144)),
            threads_variable="ATM_OMPTHR",
            local_constraints=UM_CONSTRAINTS,
        ),
    ),
    parsers=UM_SUITE_PARSERS,
    walltime_variable="ATM_CLOCK",
)
```

A [`RoseProcessGrid`][access.profiling.rose_configuration.RoseProcessGrid] is a code that divides a grid among its
ranks along a process grid, as the UM does. Its fields are:

- `name`, the name of the component in allocation strategies and in a `Region`;
- `token`, its short name in the key of each layout, which identifies the experiments of a study, so do not change
  it once a study has experiments;
- `variables`, either the names of the two variables that set the process grid, or the name of the single variable
  that sets both numbers, separated by a comma;
- `grid`, the grid that the code divides. Without one, the layout of a suite is still read, but cannot be searched
  for;
- `threads_variable` and `io_server_variable`, the variables that set the OpenMP threads of each rank and the ranks
  of the I/O server, if the suite has them. Without a threads variable, every rank runs one thread. A suite that
  writes the variable of the I/O server ignored runs no I/O server, since Rose gives the suite no such variable. A suite
  that does not write it at all is refused, since it is not the suite the configuration describes;
- `local_constraints`, the rules that every layout of the code follows.
  [`UM_CONSTRAINTS`][access.profiling.models.components.UM_CONSTRAINTS] are the UM's: an even number of processes
  along x, and subdomains no more than four times as long as they are wide.

The `walltime_variable` of the configuration is the variable of `[jinja2:suite.rc]` that sets the walltime of the
job that runs the layout. The manager writes the walltime there as an ISO 8601 duration, such as `'PT2H00M'`.
Without one, the manager refuses to write a walltime for the suite, as it does for ACCESS-rAM3. A variable is used
for one setting only, so a configuration that names the same variable twice is refused.

The `app_opt_conf_variables` of the configuration name the variables of `[jinja2:suite.rc]` that select an optional
configuration of an app, keyed by the app's `rose-app.conf` as a path relative to the suite directory. For example,
`{"app/um/rose-app.conf": "EXPT_HORIZ_ATM"}` says that the task of the UM applies `app/um/opt/rose-app-<value>.conf`,
where the app has it, as in the ACCESS-AM3 presets. Generation then refuses a change to the app's file that this
optional configuration would undo, as in [The changes of an experiment](#the-changes-of-an-experiment). The variable
holds a Jinja2 string, such as `'n512e'`. An expression is refused, since the optional configuration that it selects
cannot be told. A configuration is refused where a key is not the `rose-app.conf` of an app inside the suite, where it
names one file in two ways, such as `./app/um/rose-app.conf` beside `app/um/rose-app.conf`, or where it gives a file no
variable. It is also refused where one of these variables states another setting too, such as the walltime. Two apps can
share one variable.

A code that is given a number of ranks and nothing else is a
[`RoseRanks`][access.profiling.rose_configuration.RoseRanks], with the name of its variable. This is how
[`CM3_O25KM`][access.profiling.models.um_suites.CM3_O25KM] gives their cores to the ocean and the sea ice of
ACCESS-CM3. The components of a suite run side by side, each on cores of its own, and their cores add up. If they
run instead as jobs of their own, one after the other, they share the cores: pass
`core_sharing=CoreSharing.SHARED`, with `CoreSharing` from `access.config`, as
[`RAM3`][access.profiling.models.um_suites.RAM3] does for its two nests.
