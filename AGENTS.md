# AGENTS.md

Guidance for AI coding agents working in `access-profiling`.

## What this project is

A Python library from ACCESS-NRI for profiling parallel applications. A study generates one experiment per parallel
layout over a range of core counts, runs them through a workflow engine, parses the profiling logs they write into
`xr.Dataset`s quantified with pint, and selects, tabulates and plots them from the results parsing returns. The
package is generic in both the application and the engine, and ships implementations for the ACCESS climate
models: ACCESS-ESM1.5, ACCESS-ESM1.6, ACCESS-OM2 and ACCESS-OM3 run with Payu, and the UM suites of ACCESS-AM3,
ACCESS-rAM3 and ACCESS-CM3 run with Cylc and Rose.

Python >= 3.11.4, which the `filter="data"` tarball extraction in `experiment.py` needs; CI covers 3.11 to 3.15, and the
classifiers of `pyproject.toml` list the same versions. The layout search (`ParallelComponent`, `iter_layouts`, the
allocation strategies and the constraints) and the parsers of configuration files (`YAMLParser`, `NUOPCParser`, ...)
come from [access-config-utils](https://github.com/ACCESS-NRI/access-config-utils). The Payu manager creates experiments
with experiment-generator and runs them with experiment-runner.

The package is built on two axes. A **manager** (`ProfilingManager`) drives one workflow engine: it generates,
runs, archives and parses experiments, and reads what the engine and the scheduler wrote. Parsing returns a
`ProfilingResults`, which holds the data and makes the selections, tables and plots, and which nothing changes. An
**application** (`Application`) describes what is profiled: its component tree, how a layout is written into its
input files and read back out, and which logs it writes. A study is a manager of one engine handed one application
and a control.

**Read the [developer guide](documentation/docs/pages/developer-guide/index.md) first.** It describes the two axes
at length, the abstract classes and what a subclass of each implements, and how a study is generated, and the
module docstrings say why the code is the way it is. This file does not repeat them; it adds what an agent changing
the code needs on top of them.

## Working here

- **Think before coding.** State your assumptions; where a request is ambiguous, ask rather than pick silently.
  Point out a simpler alternative or a tradeoff, and push back when it is warranted.
- **Simplicity first.** Write the least code that solves the problem: no speculative features, single-use
  abstractions, unrequested configurability, or handling of errors that cannot happen. A hook nothing overrides is
  removed, not kept for later, and an unreachable branch could not be covered anyway.
- **Exact over approximate.** Core counts are integers and `ncpus` is what the job was charged for, a parser raises
  on a log it cannot read rather than returning what it could, and a value keeps its pint units. Don't trade any of
  that for a shortcut.
- **Surgical changes.** Every changed line traces to the request. Match the surrounding style; don't refactor,
  reformat or "improve" adjacent code. Remove what your change orphans; mention pre-existing dead code rather than
  deleting it.
- **The documentation follows the code.** The docstrings, the [user guide](documentation/docs/pages/user-guide/) and
  the [ACCESS models](documentation/docs/pages/access/) pages describe the behaviour in detail, so a change of
  behaviour updates the docstrings and pages that describe it, in the same change: grep `src/` and
  `documentation/docs/pages` for the names you touched. The strict build catches a broken reference, not stale prose.
  What is written on a page follows [Documentation pages](#documentation-pages).
- **Be honest.** Report what you ran and what it showed: a failing test, a check you skipped, a test that passes
  without binding.

## Repository layout

```
src/access/profiling/
  ── the generic layer: no ACCESS model, no workflow engine ──
  application.py        Application (the ABC), LogSpec, log_at
  control.py            ControlSource, GitControlSource, ExistingDirectoryControlSource: where a control is
  experiment.py         ProfilingLog (one log -> one xr.Dataset), ConfigurationChoice (one configuration a study
                        asks an experiment for), ExperimentPlan, StudyPlan (what planning returns, and generating
                        creates), ExperimentCoordinate (a quantity of a layout that tables and plots are arranged by),
                        component_cores, ProfilingExperimentStatus, ProfilingExperiment (its record, and its archive
                        to and from a tarball)
  manager.py            ProfilingManager[AppT]: planning and generation, records and the study file, statuses,
                        parsing
  results.py            ProfilingResults (what parsing returns: selection, reductions, tables and plotting, and
                        with_log, which adds a computed log), ParsedExperiment (the data, labels, layout, CPUs and
                        attrs of one experiment), Region (one region of one log, under a label)
  parser.py             ProfilingParser (the ABC), flatten_hierarchical, aggregate_pe_data
  metrics.py            ProfilingMetric and the predefined metrics (tmin, tmax, tavg, count, ...)
  plotting_utils.py     plot_bar_metrics, plot_line_metrics
  scaling.py            parallel_speedup, parallel_efficiency, plot_scaling_metrics, plot_component_scaling
  versions.py           show_versions: the versions of Python, the package and what it requires
  __main__.py           `python -m access.profiling guide`, which prints guide.md
  guide.md              The guide to writing a study notebook; package data, and a page of the user guide
  py.typed              Says the package is typed (PEP 561); declared as package data in pyproject.toml

  ── the log parsers, one per format ──
  cice5_parser.py       CICE5ProfilingParser        (the CICE timers; OM3 reads CICE6 with it too)
  cylc_parser.py        CylcProfilingParser, CylcDBReader
  esmf_parser.py        ESMFSummaryProfilingParser  (flat or hierarchical)
  fms_parser.py         FMSProfilingParser          (the FMS clocks of MOM5 and MOM6)
  payujson_parser.py    PayuJSONProfilingParser
  um_parser.py          UMProfilingParser, UMTotalRuntimeParser, um_stdout

  ── the workflow engines ──
  payu_configuration.py PayuConfiguration, SubmodelsConfiguration, PayuComponent, PlainComponent, PayuSubmodel,
                        FixedRanksConstraint, payu_model_stdout
  payu_manager.py       PayuManager: experiment-generator, experiment-runner and Payu's job files
  rose_configuration.py RoseSuiteConfiguration, RoseComponent, RoseProcessGrid, RoseRanks, read_section,
                        opt_conf_paths, refuse_import
  cylc_manager.py       CylcRoseManager: copies of the control suite, rose suite-run and the Cylc suite database

  ── the cost and the speed of the ACCESS models on Gadi: computed from the results, never parsed ──
  run_length.py         MODEL_YEARS (the key of ParsedExperiment.attrs), run_length_years, the model_year unit
  model_years.py        model_years_per_day, with_model_years_per_day; _job_times and _known_model_years, which nci
                        shares
  nci.py                GADI_CHARGE_RATES (the SU per CPU-hour of each queue of Gadi's CPU nodes), the SU unit,
                        service_units, service_units_per_model_year, with_cost

  ── models/: the ACCESS models, as data ──
  cice.py               CICEPartitioning: CICE's block distribution, for ESM1.6, OM2 and OM3 alike
  components.py         UMComponent, MOM5Component, MOM6Component, CICEComponent: the codes the Payu models are put
                        together from; UM_CONSTRAINTS, which the Rose suites share
  esm15.py              ESM15Configuration, ESM15_PREINDUSTRIAL, ESM15_HISTORICAL and their control sources
  esm16.py              ESM16Configuration, ESM16_PI_CONTROL, ESM16_AMIP and the control source
  om2.py                OM2Configuration, OM2_1DEG, OM2_025DEG, OM2_01DEG
  om3.py                OM3Configuration, OM3_MC_25KM and its control source, and the development configurations
  um_suites.py          AM3_N96E, AM3_N512E, RAM3, CM3_O25KM, their control sources, am3_from_control and
                        UM_SUITE_PARSERS

documentation/          The MkDocs site, published on Read the Docs: pages in docs/pages/, figures drawn by
                        scripts/generate_figures.py
conda/                  The conda recipe, for the accessnri channel
```

**The imports run one way, and there is no cycle**: no `TYPE_CHECKING` block and no function-local import anywhere.
Five boundaries in that graph are load-bearing:

- **The generic layer names no ACCESS model and no engine.** Whatever knows what a particular runner or code writes
  goes in a module named for it, which is why `payu_model_stdout` is in `payu_configuration` and `um_stdout` in
  `um_parser`, not in `application`.
- **Only the engine managers import `manager`.** Parsers, applications, the results and the models never do: an
  application is a value a manager is handed, not a subclass of one, and the results need no manager to be read.
- **`payu_configuration` does not import the job-submission stack** (`payu_manager`, experiment-generator,
  experiment-runner): describing what is profiled should not need what submits it. `__init__.py` imports
  everything, so this is about dependencies, not import time.
- **`application`, `experiment` and `parser` never import a parser module.** `um_parser` imports `application` for
  `um_stdout`, so the reverse would close a cycle.
- **The generic layer never imports `run_length`, `model_years` or `nci`, and the engines, the applications and the
  models import only `run_length`.** What holds for the ACCESS models on Gadi alone is computed outside the generic
  layer, through `ParsedExperiment.attrs` and `ProfilingResults.with_log`, so the generic layer names no machine and no
  calendar. `run_length` imports nothing of the package; `model_years` and `nci` import `results`, which describing
  what is profiled should not need.

Which side a member belongs on is decided by what it reads (the module docstring of `application.py`): **the
manager reads what the engine and the scheduler wrote; the application reads what its own input files say.**
`config_changes` writes a layout into those files and `parse_layout` reads it back out: they are inverses over the
same text, and stay side by side in every application so that they do not drift apart.

**Public names.** The types a study is written with are re-exported from `access.profiling` and listed in its
`__all__`, the only one in the package, which `test_init.py` checks against what it imports. The presets and their
control sources never are: they are imported from their model module. Everything else is imported from the module
that defines it, and `access.profiling.models` exports nothing. The API reference is generated
from the docstrings, on pages in `documentation/docs/pages/api/` that are each a run of `::: access.profiling.<module>`
blocks, one page per concept. A new module needs a block on the right page and a row in the table of
`api/index.md`; a new page needs an entry in the `nav` of `mkdocs.yml`, or the strict build fails.

**The guide to writing a notebook** is `guide.md`, package data that `python -m access.profiling guide` prints, so that
an agent reads the version installed. The page `user-guide/writing-a-notebook.md` includes the file whole, with
include-markdown, so the guide has no links but absolute ones. `test_guide.py` runs its code cells in order, with the
engine faked and the runs of the guide's plan written as Payu leaves them, which the real parsing reads, and shows the
last value of each cell as a notebook does. It also checks every API name the guide's prose gives in backticks. A change
to a name, a method, an argument, a component, a log or a region that the guide uses therefore fails there: update the
guide with the change.

## Invariants

### Profiling data

- **Metrics are compared by identity.** A dataset's variables are keyed by `ProfilingMetric` objects, so code looks
  one up with the module-level singleton: `tmax`, `tavg` and the rest in `metrics.py`, `pets` and `pes` in
  `esmf_parser.py`, `grain`, `pelist_min` and `pelist_max` in `fms_parser.py`. The statistics across PEs that
  `aggregate_pe_data` reports are keyed by what `pe_statistic` in `parser.py` returns, made once for each metric and
  statistic. A second `ProfilingMetric("maximum time", ...)` is another key, not an equal one.
- **`ProfilingLog.parse` builds the dataset, not the parser.** It flattens a hierarchical result, adds a `pe`
  dimension for per-PE data and quantifies each metric with its units; a parser returns the plain dict, in one of
  the three shapes [Adding a parser](documentation/docs/pages/developer-guide/adding-a-parser.md) describes, with
  every metric it declares, or `ProfilingLog.parse` raises `KeyError`; a node of a hierarchical one may leave a
  metric out, which `flatten_hierarchical` makes NaN, and a value given as None is made NaN too, so that no variable
  is one of objects. A parser raises `ValueError` on a log not in its format, and `ProfilingLog.parse` raises it on a
  result with no region and on data that contradicts its metrics (`_refuse_contradictions`): `tmin`, `tavg`
  or `tmed`, and `tmax` out of order, or a `pemin` or `pemax` outside the CPUs of the job, which
  `parse_profiling_data` reads before the logs to give it. It gives none where the logs come from jobs of several
  sizes: the tasks of a suite (`_one_job_writes_every_log`, False for `CylcRoseManager`, whose `ncpus` is the job of
  the layout only), and runs not shown to be jobs of one size (`_runs_of_one_size`, which `PayuManager` reads from
  the job file of each run, since its `ncpus` is the request of the latest run, and an added experiment's earlier runs
  may have been larger).
- **The order of `_metrics` is load-bearing** in `UMProfilingParser`, which builds its regular expression for a
  region in that order, and in `FMSProfilingParser`, which zips them with the column labels.
- New metrics are named `<base>_<stat>_<dimension>`, as the module docstring of `metrics.py` lays out; the
  predefined ones keep their short names. Those that `model_years.py` and `nci.py` compute are not statistics over a
  dimension, but quantities of the whole job, so they are named for what they are, with no suffix.
- **A metric says which way is better.** `ProfilingMetric.larger_is_better` is False but for a rate, such as
  `model_years_per_day` in `model_years.py`, and the readers that keep the best of several values keep the largest of
  such a metric: `select_best_experiments`, `select_best_run` and `plot_metric`. A new reader that keeps a best value
  honours it too. `plot_component_scaling` refuses any metric that is not a time, since its ideal line halves as the
  cores double, so `plot_component_scaling_data` keeps the smallest.
- **What the generic layer does not know reaches it through two extension points.** `ProfilingManager._parse_attrs`
  reads what an engine wants of an experiment's files beyond its layout and CPUs (`{}` by default), which parsing keeps
  as `ParsedExperiment.attrs`, read-only, or as `attrs_error`, never raising. `ProfilingResults.with_log(log, data)`
  returns results adding a computed log to every experiment, with deep copies of the others. It refuses data with runs,
  a log an experiment holds already, data that does not name exactly the experiments held, and a dataset without a
  `region` dimension. A computation that holds for some applications only is a function of its own using these, as those
  of `model_years.py` and `nci.py` are, never a method of the results.
- **The cost and the model years per day are computed, never parsed, and only for the job.** Each is a function that
  takes results and returns new ones, adding a log with one region, `"job"` (`JOB_REGION`), which holds the `tmax` of
  the region named as the job. `nci.with_cost(results, queue, *, job)` adds `"cost"`, with `service_units` (`ncpus` x
  its hours x the rate of the queue in `GADI_CHARGE_RATES`) and, where the model years of a run are known,
  `service_units_per_model_year`. `model_years.with_model_years_per_day(results, *, job)` adds `"throughput"`, with
  `model_years_per_day` where the model years are known; it needs no `ncpus`. They read the job's time and the model
  years with `_job_times` and `_known_model_years`, in `model_years.py`. No other region is costed: `ncpus` is the CPUs
  of the whole job, which no component uses on its own, so don't charge a region at them. The job is named by the
  study, since no log records the walltime PBS charges: Payu's `payu_total_duration_seconds`, or the UM task's region
  of a Rose suite. `SU` (`nci.py`) and `model_year` (`run_length.py`) are dimensions of their own in pint's
  application registry, so that a model year is never converted as a Julian year of 365.25 days. Each is defined only
  where the registry lacks it, so that its module can be imported again, as autoreload does, and a unit of its name
  and another dimension is refused (`_define_base_unit`). The units the two compute in are made at import, as those of
  the metrics are, so that a registry a notebook makes pint's application registry later changes nothing. NCI charges
  for the larger of the CPUs and the memory requested over the memory per CPU; only the CPUs are charged here, which the
  docstrings and the pages say. `with_cost` refuses a queue without a rate and an unknown `ncpus`. Both refuse a job
  that is not one `Region`, a job region that is missing or has more than one `tmax`, and, through `with_log`, data
  with runs and results with their log already. Where the application states no run length (rAM3, CM3), or the model
  years could not be read, each gives the rest alone, with a warning that says which of the two and, for the second,
  why.

### Runs

- **A `run` dimension appears only where it is needed.** `parse_profiling_data` gives a log one only when more than
  one run produced it, and tables, plots and `select_best_experiments` refuse it, naming the experiments, until
  `select_best_run`, `aggregate_runs` or `split_runs` has returned results without it (`_names`). `select_experiments`
  keeps it, so that the runs of some experiments can be reduced or split.
- **Nothing changes a `ProfilingResults`.** Its mappings are read-only and its experiments' labels are copied whole; a
  selection returns new results holding some of its experiments (`_only`), a reduction new results with deep copies of
  their datasets (`_with_data`), and `parse_profiling_data` new ones at every call. A notebook's cells then give the
  same answer whichever ran first, so don't add a method that changes the results it is called on. What a caller
  can still edit in place, a dataset or a label that is a list or a mapping, is the results' own, and the module
  docstring of `results.py` says to copy it first.
- **The model years of a run are read exactly, or not at all.** `PayuConfiguration.parse_model_years` and
  `RoseSuiteConfiguration.read_model_years` read the length of one run (or one cycle of a Rose suite) from the
  application's own files, and return None only where the application states no run length. That is the default of
  the first: it is not abstract, so that a configuration written before it keeps working. An application that states
  one raises where an experiment's files lack it. `run_length_years` counts years and months exactly, twelve months to
  the year, and days or seconds only in a calendar whose years all have one length; in a calendar with leap years, or
  one that is not stated, it refuses them rather than approximating. Parsing reads them at every call, through the
  `_parse_attrs` of `PayuManager` and `CylcRoseManager` (which reads the same file as the layout), keeps them in
  `attrs` under `MODEL_YEARS` and a failure as `attrs_error`, and records nothing: they are not in the record.
- **Parsing reads what tells the experiments apart, once.** While an experiment's directory is open,
  `parse_profiling_data` reads its CPUs and, where it was given none, its layout, and keeps both on the experiment. One
  that cannot be read, whatever the reader raises (a YAML, a namelist or a NUOPC parser raises errors of its own), is
  kept as `ncpus_error` or `layout_error`, as archiving keeps going past it, and raised with the experiment's name by
  the reader that needs it, so one unreadable count stops no other analysis.
- **`select_best_run` keeps a run that took place; `aggregate_runs` does not.** The first picks one run by one metric
  and keeps it in every log, leaving out a log only one run wrote, which may be of another run, and refusing to rank
  the runs of the other logs by such a log, or to keep a run that did not write every log that ran several times; the
  second reduces each region and metric on its own, so its minimum can mix runs.
  They answer different questions, so don't substitute one for the other. `split_runs` answers a third, by making
  each run an experiment of its own, labelled `"run"`, so that runs are compared by a coordinate like any other. A
  log only one run produced has no `run` dimension and belongs to no run, so it is left out.

### Coordinates

- **A table or a plot is arranged by coordinates, never by names.** A coordinate is the key of a label, as a plain
  string, an `ExperimentCoordinate`, which reads a quantity from the layout the experiment runs, or one of the
  `BUILT_IN_COORDINATES`, `"experiment"` (the name) and `"ncpus"`. No label may be named as those, nor as `"run"`,
  which `split_runs` gives (`RESERVED_LABELS` in `experiment.py`, refused where labels are given).
  `_coordinate_value` is the one place that reads either, and the one place that can name the experiment in an
  error, since a coordinate is handed a layout and nothing else.
- **`gather` puts a coordinate together one value at a time**, with `xr.Variable.concat` over 0-d variables. This keeps
  a value that is a sequence, such as a process grid, as one value, and keeps values of different kinds as they are. One
  array made from the list would spread the first and turn the second into strings. A boolean beside a number is kept as
  an object, since numpy would make it a number, and a table would show `True` as `1`.
- **The values of a coordinate are compared by `_value_key`, everywhere**: as Python compares them, so that `900` and
  `900.0` are one value, but for a boolean, which is never equal to a number. A boolean of numpy is a boolean, and a
  tuple is compared item by item. A selection, a ranking, a line and a bar compare them so. A table is made by pandas,
  which would put `True` and `1` in one row, so it refuses a boolean beside a number equal to it.
- **`plot_metric` takes numbers along x, and anything hashable as a series.** A boolean is not a number there. Each
  value of the series is one line, shown under whichever of its values comes first, and two values that differ but are
  shown alike are refused. Where several experiments share a point, it keeps the best of them, region by region,
  passing over NaN, and reports them at INFO, as `plot_component_scaling_data` does. It has linear axes and no ideal
  line, since x need not be a number of cores.
- **A plot returns the axes it drew on and never calls `plt.show()`**, which would draw it twice as the last line of a
  notebook cell (the module docstring of `plotting_utils`). Given `ax`, it draws there and leaves the layout alone.
  `plot_scaling_data` draws two plots and a table on a figure of its own and returns the two axes. Each of its
  series is a dataset of its own, relative to its own smallest size, and its table spans every size of any of them.
  A region without a time there, or with a time of zero, is refused, before the figure is made, and so is one without
  a time, or with a time of zero, at the fewest cores of `plot_component_scaling_data`, where its ideal starts. A time
  of zero elsewhere is left out of the curves, and that plot passes over it when it keeps the fastest of the experiments
  that share a number of cores.
- **`table` pivots what `gather` collects, and never picks between experiments.** Its rows are sorted, as `plot_metric`
  sorts x, and its columns keep the order of the regions and of the experiments, as `plot_metric` orders its series. Two
  experiments in one cell raise, naming them, rather than one being kept, and so do two regions with one label. The
  column of values is keyed by the metric, which no coordinate's name can equal. A table holds numbers, not quantities,
  so it names the units of the metric in `attrs["units"]`.
- **A reader is given `Region`s, one or several, never names.** A region is one region of one log, under a label
  that is its name unless it is given one, and the regions of one reader must have labels of their own
  (`_region_list`). Regions of several logs are read together, keeping the metrics every one of their logs has
  (`_region_data`), and a reader of one metric names the log that lacks it, and reads it in the metric's own units.
  The metric is `tmax` unless one is given.
- **Experiments are picked out and named by coordinates too.** `select_experiments` returns results holding, of the
  experiments of the results, those with one of some values of a coordinate, in the order of the results, and
  `select_best_experiments` the best of each value of `per`, ranked by one `Region`. No reader takes a list of names,
  and a name the results do not hold is refused, saying why where it was not parsed, in `experiment_relabel_map` too.
  An experiment without the label is not one of them, but a label that none of them has is refused.
  `plot_bar_chart(label=...)` names each experiment's bars `<name> <value>`, as `plot_metric` names its series, and
  refuses two experiments with the same value, whose bars would otherwise replace one another, as
  `experiment_relabel_map` refuses two experiments it shows under one name. The same check refuses a bar name that
  starts with `_`, however it is named, since matplotlib leaves it out of the legend.

### Experiments

- **A name carries nothing, and nothing is read out of one.** A generated experiment is numbered, `exp-0001`
  onwards (`_NUMBERED_NAME`), and an added one keeps the name it is given, which must be the name of one directory
  and may not be of that form, nor that of an experiment the study holds, which it would replace
  (`_refuse_added_name`). The name
  is still the key of `experiments`, the experiment's branch and directory under `work_dir`, Payu's `experiment`,
  the end of its Cylc suite's name, and the name of its tarball.
- **What an experiment is, is in its record**, `<work_dir>/<name>/access-profiling.json` (`RECORD_FILENAME`), written
  when it is created or added and put first in its archive, so that it is read without extracting the rest. Beside
  the version of its format, it holds only what differs between experiments: `path`, `run_path`, `complete`,
  `layout`, `changes`, `labels` and `ncpus`. What is true of the whole study goes in the study file instead
  (`STUDY_FILENAME`): the highest number given, and one history entry per call that created, added, deleted or forgot
  experiments. Don't add to the record what is the same for every experiment of a call. Labels are JSON values:
  `ProfilingExperiment` refuses those a record would not give back as they were, NaN included. A label of a key
  reserved since its record was written (`RESERVED_LABELS`) is read under `"<key> (label)"`, with a warning
  (`from_record`), so that an older study still opens.
- **The records, the study file and the archives are written whole**: to a temporary file beside the target, which
  then replaces it (`_write_whole`, and `ProfilingExperiment.archive` for a tarball). A record cut short stops the
  study being opened, and an archive cut short still has its record readable, being its first member.
  `forget_experiment` updates the working directory before forgetting the experiment. It and `_add_experiment`, which
  both adding methods call, write the history before the record, so that a failed write leaves the record as it was.
  Where the study cannot be written (`_cannot_write`: `PermissionError` or `EROFS`), both go on for the session only,
  with a warning that says whether a later manager finds the experiment, from its record or its archive
  (`_found_later`), so that an experiment in a colleague's study can be added and forgotten. Any other error, such as
  a full disk, is raised, with the experiments held as they were before the call, so that it can be made again.
- **Each of the two files states the version of its own format** (`RECORD_VERSION`, `STUDY_VERSION`), and
  `_read_versioned` refuses a file that states another one, or none, naming the file. The record states its own
  because it is written once and read from an archive long after, by whatever version of the package is installed
  then, while the study file is rewritten at every call and cannot speak for it. A change to what either file holds
  is a new version, and a reader for the old one. The exception is what a history entry's `control` and `engine`
  hold: nothing reads them back (only `application` is read, by `_refuse_another_application`, and
  `_refuse_another_study` compares whole entries with the copy that archiving made of them), so a key added there is
  not a new version, until something reads it.
- **An experiment is identified by its record, not its name**: the layout it was given, compared by
  `Application.layout_key`, and its `changes`. `layout_key` must therefore be distinct for every layout and the same
  every time for the same one, and changing how a model keys its layouts means generation no longer recognises
  the experiments on disk. A layout read back from an experiment's files (`layout_given` False) identifies
  nothing and is never recorded, and neither does an experiment whose changes are unknown (`None`).
- **A study has one application.** Two configurations of a model can key the same layout without error, so a
  manager refuses, when it is built, a study whose study file records calls made with another application
  (`_refuse_another_application`). Where there is no study file, a layout the application refuses makes
  `ProfilingManager.layout_key` raise with the experiment's name, and so does generation. `__repr__` says so instead,
  since it never raises.
- **An archive directory holds one study.** Every study numbers its experiments from `exp-0001`, and an archive
  replaces the experiment of `work_dir` with its name, so a manager refuses, when it is built and again before it
  archives, an archive directory whose study file records a history that the working directory's does not begin with
  (`_refuse_another_study`). Archiving copies the working directory's study file there, so the working directory that
  archived last always passes. Only that direction is checked: a working directory left behind by a study taken up
  from the archive directory elsewhere, or whose study file is an earlier copy, is refused too, since archiving from it
  would put its shorter history over the archive directory's, and the message tells the user to copy the archive
  directory's study file in. A working directory whose history is empty, as after a failed first generation, is told
  instead that the archive directory holds another study's archives: one taking a study up starts from its history.
- **A number is never given twice**, not even a deleted experiment's: Payu keeps the branch, and the generator would
  apply a new experiment's changes on top of it. The numbers of a call are written to the study file before the
  engine is called, and stay taken if it fails. A call the engine refuses beforehand takes none: `_refuse_plans` is
  called before anything is written, so what an engine can check without writing is checked there, not in
  `_create_experiments`.
- **Each Payu study runs in a laboratory of its own**, `<lab_dir>/<model type>-<8 hex digits of the working directory>`
  (`_study_laboratory`). `_create_experiments` adds it, absolute, to the changes made to the control
  (`_control_options`) as `config.yaml`'s `laboratory`, which every experiment branches from and every Payu step
  reads, and names the control's experiment `ctrl` beside it: the clone's archive is in the laboratory it was made in,
  and Payu refuses to check out again a branch with neither a name nor an archive in its laboratory, which every later
  call of the generator does. `_refuse_plans` refuses a `laboratory` or an `experiment` among those changes, and a
  plan whose `config.yaml` changes name a `laboratory` or an `experiment`. It reads them under the key `config.yaml`
  alone, so it refuses a plan's changes naming that file by another spelling, such as `./config.yaml`, which the
  generator writes beside them, unmerged (`_refuse_config_yaml_spelling`). The changes made to the control are applied
  only where their key is the path of a file of the clone, written as Git writes it, and others are dropped without a
  word, so a key that is absolute or not normalised is refused there (`_refuse_control_paths`). Payu's default
  laboratory is shared by every study of a model, and every study numbers its experiments from `exp-0001`, so sharing
  one makes the runner skip the experiments another study ran and `payu sweep --hard` delete its runs. The generator's
  and the runner's `lab_path` reaches Payu only while it checks a branch out, and the runner's `payu run` passes no
  laboratory, so `PAYU_LAB_PATH` never reaches the PBS job: neither can replace the key. A set `PAYU_LAB_PATH` would
  override it on the login node only, so `_refuse_payu_lab_path` stops generating, running and deleting while it is set.
  `lab_dir` is needed to generate, not to read, archive or delete.
- **A generated Cylc experiment is a copy of the control suite**, at `<work_dir>/<name>/<suite name>`, without `.git`
  and `.svn` and with its links kept as links, but for a link naming a changed file (AM3's `rose-suite.conf`): that file
  is read through the link and written in its place, with the permissions of the file the control's link leads to, since
  nothing is ever written through a link. A link to a directory on the way is refused (`_source_file`). The suite is
  named `<application name>-<8 hex digits of the working directory>-<name>` (`_suite_name`), since `rose suite-run`
  names a suite after its directory and Cylc runs every suite of a user in `~/cylc-run/<suite name>`, which is the
  experiment's `run_path` (`_generated_run_path`). `_refuse_plans` refuses a new experiment whose run would share a
  directory with the run of an experiment held, compared as `add_rose_experiment` compares a suite's
  (`_run_directories`, `_overlap`), since deleting either would leave its run directory (`_why_left`). A regenerated
  experiment keeps its run directory and is not compared. The new run directory is compared where it leads before the
  suite runs, so where a `root-dir` is set, whose link Rose makes only then, a held run directory such as
  `<root-dir>/cylc-run` is not foreseen. `_edits` works out the text of every file a call changes and writes nothing: it
  is what `_refuse_plans` checks and what `_create_experiments` writes, so the two cannot disagree, and `_refuse_plans`
  keeps it (`_checked`) for `_create_experiments` to write, since a large `.conf` takes seconds to read. It keys each
  file by its path as `PurePosixPath` writes it (`_by_file`), so that `./rose-suite.conf` is changed in layers with
  `rose-suite.conf` rather than from the control's text apart, and refuses one set of changes naming a file in two ways.
  A `.conf` file is edited with `RoseConfParser` (`{section: {key: value}}`, `""` for no section, an ignored setting
  enabled where it stands, and one written more than once set where it is written last, with `RoseConfig.enable`, which
  adds no setting to a section written under several headers in use, so that is refused), any other by text replacement,
  refused where the text does not occur. A `.conf` change that the optional configurations named by the file's `opts=`
  would undo is refused too (`_refuse_undone`), and so is one to an app's file that the optional configuration its task
  applies would undo, where the configuration's `app_opt_conf_variables` names the variable of `rose-suite.conf`
  selecting it (AM3's `EXPT_HORIZ_ATM`, read by `RoseSuiteConfiguration.app_opt_conf_keys` as the changes leave the
  file). Rose applies them over the file and the experiment would not run as recorded: the last of them, in Rose's
  order, to write the setting writes it ignored or with another value, or the last to write the header of its section
  ignores it. One that cannot be read is refused, as it cannot be checked.
  `import=` undoes nothing, since Rose reads what it imports only where the file has no setting. A regenerated
  experiment's `.conf` files are edited in its copy, so that a correction made there by hand survives, and its other
  files are taken from the control again, since replacing a text twice can apply it twice. A plan's walltime goes into
  the application's `walltime_variable`, and is refused where there is none, or where the plan's changes set that
  variable.
- **No status is stored.** A new manager finds the experiments of `work_dir` again from their records, as NEW, or
  DONE where the record says `complete`, and the tarballs in `archive_dir`, as ARCHIVED, an archive replacing the
  experiment found in `work_dir`. A tarball it cannot read is skipped with a warning. Every other status is read
  afresh from what the engine recorded, by `update_statuses`, which `status`, archiving, parsing and running all call
  first, and planning too when it is to regenerate failed experiments. ARCHIVED is terminal, since reading a
  status out of a tarball would mean extracting it. The records and the study file are all that is stored, so
  `delete_experiments` refuses an ARCHIVED experiment: the tarball is the user's to delete, and a manager built later
  would find the experiment again from it.
- **`parse_status` never raises.** When it cannot tell, it logs why at DEBUG and returns `None`, which keeps the
  status the experiment has. A Payu job file that is not UTF-8, not JSON or not an object is unreadable
  (`PayuManager._read_job_file`): `parse_status` returns `None` for it, and `parse_ncpus` reads `config.yaml` instead.
- **Planning writes nothing; generating registers nothing unless all of it succeeds.** `plan_scaling_experiments` and
  `plan_experiments` return a `StudyPlan` without touching the disk, and need neither a control nor a `lab_dir`. Its
  experiments are unnamed, but for one being regenerated. `generate` numbers them against what the study holds by then,
  leaving out an experiment created since the plan, so a plan generated twice creates nothing twice, and refuses a plan
  regenerating an experiment no longer held. It asks the engine again before regenerating, and leaves an experiment that
  is no longer FAILED, whose job may be running. A plan names the study that made it (`StudyPlan.study`,
  `_study_identity`), and another study's manager refuses it, since its changes are what that application comes to.
  `generate` sees what this manager holds, not what another manager of the study made since. It then calls `_generate`,
  which calls `_create_experiments` once with every plan. If that raises, no new experiment is registered and no record
  written, because one registered with nothing on disk would be run and never generated again. `_create_experiments`
  returns only the new experiments, not those being regenerated (`ExperimentPlan.regenerating`), which are held already.
  A plan's changes are computed afresh by every planning call, never replayed.
- **`plan_scaling_experiments` searches for layouts and is for scaling studies only; `plan_experiments` searches
  nothing.** The scaling plan's `changes` and `labels` are those of a choice without a layout, given to every layout it
  finds, so a study varying a setting across its sizes makes one plan per value. Its changes may not set the walltime
  that the plan gives each size, which each engine refuses in `_refuse_plans`. `plan_experiments` makes one experiment
  per `ConfigurationChoice`, whose `changes` are the engine's words and are written as given. A choice without a layout
  never consults the application. With a layout, the choice's changes are merged over `config_changes(layout)` by
  `_merge_changes`: mappings key by key, the choice winning, and two lists for one key refused, since merging lists is
  the engine's. Nothing checks a choice's changes against its layout. A choice is a walltime-free plan (`walltime_hours`
  None): a walltime is one of its changes, never a parameter. Only scaling experiments are regenerated.
- **A record's `changes` are what the study stated, never what the layout comes to** (`ExperimentPlan.stated_changes`,
  not `changes`), so a scaling experiment is its layout with the changes of its plan, `{}` by default, and both planning
  methods recognise each other's experiments. `ConfigurationChoice` refuses changes and labels that a record would not
  give back as they were. Labels identify nothing: a held experiment keeps its own. A choice, a plan and an experiment
  hold copies of their own. `_control_options` returns a copy too, and a plan copies its `changes`, since
  `_merge_changes` copies only the mappings it merges and its result shares the others with what it was given. The
  copies are made with `copy.deepcopy`: a JSON round trip would lose the type of a YAML library's quoted string.
- **Regenerating leaves a FAILED experiment FAILED**: the failure is the run's record, and
  `run_experiments(retry_failed=True)` is what clears it.
- **A call that acts on the study returns what it did**: `generate`, `run_experiments` and `archive_experiments` return
  every experiment they looked at, as `status()` shows them and in the order of the study, with a first column,
  `outcome`, saying what each call did with it or why it skipped it (`_table`). `generate` looks at the experiments of
  its plan, held ones included, and the others at every experiment. A call that did nothing therefore says why, since a
  notebook shows no INFO message. Every engine's `run_experiments` submits only NEW experiments, and FAILED ones with
  `retry_failed`, and skips the rest for the reason `_not_submitted` gives. `_not_submitted` refuses a status it does
  not know, as `archive_experiments` and `_ready_to_archive` do, so that a new one is never submitted by default. A
  label named as a column of a table, such as `status` or `outcome`, is shown as `"<key> (label)"` (`_with_labels`), in
  the plan's table too, and so is a label named so already, such as `status (label)`, so that no label takes another's
  column. A label of a reserved key, such as `ncpus (label)`, which `from_record` gives an older record's label, keeps
  its name. Whether a label is renamed depends on its key alone, so that it has one column in every row. **These tables
  and the plan's hold no NaN and no None**: `_frame` gives a column of numbers or booleans the nullable type of pandas
  (`Int64`, `Float64`, `boolean`), whose missing value `<NA>` sorts and compares, as `ncpus` and a plan's `cores` always
  are, and leaves a cell of text empty. NaN would turn the integers of a column into floats, and an empty string beside
  numbers would make the column one of objects, which raises when sorted or compared. The exception is a column with an
  integer of more than 64 bits, which `Int64` cannot hold, or of more than 53 bits beside a float, which `Float64` would
  round: it is one of objects, which keeps the numbers exact, with `<NA>` where a row has no value.
  The layout of an experiment planned or generated without one is `_CONTROL_LAYOUT`, and that of one added by
  hand, which is not known, is empty. `status()` asks the engine first. How a run is submitted is an argument of the
  call that submits it, never an attribute set in another cell: Payu's `nruns` and `startfrom_restart` are
  `run_experiments`'.
- **The control is changed by what the application needs, under what the study asks.** `Application.control_changes`
  (`{}` by default) is what every experiment of the application needs of the control, such as OM3's ESMF summary.
  `control_options` is the study's, given to the manager and deep-copied there. `_control_options` merges the second
  over the first with `_merge_changes`, the study winning, and it is what each engine writes and checks and what the
  history records. What a generated layout needs goes in `config_changes` instead, since an experiment that keeps
  the control's layout needs none of it: MOM6's `AUTO_MASKTABLE`, and the removal of a pinned `LAYOUT`, are
  `MOM6Component.config_changes`.
- **An archive holds only what can be extracted again**, since `directory()` extracts it with `filter="data"`,
  which refuses absolute links and links leading out of the archive. A symlink to inside the experiment is kept, as
  a relative link; one to outside it is followed with `follow_symlinks=True`, and otherwise left out and logged at
  INFO. So are a link followed to nothing, a link whose target holds it or a link followed on the way to it, which would
  be followed for ever, a link in or into a loop of links, which the filter cannot resolve once the loop is extracted
  (`_leads_into_a_loop`), and anything that is not a regular file, a directory or a link, such as a named pipe, which
  the filter refuses (`_experiment_directory_walker`). The archive holds `experiment/` and `runs/` themselves, so that
  it extracts as an experiment even where every file is left out. `exclude_dirs` and `exclude_files` are matched against
  the paths in the archive, never the absolute ones. Where the number of CPUs cannot be read when archiving, the
  archive's record leaves it null, with a warning, rather than stopping the other experiments being archived.
  `archive_experiments` refuses an `archive_dir` that is the `work_dir`, before archiving anything, since it copies
  the study file into the archive directory.

### Core counts

- **`ncpus` is the number of cores the job was charged for**, not the number the layout puts to work
  (`ProfilingManager.parse_ncpus`): exactly its cores for a job within one node, whole nodes for a larger one.
  Selection and the scaling plots group experiments by it.
- **The Payu models ask for the whole budget, idle cores included**: the submodel models write `ncpureq`
  (`SubmodelsConfiguration.config_changes`), OM3 `ncpus`. Layouts of one size are therefore jobs of one size.
- `PayuManager` reads the request PBS recorded in Payu's job files, and otherwise works it out from `config.yaml` the
  way Payu does under PBS: the cores the model needs where they fit in one node, and otherwise whole nodes, the first
  and every one beyond it. Payu's defaults are copied into `_PAYU_DEFAULT_QUEUE` and `_PAYU_DEFAULT_NCPUS` because
  Payu exposes them nowhere. Without `platform.nodesize`, Payu takes the node size of the queue from `pbsnodes`, so
  `_PAYU_QUEUE_NODE_SIZES` copies the cores of the nodes of each queue of Payu's `PBS.QUEUE_MAPS` on Gadi, and a
  queue missing from it is refused. They have to follow Payu if it changes them. Payu's rule under Slurm, 64-core
  nodes whatever the queue, is not reproduced.
- `CylcRoseManager` reads the `#PBS -l ncpus=` requests in the job scripts Cylc submitted, and takes the smallest
  that covers the layout; when no job asked for that many, it reports the layout's own count. Its layout is read from
  the same file (`_suite_conf`, through `_parse_layout`): the run's `log/rose-suite-run.conf`, else the suite's
  `rose-suite.conf`, so the two never disagree. The second is read with the optional configurations that its `opts=`
  names, as Rose runs it, and refused where its `import=` is in use (`_suite_variables`). That count is
  `RoseSuiteConfiguration.occupied_cpus`: the components' counts added up, or the largest of them where the
  components share the cores (`CoreSharing.SHARED`, rAM3's nests, each a job of its own). A process grid counts its
  I/O server, which is never part of a layout, and none where the suite writes its variable ignored, since Rose then
  gives the suite no such variable. A variable the file does not write at all is refused, as any other is.

### Applications

- **An application is a frozen, keyword-only dataclass that validates on construction**, in `__post_init__`.
  `name` is required and an empty one is rejected. Every other field has a default, but for what a configuration
  is: the `model_name` and the `components` of a `RoseSuiteConfiguration`, the `ocean` and the `sea_ice` of an
  `OM2Configuration`, either of which may be None, and the `sea_ice` of an `OM3Configuration`. A variant is made with
  `dataclasses.replace`, which validates it again.
- **A Payu model is put together from components** (`PayuComponent`): a component states what its own code
  decomposes, writes and logs, once, in `models/components.py`, and a configuration arranges components, deriving
  them from its fields (`ESM16Configuration.submodels`). `SubmodelsConfiguration` writes and reads the layout of
  every model Payu couples as submodels, so a model adds no code for that. A component's `name` and `token` are
  user-facing: the first keys allocation strategies, the second appears in every layout key. A component given no
  grid (`MOM5Component`) or no partitioning (`CICEComponent`) is read but not searched for, as a Rose one is: its
  `domain` raises, and its logs are what they always are.
- **A Rose suite is put together from components of its own** (`RoseComponent`: `RoseProcessGrid`, `RoseRanks`),
  since what one knows is which variables of `[jinja2:suite.rc]` in `rose-suite.conf` state its layout.
  `RoseSuiteConfiguration` writes and reads the layout of every suite from them, so a suite is a value, never a
  class. Its `parse_layout` is a true inverse of `config_changes`, process grids included, where a component states
  its `grid`; one without a grid is read but not searched for (CM3). A component lists every variable it reads
  (`suite_variables`), and a configuration refuses a variable used for two settings, its `walltime_variable` and the
  variables of `app_opt_conf_variables` included, which would overwrite each other. Rose files are read with
  `RoseConfParser` from access-config-utils, through `read_section`, which keeps what Rose uses (`RoseConfig.active`):
  it leaves out what Rose ignores (`!KEY`, `!!KEY`), and reads a setting or a section written both in use and ignored in
  the state written last, as Rose does. A section written so holds the settings under every header of its name, in the
  order of the file. A file the parser cannot read, such as one with an empty header `[]`, which Rose reads, is refused
  with a `ValueError` naming it (`_parse`), wherever one is parsed.
- **Presets are module-level values with a docstring on the line after**, which is what puts them in the API
  reference. A model ships a preset per distinct layout, and a control source per configuration, beside the presets
  rather than on them: at the configuration's latest release tag, at its `dev-*` branch while it has no release, or at
  its `archive-*` tag once it is archived and the branch is gone, named `<MODEL>_<CONFIGURATION>_SOURCE`, with the
  preset it goes with in its docstring.
- **A model's component tree holds requirements only**, what is true of every layout of it; a study's preferences
  belong in its allocation strategy (the docstring of `SubmodelsConfiguration.parallel_component`). How many cores a
  layout may leave idle is one of them, so no tree limits it (the docstring of `PayuConfiguration._root`).
- **The OM3 presets choose CICE6's blocks from the rank count** (`OM3_CICE6_BLOCKS_PER_RANK_RANGE`), as the user's
  studies do, with the distribution and the processor shape their control states. A preset's name is part of every
  layout key (`MC-100km`, `MCW-100km`), so changing it means a study no longer recognises its experiments.
- **`CICEPartitioning` must stay hashable**: `_choose_blocks` is cached on it with `functools.cache`, so
  `__post_init__` keeps its pairs as tuples, whatever sequence they are given as.
- **`config_changes` returns what experiment-generator merges into the control, in its format**: a list is wrapped
  in another list, because the generator reads a plain list as one value for each branch, and `"PRESERVE"` holds a
  position, because it merges the inner list into the control's by position, keeping the control's items past its
  end and raising on a `"PRESERVE"` past the end of the control's.
  [Adding an application](documentation/docs/pages/developer-guide/adding-an-application.md) has the details.
  The keys of the generator's and the runner's configurations, `model_type`, `submodels` and the keys of Payu's
  `config.yaml` are other libraries' words: don't rename them.

### Outside the package

- **The only commands run are `payu sweep --hard`, `rose suite-run` and `qstat -x -f -F json <job>`**, through
  `subprocess.run`, and nothing calls git or the Cylc CLI. A failed suite retried is run with `rose suite-run --new`,
  which deletes its run directory first, since the database of the failed run would still read as failed. Rose refuses a
  suite still running, as a failed one usually is, so the user stops it with `cylc stop --kill` first, which
  `run_experiments` and the Cylc Rose suites page say: running it here would be a fourth command. Nothing passes
  `rose suite-run` an `-O`, and `CylcRoseManager.run_experiments` refuses to run while `ROSE_SUITE_OPT_CONF_KEYS` or
  `ROSE_APP_OPT_CONF_KEYS` names a key, as `_refuse_payu_lab_path` refuses `PAYU_LAB_PATH`: Rose would apply the
  optional configurations of their keys, which generation never checked, over every suite or over the app of a task the
  second reaches, and the suites would not run as recorded. PBS's view of a job is
  the `qstat -f -F json` record Payu keeps in its job files; PBS itself is asked only about a latest run whose job file
  records no verdict, to tell a run still going from one PBS killed (`PayuManager._job_is_over`), or records success
  with more runs to come (`payu_n_runs` above 1), whose job submits the next run, and writes its job file, only after
  the verdict. That call has a timeout, and any failure to make it reads as the run still going.
- **A control source never fetches anything**; it records where a control is. Fetching is left to the runner, which
  keeps credential prompts out of this package (the module docstring of `control.py`). `clone_control` in
  `payu_manager` is the one explicit fetch, through experiment-generator, and makes the clone generation would make,
  so that generation reuses it. `CylcRoseManager` copies a control already on disk, at the path of an
  `ExistingDirectoryControlSource` or at `<work_dir>/<control.directory>`, and refuses to generate where it has no
  `rose-suite.conf` (`_control_directory`).
- **`from_control` reads the application's own files, never the engine's**: `config.yaml` for the submodel models, and
  the CICE namelist where one runs CICE5, `nuopc.runconfig` and `ice_in` for OM3, by the Payu model types the control
  names, and `app/um/rose-app.conf` for `am3_from_control`, with the optional configurations that its `opts=` names
  and then that which `EXPT_HORIZ_ATM` in `rose-suite.conf` selects (N512e states its grid there), read over it in
  the order Rose applies them (`opt_conf_paths`, and `read_section`'s `opt_paths`). `EXPT_HORIZ_ATM` is read with
  the optional configurations of `rose-suite.conf`'s own `opts=`. Either file is refused where its `import=` is in
  use (`refuse_import`), since what it imports is not read. It reproduces the preset of the same control (the OM3
  readers after the blocks `replace`), which the tests check, wherever the control states its grid. An ACCESS-OM2
  control whose CICE5 is compiled for its grid (the `-4.1` and `_bgc` releases) states none, and nothing is read out
  of the executable's name or the paths of the inputs, so `OM2Configuration.from_control` reads it as a configuration
  stating no grid, read but neither searched for nor written, rather than refusing it: the logs and the layouts of its
  runs need none. Only a namelist stating neither extent reads so: one extent without the other is refused, as are the
  block extents, and so is a namelist `CICEPartitioning.from_control` would refuse for any other reason. The readers
  of the submodel models also refuse a control whose submodels, by name and type and in order, are not those
  `config_changes` writes (`_refuse_other_submodels`): the generator merges them by position and `parse_layout` reads
  them back by name, so a control declaring them otherwise would read as the preset and either give a component the
  cores of another submodel or have the layout of its runs not read back.
- **Logging** is `logging.getLogger(__name__)` in each module that logs, with no handlers and no `warnings.warn`: a
  warning to the user is a `logger.warning`. Tests assert on `caplog.text`, so rewording a message can fail one.
  `show_versions` and `__main__._main` are the only functions that print, since printing is all they do.

## Tests

`tests/test_<module>.py` per source module, flat (no `tests/models/`), with these exceptions:

| Test file | Covers |
|---|---|
| `test_cice5_profiling.py` | `cice5_parser.py` |
| `test_esmf_summary_parser.py` | `esmf_parser.py` |
| `test_cylc_dbreader.py` | `CylcDBReader`, together with `TestFailedTasksAreSkipped` in `test_cylc_parser.py` |
| `test_cice.py` | `models/cice.py`, the block partitioning, not the CICE parser |
| `test_components.py` | `models/components.py`, the components the Payu models are put together from |
| `test_esm15.py`, `test_esm16.py`, `test_om2.py`, `test_om3.py` | their model, and `PayuManager` driving it end to end |
| `test_init.py` | `__init__.py`: that `__all__` lists exactly what the package imports |
| `test_guide.py` | `__main__.py`, and `guide.md`, whose code cells it runs in order and whose API names it checks |

Coverage is **100% of lines** across `access.profiling`, and a change keeps it there, error paths included. Nothing
enforces it (there is no `fail-under`), so read the report for the files you changed:

```shell
python -m pytest -o addopts="" --cov=access.profiling --cov-report=term-missing
```

Coverage says a line ran, not that anything would notice it changing. To check that a test binds, break the code it
covers and confirm that *that* test fails, then clear the bytecode
(`find . -name __pycache__ -type d -not -path "./.git/*" | xargs rm -rf`): a same-length edit reverted within the
same second leaves the mutant's `.pyc` loaded.

- **`unittest.mock`, never `monkeypatch`**: `from unittest import mock`, mostly `mock.patch` as a decorator.
- **Patch where the name is looked up.** Each module binds its own reference with `from ... import`, so it is
  `mock.patch("access.profiling.payu_manager.ExperimentGenerator")`; patching where the class is defined misses it.
- **Fake the engine, keep the rest real.** Faked: experiment-generator and experiment-runner (their classes in
  `payu_manager`), `subprocess.run`, and the plotting functions `results` calls. Real: the layout search, files
  under `tmp_path`, including Payu's job files (`write_job_file` and `pbs_job_info` in `test_payu_manager.py`), Cylc
  suite databases written with `sqlite3`, control suites copied with `shutil` (`write_control` in
  `test_cylc_manager.py`), and tarballs. A manager reads the records, the study file and the archives of its
  directories when it is built, and writes records and the study file as it generates, adds or deletes experiments,
  so its directories are under `tmp_path` too. A `MockProfilingManager` (in `test_manager.py`) given none, and the
  manager `select_layouts` builds, keep theirs in a temporary directory of their own. A Cylc manager runs its suites
  under a home patched into `tmp_path` (the `home` fixture, patching `access.profiling.cylc_manager.Path.home`).
- **No test reads or writes a fixed path**, such as `/fake`, or a relative one, such as `Path("branch1")`, which is
  read against the directory pytest runs in: a file left there on the machine would change what the test reads. A
  path that is only a value, such as one in an expected message or handed to a mock, may be either.
- A stand-in is `mock.Mock(spec=...)`, as `fake_parser` in `conftest.py` is. `MagicMock(autospec=True)` only sets
  an attribute named `autospec`.
- **Sample logs are inline**, as triple-quoted strings in module-scoped fixtures; there is no `tests/data/`. Module
  scope is for immutable data and parsers, function scope for anything mutable, such as a manager or a dataset.
- **`conftest.py` has one fixture**, `close_figures`, which closes the figures every test drew. The rest are helpers,
  imported with `from conftest import ...`: those that narrow an optional result with an assertion message rather than
  an `AttributeError` (`layout_of`, `decomposition_of`, `grid_of`, `legend_labels`), and those more than one module
  needs (`fake_parser`, `select_layouts` for a Payu application, `write_suite_conf` for the variables of a Rose suite,
  `leaf_layout` and `layout_with` for a layout built by hand, `MockApplication`, and `ParsedStudy` with what builds
  one). The import works because `tests/` has no `__init__.py`: don't add one.
- **The tests of the results describe a study by changing it**, through `ParsedStudy` in `conftest.py`, which keeps the
  parts of each experiment and makes a `ProfilingResults` of them for every call. `test_results.py`,
  `test_model_years.py` and `test_nci.py` use it, the last two through `timed_study`, whose experiments state their
  model years. A test of what the results themselves do, such as not changing, calls `.results()` and holds on to what
  it returns.
- Newer files group tests in `class Test<Behaviour>:` blocks with no base class and no setup, the class docstring
  stating the behaviour. `pytest.raises` gets a `match=`. A test's docstring says what is checked and, where it is
  not obvious, why. Tests carry no type annotations.

## Commands

```shell
pip install -e ".[devel,test]"   # in a virtual environment
pre-commit install
python -m pytest                 # coverage is on by default, through the pyproject addopts
python -m pytest tests/test_esm16.py -q --no-cov   # a fast run of one file
ruff format .
ruff check .
pre-commit run --all-files       # what CI's formatting job runs
python documentation/scripts/generate_figures.py   # after changing the plotting functions
```

`python -m pytest` writes `.coverage`, `coverage.xml` and `htmlcov/` into the repository root; all three are
ignored. The documentation is built in an environment of its own, the way CI builds it:

```shell
pip install -r documentation/requirements.txt
READTHEDOCS_CANONICAL_URL=https://access-profiling.readthedocs.io/latest/ \
    mkdocs build --strict -f documentation/mkdocs.yml
```

The variable stands in for the one Read the Docs sets, without which the build refuses to run. The date at the
foot of each page comes from git, so a page that has not been committed yet makes the strict build warn.

CI (`.github/workflows/ci.yml`) runs pre-commit, a PyPA build, pytest on 3.11 to 3.15 with the coverage uploaded to
Codecov, and the strict documentation build, for every push to `main` or to a release or hotfix branch (below) and every
pull request into one. The PyPA build's wheel is then installed in an environment holding only its declared
dependencies, where every module of it is imported. For a push, GitHub reads the triggers from the pushed commit, so a
branch cut from a commit older than them, such as `v0.3`, is tested only through its pull requests. The conda recipe is
linted and built by a workflow of its own (`.github/workflows/conda.yml`), since beyond that import, what it checks
depends on the recipe and on the world outside the repository. It runs for a pull request into `main` that changes
`conda/`, `pyproject.toml`, `setup.py`, `LICENSE`, `MANIFEST.in` or the workflow, or where `recipe-changed` fails to
answer, for every pull request into a release or hotfix branch, at every push to one, weekly on `main`, and by hand. The
pull requests into `main` are filtered by its `recipe-changed` job, not by a `paths` filter: the ruleset of a release or
hotfix branch requires `Conda Build`, and a required check whose workflow a filter skips stays pending, so a pull
request there that changes none of them could never merge. Its Conda Build job lints the recipe with conda-forge's
linter, `conda-smithy recipe-lint conda`, before it builds the package, and a lint fails the job. GitHub reports a
failed scheduled run only to whoever last changed the workflow's `cron` line, so check the last run on `main` before
cutting a release branch. A release or hotfix commit is tagged once both CI and Conda build have passed on a push of it.
The ruleset of `main` requires a pull request's branch to be up to date with `main`, and `semi_linear_history.yml` fails
one whose branch contains a merge commit: rebase a feature branch rather than merging `main` into it. Releases are
tag-driven (`v*`, to PyPI and the accessnri conda channel): pushing the tag, or publishing a GitHub release with a new
tag, publishes one, and nothing is built or uploaded locally. Only a repository admin can push a `v*` tag, and nobody
can move or delete one.

From release 1.0.0 on, the project follows
[OneFlow](https://www.endoflineblog.com/oneflow-a-git-branching-model-and-workflow), which
[Contributing](documentation/docs/pages/developer-guide/contributing.md#branches) lays out with its commands, and
[`.claude/skills/git-workflow/SKILL.md`](.claude/skills/git-workflow/SKILL.md) with the steps an agent takes. `main` is
the one long-lived branch, and a change is a feature branch from it, rebased and merged back with a merge commit, as
above. Its name is free, but for the prefixes `release/`, `hotfix/` and `merge-back-`. A release is prepared on
`release/<version>`, cut from `main` by anyone with write access, which takes only the fixes that release needs, each
through a pull request. The commit of its tip that CI and Conda build passed on is tagged `v<version>` (setuptools-scm
reads the version from the tag, so no commit sets it). It is then merged back through `merge-back-<version>`, cut from
the release branch once its tag is pushed, whose pull request into `main` is merged with a merge commit, as
[OneFlow's article on GitHub](https://www.endoflineblog.com/implementing-oneflow-on-github-bitbucket-and-gitlab) sets
out. That branch, not the release branch, is brought up to date with `main` ("Update branch", or a signed `git merge`)
and takes any conflict resolution, so that neither adds a commit to the release branch: `main` is never merged into a
release or hotfix branch. `semi_linear_history.yml` passes a merge-back branch unchecked only where it holds the tag its
name gives, `v<version>`, and its base does not hold it yet: no ruleset protects a merge-back branch, while only an
admin can push a tag. The release branch is then deleted. One with no commit of its own has nothing to merge back, and
is only deleted. A published release is fixed on `hotfix/<version>`, cut from its tag, through pull requests into it,
and is tagged and merged back the same way. Where a release branch is being prepared, the hotfix's merge-back branch
goes into that release branch instead, so that the release has the fix too, and is brought up to date with the release
branch, never with `main`, which would put unreleased features into the release. A fix for a release being prepared is
therefore a pull request into its release branch, not into `main`. A release, hotfix or merge-back branch is never
rebased, which would leave its tag out of the history of `main`. The releases up to 0.3 were tagged on `main`.

**A version is MAJOR.MINOR.MICRO, all three numbers written** (`v1.0.0`, `release/1.0.0`, never `v1.0`), and follows
[Semantic Versioning](https://semver.org/) from 1.0.0 on: a release that breaks code using the public API raises MAJOR,
one that adds to it raises MINOR, and one that only fixes bugs, as a hotfix does, raises MICRO. Code that subclasses a
documented class uses the public API too, so a new abstract member, or a changed signature of one that a subclass
implements, raises MAJOR. So does a release that stops a study made with an earlier release of the same MAJOR from
opening, or makes generation stop recognising its experiments, such as one renaming a preset's `name`, which the study
file records. The public API is what the API reference documents, imported from where its index says, as **Public
names** above sets out. A name that starts with a single `_` can change in any release, even one that the contracts
table of the developer guide lists for a new manager to implement, but for `_metrics`, which a parser sets and
`ProfilingParser.metrics` returns. The command `python -m access.profiling guide` is public too, though the text of the
guide it prints is not. The tags `v0.1` to `v0.3` drop a trailing 0.

**Five rulesets protect the release and hotfix branches and the `v*` tags**, besides the one of `main`. Three hold for
everyone: `release and hotfix history` refuses a force push and an unsigned commit, `release and hotfix changes` lets a
branch change only through a pull request (merged with a merge commit, up to date, its review threads resolved, signed,
past `main`'s required checks, copied into it by hand, and `Conda Build`), and `release tags` refuses moving or deleting
a tag. Repository admins bypass the other two, `release and hotfix deletion` (no deletion) and `release tag creation`
(no new tag), so pushing a tag and deleting a branch merged back are an admin's, and every other change to a release or
hotfix branch goes through a pull request. Nothing restricts creating one: `release and hotfix changes` has no "Restrict
creations" rule, and "Do not require status checks on creation" is ticked, since `check-semi-linear` and
`check-links / check-build-status` run only for pull requests. Anyone with write access can therefore cut a release or
hotfix branch. The rulesets live in the repository's settings, not in a file. Since `main`'s required checks are copied
into `release and hotfix changes` by hand, a required check added to, renamed in or removed from the workflows is
changed in both rulesets. A check left in a ruleset that no workflow reports holds every pull request there pending.

`claude.yml` answers an `@claude` mention in an issue, a pull request or a review by someone with write access, for
example a request to review a pull request against this file. `.github/scripts/claude_reply.py` sends this file, the
package source and tests, the thread and a pull request's changes to the Claude Messages API in one request, and posts
the reply. It needs the repository secret `ANTHROPIC_API_KEY`. A review on a pull request from a fork, or a comment in
one, a reply to a review thread included, is not answered, since GitHub runs it on the pull request's merge ref,
without secrets and with a read-only token. A mention in a new comment at the foot of the pull request's conversation
is answered, since GitHub runs it on the default branch, with the secrets. `CLAUDE.md` imports this file, which is
how Claude Code reads it.

## Task guides

`.claude/skills/` holds guides to the tasks that recur around a change, where Claude Code finds them. They are written
for coding agents, and a person can read them as they are. Read the one a task needs before starting it:

| Guide | Read it when |
|---|---|
| [`git-workflow`](.claude/skills/git-workflow/SKILL.md) | starting a branch, choosing a pull request's base, bringing a branch up to date, merging, or a release branch, a hotfix branch or a tag comes up |
| [`create-pr`](.claude/skills/create-pr/SKILL.md) | a change is ready to go in as a pull request, or a pull request you opened gets a review, a comment or a CI result |
| [`review-pr`](.claude/skills/review-pr/SKILL.md) | asked to review a pull request, or to look at one again after its author answered |

When a task ends in a pull request, its author pushes, opens it, watches it and pushes the fixes its review calls for
without asking. It merges only when its user says so, and only after the reviewer's OK names the head commit. The
review is done by another agent, from a clear context. Each agent signs what it posts on GitHub with its role
(`_Author agent_`, `_Reviewer agent_`), since the login does not tell them apart: both usually post under their user's,
or as one bot. Neither `create-pr` nor `review-pr` assumes a tool for reaching GitHub; each ends with the `gh` commands
for its steps.

## Documentation pages

The pages in `documentation/docs/pages/` and the README are written for someone new to the package, in one style.
New text follows it whatever the text around it looks like: a table cell or an example next door is not a model
for a paragraph.

- **Two voices, by kind of page.** A walkthrough guides as "we", addresses the reader as "you", and shows and reads
  the output of what it runs: `getting-started.md`, the user guide pages other than `index.md`,
  `logs-and-metrics.md` and `writing-a-notebook.md`, `access/cylc-rose-suites.md`,
  `developer-guide/adding-an-application.md` and `adding-a-parser.md`. Every other page is a manual: third person,
  "you" for an instruction, "we" only for a recommendation. A code example on a manual page is still introduced in the
  walkthrough voice.
- **Plain words first.** Say what a thing is before how it works, with one idea per sentence and per list item, one
  topic per paragraph, and the ordinary connectives ("This means that", "You can also", "For example"). No sentence
  runs over 40 words, in a table cell either. A term of a model or of an engine, such as a mask table or a block
  distribution, is explained where the page first uses it.
- **Overviews stay light, guides keep every fact.** The site's `index.md`, the `index.md` of each section and the
  README's About and Key features say what the reader gets and link to the guide with the detail. A guide leaves
  out no value, caveat, reason or error name.
- **Every code block and every block of output follows a lead-in sentence that ends in a colon** ("This prints:"),
  and what stands before the colon introduces the block, or the table, that follows it. An example uses the names
  the page has defined, or says which page they come from, and its Python stays within 120 columns as in `src/`.
  Where the page shows the output, it is the output of running the example.
- **An example that names a filesystem path tells the reader to adapt it** to their setup: a project, a directory
  on `/scratch` or `/g/data`, a file they are to save.
- **"Parallelisation layout" on a page's first mention**, and "layout" after that: a file, a grid and MOM's
  `LAYOUT` have layouts too.
- **The present tense, about what the package does**: no "yet", "will" or "planned" about it. British spelling
  ("parallelisation", "analyse").
- **Structure is not style.** Pages, headings, tables, lists, notes and the order of prose, code and output change
  only when the content does, never to restyle. An admonition (`!!!`) is for a caveat the reader must not miss.
  Prose wraps at 120 columns.

Nothing checks any of this, and the strict build passes on a page that breaks all of it, so read the page from the
top as its reader would before calling a change done.

## Conventions

- Apache-2.0 header on every source and test file: the two-line
  `# Copyright 2025 ACCESS-NRI and contributors...` / `# SPDX-License-Identifier: Apache-2.0` block. `__init__.py`
  of the package is the one without it.
- ruff, line length 120, rules `E,F,B,C4,SIM,PTH,UP,I,N,C901`. `PTH` keeps the code on `pathlib`. `C901` is
  enforced: split the function rather than silencing it.
- What comes from access-config-utils is imported from `access.config`, never from its submodules, in the code, the
  tests and the pages alike. It exports the parsers, the layout search, the strategies and the constraints.
- Parameters and return values are annotated, with `X | None` and built-in generics and without
  `from __future__ import annotations`. Tests are the exception.
- Data types are `@dataclass(frozen=True)`; `__post_init__` validates, and normalises with `object.__setattr__`.
- **Docstrings are Google style with Markdown markup**, as
  [Contributing](documentation/docs/pages/developer-guide/contributing.md) sets out: a blank line before each
  section, `name (type): description`, single backticks, and fenced blocks for examples and for samples of the logs
  a parser reads. mkdocstrings renders them and CI builds strictly, so a docstring it cannot read fails the build.
  The reason for a rule is written once, in the module docstring or in a comment beside the code it explains.
- What a subclass must provide is declared abstract in its base class, `_`-prefixed members included
  (`_create_experiments`, `_delete_experiments`), except `_metrics`, which a parser sets as a class attribute or in
  `__init__`. `_`-prefixed names are left out of the API reference, so the contracts table of the developer guide
  lists them all. A hook whose default suits an engine with nothing to add is not abstract (`_engine_record`,
  `_refuse_plans`, `_parse_layout`).
- `documentation/` comes from the ACCESS-NRI template,
  [documentation-infra](https://github.com/ACCESS-NRI/documentation-infra), and is kept so that it can be updated
  from there: `hooks/`, `overrides/`, `docs/css/`, `docs/js/`, `docs/fontello/`, `docs/assets/logos/`,
  `requirements.txt` and `.readthedocs.yaml` stay as copied, and `mkdocs.yml` and `abbreviations.md` are changed
  only where the template marks them for it.
- Credit the agent in commit messages, with a `Co-Authored-By:` trailer.
