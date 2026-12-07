# API reference

This reference is generated from the docstrings in the source code. Its pages follow the way the package is
organised: the general modules first, and then those implementing them for the ACCESS models.

| Page | Modules | What they cover |
|---|---|---|
| [Managers](managers.md) | `manager`, `versions`, `__main__` | Generating, running, archiving and analysing experiments, whatever the workflow engine, the versions a study runs with, and the guide to writing a notebook |
| [Applications](applications.md) | `application` | What a study profiles, and the logs it writes |
| [Control sources](control.md) | `control` | Where the control configuration comes from |
| [Experiments](experiments.md) | `experiment` | Experiments, their statuses and their logs, configuration choices, and plans |
| [Results](results.md) | `results` | The parsed data of a study, and the selections, tables and plots made from it |
| [Parsers](parsers.md) | `parser` | Reading profiling logs |
| [Metrics](metrics.md) | `metrics` | The quantities parsed for each region |
| [Scaling and plotting](plotting.md) | `scaling`, `plotting_utils` | Speedup, efficiency and the plots |
| [Payu](payu.md) | `payu_manager`, `payu_configuration`, `payujson_parser` | Applications run with Payu |
| [Cylc and Rose](cylc-rose.md) | `cylc_manager`, `rose_configuration`, `cylc_parser` | Cylc suites configured with Rose |
| [Models](models.md) | `models.components`, `models.esm16`, `models.esm15`, `models.om2`, `models.om3`, `models.cice`, `models.um_suites` | The ACCESS models, the components of their codes and their presets |
| [Log formats](log-formats.md) | `fms_parser`, `esmf_parser`, `cice5_parser`, `um_parser` | The timers of the components of the ACCESS models |
| [Cost and model years](cost.md) | `nci`, `model_years`, `run_length` | What the jobs cost on NCI's Gadi, and the model years they simulate per day |

All module names are relative to `access.profiling`.

## What to import from where

The names a study uses most are available from the package itself:

```python
from access.profiling import (
    Region,                 # choosing what to show
    PayuManager,            # the managers for the workflow engines of the ACCESS models
    CylcRoseManager,
    ESM16Configuration,     # the configuration types of the ACCESS models
    OM3Configuration,
)
from access.profiling.models.esm16 import ESM16_PI_CONTROL, ESM16_PI_CONTROL_SOURCE  # a preset and its control
```

The presets of the ACCESS models and their control sources are imported from their model modules,
`access.profiling.models.esm16` and so on, which the [Models](models.md) page lists.

The package also exports the other types a study or an application is written with. From the general layer, these are
the base class of the managers, `ProfilingManager`, the experiments and their statuses, `ProfilingExperiment` and
`ProfilingExperimentStatus`, and the results that parsing returns, `ProfilingResults`, with what they hold of each
experiment, `ParsedExperiment`. They also include the configurations a study asks experiments for,
`ConfigurationChoice`, the plans that planning returns, `StudyPlan`, and the logs and how an application declares
them, `ProfilingLog`, `LogSpec` and `log_at`.
`ExperimentCoordinate`, a quantity of a layout that tables and plots are arranged by, is exported too, with
`component_cores`, the cores of one component.
`show_versions` prints the versions of the packages a study runs with. It also exports the application types, the
control sources, `ProfilingMetric` and the parsers, and, for the ACCESS models, the configuration types, the component
types and the CICE partitioning types.

Everything else is imported from the module that defines it. This includes the metrics themselves and the
functions, such as the scaling functions:

```python
from access.profiling.metrics import tavg, tmax
from access.profiling.scaling import parallel_efficiency
```
