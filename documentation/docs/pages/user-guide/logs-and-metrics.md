# Logs and metrics

When an application runs, it writes profiling logs. These are the timers of its components, and the records that
the workflow engine keeps of every job. Each log is read by a parser, which returns a few numbers, called metrics,
for every region that the log times. Here you will find how the logs are read and what the metrics mean. The
parsers for the logs of the ACCESS models are listed in [Log formats](../access/log-formats.md).

## Logs and parsers

Each application knows which logs its runs write, and which parser reads each of them. The manager looks for
these logs in the output of every run. Each log is then read into a dataset with the metrics of every region, and
the regions have the same names as in the log. You can see an example of such a dataset in
[Concepts](index.md#profiling-data). A log that a run does not write is skipped. Some logs are also optional, which
means that one that its parser cannot read is skipped too, rather than stopping the parsing. If you want to know how an
application lists its logs, see [Adding an application](../developer-guide/adding-an-application.md#the-component), and
to read a new log format, see [Adding a parser](../developer-guide/adding-a-parser.md).

## Metrics

The metrics are [`ProfilingMetric`][access.profiling.metrics.ProfilingMetric] objects. The predefined ones are
constants in `access.profiling.metrics`:

| Constant | Name | Units | Meaning |
|---|---|---|---|
| `count` | count | | Number of times the region was entered |
| `tmin` | minimum time | s | Minimum across PEs of the total time spent in the region |
| `tmax` | maximum time | s | Maximum across PEs of the total time spent in the region, or the one elapsed time of logs that record no more |
| `tavg` | average time | s | Mean across PEs of the total time spent in the region |
| `tmed` | median time | s | Median across PEs of the total time spent in the region |
| `tstd` | time std | s | Standard deviation across PEs of the total time spent in the region |
| `tfrac` | time fraction | % | Mean time in the region as a percentage of the total runtime |
| `pemin` | minimum PE | | PE on which the minimum time was recorded |
| `pemax` | maximum PE | | PE on which the maximum time was recorded |

All the time metrics are computed in the same way. First, each PE adds up all the time it spends in a region.
Then the minimum, the maximum, the mean and so on are taken over all the PEs that ran the region. This means that
`tmax` is the time of the slowest PE, and `tmax - tavg` is how much longer that PE took than an average one. Note
that some logs only give one time per region. In that case the time is stored as `tmax`.

A parser can also have metrics of its own, for quantities that the predefined metrics do not cover. Some of the
[log formats of the ACCESS models](../access/log-formats.md#metrics-of-their-own) do.

No log holds the following metrics. Two functions compute them from the `tmax` of a region that spans the job, and
put them in a log of their own, as [Cost and model years per day](scaling-studies.md#cost-and-model-years-per-day)
shows. They hold for the ACCESS models run on NCI's Gadi, so they are imported from modules of their own, not from
`access.profiling.metrics`:

| Constant | Name | Units | Meaning |
|---|---|---|---|
| `service_units` | service units | SU | Service units NCI charges for the job |
| `service_units_per_model_year` | service units per model year | SU / model_year | Service units NCI charges for the job, per model year one run simulates |
| `model_years_per_day` | model years per day | model_year / day | Model years one run simulates, divided by the time of the job in days |

[`with_cost`][access.profiling.nci.with_cost], from `access.profiling.nci`, computes the first two, in a log named
`cost`. [`with_model_years_per_day`][access.profiling.model_years.with_model_years_per_day], from
`access.profiling.model_years`, computes the third, in a log named `throughput`.

A model year is a year of the model's calendar, which may have 360 or 365 days, or leap years. Its unit is
therefore `model_year`, which the package defines, rather than pint's `year` of 365.25 days. pint then refuses to
convert model years per day into days per day, or a cost per model year into a cost per hour.

A larger number of model years per day is better, unlike every other metric. A metric says so in its
`larger_is_better`, and the selections and the plots that keep the best of several values keep the largest of it.

## Things to watch for

- When a log names two regions the same way, the second is renamed with a `_2` suffix, the third with `_3`, and so
  on. A suffix that would give a region the name of another one is passed over, so `A`, `A`, `A_2` become `A`,
  `A_3`, `A_2`.
- If a log cannot be read, `parse_profiling_data` stops with an error. The exception is an optional log, which is
  skipped. If a Payu run did not write an optional log, the log is simply left out. The task log of a Rose suite that
  is missing is skipped with an INFO message, and so is an optional log that its parser refuses with a `ValueError`.
  A parser refuses a log in another format, and a log in its format that it can only partly read. One that its parser
  fails on in any other way is skipped with a warning that gives the reason.
- Once a log is read, its values are checked against what their metrics are. The minimum time, `tmin`, cannot be
  above the mean, `tavg`, or the median, `tmed`, and neither of them can be above the maximum, `tmax`. The PEs that
  `pemin` and `pemax` name cannot be negative. Where the number of CPUs of the job is known, they cannot be larger
  than it either, which allows for PEs numbered from 0 or from 1. A missing value, NaN, is not checked.
- The number of CPUs is not known for the logs of a Cylc suite. Each task of a suite is a job of its own, and a task
  can run in a larger job than the one that runs the layout.
- The number of CPUs of a Payu experiment is that of the job of its latest run. Its logs are checked against it only
  where Payu's job file of every run records that same number. Otherwise, an earlier run may have been a larger job,
  as for an experiment that you add from runs of several sizes. Its logs are then checked without the number of CPUs.
- The PEs are checked in the logs that report `pemin` and `pemax`, which are those of the UM and of ESMF. The FMS
  timers of MOM report the PE list of each clock instead, as `pelist_min` and `pelist_max`, which are not checked.
- A log that breaks one of these rules was misread by its parser. It is refused with a `ValueError` that names the
  regions where it breaks the rule, as a log its parser cannot read is. This means that an optional log is skipped
  with an INFO message, and any other log stops `parse_profiling_data` with the error.

## Parsing a log yourself

You do not need a manager to read a log. A [`ProfilingLog`][access.profiling.experiment.ProfilingLog] takes a
file and a parser, and gives you the same dataset the manager would. For example, to read the standard output of
MOM5 with the parser of its FMS timers:

```python
from pathlib import Path

from access.profiling import FMSProfilingParser, ProfilingLog

ds = ProfilingLog(Path("mom5.out"), FMSProfilingParser(has_hits=False)).parse()
```

Here `mom5.out` stands for the log, so adapt the path to where your own log is. You can see the result for the
[MOM5 sample](../access/log-formats.md#parsers) of the log formats in [Concepts](index.md#profiling-data). If you
call a parser's own `parse` method instead, it returns the values it read as a plain dictionary, keyed by
`"region"` and by metric.

The dataset is checked as the manager checks it. The manager also checks the PEs against the number of CPUs of the
job, and you can give that number too. For example, to read the ESMF summary of a job of 240 CPUs:

```python
from access.profiling import ESMFSummaryProfilingParser

ds = ProfilingLog(Path("ESMF_Profile.summary"), ESMFSummaryProfilingParser()).parse(ncpus=240)
```

Here too, adapt the path to where your own summary is.

Some parsers may return the values of every PE separately. Their datasets then have a `pe` dimension. You can
use [`aggregate_pe_data`][access.profiling.parser.aggregate_pe_data] to compute statistics over the PEs. Each
statistic is accessed with the metric that [`pe_statistic`][access.profiling.parser.pe_statistic] returns for it.
The maximum across PEs of `tavg`, for example, is `aggregate_pe_data(ds)[pe_statistic(tavg, "max")]`.
