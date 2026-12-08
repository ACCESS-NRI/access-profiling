# Scaling studies

How much faster does your application run if you give it more cores? This is what a scaling study tells you. The
application is run on several numbers of cores, and we look at how the run time goes down, for the whole
application and for each of its components. The experiments are created as shown in
[Generating and running experiments](experiments.md), whose example is a scaling study. In this tutorial we use the
`manager` of that page, the `results` of [Parsing the logs](analysing-data.md#parsing-the-logs) and the `regions` of
[Choosing the regions](analysing-data.md#choosing-the-regions). The
experiments of a Rose suite are created in the same way, as [Cylc Rose suites](../access/cylc-rose-suites.md)
shows. The figures are drawn from synthetic data, to show what each plot looks like and how to read it.

## The experiments of a scaling study

The sizes of the study are given in `num_nodes_list` when the experiments are created. In the example, this is 1 to 8
nodes for ACCESS-ESM1.6 and 1 to 32 for ACCESS-OM3. For each size, there is one experiment for each parallelisation
layout that the allocation strategy finds. If the limits of the strategy are fractions of the total number of cores, the
same strategy can be used for all the sizes. Be aware that the number of layouts grows quickly, so count them before
creating the study, as [Counting the layouts](experiments.md#counting-the-layouts) shows.

## Selecting the best layouts

A study usually has several layouts for each size, but the scaling plot needs exactly one experiment for each
number of cores. We therefore keep only the fastest experiment of each size, with
[`select_best_experiments`][access.profiling.results.ProfilingResults.select_best_experiments]. It needs to know
which region to look at, and here we use the time the whole model took, which is the first of our regions:

```python
best = results.select_best_experiments(by=regions[0])
```

`best` holds new results, with only the fastest experiment for each number of CPUs. Since we chose a region that
covers the whole run, these are the layouts that made the whole application fastest. The experiments are ranked by
`tmax`, unless you pass another `metric`. Before plotting, you can see their times in a table with a row for each
number of CPUs:

```python
print(best.table(regions, "ncpus"))
```

This prints the time of each region, in seconds, for each number of CPUs. The number of CPUs is a coordinate that
every experiment has, under the name `"ncpus"`.

A study that also varied a setting, such as a label `"dt"` for the time step, keeps the fastest experiment for each
number of CPUs and each value of the setting with `per`:

```python
best_per_dt = results.select_best_experiments(by=regions[0], per=["ncpus", "dt"])
```

Values that Python finds equal, such as `900` and `900.0`, are one value here, as they are in every selection, table
and plot. A boolean is never equal to a number, so experiments labelled `True` and `1` each keep their fastest.

The scaling plot then draws one curve for each region and each time step, with `series`, as the next section shows.

## Scaling against the whole job

The first plot shows how well each region scales with the size of the job.
[`plot_scaling_data`][access.profiling.results.ProfilingResults.plot_scaling_data] plots the parallel speedup and
efficiency of every region against the number of CPUs of the whole job, which is what the scheduler charged for:

```python
speedup, efficiency = best.plot_scaling_data(regions, xlabel="Cores occupied by the job")
```

The method returns the axes of the two plots, which you can change as
[Customising and saving the figures](analysing-data.md#customising-and-saving-the-figures) shows.

<figure markdown="span">
  ![Two panels of speedup and parallel efficiency against cores occupied, with a table of timings](../../assets/figures/scaling.png)
  <figcaption>The scaling plot of a coupled model whose ocean and sea ice run concurrently. Synthetic data.</figcaption>
</figure>

The speedup at $n$ cores is $S(n) = T(n_0) / T(n)$, where $T$ is the value of the metric and $n_0$ the smallest
number of cores in the plot, and the dotted line is the ideal speedup $n / n_0$. The efficiency is
$E(n) = S(n)\,n_0 / n$, in percent, so the ideal is 100%. The table underneath gives the metric itself. In the
example, the sea ice keeps 70% efficiency at 16 times the cores, and the ocean, which the whole model waits for,
almost 90%.

A region may have no value at some size, or a time of zero, if it took no measurable time. Such a point has no
speedup, so it is left out of the curves, and the table still shows it. Every point is relative to the smallest
size, so a region with no value or a time of zero there is refused, with a `ValueError`. Leave that size or that
region out.

Keep in mind that every region is plotted against the cores of the whole job. The curve of a component therefore
does not show how well the component itself scales, but how its time changes as the whole job grows. Note also
that the speedup only makes sense with one experiment for each number of cores. If two experiments have the same
size, the method raises an error, so call it on the results of `select_best_experiments`.

A study that also varied a setting has one curve for each value of the setting, with `series`. For example, with
the time steps of the previous section:

```python
speedup, efficiency = best_per_dt.plot_scaling_data(regions[0], series="dt")
```

Each curve is labelled with its region and its value of the setting, such as `Whole model, dt 900`. Its speedup and its
efficiency are relative to the smallest number of CPUs of its own experiments. Its dotted ideal line starts there too,
and ends at the largest number of CPUs of its experiments. The table beneath has a column for every number of CPUs that
any of them ran on. Each value must still have only one experiment for each number of CPUs, which `per` gives.

## Scaling against each component's cores

To see how well each component itself scales, use
[`plot_component_scaling_data`][access.profiling.results.ProfilingResults.plot_component_scaling_data]. It plots
every region against the number of cores of its own component:

```python
ax = results.plot_component_scaling_data(regions, ylabel="Maximum time (s)")
```

<figure markdown="span">
  ![Log-log plot of time against the cores of each component, with straight ideal lines](../../assets/figures/component-scaling.png)
  <figcaption>The component scaling plot of the same model, with a region in which the ocean waits for the
  coupler. Synthetic data.</figcaption>
</figure>

Both axes are logarithmic, which means that perfect scaling is a straight line. Each black line shows the time
that a region would take if every extra core was fully used, starting from the first point. The further a curve is
above its line, the less the extra cores helped. Some regions even go up instead of down. These are regions where
a component is waiting and not working. Why does the
ocean's wait for the coupler climb here? Given more cores, the ocean finishes its own work sooner, and waits longer
for the components that have not.

The number of cores of each component comes from the layout of each experiment. Unlike the previous plot, this
one can use all the experiments of a study. If several experiments give a component the same number of cores, the
fastest value is kept.

A time of zero cannot be shown on a logarithmic axis, so it is left out of its curve. Where another experiment
measured a time on the same number of cores, that time is kept instead. A region with no value, or a time of zero, at
the fewest cores of its component is refused, with a `ValueError`, since its black line starts there.

The metric must be a time, such as `tmax` or `tavg`, since the black lines are those of a time. Any other metric is
refused. A rate, such as the model years per day, would double as the cores double, and a cost would stay flat. To
plot another metric against the cores of a component, use
[`plot_metric`][access.profiling.results.ProfilingResults.plot_metric] with
[`component_cores`][access.profiling.experiment.component_cores], which draws no ideal line, as
[Configuration choices](configuration-choices.md#plotting-against-a-setting) shows.

## Computing speedup and efficiency

You can also compute the speedup and the efficiency yourself. The functions used by the scaling plots are in
`access.profiling.scaling`, and work on any dataset with an `ncpus` coordinate. Here we build such a dataset from
the best experiments, with [`gather`][access.profiling.results.ProfilingResults.gather], which puts the number of
CPUs of each experiment beside its data:

```python
from access.profiling import Region
from access.profiling.metrics import tmax
from access.profiling.scaling import parallel_efficiency

stats = best.gather(Region("MOM5", "Total runtime"), ["ncpus"]).swap_dims(experiment="ncpus")
efficiency = parallel_efficiency(stats, tmax)
print(efficiency.sel(region="Total runtime"))
```

This prints the parallel efficiency of MOM5's total runtime at every number of CPUs.

## Cost and model years per day

How much does each size cost, and how much does it simulate in a day? NCI charges a job on Gadi in service units
(SU), and the speed of a climate model is usually given in model years per day. No log records either, so two
functions compute them for each experiment, from the time its job took:

- [`with_cost`][access.profiling.nci.with_cost], from `access.profiling.nci`, computes what each job cost on Gadi.
- [`with_model_years_per_day`][access.profiling.model_years.with_model_years_per_day], from
  `access.profiling.model_years`, computes how many model years each experiment simulates per day of its job.

They are not methods of the results, since they hold for the ACCESS models run on Gadi, not for every application.

No log records the walltime that NCI charges for, so you name a region that spans the job, and its `tmax` is the time
of the job. For a Payu model, this is `payu_total_duration_seconds` in the log `payu`, which runs from setting up the
run to archiving it. `with_cost` also needs the queue the jobs ran in, which sets the charge rate. The jobs of our
example ran on nodes of 104 cores, which are those of the `normalsr` queue:

```python
from access.profiling import Region
from access.profiling.model_years import model_years_per_day, with_model_years_per_day
from access.profiling.nci import service_units, service_units_per_model_year, with_cost

job = Region("payu", "payu_total_duration_seconds")
costed = with_model_years_per_day(with_cost(best, "normalsr", job=job), job=job)
```

`costed` holds new results, in which each experiment has two more logs, `cost` and `throughput`. Each has one region,
`job`. Both regions hold `tmax`, the time of the region you named, which is the time of the job. Beside it, they hold
these metrics:

| Log | Metric | Units | What it is |
|---|---|---|---|
| `cost` | `service_units` | SU | What NCI charges for the job: $n \cdot t_h \cdot r$ |
| `cost` | `service_units_per_model_year` | SU / model_year | That cost, divided by the model years one run simulates: $n \cdot t_h \cdot r / y$ |
| `throughput` | `model_years_per_day` | model_year / day | The model years one run simulates, divided by the time of the job: $y / t_d$ |

Here $n$ is the number of CPUs of the job, $t_h$ and $t_d$ are the time of the job in hours and in days, and $r$ is
the charge rate of the queue, in SU per CPU-hour. $y$ is the number of model years one run simulates. The rates are
those of NCI's [Queue Limits](https://opus.nci.org.au/spaces/Help/pages/236881198/Queue+Limits) page, kept in
[`GADI_CHARGE_RATES`][access.profiling.nci.GADI_CHARGE_RATES]. A queue that is not there, such as a GPU queue, is
refused.

The other logs are kept as they were, and their regions get no cost. This is because NCI charges for the CPUs of the
whole job, which a component does not use on its own. The model years per day need no number of CPUs, so
`with_model_years_per_day` also gives them for an experiment whose CPUs could not be read. `with_cost` refuses such an
experiment.

You read each of the two like any other region, as `Region("cost", "job")` and `Region("throughput", "job")`, and pass
the metric as `metric`. For example, this prints the cost of each number of CPUs:

```python
cost = Region("cost", "job")
print(costed.table(cost, "ncpus", metric=service_units))
```

The table holds the SU of each number of CPUs, and names its units in `attrs["units"]`. This plots the model years
per day against the number of CPUs:

```python
throughput = Region("throughput", "job")
ax = costed.plot_metric(throughput, "ncpus", metric=model_years_per_day)
```

Which region should you name? It must be of the job whose CPUs `ncpus` counts, and span as much of the job as a log
records. `payu_total_duration_seconds` leaves out only what the job does before Payu starts timing it and after Payu
stops. The time the model itself ran, `payu_model_run_duration_seconds`, also leaves out setting up and archiving the
run. It therefore gives a smaller cost than NCI charges, and more model years per day than the job achieved. For a
Cylc Rose suite, the region is the time of the UM's task, as [Cylc Rose suites](../access/cylc-rose-suites.md) shows.

The model years of a run are read from the configuration of each experiment when it is parsed.
[ACCESS models](../access/index.md) says which setting each model states them in. A year counts as one model year,
and a month as a twelfth of one, whatever their length. A run of one month therefore counts the same whether it runs
the 28 days of February or the 31 of January. Its model years per day, and its cost per model year, then depend on
which month it runs. A run length in days is counted only in a calendar whose years all have the same length, such as
one without leap years. In a calendar with leap years, how many years a number of days makes depends on the dates. For
ACCESS-ESM1.5 and ACCESS-ESM1.6, it depends on them in any calendar, since Payu adds the days on the Gregorian
calendar, so a length in days is refused there too. Such an experiment is given no cost per model year and no model
years per day, with a warning that names it and says why. A study can then give its runs a length in months or years
instead.

A larger number of model years per day is better, unlike a time or a cost. The selections and the plots that keep
the best of several experiments therefore keep the largest. For example, this keeps the experiment of each number of
CPUs that simulates the most model years per day:

```python
fastest = with_model_years_per_day(results, job=job).select_best_experiments(by=throughput, metric=model_years_per_day)
```

Like the other readers, both functions refuse data with a `run` dimension, so reduce the runs first, as
[Repeated runs](analysing-data.md#repeated-runs) explains. `select_best_run(job)` keeps the run whose job took the
least time, which gives the smallest cost and the most model years per day. Each function also refuses results that
hold its log already, so you call each once.

NCI charges a job for the larger of two numbers: its CPUs, and the memory it asked for divided by the memory that
each CPU of the queue comes with. The package counts only the CPUs. A job that asked for more memory than its CPUs
come with therefore costs more than `with_cost` says.

## Rose suites

The scaling plot works in the same way for [Cylc Rose suites](../access/cylc-rose-suites.md). Their numbers of
CPUs are also the ones their jobs requested from PBS, as explained in
[Parsing and plotting](../access/cylc-rose-suites.md#parsing-and-plotting). The component scaling plot works too,
since the package reads the layout of each suite from the configuration it ran with. The logs of a suite do not say
which component they belong to, so each region names its component, as in `Region("cylc_tasks", ...,
component="UM")`.
