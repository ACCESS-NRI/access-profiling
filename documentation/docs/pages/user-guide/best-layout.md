# Best layout for a budget

Suppose you have a fixed number of cores to run your application on. There are many ways of dividing these cores among
its components, and they are not all equally fast. Which one is the best? In this tutorial we try all the
parallelisation layouts that an allocation strategy finds for one number of cores, and pick the fastest. The experiments
are created as in [Generating and running experiments](experiments.md), with a single size. We use the `manager`,
`walltime` and `allocations` of that page, and the `regions` of [Choosing the
regions](analysing-data.md#choosing-the-regions). The figure is drawn from synthetic data.

## Choosing the layouts

=== "ACCESS-ESM1.6"

    The released configuration gives the UM, MOM5 and CICE5 256, 240 and 12 cores. Here we keep these numbers
    fixed, so the only thing that changes from one layout to the next is the process grid of each component:

    ```python
    from access.config import FixedAllocation, RootAllocation

    from access.profiling.models.esm16 import ESM16_PI_CONTROL_CORES

    released = RootAllocation(
        subcomponents={component: FixedAllocation(cores) for component, cores in ESM16_PI_CONTROL_CORES.items()}
    )
    layouts = manager.select_layouts(5 * 104, allocations=released)
    for layout in layouts:
        print(manager.application.layout_key(layout))
    ```

    This prints the keys of the layouts:

    ```text
    esm1p6-layout_piControl_atm_16x16_mom_10x24_ice_12
    esm1p6-layout_piControl_atm_16x16_mom_12x20_ice_12
    esm1p6-layout_piControl_atm_16x16_mom_15x16_ice_12
    esm1p6-layout_piControl_atm_16x16_mom_16x15_ice_12
    esm1p6-layout_piControl_atm_16x16_mom_20x12_ice_12
    esm1p6-layout_piControl_atm_16x16_mom_24x10_ice_12
    esm1p6-layout_piControl_atm_16x16_mom_30x8_ice_12
    esm1p6-layout_piControl_atm_32x8_mom_10x24_ice_12
    esm1p6-layout_piControl_atm_32x8_mom_12x20_ice_12
    esm1p6-layout_piControl_atm_32x8_mom_15x16_ice_12
    esm1p6-layout_piControl_atm_32x8_mom_16x15_ice_12
    esm1p6-layout_piControl_atm_32x8_mom_20x12_ice_12
    esm1p6-layout_piControl_atm_32x8_mom_24x10_ice_12
    esm1p6-layout_piControl_atm_32x8_mom_30x8_ice_12
    ```

    There are 14 layouts. They all leave the same 12 of the 520 cores idle, and only differ in the process grids
    of the UM, which is 16 × 16 or 32 × 8, and of MOM5. The layout of the release is the fourth one. If you also
    let the number of cores of each component change, as in
    [Getting started](../getting-started.md#previewing-a-study), you get 156 layouts on the same five nodes.

=== "ACCESS-OM3"

    With the allocation strategy of
    [Generating and running experiments](experiments.md#choosing-an-allocation-strategy), 26 nodes, the size of
    the release, admit three layouts:

    ```python
    layouts = manager.select_layouts(26 * 104, allocations=allocations(26))
    for layout in layouts:
        print(manager.application.layout_key(layout))
    ```

    This prints:

    ```text
    om3-layout_MC-25km_atm_255_cpl_255_ice_255_ocn_2445_rof_255
    om3-layout_MC-25km_atm_270_cpl_270_ice_270_ocn_2430_rof_270
    om3-layout_MC-25km_atm_255_cpl_255_ice_255_ocn_2430_rof_255
    ```

    They leave 4, 4 and 19 of the 2704 cores idle.

## Generating and running them

We plan the experiments with
[`plan_scaling_experiments`][access.profiling.manager.ProfilingManager.plan_scaling_experiments], and create them
with [`generate`][access.profiling.manager.ProfilingManager.generate], as for any other study. Since we only want
one size, `num_nodes_list` has a single number:

=== "ACCESS-ESM1.6"

    ```python
    plan = manager.plan_scaling_experiments(
        num_nodes_list=[5],
        cores_per_node=104,
        walltime=walltime,
        allocations=released,
    )
    manager.generate(plan)
    ```

=== "ACCESS-OM3"

    ```python
    plan = manager.plan_scaling_experiments(
        num_nodes_list=[26],
        cores_per_node=104,
        walltime=walltime,
        allocations=allocations,
    )
    manager.generate(plan)
    ```

Then run them:

```python
manager.run_experiments()
```

Note that all the layouts run as jobs of the same size, even if some of them leave a few cores idle. This is
because both models always request the whole number of cores from the scheduler, ACCESS-ESM1.6 as `ncpureq` and
ACCESS-OM3 as `ncpus`. Here this means 14 jobs of five nodes, or 3 jobs of 26 nodes.

## Picking the fastest

To find the fastest layout, we look at the time the whole model took. This is a region of one of the logs, which
depends on the model:

=== "ACCESS-ESM1.6"

    ```python
    from access.profiling import Region

    whole = Region("payu", "payu_model_run_duration_seconds", label="Whole model")
    ```

=== "ACCESS-OM3"

    ```python
    from access.profiling import Region

    whole = Region("ESMF", "[ensemble] RunPhase1", label="Whole model")
    ```

Then read the logs, keep the experiments of our layouts, and select the fastest of them:

```python
results = manager.parse_profiling_data()
keys = {manager.application.layout_key(layout) for layout in layouts}
names = [name for name in results.experiments if manager.layout_key(name) in keys]
ours = results.select_experiments("experiment", *names)
best = ours.select_best_experiments(by=whole)
```

The experiments are numbered, so we find the ones of our layouts by the key of their layout.
[`layout_key`][access.profiling.manager.ProfilingManager.layout_key] gives the key of the layout an experiment was
created with. The manager may hold other experiments, which we do not want to include, and the results hold only
those that have finished.

[`select_best_experiments`][access.profiling.results.ProfilingResults.select_best_experiments] keeps the fastest
experiment for each number of CPUs. Here all the layouts use the same number of CPUs, so `best` holds a single
experiment. We recommend choosing a region that covers the whole run, as
we do here. If you choose the region of a single component, you get the layout that is best for that component
only.

## Ranking every layout

What if you want to see all the layouts, from the fastest to the slowest? `select_best_experiments` only gives the best
one, so we put the time of every experiment in a table, with a row for each experiment, and sort it:

```python
ranking = ours.table(whole, "experiment").sort_values("Whole model")
ranking["layout"] = [manager.layout_key(name) for name in ranking.index]
print(ranking)
```

This prints the experiments from the fastest to the slowest, with the time each took, in seconds, and the key of its
layout.

## Comparing the fastest layouts

To understand why some layouts are faster than others, we can compare them region by region with
[`plot_bar_chart`][access.profiling.results.ProfilingResults.plot_bar_chart]. We take the three fastest layouts:

```python
fastest = ours.select_experiments("experiment", *ranking.index[:3])
ax = fastest.plot_bar_chart(regions)
```

<figure markdown="span">
  ![Grouped bar chart of time per region for three experiments](../../assets/figures/bar-chart.png)
  <figcaption>Three layouts of the same 832 cores, sharing them out differently between the ocean and the sea
  ice. Synthetic data.</figcaption>
</figure>

In the example, giving the sea ice more cores makes it faster, and yet the whole model gets slower. Why? The cores
come from the ocean, which the whole model waits for. The chart gets wider with every experiment, so it is best to
compare only a few layouts at a time. [Comparing experiments](comparing-experiments.md) explains the chart further.

## Using the fastest layout

Now that we know which layout is the fastest, how do we use it? The application can tell us which changes to
make to the configuration files. With Payu, you can also find these changes in the branch of the experiment, in
`<work_dir>/config`, together with its walltime and its name. Each experiment keeps the layout it was created
with, so ask the application for the changes of the fastest one:

```python
from pprint import pprint

(fastest_layout,) = [experiment.layout for experiment in best.experiments.values()]
pprint(manager.application.config_changes(fastest_layout))
```

For the release's own layout of ACCESS-ESM1.6, for example, they are:

```text
{'atmosphere/um_env.yaml': {'UM_ATM_NPROCX': '16',
                            'UM_ATM_NPROCY': '16',
                            'UM_NPES': '256'},
 'config.yaml': {'ncpureq': 520,
                 'submodels': [[{'ncpus': 256},
                                {'ncpus': 240},
                                {'exe': ['cice_access.exe'], 'ncpus': 12},
                                'PRESERVE']]},
 'ice/cice_in.nml': {'domain_nml': {'block_size_x': '30',
                                    'block_size_y': '300',
                                    'max_blocks': '1',
                                    'nprocs': '12',
                                    'nx_global': '360',
                                    'ny_global': '300'}},
 'ocean/input.nml': {'ocean_model_nml': {'layout': '16, 15'}}}
```

Note that these changes make the sea ice run `cice_access.exe`. A configuration that uses them therefore also has to
load a build that installs this executable. The branch of the experiment already does, through the `modules` entry
of [Creating the manager](experiments.md#creating-the-manager).

Keep in mind that the differences between the layouts are often small. If the timings change as much from one
run to the next, the ranking does not mean much. [Run-to-run variability](run-to-run-variability.md) shows how to
check this, and how to rank the layouts by their fastest or their typical run.
