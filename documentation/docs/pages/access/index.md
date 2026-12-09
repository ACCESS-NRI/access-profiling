# ACCESS models

access-profiling comes with everything needed to profile the ACCESS climate models developed at
[ACCESS-NRI](https://github.com/ACCESS-NRI), which run on NCI's Gadi supercomputer:

- a manager for each of their workflow engines: [Payu](payu.md), for ACCESS-ESM1.5, ACCESS-ESM1.6, ACCESS-OM2 and
  ACCESS-OM3, and [Cylc and Rose](cylc-rose-suites.md), for ACCESS-AM3, ACCESS-rAM3 and ACCESS-CM3;
- parsers for the [log formats](log-formats.md) of their components and of these workflow engines;
- presets for each model, together with the official release that each describes, to use as the control.

Each preset is described below. You will find the components of the model, the rules that every parallelisation layout
follows, the logs that a run writes, and the number of cores used by the release. You will also find where the model
time of a run is read from, which gives the cost per model year and the model years per day of
[Cost and model years per day](../user-guide/scaling-studies.md#cost-and-model-years-per-day). If your configuration
is on a branch, a fork or a commit that the presets do not describe, you can read it from the files of the control
with the `from_control` of its model, as [Experiments with Payu](payu.md#reading-a-configuration-from-its-control)
shows. For ACCESS-AM3, this is `am3_from_control`, as
[Cylc Rose suites](cylc-rose-suites.md#reading-a-configuration-from-its-control) shows. For the full details, see
the [Models API](../api/models.md).

None of the models limits how many cores a layout leaves idle. If you want a limit, set it in your allocation
strategy, as [Generating and running experiments](../user-guide/experiments.md#choosing-an-allocation-strategy)
shows.

## ACCESS-ESM1.6

| | |
|---|---|
| Preset | [`ESM16_PI_CONTROL`][access.profiling.models.esm16.ESM16_PI_CONTROL], the pre-industrial control |
| Control | [`ESM16_PI_CONTROL_SOURCE`][access.profiling.models.esm16.ESM16_PI_CONTROL_SOURCE], `release-piControl-2.1` of `access-esm1.6-configs` |
| Manager | `PayuManager` |
| Components | `UM7` on the N96 grid, 192 × 144; `MOM5` on the one-degree grid, 360 × 300; `CICE5` on the ocean's grid |
| Whole model | `ACCESS-ESM1.6 piControl` |
| Release cores | `UM7` 256, `MOM5` 240 and `CICE5` 12, on 5 nodes of 104 cores ([`ESM16_PI_CONTROL_CORES`][access.profiling.models.esm16.ESM16_PI_CONTROL_CORES]) |
| Model time | The years and months of `calendar: runtime:` in `config.yaml`. Its days are refused in any calendar. Payu adds them on the Gregorian calendar, and leaves out each 29 February they span where CICE5 has no leap years. With sea ice, its seconds are refused, since Payu adds them to the runs of the UM and MOM5 but not to those of CICE5 and OASIS. Without sea ice, as in `amip`, they are refused, since the UM's calendar has leap years. A control without a runtime is refused |

The three components run at the same time, each on its own cores, with one thread per rank. Every layout follows
a few rules. The UM gets an even number of processes along x. The subdomains of the UM and of MOM5 are at most
four times longer than they are wide. Each CICE5 rank holds one block spanning the whole y extent of its grid, so
CICE5 can only run on a number of cores that divides 360.

To run a layout, a few files are changed. `config.yaml` gets the number of cores of each submodel, and requests
the total number of cores of the layout as `ncpureq`. The decomposition of each component goes into its own file:
`atmosphere/um_env.yaml`, `ocean/input.nml` and `ice/cice_in.nml`. `config.yaml` also names `cice_access.exe` as the
executable of the sea ice, which is the `sea_ice_executable` of the configuration. This is the CICE5 that reads its
grid, its blocks and its number of processes from `ice/cice_in.nml` when it runs.

One thing in the releases needs a control option, whose format is described in
[Experiments with Payu](payu.md#generating-the-experiments). The `modules` of `config.yaml` name the build of the
model that Payu loads, and Payu looks for the executables in that build. No release of ACCESS-ESM1.6 up to
`access-esm1p6/2026.04.002` installs `cice_access.exe`. The releases with sea ice run `cice_access_360x300_30x300.exe`
instead, a CICE5 that has its grid and its blocks compiled in. It is the only CICE5 of the module that they load,
`access-esm1p6/2026.04.000` or `access-esm1p6/2026.04.002`. A study of one of these releases therefore has to load a
module that installs `cice_access.exe`. The prerelease builds of
[pull request 221 of ACCESS-ESM1.6](https://github.com/ACCESS-NRI/ACCESS-ESM1.6/pull/221) install it. Their modules
are `access-esm1p6/pr221-<n>`, under `/g/data/vk83/prerelease/modules`.
[Creating the manager](../user-guide/experiments.md#creating-the-manager) shows the control option that loads one.
Without it, Payu does not find `cice_access.exe`. Every run then stops before the model starts, and Payu reports
`Executable for ice model not found on path`. The `amip` configuration has no sea ice, so it needs no such module.

A control option reaches every experiment of the study. An experiment without a layout, as a
[configuration choice](../user-guide/configuration-choices.md) can ask for, keeps the layout of the control and its
executable too. The only CICE5 that the prerelease builds install is `cice_access.exe`, so such an experiment does
not run under them. A study with experiments of both kinds therefore gives the `modules` in the changes of those
that have a layout, and not as a control option. [The changes of a choice](payu.md#the-changes-of-a-choice)
describes their format, in which a list is wrapped in another list.

| Log | Parser | Component | Read from |
|---|---|---|---|
| `UM` | `UMProfilingParser` | `UM7` | The UM's standard output, `atmosphere/<UM_STDOUT_FILE>0` |
| `UM_Total_Walltime` | `UMTotalRuntimeParser` | `UM7` | The same file |
| `MOM5` | `FMSProfilingParser(has_hits=False)` | `MOM5` | The model's standard output, `<model>.out` |
| `CICE5` | `CICE5ProfilingParser` | `CICE5` | `ice/ice_diag.d` |
| `payu` | `PayuJSONProfilingParser` | | Payu's job file of each run |

There are other released configurations of ACCESS-ESM1.6, such as historical, esm-piControl and the scenario
runs. They have the same grids, the same components and the same numbers of cores as the pre-industrial control,
so you can profile them without writing any code. Only two things change: the name, so that the experiments of
different configurations have different names, and the control. The package has a control source for eighteen
released configurations, at their latest release:

| Configuration | Control | Release |
|---|---|---|
| `piControl` | `ESM16_PI_CONTROL_SOURCE` | `release-piControl-2.1` |
| `historical` | `ESM16_HISTORICAL_SOURCE` | `release-historical-1.3` |
| `amip` | `ESM16_AMIP_SOURCE` | `release-amip-1.0` |
| `esm-piControl` | `ESM16_ESM_PICONTROL_SOURCE` | `release-esm-piControl-2.1` |
| `esm-historical` | `ESM16_ESM_HISTORICAL_SOURCE` | `release-esm-historical-1.3` |
| `1pctCO2` | `ESM16_1PCTCO2_SOURCE` | `release-1pctCO2-1.0` |
| `1pctCO2-bgc` | `ESM16_1PCTCO2_BGC_SOURCE` | `release-1pctCO2-bgc-1.0` |
| `1pctCO2-rad` | `ESM16_1PCTCO2_RAD_SOURCE` | `release-1pctCO2-rad-1.0` |
| `abrupt-0p5xCO2` | `ESM16_ABRUPT_0P5XCO2_SOURCE` | `release-abrupt-0p5xCO2-2.0` |
| `abrupt-2xCO2` | `ESM16_ABRUPT_2XCO2_SOURCE` | `release-abrupt-2xCO2-2.0` |
| `abrupt-4xCO2` | `ESM16_ABRUPT_4XCO2_SOURCE` | `release-abrupt-4xCO2-1.0` |
| `esm-flat10` | `ESM16_ESM_FLAT10_SOURCE` | `release-esm-flat10-1.0` |
| `esm-flat10-cdr` | `ESM16_ESM_FLAT10_CDR_SOURCE` | `release-esm-flat10-cdr-1.0` |
| `esm-flat10-zec` | `ESM16_ESM_FLAT10_ZEC_SOURCE` | `release-esm-flat10-zec-1.0` |
| `scen7-h` | `ESM16_SCEN7_H_SOURCE` | `release-scen7-h-1.0` |
| `scen7-vl` | `ESM16_SCEN7_VL_SOURCE` | `release-scen7-vl-1.0` |
| `esm-scen7-h` | `ESM16_ESM_SCEN7_H_SOURCE` | `release-esm-scen7-h-1.0` |
| `esm-scen7-vl` | `ESM16_ESM_SCEN7_VL_SOURCE` | `release-esm-scen7-vl-1.0` |

To profile one of them, use the preset under its name, together with its control:

```python
from dataclasses import replace

from access.profiling.models.esm16 import ESM16_HISTORICAL_SOURCE, ESM16_PI_CONTROL

historical = replace(ESM16_PI_CONTROL, name="historical")
```

The manager is then created with `historical` as its application and `ESM16_HISTORICAL_SOURCE` as its control.

The AMIP configuration runs the atmosphere on its own, without an ocean, a sea ice or a coupler. It is the preset
[`ESM16_AMIP`][access.profiling.models.esm16.ESM16_AMIP], and `release-amip-1.0` runs it on 208 cores.

## ACCESS-ESM1.5

| | |
|---|---|
| Presets | [`ESM15_PREINDUSTRIAL`][access.profiling.models.esm15.ESM15_PREINDUSTRIAL], the pre-industrial configuration, and [`ESM15_HISTORICAL`][access.profiling.models.esm15.ESM15_HISTORICAL], the historical one, both with concentration-driven greenhouse gases |
| Controls | [`ESM15_PREINDUSTRIAL_SOURCE`][access.profiling.models.esm15.ESM15_PREINDUSTRIAL_SOURCE] and [`ESM15_HISTORICAL_SOURCE`][access.profiling.models.esm15.ESM15_HISTORICAL_SOURCE], `release-preindustrial+concentrations-2.0` and `release-historical+concentrations-2.0` of `access-esm1.5-configs` |
| Manager | `PayuManager` |
| Components | `UM7` on the N96 grid, 192 × 144; `MOM5` on the one-degree grid, 360 × 300; `CICE4` on 12 ranks |
| Whole model | `ACCESS-ESM1.5 preindustrial+concentrations` |
| Release cores | `UM7` 240, `MOM5` 180 and `CICE4` 12, on 9 nodes of 48 cores ([`ESM15_PREINDUSTRIAL_CORES`][access.profiling.models.esm15.ESM15_PREINDUSTRIAL_CORES]) |
| Model time | The years, months and seconds of `calendar: runtime:` in `config.yaml`. Where that is missing or empty, `runtime` in the `coupling` group of `ice/input_ice.nml`, in seconds. Seconds are counted in the calendar of its `caltype`, and refused where it is 1, the Gregorian calendar. Days are refused in any calendar, since Payu adds them on the Gregorian calendar and leaves out each 29 February they span where `caltype` is 0 |

The UM and MOM5 run as in ACCESS-ESM1.6, and their layouts follow the same rules. The difference is CICE4. Its grid,
its blocks and its number of ranks are compiled into its executable, `cice_access_360x300_12x1_12p.exe`. Every
layout therefore gives it 12 ranks ([`ESM15_CICE4_RANKS`][access.profiling.models.esm15.ESM15_CICE4_RANKS]), and
nothing is written for it. Note that an allocation strategy that does not allow the sea ice 12 cores finds no
layout. Payu calls the model `access`, and this is the `model_type` of the configuration.

To run a layout, a few files are changed. `config.yaml` gets the number of cores of each submodel, and requests
the total number of cores of the layout as `ncpureq`. The decompositions of the UM and of MOM5 go into
`atmosphere/um_env.yaml` and `ocean/input.nml`.

| Log | Parser | Component | Read from |
|---|---|---|---|
| `UM` | `UMProfilingParser` | `UM7` | The UM's standard output, `atmosphere/<UM_STDOUT_FILE>0` |
| `UM_Total_Walltime` | `UMTotalRuntimeParser` | `UM7` | The same file |
| `MOM5` | `FMSProfilingParser(has_hits=False)` | `MOM5` | The model's standard output, `access.out` |
| `CICE4` | `CICE5ProfilingParser` | `CICE4` | `ice/ice_diag.d`, which CICE4 writes in CICE5's format |
| `payu` | `PayuJSONProfilingParser` | | Payu's job file of each run |

## ACCESS-OM2

| | |
|---|---|
| Presets | [`OM2_1DEG`][access.profiling.models.om2.OM2_1DEG], [`OM2_025DEG`][access.profiling.models.om2.OM2_025DEG] and [`OM2_01DEG`][access.profiling.models.om2.OM2_01DEG], one per resolution |
| Controls | One per released configuration, at its latest release: [`OM2_1DEG_JRA55_RYF_SOURCE`][access.profiling.models.om2.OM2_1DEG_JRA55_RYF_SOURCE] and the others in the table below |
| Manager | `PayuManager` |
| Components | `YATM`, the data atmosphere, on one core; `MOM5` on the grid of the resolution, 360 × 300, 1440 × 1080 or 3600 × 2700; `CICE5` on the same grid |
| Whole model | `ACCESS-OM2 1deg`, `ACCESS-OM2 025deg` and `ACCESS-OM2 01deg` |
| Release cores | `MOM5` 216 and `CICE5` 24 at one degree ([`OM2_1DEG_CORES`][access.profiling.models.om2.OM2_1DEG_CORES]), 1456 and 361 at a quarter ([`OM2_025DEG_CORES`][access.profiling.models.om2.OM2_025DEG_CORES]), 4358 and 722 at a tenth ([`OM2_01DEG_CORES`][access.profiling.models.om2.OM2_01DEG_CORES]), and `YATM` 1 in each |
| Model time | `restart_period` in the `date_manager_nml` group of `accessom2.nml`: years, months and seconds. Seconds are refused, since the calendar is that of the forcing, which no file states. Change the length of a run there, not with `calendar: runtime:` in `config.yaml`. Payu writes that into a group of `ocean/input.nml` where the MOM5 of ACCESS-OM2 does not declare it. By its sources, MOM5 should then stop when it reads the namelist |

YATM is serial, so every layout gives it one core. The subdomains of MOM5 are at most four times longer than they
are wide, as in ACCESS-ESM1.6. CICE5 keeps the block size that its control fixes. At one degree, the blocks are
distributed cartesian in one row. The search then chooses how the 24 columns of blocks are shared out, so the number
of CICE5 ranks divides 24. At a quarter of a degree the blocks are distributed roundrobin, and at a tenth of a degree
sectrobin. These two distributions form no process grid, so the search only chooses the number of CICE5 ranks. A
rank without a block aborts the run, so the search gives CICE5 no more ranks than there are blocks: 1920 at a quarter
of a degree and 8100 at a tenth.

To run a layout, a few files are changed. `config.yaml` gets the number of cores of each submodel, and requests
the total number of cores of the layout as `ncpureq`. The process grid of MOM5 goes into `ocean/input.nml`, and the
number of ranks of CICE5, its grid and its blocks per rank into `ice/cice_in.nml`.

Two things in the releases need control options, which are described in
[Experiments with Payu](payu.md#generating-the-experiments). First, MOM5 runs a layout with a mask in the releases.
A mask table, which is one of the inputs of the ocean, removes the ranks that only hold land. The number of cores of
the release is therefore the product of the process grid, less the ranks that the table removes. A generated layout
runs without a mask, so the table has to be removed. Second, the sea ice has to run `cice_auscom.exe`. This is the
CICE5 of `access-om2/2026.08.002` and later, which reads its grid when it runs. The `+wombatlite` releases already
run it. The `-4.1` and `_bgc` releases run executables that are compiled for their layout instead, so a study of
one of them has to load that module.

| Log | Parser | Component | Read from |
|---|---|---|---|
| `MOM5` | `FMSProfilingParser(has_hits=False)` | `MOM5` | The model's standard output, `access-om2.out` |
| `CICE5` | `CICE5ProfilingParser` | `CICE5` | `ice/ice_diag.d` |
| `payu` | `PayuJSONProfilingParser` | | Payu's job file of each run |

YATM writes no timers that this package reads.

The forcing and the biogeochemistry of a release change its number of cores, but not how it is parallelised. Each
release is therefore profiled with the preset of its resolution and with its own control. If several releases share
a working directory, give the preset the name of the release. The package has a control source for each released
configuration, at its latest release:

| Configuration | Control | Release |
|---|---|---|
| `1deg_jra55_ryf` | `OM2_1DEG_JRA55_RYF_SOURCE` | `release-1deg_jra55_ryf-4.1` |
| `1deg_jra55_ryf_bgc` | `OM2_1DEG_JRA55_RYF_BGC_SOURCE` | `release-1deg_jra55_ryf_bgc-3.0` |
| `1deg_jra55_ryf+wombatlite` | `OM2_1DEG_JRA55_RYF_WOMBATLITE_SOURCE` | `release-1deg_jra55_ryf+wombatlite-3.0` |
| `1deg_jra55_iaf` | `OM2_1DEG_JRA55_IAF_SOURCE` | `release-1deg_jra55_iaf-4.1` |
| `1deg_jra55_iaf_bgc` | `OM2_1DEG_JRA55_IAF_BGC_SOURCE` | `release-1deg_jra55_iaf_bgc-3.0` |
| `1deg_jra55_iaf+wombatlite` | `OM2_1DEG_JRA55_IAF_WOMBATLITE_SOURCE` | `release-1deg_jra55_iaf+wombatlite-3.0` |
| `025deg_jra55_ryf` | `OM2_025DEG_JRA55_RYF_SOURCE` | `release-025deg_jra55_ryf-4.1` |
| `025deg_jra55_ryf_bgc` | `OM2_025DEG_JRA55_RYF_BGC_SOURCE` | `release-025deg_jra55_ryf_bgc-3.0` |
| `025deg_jra55_ryf+wombatlite` | `OM2_025DEG_JRA55_RYF_WOMBATLITE_SOURCE` | `release-025deg_jra55_ryf+wombatlite-3.0` |
| `025deg_jra55_iaf` | `OM2_025DEG_JRA55_IAF_SOURCE` | `release-025deg_jra55_iaf-4.1` |
| `025deg_jra55_iaf_bgc` | `OM2_025DEG_JRA55_IAF_BGC_SOURCE` | `release-025deg_jra55_iaf_bgc-3.0` |
| `025deg_jra55_iaf+wombatlite` | `OM2_025DEG_JRA55_IAF_WOMBATLITE_SOURCE` | `release-025deg_jra55_iaf+wombatlite-3.0` |
| `01deg_jra55_ryf` | `OM2_01DEG_JRA55_RYF_SOURCE` | `release-01deg_jra55_ryf-4.1` |
| `01deg_jra55_ryf_bgc` | `OM2_01DEG_JRA55_RYF_BGC_SOURCE` | `release-01deg_jra55_ryf_bgc-3.0` |
| `01deg_jra55_ryf+wombatlite` | `OM2_01DEG_JRA55_RYF_WOMBATLITE_SOURCE` | `release-01deg_jra55_ryf+wombatlite-3.0` |
| `01deg_jra55_iaf` | `OM2_01DEG_JRA55_IAF_SOURCE` | `release-01deg_jra55_iaf-4.1` |
| `01deg_jra55_iaf_bgc` | `OM2_01DEG_JRA55_IAF_BGC_SOURCE` | `release-01deg_jra55_iaf_bgc-3.0` |
| `01deg_jra55_iaf+wombatlite` | `OM2_01DEG_JRA55_IAF_WOMBATLITE_SOURCE` | `release-01deg_jra55_iaf+wombatlite-3.0` |

## ACCESS-OM3

| | |
|---|---|
| Presets | [`OM3_MC_25KM`][access.profiling.models.om3.OM3_MC_25KM], MOM6 and CICE6 at 25 km. Every release so far runs this configuration, but for a beta release of `MCW_100km_era_iaf`. The others are [`OM3_MC_100KM`][access.profiling.models.om3.OM3_MC_100KM] and [`OM3_MCW_100KM`][access.profiling.models.om3.OM3_MCW_100KM] at 100 km, without and with WW3, as their development branches were in November 2026; [`OM3_MC_8KM`][access.profiling.models.om3.OM3_MC_8KM] at 8 km; and the pan-Antarctic regional configuration at 4 km, [`OM3_MC_PANAN4KM`][access.profiling.models.om3.OM3_MC_PANAN4KM]. [`OM3_MC_PANAN4KM_ISF`][access.profiling.models.om3.OM3_MC_PANAN4KM_ISF] adds ice shelves to it, and its configuration has been archived |
| Controls | One per released configuration, at its latest release, one per configuration under development, at its `dev-*` branch, and one at its `archive-*` tag for the archived `MC_panan4km_jra_ryf+isf`: [`OM3_MC_25KM_JRA_RYF_SOURCE`][access.profiling.models.om3.OM3_MC_25KM_JRA_RYF_SOURCE] and the others in the table below |
| Manager | `PayuManager` |
| Components | `shared`, the range of cores `cpl`, `atm`, `ice` and `rof` take turns on, `ocn` beside it, and `wav` beside that where there are waves; all on the configuration's grid, 1440 × 1152 at 25 km |
| Whole model | `ACCESS-OM3 MC-25km`, `ACCESS-OM3 MC-100km`, and so on |
| Release cores | 275 for each of `cpl`, `atm`, `ice` and `rof`, and 2429 for `ocn`, on 26 nodes of 104 cores ([`OM3_MC_25KM_CORES`][access.profiling.models.om3.OM3_MC_25KM_CORES]). The cores of each other configuration are in a constant named after its preset, such as [`OM3_MC_100KM_CORES`][access.profiling.models.om3.OM3_MC_100KM_CORES] |
| Model time | `stop_n` and `stop_option` in the `CLOCK_attributes` of `nuopc.runconfig`. Days and shorter units are counted in its `calendar`, and refused in `GREGORIAN` |

In ACCESS-OM3, the mediator (`cpl`), the data atmosphere (`atm`), the sea ice (`ice`) and the data runoff (`rof`)
take turns on the same cores, which are called `shared`. The ocean (`ocn`) runs next to them on cores of its own,
and so do the waves (`wav`) of a configuration that has them. Every component has one thread per rank. Every layout
gives each CICE6 rank 5 to 8 blocks. The blocks are distributed as in the control of the configuration, and their
size is chosen from the number of ranks.

To run a layout, a few files are changed. `config.yaml` requests the total number of cores as `ncpus`, the
`PELAYOUT_attributes` of `nuopc.runconfig` get the cores of each component, and `ice_in` gets the grid and the
block size. MOM6 chooses its own decomposition, so there is no process grid for the ocean. Instead, every layout
sets `AUTO_MASKTABLE` in `MOM_input`, and removes the `LAYOUT`, the `IO_LAYOUT` and the `MASKTABLE` that the 25 km
release, the 8 km configuration and the pan-Antarctic ones fix there. Removing a setting that a control does not
have changes nothing. The application also turns on the ESMF profiling summary in the control of every study, as
[Creating the manager](../user-guide/experiments.md#creating-the-manager) describes.

| Log | Parser | Component | Read from |
|---|---|---|---|
| `MOM6` | `FMSProfilingParser(has_hits=True)` | `ocn` | The model's standard output, `<model>.out` |
| `CICE6` | `CICE5ProfilingParser` | `ice` | `log/ice.log` |
| `ESMF` | `ESMFSummaryProfilingParser` | | `ESMF_Profile.summary`, written only when `ESMF_RUNTIME_PROFILE` is `on` and `ESMF_RUNTIME_PROFILE_OUTPUT` is `SUMMARY` |
| `payu` | `PayuJSONProfilingParser` | | Payu's job file of each run |

The three model logs are optional, which means that a run is still parsed if one of them cannot be read. The ESMF
summary covers the whole coupled model. When you plot its regions against the cores of a component, you therefore
have to give each `Region` of it its `component`.

Every release so far is the 25 km configuration, but for a beta release of `MCW_100km_era_iaf` at 100 km. Its preset,
`OM3_MCW_100KM`, describes the development branch as it was in November 2026, and has not been checked against the
release. The other configurations are under development on `dev-*` branches, but for `MC_panan4km_jra_ryf+isf`. That one
has been archived: its development branch is gone, and an `archive-*` tag holds its last state. The package has a
control source for each of them as well:

| Configuration | Control | Release |
|---|---|---|
| `MC_25km_jra_ryf` | `OM3_MC_25KM_JRA_RYF_SOURCE` | `release-MC_25km_jra_ryf-2.0-beta` |
| `MC_25km_jra_iaf` | `OM3_MC_25KM_JRA_IAF_SOURCE` | `release-MC_25km_jra_iaf-2.0-beta` |
| `MC_25km_jra_ryf+wombatlite` | `OM3_MC_25KM_JRA_RYF_WOMBATLITE_SOURCE` | `release-MC_25km_jra_ryf+wombatlite-1.0-beta` |
| `MC_25km_jra_iaf+wombatlite` | `OM3_MC_25KM_JRA_IAF_WOMBATLITE_SOURCE` | `release-MC_25km_jra_iaf+wombatlite-1.0-beta` |
| `MC_100km_jra_ryf` | `OM3_MC_100KM_JRA_RYF_SOURCE` | `dev-MC_100km_jra_ryf` |
| `MC_100km_jra_iaf` | `OM3_MC_100KM_JRA_IAF_SOURCE` | `dev-MC_100km_jra_iaf` |
| `MC_100km_jra_ryf+wombatlite` | `OM3_MC_100KM_JRA_RYF_WOMBATLITE_SOURCE` | `dev-MC_100km_jra_ryf+wombatlite` |
| `MC_100km_jra_iaf+wombatlite` | `OM3_MC_100KM_JRA_IAF_WOMBATLITE_SOURCE` | `dev-MC_100km_jra_iaf+wombatlite` |
| `MCW_100km_era_iaf` | `OM3_MCW_100KM_ERA_IAF_SOURCE` | `release-MCW_100km_era_iaf-1.0-beta` |
| `MC_8km_jra_ryf` | `OM3_MC_8KM_JRA_RYF_SOURCE` | `dev-MC_8km_jra_ryf` |
| `MC_panan4km_jra_ryf` | `OM3_MC_PANAN4KM_JRA_RYF_SOURCE` | `dev-MC_panan4km_jra_ryf` |
| `MC_panan4km_jra_ryf+isf` | `OM3_MC_PANAN4KM_JRA_RYF_ISF_SOURCE` | `archive-MC_panan4km_jra_ryf+isf` |

You do not need to write any code for a configuration on another grid, or for one whose sea ice distributes its
blocks differently. Such a configuration is an [`OM3Configuration`][access.profiling.models.om3.OM3Configuration]
with a `CICEPartitioning` of its own, like the presets. Other arrangements need a subclass of `OM3Configuration`.
This is the case for a process grid of MOM6 that the search chooses and writes into `MOM_input`, or for a data sea
ice. The subclass returns the components that it wants from `shared` and `concurrent`. It builds them from the
[`CICEComponent`][access.profiling.models.components.CICEComponent] and the
[`PlainComponent`][access.profiling.payu_configuration.PlainComponent] of the package. The search starts each
component that shares the range of cores at the first core of the range. A layout built by hand can start one at an
offset, which is written into `nuopc.runconfig`. The key of the layout adds the offset to that component's part, such
as `ice_24@24`, so the study tells such a layout from the one without it. The base class still writes the
`PELAYOUT_attributes` and reads them back.

## ACCESS-AM3, ACCESS-rAM3 and ACCESS-CM3

| | ACCESS-AM3 | ACCESS-rAM3 | ACCESS-CM3 |
|---|---|---|---|
| Presets | [`AM3_N96E`][access.profiling.models.um_suites.AM3_N96E] and [`AM3_N512E`][access.profiling.models.um_suites.AM3_N512E] | [`RAM3`][access.profiling.models.um_suites.RAM3] | [`CM3_O25KM`][access.profiling.models.um_suites.CM3_O25KM] |
| Controls | [`AM3_N96E_SOURCE`][access.profiling.models.um_suites.AM3_N96E_SOURCE] and [`AM3_N512E_SOURCE`][access.profiling.models.um_suites.AM3_N512E_SOURCE], `release-n96e-3.0` and `release-n512e-1.0` of the ACCESS-AM3 configurations | None: the suite is checked out by hand | [`CM3_O25KM_SOURCE`][access.profiling.models.um_suites.CM3_O25KM_SOURCE], the `cm3_O25km` branch of the ACCESS-CM3 configurations, as there is no release yet |
| Manager | `CylcRoseManager` | `CylcRoseManager` | `CylcRoseManager` |
| Components | `UM` on the N96 grid, 192 × 144, or the N512 grid, 1024 × 768 | `UM rs01` and `UM rs02`, the two nests, each on a grid of 450 × 450 | `UM`, `MOM6` and `CICE6` |
| Whole model | `ACCESS-AM3 n96e` and `ACCESS-AM3 n512e` | `ACCESS-rAM3 ram3` | `ACCESS-CM3 O25km` |
| Layout variables | `MAIN_ATM_PROCX` and `MAIN_ATM_PROCY` | `rg01_rs01_m01_nproc` and `rg01_rs02_m01_nproc`, each as `x,y` | `ATM_NPROCX` and `ATM_NPROCY`; `OCN_NPROC` and `ICE_NPROC`, the ranks of MOM6 and CICE6 |
| Threads and I/O server | `MAIN_OMPTHR_ATM` and `MAIN_IOS_NPROC` | None | `FLUME_IOS_NPROC`; one thread per rank |
| Walltime variable | `MAIN_CLOCK` | None: the walltime is in `site/nci-gadi/suite-adds.rc` | None |
| Model time | `EXPT_RESUB`, the length of a cycle. Days and shorter units are counted in the calendar of `EXPT_CALENDAR`, and refused in `'gregorian'` | None | None |
| Layout rules | An even number of processes along x, and subdomains at most four times longer than they are wide | The same, for each nest | None: the layouts are read but not searched for |
| Cores | The UM's, plus the I/O server's, times the threads | The larger nest's: each nest is a job of its own | The UM's, plus the I/O server's, MOM6's and CICE6's |

For the three models, the UM timers of each task are read with the same two parsers, and give the logs
`<task>_cycle<cycle>_UM_regions` and `<task>_cycle<cycle>_UM_total`. The logs that the ocean and the sea ice of
ACCESS-CM3 write are not read. The grid of the UM of ACCESS-CM3 is not stated in its preset, so its layouts cannot
be searched for. Only ACCESS-AM3 states its walltime in a variable, so the walltime of the other two is a change
of the study's own. Only ACCESS-AM3 names the variable that states the length of a cycle, so the other two have no
cost per model year and no model years per day. See [Cylc Rose suites](cylc-rose-suites.md) to learn how to generate
and analyse their experiments.
