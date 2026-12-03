# MeasurementSet formats

MSv2 stores use casacore tables, usually in a directory ending in `.ms`.
XRADIO MSv4 stores use schema 4.0.1 in a local Zarr v3 processing set ending
in `.ps.zarr`.

## Python format support

| Public Python parameter | Operation | MSv2 | MSv4 | End-to-end tests |
| --- | --- | --- | --- | --- |
| `tools.simulator.open(ms=…, outformat=…)` | Create a simulated observation at `close()` | Default or `outformat="msv2"` | `outformat="msv4"` with [simulation limits](#simulate-an-observation), including single-antenna SDGrid | [CASA and XRADIO simulation checks][simulator-tests] and [SDGrid creation][simulator-tp-tests] |
| `tools.simulator.openfromms(ms=…)` | Append scans, predict or add thermal noise to an existing observation at `close()` | Yes | [Append](#append-to-an-existing-observation), [component prediction](#predict-into-an-existing-observation) and [thermal noise](#add-thermal-noise-to-an-existing-observation) | [Append][simulator-append-tests], [prediction][simulator-reopen-tests] and [thermal noise][simulator-thermal-tests] |
| `tasks.simobserve(project=…, outformat=…)` | Create or continue a simulated observation in the project | Default or `outformat="msv2"` | `outformat="msv4"` for [interferometric and single-dish projects](#simulate-a-project), including interferometric Tsys and graphics, and fresh single-dish Tsys noise with graphics disabled | [Creation][simobserve-tests], [noise, graphics and total power][simobserve-graphics-tests], and [continuation][simobserve-thermal-tests] |
| `tasks.simalma(project=…, outformat=…)` | Create simulated ALMA observations | Default or `outformat="msv2"` | [Interferometric arrays](#simulate-and-image-one-alma-array) with `image=False`, with optional total-power dishes and atmospheric noise. Multiple outputs require `graphics="none"` | [Single- and multiple-array simulation][simalma-format-tests] |
| `tasks.simanalyze(vis=…)` | Read stored observations for imaging | Yes | [One interferometric input](#simulate-and-image-one-alma-array), named or discovered, with one fixed field and window, `image=True`, `analyze=False` and `graphics="none"` | [Single-array simulation and imaging][simalma-format-tests] |
| `tasks.importvla(vis=…, outformat=…)` | Create a MeasurementSet from a VLA archive | Default or `outformat="msv2"` | `outformat="msv4"` with [archive limits](#import-vla-archives) | [CASA and XRADIO archive checks][importvla-tests] |
| `tasks.importasdm(asdm=…, vis=…, outformat=…)` | Eager import of a fixed-field ALMA ASDM or VLA SDM scan | Default or `outformat="msv2"` | `outformat="msv4"` with [ASDM profile limits](#import-alma-asdm-and-vla-sdm) | [CASA and XRADIO ASDM checks][importasdm-tests] |
| `tasks.msconvert(vis=…)` | Read an existing MeasurementSet | Yes | Yes | [All four input/output pairings][format-tests] |
| `tasks.msconvert(outputvis=…, outformat=…)` | Create a new MeasurementSet | `outformat="msv2"` | `outformat="msv4"` | [All four input/output pairings][format-tests] |
| `tasks.rerefant(vis=…)` | Read antenna metadata for re-referencing a calibration table | Yes | Yes | [Read and verify the output calibration table][rerefant-tests] |
| `tasks.smoothcal(vis=…)` | Read field metadata for smoothing a calibration table | Yes | Yes | [Verify field-specific smoothing on both stores][smoothcal-tests] |
| `tasks.gaincal(vis=…)` | Read visibilities for a time-binned per-receptor G gain solve | Yes | [Point-source mode below](#solve-time-binned-gains) | [Verify gains for both stores][gaincal-tests] |
| `tasks.bandpass(vis=…)` | Solve per-channel B gains in time bins | Yes | [Point-source B solve](#solve-time-binned-bandpass) | [Verify per-channel gains and format limits][bandpass-tests] |
| `tasks.fluxscale(vis=…)` | Bind reference and transfer fields for scaling calibration gains | Yes | [Fixed fields bound to the calibration table](#transfer-a-flux-density-scale) | [Verify flux densities, increments, and format limits][fluxscale-tests] |
| `tasks.gencal(vis=…)` | Read metadata for explicit calibration prescriptions | Yes | `amp`, `ph`, `sbd`, `mbd`, `opac`, [manual antenna offsets](#prescribe-calibration-values) | [Create and accumulate priors on both stores][gencal-tests] |
| `tasks.listcal(vis=…)` | Read metadata for a CASA calibration listing | Yes | Fixed fields, terminal and file output | [Verify file output on both stores][listcal-tests] |
| `tasks.polfromgain(vis=…)` | Read observation geometry and receptor angles for gain polarization estimation | Yes | [Fixed fields and stored receptor angles](#estimate-fractional-polarization-from-gains) | [Verify Stokes estimates, normalized tables, and format limits][polfromgain-tests] |
| `tasks.applycal(vis=…)` | Apply calibration tables to visibilities, flags, and weights | Yes | [`calflag` / `calonly` / `flagonly` / `trial` with `flagbackup=False`](#apply-calibration-tables) | [Apply, strict/trial modes, and format limits][applycal-tests] |
| `tasks.clearcal(vis=…)` | Initialize or reset `corrected` and `model` visibility data groups | Yes | [`corrected` and optional `model` data-group reset](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.delmod(vis=…)` | Delete stored scratch model data | Yes | [`scr=True` whole-store `model` group removal with `otf=False`](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.uvsub(vis=…)` | Subtract or restore the `model` group in `corrected` visibilities | Yes | Yes | [Calibration update format parity][cal-update-tests] |
| `tasks.initweights(vis=…)` | Initialize per-channel visibility weights | Yes | [`wtmode="ones"`, `"nyq"`, or `"weight"` (`dowtsp=True`)](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.statwt(vis=…)` | Estimate statistical weights and propagate low-weight flags | Yes | [Block/sliding variance reweighting with `flagbackup=False` or `preview=True`](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.setjy(vis=…)` | Predict calibrator flux-density visibility models into `model` | Yes | [`usescratch=True` manual, catalog, and Solar2010 models](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.ft(vis=…)` | Predict component-list visibility models into `model` | Yes | [`usescratch=True` with `complist`](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.uvmodelfit(vis=…)` | Fit a single sky component to selected visibilities | Yes | [Point, Gaussian, or disk fit for one fixed field](#fit-models-and-solve-autocorrelation-gains) | [Calibration update format parity][cal-update-tests] |
| `tasks.accor(vis=…)` | Solve sampler normalization gains from autocorrelations | Yes | [Time-interval `Accor Jones` solve with `field`/`scan`/`spw`](#fit-models-and-solve-autocorrelation-gains) | [Calibration update format parity][cal-update-tests] |
| `tasks.flagdata(vis=…, mode=…, action=…)` | Summarize or apply flags (`summary`, `manual`, `clip`, `quack`, `shadow`, `elevation`, `tfcrop`, `rflag`, `extend`, `antint`, `list`) | Yes | [Observation-boundary flagging](#summarize-flags) with automatic [flag backups](#save-and-restore-flag-versions), explicit `outfile` for `savepars`, and full MSv4 selection | [Verify all modes, list mode, and preservation][flagdata-format-tests] |
| `tasks.flagmanager(vis=…)` | List, save, restore, rename, and delete named flag snapshots | `.flagversions` backups | [Boolean flag snapshots](#save-and-restore-flag-versions) stored as XRADIO data groups | [Verify flag versions and preservation][flagmanager-format-tests] |
| `tasks.split(vis=…, outputvis=…, outformat=…)` | Select, average, and write a new MeasurementSet | Default or `outformat="msv2"` | [Input and/or `outformat="msv4"`](#split-transform-and-concatenate-observations) across all four format pairings | [All four split pairings][transform-format-tests] |
| `tasks.hanningsmooth(vis=…, outputvis=…, outformat=…)` | Smooth selected spectra, optionally restricted to `smooth_spw` | Default or `outformat="msv2"` | Input and output through the streaming transform boundary | [CASA comparison for all four Hanning pairings][hanning-format-tests] |
| `tasks.mstransform(vis=…, outputvis=…, outformat=…)` | Select, average, Hanning-smooth, regrid spectra, or subtract continuum into a new MeasurementSet | Default or `outformat="msv2"` | [Input and/or `outformat="msv4"`](#split-transform-and-concatenate-observations) across all four format pairings, including fixed-field spectral regridding | [All four mstransform pairings][transform-format-tests] |
| `tasks.concat(vis=…, concatvis=…, outformat=…)` | Concatenate multiple MeasurementSets into a new or existing store | Default / MSv2 target | [Input and/or `outformat="msv4"`](#split-transform-and-concatenate-observations) across all four format pairings | [All four concat pairings][transform-format-tests] |
| `tasks.listobs(vis=…)` | Return a CASA summary record and optionally write a text listing | Yes | [Selected metadata and listing](#summarize-an-observation) with field, scan, time and window selection | [CASA pairing and XRADIO check][listobs-tests] |
| `tasks.msexplore(vis=…)` | Summarize, export UV coverage, or plot MS data/metadata | Yes | [Summary, UV coverage, and MSv4 scatter/averaged plotting](#summarize-an-observation) (`preset="none"`, averaging, `color_by`, `iteraxis`, JSON/TXT/image export) | [MSv4 summary & plotting checks][msexplore-tests] and [MS format matrix][format-matrix-tests] |
| `tasks.plotms(vis=…)` | Plot MS visibilities/metadata or export antenna declination | Yes | [Scatter/averaged MSv4 plotting](#export-antenna-declination) and J2000 `ant-dec` pointing (TXT/PNG/SVG/PDF) | [Plotms MSv4 checks][plotms-format-tests] and [MS format matrix][format-matrix-tests] |
| `tasks.plotbandpass(vis=…)` | Overlay bandpass calibration tables with MS spectral/field/correlation metadata | Yes | Yes (`showatm=True` / `showtsky=True` refuse MSv4 at `vis`) | [MS format matrix][format-matrix-tests] |
| `tasks.tclean(vis=…)` | Interferometric visibility imaging | Yes | Yes (native observation boundary imaging across MSv4) | [MS format matrix][format-matrix-tests] |
| `tasks.tsdimaging(infiles=…)` | Single-dish total-power imaging | Yes | Yes (native observation boundary imaging across MSv4) | [MS format matrix][format-matrix-tests] |
| `tasks.calibrate(vis=…)` | Unified calibration workflow (`mode=…`) | Yes | Supported solve/apply modes (`export_corrected_data` refuses MSv4 at `vis`; use `tasks.split(datacolumn="corrected")`) | [MS format matrix][format-matrix-tests] |
| `tasks.blcal(vis=…)`, `tasks.fringefit(vis=…)`, `tasks.pccor(vis=…)`, `tasks.appendantab(vis=…, outvis=…)`, `tasks.getjyperkalma(vis=…)`, `tasks.plotweather(vis=…)`, `tasks.wvrgcal(vis=…)`, `tasks.polcal(vis=…)` | Specialized MSv2 calibration and weather tasks | Yes | No (typed MSv4 parameter refusal at `vis`) | [MS format matrix][format-matrix-tests] |
| `tasks.sdcal(infile=…)`, `tasks.sdgaincal(infile=…)`, `tasks.sdsmooth(infile=…)`, `tasks.sdbaseline(infile=…)`, `tasks.sdfit(infile=…)`, `tasks.sdatmcor(infile=…)` | Single-dish calibration and baseline tasks | Yes | No (typed MSv4 parameter refusal at `infile`) | [MS format matrix][format-matrix-tests] |
| `tools.ms.open(thems=…)` | Read-only summary, metadata, selection, and `getdata` | Yes | [Read-only summary](#summarize-an-observation), [metadata catalogue](#read-the-stored-catalogue), and MSv4 `nrow`/`select*`/`msselect`/`getdata`/`reset`/`msseltoindex` (writes/`ifraxis`/`average`/`taql` raise `NotImplementedError`) | [MS tool summary checks][ms-tool-summary-tests] and [MS format matrix][format-matrix-tests] |
| `tools.msmetadata.open(msfile=…)` | Read antenna, field, source, observation, scan, intent, and spectral-window metadata | Yes | [Catalogue, source, direction, baseline, scan/SPW/intent, and acquired-time queries](#read-the-stored-catalogue) (`STATE` / native subtable-row / `arrayid>=0` queries raise `NotImplementedError`) | [MS metadata format checks][msmetadata-format-tests] and [MS format matrix][format-matrix-tests] |
| `tools.agentflagger.open(msname=…)` | Low-level flagging tool | Yes | No (`NotImplementedError`; use `tasks.flagdata`) | [MS format matrix][format-matrix-tests] |
| `tools.calibrater.open(filename=…)` | Low-level calibration tool | Yes | No (`NotImplementedError`; use calibration tasks) | [MS format matrix][format-matrix-tests] |
| `tools.imager.open(thems=…)` | Low-level imaging tool | Yes | No (`NotImplementedError`; use `tasks.tclean` / `tasks.tsdimaging`) | [MS format matrix][format-matrix-tests] |
| `tools.singledishms.open(ms_name=…)` | Low-level single-dish tool | Yes | No (`NotImplementedError`) | [MS format matrix][format-matrix-tests] |
| `tools.wvr.gcal(vis=…)` | Low-level WVR tool | Yes | No (`NotImplementedError`) | [MS format matrix][format-matrix-tests] |

[simulator-tests]: https://github.com/bglenden/casa-rs/blob/main/tools/simulation/sm_creation_oracle.py
[simulator-tp-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_tools_simulator.py
[simulator-append-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_tools_simulator.py
[simalma-format-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_simanalyze_upstream.py
[simulator-thermal-tests]: https://github.com/bglenden/casa-rs/blob/main/tools/simulation/sm_thermal_formats_oracle.py
[simobserve-thermal-tests]: https://github.com/bglenden/casa-rs/blob/main/tools/simulation/simobserve_corruption_oracle.py
[simulator-reopen-tests]: https://github.com/bglenden/casa-rs/blob/main/tools/simulation/sm_reopen_formats_oracle.py
[simobserve-tests]: https://github.com/bglenden/casa-rs/blob/main/tools/simulation/simobserve_format_oracle.py
[simobserve-graphics-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_simobserve_graphics.py
[importvla-tests]: https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/importvla_oracle.py
[importasdm-tests]: https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/importasdm_oracle.py
[format-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_msconvert_formats.py
[rerefant-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_rerefant_formats.py
[smoothcal-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_smoothcal_formats.py
[gaincal-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_gaincal_formats.py
[bandpass-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_bandpass_formats.py
[fluxscale-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_fluxscale_formats.py
[gencal-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_gencal_formats.py
[listcal-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_listcal_formats.py
[polfromgain-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_polfromgain_formats.py
[applycal-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_applycal_formats.py
[cal-update-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_calibration_updates_formats.py
[flagdata-format-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_flagdata_formats.py
[flagmanager-format-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_msv4_flag_versions.py
[hanning-format-tests]: https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/hanningsmooth_task_oracle.py
[transform-format-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_transform_formats.py
[listobs-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_listobs.py
[msexplore-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_msexplore_formats.py
[plotms-format-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_plotms_formats.py
[ms-tool-summary-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_tools_ms_msv4_summary.py
[msmetadata-format-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_tools_msmetadata_formats.py
[format-matrix-tests]: https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_ms_format_matrix.py

## Summarize flags

Use `tasks.flagdata(vis="target.ps.zarr", mode="summary")` to count stored flags and acquired samples in an MSv4
processing set, or run mutating/calculating modes (`manual`, `clip`, `quack`, `shadow`, `elevation`, `tfcrop`, `rflag`, `extend`, `antint`, and `list`) directly against MSv4.
A mutating MSv4 apply creates one snapshot by default, including a list of
several agents. To skip it, use `flagbackup=False`. Summary and calculate
calls leave versions untouched. `savepars=True` requires an explicit
`outfile` path on MSv4.

Combine standard MS selection parameters (`field`, `scan`, `spw` including channel ranges such as `spw="0:8~15"`, `antenna`, `timerange`, `uvrange`, `observation`, `intent`, and `correlation`); `msselect`/TaQL expressions remain MSv2-only and fail at `msselect`. For `summary`, the report uses the stored antenna and field names, numeric scan names, and the processing set's window IDs, with `array="-1"` because MSv4 omits native `ARRAY_ID`. Channel breakdowns follow the frequency order stored in the input, and rows with all nonfinite weights are treated as grid padding and omitted.

## Save and restore flag versions

Save the current MSv4 boolean flags with
`tasks.flagmanager(vis="target.ps.zarr", mode="save", versionname="before_clip")`.
Each partition stores an independent flag array under the `flagversion_before_clip`
data group, sharing the active group's visibilities, weights, UVW, and field
and source metadata. `mode="list"` reports complete versions across all
partitions. `mode="restore"` applies a saved mask to the active flags with
`merge="replace"`, `"or"`, or `"and"`. Restore requires the saved and active
flag layouts to match. If writing is interrupted, rerun the restore with the
same version and merge mode to complete the update.

`flagdata` uses the same version storage and the next available
`flagdata_N` name. It validates the MSv4 selection and the flag targets
before saving, then holds the write intent through the update. An agent
whose selected data group has separate flags outside the active
`flagmanager` target raises a `flagbackup` error before mutating any flags.
An active group that aliases a saved flag array cannot be updated, even
with backups disabled. The MSv2 route retains CASA's earlier backup timing
for failed selections.

## Summarize an observation

Use `tasks.listobs` for the CASA summary record and its text listing.

```python
from casars import tasks

summary = tasks.listobs(
    "target.ms", field="J1617-7717", scan="1", spw="1", listfile="target.txt"
)
print(summary["numrecords"])
```

An empty `listfile` sends the listing to the task log. With `verbose=False`
the text omits the per-scan table and the record still contains scan metadata.
With `listunfl=True` the MSv2 listing includes effective unflagged row counts.
`overwrite=True` permits replacing an existing listing. Set `selectdata=False`
to include the entire observation. Combine selection terms in scalar CASA
expressions such as `scan="1,3"`. An active nonempty `feed` selector or a
nonempty selector list raises an error. The native reader controls its memory
budget independently of the accepted CASA `cachesize` argument.

On MSv4, `listobs` uses the field, scan, time and window selection described
below. The scan record reports `StateId=-1` and the listing uses
`ArrayID=-1` because MSv4 lacks those MSv2 identifiers. Use the `SpwIds`
from the same store's summary when constructing a window selection.
MSv4 unflagged row counts and CASA's other selectors are currently
unavailable in `listobs`.

Use `tasks.msexplore(vis="target.ps.zarr", preset="none", format="json")`
for a structured summary of an MSv4 processing set. The profile reads the
`base` data group and requires decimal scan names that identify distinct
scan numbers, a release date, fixed J2000 fields, and the stored integration
interval. Occupied integrations must have finite timestamps. A named source
referenced by a base-group acquisition needs a stored source direction.
The catalogue must fit the CASA-style summary. When an effective
integration time is absent, the summary uses the stored interval for the
mean exposure.

The row and scan counts use the XRADIO convention that a cell full of
nonfinite weights is padding. A fully flagged acquisition with any finite
weight, including zero, still counts. MSv4 has no native `ARRAY_ID` or
`STATE_ID`. Its scan summaries use `array_id=-1`, an empty `state_ids`
list, and the contributing partitions' scan intents. The displayed field,
source, window, and data-description IDs belong to the base-group summary's
namespace.
The observation-level time range remains unset when the store does not
declare it. Field times inferred from the acquisitions use the existing
conversion convention. MSv4 summary supports terminal output and JSON or
text files named by `output` with `preset="none"`. With `selectdata=True`,
it accepts one literal `field` name or summary-catalogue field ID, a numeric `scan` or `spw` ID,
list or inclusive range, and one strict `timerange` comparison. The filters
intersect. A disjoint combination returns an empty selected summary.

Use the `spectral_window_id` values in `spectral_windows` from an
unselected report of the same store. For MSv2, these are the native
SPECTRAL_WINDOW row numbers. MSv4 uses the report's base-catalogue window
IDs, which can differ from an original MSv2's row numbers. Selection keeps
the reported IDs and each window's full channel descriptor. MSv4 summaries
refuse channel qualifiers such as `spw="0:8~15"`.

Write the time comparison as `<YYYY/MM/DD/hh:mm:ss[.fraction]` or
`>YYYY/MM/DD/hh:mm:ss[.fraction]` in UTC. For example,
`timerange="<2014/09/20/10:37:40.800000"` selects integrations centred
before that instant. Either comparison excludes a centre at the bound.
MSv4 refuses other time expressions, including times that need a date
or tolerance from a default row.

For example, a field stored as `target_0` by XRADIO's MSv2 converter can
be selected with `field="target", scan="1"` when `target` identifies one
catalogue field. The report keeps the stored label. An alias removes only
a canonical decimal suffix such as `_0` or `_12`. If more than one field
has the alias, or the alias also matches another stored name, use an
unambiguous stored name or catalogue ID.
Field patterns, other selectors and edits require a different workflow on
MSv4.

For the CASA tool's per-field summary record, open the store in read-only
mode and use `summary()` with its default report controls.

```python
from casars import tools

ms = tools.ms()
ms.open("target.ps.zarr", nomodify=True)
try:
    report = ms.summary()
finally:
    ms.close()
```

The MSv4 `ms` tool keeps the processing set it opened. Each summary rereads the
base metadata and uses that catalogue to interpret the stored weights.
An exchanged directory requires a fresh open. Its scan records use
`StateId=-1` and report
occupied row counts and effective integration times. A scan number
shared by distinct observing sessions is unavailable in the tool's
scan-number-keyed record. For a read-only MSv4 attachment, `open`, `summary`,
`metadata`, `name`, `iswritable`, `nrow(selected=...)`, `selectinit`, `select`,
`msselect`, `selectchannel`, `selectpolarization`, `msselectedindices`,
`getdata` (reading `"base"`, `"corrected"`, and `"model"` data groups when
stored and returning empty arrays for absent optional groups like MSv2, without
`ifraxis`/`average`), `reset`, `close`, and `done` are supported, along with
standalone `msseltoindex(vis=...)`. Write operations, `selecttaql`, `split`,
`writehistory`, `selectpolarization` Stokes conversions, `getdata(ifraxis=True)`,
and `getdata(average=True)` raise `NotImplementedError`.

## Export antenna declination

```python
from casars import tasks

tasks.plotms(
    vis="pointing.ps.zarr", xaxis="time", yaxis="ant-dec",
    antenna="A0_P0&&&", yframe=["j2000"], yinterp=["nearest"],
    showgui=False, plotfile="pointing.txt", expformat="txt",
)
```

This MSv4 profile uses one UTC dataset's base group, one autocorrelation,
decimal scan names and at least four distinct J2000 beam pointing samples
for the selected antenna. Use the exact stored antenna name. The text
reports time in MJD seconds and declination in degrees, with the verbose
identifiers from that store's catalogue. It includes an acquired sample
when at least one channel/correlation is clear. For native MSv2 this
geometry plot uses the element flags even if `FLAG_ROW` is set. A conversion
that folds that row flag into every MSv4 element flag makes the sample
invisible in the export.

## Export UV coverage

```python
tasks.msexplore(
    vis="target.ps.zarr", preset="uv_coverage",
    avgchannel=10000, avgtime=1e9, avgscan=False, avgspw=False,
    color_by="field", plot_output="uv-coverage.txt", plot_format="txt",
)
```

This profile uses the unselected base group and reports U and V in metres.
Choose a channel bin that covers the widest used spectral window and a
positive time averaging interval. Each average uses one field, scan,
observing session, spectral window and ordered baseline. The first
occupied acquisition anchors the time bins even when flagged. Each
acquisition with an unflagged channel–correlation pair contributes once.
Native MSv2 also applies the stored row flag to the entire acquisition.
The summary still counts fully flagged acquisitions. MSv4 padding with
only nonfinite weights supplies neither an anchor nor a contribution.
General MSv4 scatter and averaged plotting (`preset="none"` in `msexplore`,
or `xaxis`/`yaxis` in `plotms` with `color_by`/`coloraxis`, `iteraxis`,
`avgchannel`, `avgtime`, `avgbaseline`, `avgscan`, `avgspw`, selection, and
PNG/SVG/PDF/TXT export) also runs directly through the observation boundary.

## Read the stored catalogue

```python
from casars import tools

metadata = tools.msmetadata()
metadata.open("target.ps.zarr")
try:
    print(metadata.fieldnames(), metadata.antennanames(), metadata.projects())
finally:
    metadata.close()
```

For MSv4, this also supports `nantennas`, `nfields`, `nobservations`,
`antennastations`, `observatorynames`, and `observers`. Counts and names come
from the catalogue read at `open()` without reading visibility or weight
chunks. Two fields with distinct stored identities can share a displayed
name. Antenna names are returned as stored, including any station suffix.
`antennanames` and `antennastations` accept catalogue indices in caller
order. Antenna-name selectors and observation filters for `antennastations`
raise `NotImplementedError` on MSv4.

`projects`, `observers`, and `observatorynames` return one entry per observing
session. Multiple observers for a session are joined by a comma and space.
Partitions with the same explicit session or execution identity and matching
session metadata can share a session across constituent telescopes.
`observatorynames` requires a consistent declared overall telescope for
each session. `name()` returns the attachment path, including any alias.
Reopen to see catalogue changes or to read from a replaced directory.

You can also get a metadata tool from a read-only MSv4 `tools.ms`
attachment with `ms.metadata()`. The returned tool stays attached to
that processing set if you close or reopen the parent. If an alias now
points at a different store, reopen the MS tool before requesting metadata
from the new store.

Use `nspw()` and `namesforspws()` to discover the stored spectral windows.
`nchan`, `chanfreqs`, `chanwidths`, `meanfreq`, and `reffreq` take the
catalogue window ID. Frequencies and signed widths follow the input's
stored channel order. `wvrspws()` finds stored water-vapour radiometer
windows by name. XRADIO conversions can omit unused MSv2 windows and
renumber the remaining ones. `reffreq` raises `NotImplementedError` when
the store omits the reference frequency.

`nscans()`, `scannumbers()`, `intents()`, `intentsforscan()`, and
`scansforintent()` use the stored scan names and intent declarations.
`nscans()` counts each scan within its observing session. `scannumbers()`
returns unique numeric scan numbers, with optional selection by catalogue
observation ID. The intent queries use the declarations in the selected
sessions. Scan queries that return numbers require decimal scan names.
MSv4 stores omit native array IDs: `scannumbers()`, `spwsforscan()`,
`scansforspw()`, `timesforscan()`, and `scansfortimes()` use the default
`arrayid=-1`, while `spwsforscans()` and `scansforspws()` accept their
`arrayid=0` CASA default as unselected (passing a positive array ID raises
`NotImplementedError`).

`timesforfield()`, `timesforscan()`, `timesforscans()`, and
`timesforspws()` return unique acquired integration centres in seconds
from MJD zero. With `perspw=True`, `timesforscan()` groups the centres
by catalogue window ID. Empty windows return an empty array in
`timesforspws()`. An MSv4 integration is acquired when any base-group
weight is finite, including zero. These queries use the attached catalogue
and read the base-group weight chunks that cover the selected integrations.
`timesforintent()` uses one exact stored intent label.
`fieldsfortimes()` returns fields with an acquired centre within
`time ± tol`. `scansfortimes()` uses the span from the first to last
acquired centre in each session, including gaps inside that scan.

`fieldsforspw()`, `spwsforfield()`, `spwsforfields()`, `spwsforscan()`,
`spwsforscans()`, `scansforspw()`, `scansforspws()`, `spwsforintent()`,
`intentsforspw()`, `fieldsforname()`, `nbaselines()`, `baselines()`,
`antennadiameter()`, `antennaposition()`, `antennaids(obsid=-1)`,
`namesforfields()`, `bandwidths()`, `sourceidforfield()`, `sourcenames()`,
`nsources()`, `fieldsforsource()`, `fieldsforsources()`, `restfreqs()`,
`transitions()`, `timerangeforobs()`, `phasecenter()`, `refdir()`, and
`almaspws()`/`chanavgspws()`/`fdmspws()`/`tdmspws()` read from the attached
MSv4 catalogue and acquired-sample membership without touching visibility chunks.
Select fields by their
catalogue ID or exact stored name. `spwsfornames()` looks up exact
catalogue window names, including windows with no acquired samples.
Queries that depend on MSv2 `STATE` rows, `SOURCE`/`POINTING` row numbers, or
native `ARRAY_ID` values raise `NotImplementedError`.

`nrows()` counts acquired rows. `nrows(autoc=False)` restricts the count
to cross-correlations. With `flagged=False`, each row contributes its
unflagged fraction by physical bandwidth. In MSv4, those fractions use
the stored element flags. A row with at least one finite weight,
including zero, counts as an acquisition. A row whose weights are all
nonfinite is padding.

## Choose the output format

```python
from casars import tasks

converted = tasks.msconvert(
    vis="target.ms", outputvis="target.ps.zarr", outformat="msv4"
)
rewritten = tasks.msconvert(
    vis="target.ms", outputvis="target-copy.ms", outformat="msv2"
)
print(converted.value["losses"])
print(rewritten.value["losses"])
```

The input format is detected from the store. Give both `outputvis` and
`outformat` to choose its destination and format explicitly. With
`outformat` omitted, the task selects the other format. An existing
destination requires `overwrite=True`.

## Simulate an observation

```python
from casars.tools import simulator

sm = simulator()
sm.open("simulation.ps.zarr", outformat="msv4")
# Set array, feeds, fields, windows, and observe or predict as with MSv2.
# sm.close() publishes a configured observation.
```

MSv2 is the default, regardless of the destination's suffix. MSv4 creation
requires a fresh destination, at least one populated dataset, and distinct
XRADIO antenna names for the antennas used. Both formats support different
channel and correlation counts across spectral windows. MSv4 carries the
field phase centres, scan intents, and sampled antenna beam pointings.
Single-antenna SDGrid prediction creates complex autocorrelations in MSv2
`DATA` or MSv4 `VISIBILITY`. Real-valued `FLOAT_DATA` and `SPECTRUM` are
separate layouts. MSv4 refuses multi-antenna SDGrid prediction, corruption
of a fresh SDGrid observation, nonzero feed offsets, multiple feed IDs, or
generated nonfinite weights before publication.

At close, MSv4 reports individual MSv2 columns it cannot carry, including
`SIGMA`, the stated observation extent, source line metadata, and the pointing
target and interval.
It folds any row flags into the element flags. Use `outformat="msv2"` when the
original row flag or those metadata are required.

## Predict into an existing observation

```python
from casars.tools import simulator

sm = simulator()
sm.openfromms(ms="target.ps.zarr")
sm.setdata(fieldid=[1], spwid=[1])
sm.predict(complist="sky.cl", incremental=True)
sm.close()
```

`openfromms` detects the store's format. Select field and spectral window
indices in that store. For MSv4, component-list prediction supports fixed
J2000 fields, J2000 UVW, UTC times, and matching geometry and declared Jy
units for every group it updates. Earlier stores with the `unkown` units
attribute still open. Component writes refuse an unsupported unit before
changing any group. Prediction updates the selected acquisitions, including
flagged samples, and keeps any existing corrected and model groups in step
with the base group. Use MSv2 for TaQL, image or beam prediction and
single-dish sampling.

## Append to an existing observation

MSv4 accepts one `observe` or `observemany` call after `openfromms`.
The existing store must have one observing session and a base Jy group.
Existing corrected and model groups also need Jy units and must share
the base flag, weight, UVW and field/source datasets. The append can
continue the current session or add one new session with
`add_observation=True`.

With one pending incremental component-list `predict` recorded before the
append, `close()` updates only the selected original acquisitions and leaves
the appended visibility groups as created. The prediction can be followed by
one `simplenoise` corruption after scheduling the append. That corruption
can use a different field and window selection and can update the selected
new acquisitions. MODEL is updated only where the prediction runs.

One `simplenoise` corruption recorded before append affects only selected
original acquisitions. An incremental component-list prediction after the
append adds to that noisy DATA where the selections overlap. Selected new
acquisitions receive the prediction alone.

After scheduling those scans, a component-list `predict` or direct
`setnoise` followed by `corrupt()` can update the selected old and new
acquisitions. To combine them, use one incremental component-list `predict`
and one `simplenoise` corruption with the same field and window selection.
Both call orders are supported. With corruption first, the prediction adds
to the already rounded noisy visibilities. Direct noise without prediction
also supports `tsys-manual` and `tsys-atm`, which require stored effective
integration times for the selected acquisitions. `close()` publishes the
scans and updates together. Use MSv2 for calibration corruption and other
prediction or corruption sequences.

## Add thermal noise to an existing observation

```python
from casars.tools import simulator

sm = simulator()
sm.openfromms(ms="target.ps.zarr")
sm.setdata(fieldid=[1], spwid=[1])
sm.setseed(617)
sm.setnoise(mode="tsys-manual", tau=0.065, tatmos=20.0, tground=275.0)
sm.corrupt()
sm.close()
```

MSv4 supports direct `simplenoise`, `tsys-manual`, and `tsys-atm` in the
same `openfromms` session profile as component prediction. The Tsys modes
require recorded effective integration time. Noise updates the base and
any existing corrected visibilities, retaining the model, flags and weights.
The same seed repeats the result within a store format. See the supported
[prediction and simple-noise sequence after append](#append-to-an-existing-observation).
Use MSv2 for calibration corruption, offline noise, or other mixed prediction
and corruption sequences within one opened session.

## Simulate a project

Set `outformat="msv4"` on `tasks.simobserve` with `obsmode="int"` and
`leakage=0`. The task writes
`<project>.<configuration>.ps.zarr` inside the project and returns `None`.
It stores the sky model's spectral reference frequency separately from
the first channel and reports the [MSv4 simulation losses](#simulate-an-observation)
in the task log.

The default atmospheric Tsys model (`thermalnoise="tsys-atm"`) and
`thermalnoise="tsys-manual"` also write
`<project>.<configuration>.noisy.ps.zarr` using the clean observation's
geometry and flags. Set `thermalnoise=""` to create just the clean store.

Install `casa-rs-python[plot]` to render the sky-model and observation
figures. `graphics="file"` saves both figures as PNG files, `"screen"`
shows them with the active Matplotlib backend, and `"both"` saves and shows
them. The default is `"both"`. These modes also save the numerical quick
PSF. Set `graphics="none"` to run without figures, the PSF, or Matplotlib.

For a fresh single-dish project, use `obsmode="sd"`, set `sdantlist` and
select the dish with `sdant`. With `outformat="msv4"`, set `thermalnoise=""`,
`leakage=0`, and either `graphics="none"` or `graphics="file"`. The task
writes `<project>.<configuration>.sd.ps.zarr`. File graphics save the sky
model and observing elevation as two PNGs. Set `thermalnoise="tsys-atm"`
or `"tsys-manual"` with `graphics="none"` to also write
`<project>.<configuration>.noisy.sd.ps.zarr`. The noisy store has the
same observation geometry and flags, with real-only noise on the
autocorrelations. Single-dish runs have no quick PSF.

To continue an existing MSv4 interferometric project, set
`obsmode=""`, `sdantlist=""`, `graphics="none"`, and
`thermalnoise="tsys-manual"` or `"tsys-atm"`. The task writes
`<project>.<configuration>.noisy.ps.zarr` and preserves the original
processing set. Use the default `outformat="msv2"` for single-dish
continuation, leakage, or interactive single-dish graphics.

## Simulate and image one ALMA array

```python
from casars import tasks

tasks.simalma(
    project="trial", skymodel="sky.image", antennalist=["alma.cycle1.1.cfg"],
    totaltime="60s", mapsize="12arcsec", dryrun=False, image=False, pwv=0,
    graphics="none", outformat="msv4",
)
tasks.simanalyze(
    project="trial", vis="trial.alma.cycle1.1.ps.zarr",
    image=True, analyze=False, imsize=[64, 64], cell="0.75arcsec", graphics="none",
)
```

With `image=False` and `graphics="none"`, MSv4 `simalma` writes one
`.ps.zarr` per interferometric configuration. Give the configurations distinct output names, including
their `.noisy.ps.zarr` siblings when `pwv` is positive. A `totaltime` list
sets one duration per configuration.

With `tptime="60s"`, `pwv=0` and `tpnant=1`, the task also writes a separate
`.sd.ps.zarr` for the total-power dish. For multiple dishes it writes one
`.AntN.sd.ps.zarr` per dish, where `N` starts at zero. Each dish has its own
pointing file, sky model and visibilities. Their stored project and field
names stay shared across the dishes. Positive `pwv` adds atmospheric Tsys
noise in a separate `.noisy.sd.ps.zarr` or `.AntN.noisy.sd.ps.zarr` sibling
for each dish.

The imaging input needs one fixed field and one spectral window. In an MSv4
project, omit `vis` to discover a single `.ps.zarr` observation. If the clean
and `.noisy.ps.zarr` products both exist, discovery selects the noisy product.
Name the clean product explicitly to image it. Projects with discoverable
MSv2 inputs retain the usual MSv2 selection. Use MSv2 for concatenation,
total-power inputs, or analysis plots.

## Import ALMA ASDM and VLA SDM

`importasdm` reads raw fixed-field interferometric scans in the supported
ALMA and legacy VLA SDM layouts. The initial profile handles mixed auto- and
cross-correlations, uncorrected products, and singleton spectral bins. The
output stores the visibility data eagerly and can reopen independently of
the source archive. Both formats return `None`, as CASA does.

```python
from casars import tasks

tasks.importasdm(asdm="raw.asdm", vis="scan.ms", scans="1",
                 applyflags=True, flagbackup=False, process_syspower=False)
tasks.importasdm(asdm="raw.asdm", vis="scan.ps.zarr", scans="1",
                 outformat="msv4", applyflags=True, flagbackup=False,
                 process_syspower=False)
```

MSv2 preserves separate row and element flags and retains online commands
in `FLAG_CMD` when `process_flags=True`. `applyflags=True` applies the
commands to the imported data. MSv4 stores their effect on element flags
and reports that command history, independent row flags and ancillary
metadata such as `CALDEVICE` and the full `SOURCE` table were projected out.
The initial profile requires `flagbackup=False` for both output formats.
For MSv4, also use `process_syspower=False`. Either apply the online flags
or set `process_flags=False`.

The task reports unsupported options before publishing a product. Deferred
profiles include lazy storage, Multi-MS, total-power-only data, ephemerides,
BDF binary flags, and selected scans with `SysCal` rows. The [paired acceptance suite][importasdm-tests] covers
the published ALMA and EVLA scan-1 fixtures, including exact sample and
row-flag checks through CASA and XRADIO.

## Import VLA archives

```python
from casars import tasks

tasks.importvla(archivefiles=["AS758_C030425.xp1"], vis="vla.ms", outformat="msv2")
tasks.importvla(archivefiles=["AS758_C030425.xp1"], vis="vla.ps.zarr", outformat="msv4")
```

The output format follows `outformat` regardless of the path suffix. MSv2 is
the default and preserves the CASA archive layout, including variable cell
shapes, the original flags and flag-category names, and the `Original`
flag-version snapshot. Both choices return `None`.

An MSv4 import creates XRADIO datasets directly from the archive. It
converts TAI timestamps to UTC and carries the visibility groups, weights,
UVW and element flags. Each imported archive occurrence has a local
`session_reference_UID` derived from its record digest and position in
`archivefiles`. This preserves separate sessions even when the archives
have the same project and observation metadata.

The task reports information the MSv4 profile cannot carry, including
`FLAG_CATEGORY`, `SIGMA`, field code and reference time, spectral-window
IF chain and frequency-group metadata, and the MSv2 history and flag-version
snapshot. It folds independent row flags into the element flags. MSv4
requires known J2000 archive directions and UVW, with times representable
as UNIX/UTC. A B1950_VLA, apparent or unknown archive frame, an integration
on a leap-second day, or an antenna name whose station has two positions
returns a typed `outformat` error before publishing a store.

## Conversion limits

`msconvert` writes a new store from the data its conversion path carries.
This applies to same-format rewrites too. For example, an MSv2-to-MSv2
rewrite can report that it dropped the `HISTORY` subtable or fields such as
`OBSERVATION.LOG`. The completion's `value["losses"]` and task logs report
the specific losses.

- MSv4 carries element flags. During conversion from MSv2, a row flag
  contributes to those element flags. The original row flag and flag
  categories cannot be reconstructed from the element flags.
- By default, conversion carries the active observation and reports each
  omitted named MSv4 flag snapshot. Named snapshots keep their independent
  flags in the original processing set. Explicitly selecting a snapshot in
  `datagroups` is refused by the current writers, which need shared flags.
- MSv4 stores weights and has no `SIGMA` column. When the source lacks
  `SIGMA`, an MSv2 output derives it as `1 / sqrt(WEIGHT)` for positive
  weights.
- The conversion to MSv4 uses XRADIO names for fields and antennas. A
  conversion back to MSv2 keeps the names stated by the MSv4 input.
- An MSv2 output uses `padding="flagged"` by default for unfilled cells in
  the time/baseline grid. Use `padding="omitted"` to skip those cells.
- A feature outside the supported conversion profile can refuse the task.
  The error identifies the feature it could not carry. Inspect the reported
  losses before treating the converted store as a replacement for its input.


## Re-reference a calibration table

For `tasks.rerefant` with an MSv4 input, `refant` selects antennas by
name or row number in `tablein`'s `ANTENNA` subtable. The task matches them
to the measurement set by station and position and checks that the names
agree. The task refuses an ambiguous identity before publishing the
output. With MSv2, `refant` selects from the MeasurementSet's `ANTENNA`
subtable using its stored row numbers and position values.

## Smooth calibration tables

For `tasks.smoothcal` with an MSv4 input, `field` selects rows of
`tablein`'s `FIELD` subtable. The selected rows must identify unique
observation fields by name and phase centre in the same frame. The task
refuses field binding for ephemeris-tracking fields or polynomial calibration
directions. The calibration `FIELD` subtable must store its own rows.
With MSv2, `field` selects from the MeasurementSet's `FIELD`
subtable. An empty selector smooths every calibration-table field without
binding individual field identities across stores.

## Solve time-binned gains

For an MSv4 input, `tasks.gaincal` supports `gaintype="G"` with
`calmode="ap"`, `calmode="p"` or `calmode="a"`. Give a positive duration
such as `solint="60s"` and an explicit unpolarized point source such as
`smodel=[1, 0, 0, 0]`. Select with `field`, numeric `scan`, and whole-window
`spw` expressions. Use the field and spectral-window names in the input store.
With `selectdata=False`, `field` and `spw` apply and `scan` is ignored.
Channel sub-selections and parenthesized `spw` expressions require MSv2. Use
defaults for the other selection controls,
omit prior calibration tables, and keep averaging, flagging, combination,
normalization, and robust fitting at their defaults. Each MSv4 scan name
must map to a distinct decimal scan number,
and each solution group must be contained in one observation partition.
The task writes a CASA-format calibration table. MSv4 uses the processing
set's stored weights. MSv2 uses weights derived from its stored sigmas,
following CASA.

## Solve time-binned bandpass

```python
from casars import tasks

tasks.bandpass(
    vis="target.ps.zarr", caltable="bandpass.cal", bandtype="B", solint="60s",
    combine="", smodel=[1, 0, 0, 0], refant="0", minblperant=2, fillgaps=0,
)
```

This MSv4 profile solves an explicit unpolarized point source in positive
time bins. It solves each spectral window separately across its full channel
axis, including windows with different channel counts. Select with `field`,
numeric `scan`, and whole-window `spw` expressions; with `selectdata=False`,
`field` and `spw` apply while `scan` is ignored. Channel sub-selections and
parenthesized `spw` expressions require MSv2. Keep the other data-selection
controls at their defaults, omit prior calibration tables, and keep
normalization, parallactic-angle, and correlation-dependent flagging controls at
their defaults. Each scan name
must map to a distinct decimal scan number and each solution group must fit
within one observation partition. The store must supply `TIME_CENTROID` and
`time.integration_time` for each dataset. Fields that follow an ephemeris
are unavailable for this solve.

The task writes a CASA-format B Jones calibration table. MSv4 inputs outside
this profile, including BPOLY, append, combined windows, frequency binning,
channel sub-selections, and nonzero `fillgaps`, raise a typed parameter error
before publishing an output.

## Prescribe calibration values

`tasks.gencal` accepts MSv4 for explicit amplitude, phase, delay and opacity
values. The task resolves antenna and spectral-window selectors in the
input's namespace and writes a CASA-format calibration table. You can
accumulate a phase prescription in an existing gain table as with MSv2.
MSv4 inputs must have metadata that the CASA calibration subtables can
represent. The task refuses moving MSv4 fields and updates whose existing
antenna or spectral-window IDs refer to different physical entities.
Textual scan names are accepted because these prescriptions do not name a scan.

For manual antenna offsets, supply `caltype="antpos"`, an explicit `antenna`
selection, and three offset coordinates per selected antenna in `parameter`.
`caltype="antposvla"` rotates offsets from VLA coordinates into ITRF. Both
modes add offsets to an existing, physically compatible calibration table.
MSv4 uses the declared `overall_telescope_name` of each observing session.
Manual offsets are available when those telescopes do not require the VLA
tropospheric correction check. For observations consisting entirely of VLA
or EVLA sessions, the task requires the stated `OBSERVATION.TIME_RANGE` that
determines CASA's `VLATrDelCorr` keyword. MSv4 lacks that field and the task
reports a typed `vis` error. Automatic and file-based `antpos` require MSv2.

## Write a calibration listing

`tasks.listcal` accepts fixed-field MSv4 observations for terminal display
and file output. Supply `listfile` to write a report, or leave it empty to
display the result. A positive `pagerows` sets the page size. The task resolves
`field`, `antenna`, and `spw` against the supplied observation. Use the names
in the MSv4 observation, which may have gained suffixes during conversion from
MSv2. The listing retains the supplied observation path and describes the
solutions in the CASA calibration table.

The selected field and antenna IDs must agree with the physical identities at
the same rows of that calibration table. Explicit spectral-window selections
must agree at the selected windows and channel grids. With an empty or `"*"`
`spw`, every window referenced by a calibration solution must agree. The task
reports identity conflicts before printing or writing a listing.

## Transfer a flux density scale

For `tasks.fluxscale` with an MSv4 input, `reference` and `transfer` select
rows of `caltable`'s `FIELD` subtable. The task verifies that each selected
reference field and each selected (or implicit non-reference) transfer field
identifies a unique fixed MSv4 field by name (allowing XRADIO's `_N` conversion
suffix) and phase centre in the same reference frame. It refuses missing,
ambiguous, indirect or polynomial calibration fields and ephemeris-tracking MSv4
fields before publishing a scaled table, and leaves the MSv4 processing set
unchanged (without writing MSv2 `HISTORY` rows). With `incremental=True` on an
MSv4 input, the output copies its subtables from the MSv4 observation and
therefore also checks that every field, antenna, and spectral window referenced
in `caltable` matches the MSv4 entity at that row index before writing. With
MSv2, selectors resolve against the MeasurementSet's `FIELD` subtable.

## Estimate fractional polarization from gains

`tasks.polfromgain` accepts fixed-field MSv4 observations that supply stored
receptor angles (`ANTENNA_RECEPTOR_ANGLE` in `antenna_xds`) for every solved antenna and
spectral window. It returns per-field fractional Stokes dictionaries keyed by the
observation's stored field names and optionally writes a normalized CASA
calibration table without modifying the MSv4 store. Before solving or writing,
it checks that every field, antenna and spectral window referenced by the input
calibration solutions agrees physically with the MSv4 store, refusing mismatched
or moving identities with a typed `vis` parameter error.

## Apply calibration tables

`tasks.applycal` accepts MSv4 inputs across `calflag`, `calflagstrict`,
`flagonly`, `flagonlystrict`, `calonly`, and `trial` modes. Corrected
visibilities are written to the `corrected` data group (`VISIBILITY_CORRECTED`,
created and seeded from `base` on demand without mutating `base`), calibrated
flags are written to `FLAG`, and calibrated weights are written to `WEIGHT`.
Because MSv4 stores do not maintain MSv2 `.flagversions` backups, modes that
write flags require `flagbackup=False` (passing `flagbackup=True` raises a typed
`flagbackup` error); `calonly` and `trial` accept default options without backup
writes. Supplied calibration tables undergo physical `ANTENNA`,
`SPECTRAL_WINDOW`, and (under default ordinal `gainfield=""`) `FIELD` identity
checks against the MSv4 subtables before any mutation; explicit `gainfield` /
`nearest` selectors may map across fields. Selections support `field`, `scan`,
and whole-window `spw` selectors.

## Update and initialize calibration visibilities and weights

- `tasks.clearcal`: resets `corrected` visibilities to `base` (creating
  `corrected` if absent) and resets `model` visibilities when `addmodel=True` or
  when `model` already exists, with optional `field` and whole-window `spw`
  selectors (`intent` requires MSv2).
- `tasks.delmod`: with `scr=True` and `otf=False` (and no `field` filter),
  removes the stored `model` data group cleanly; `otf=True` raises a typed
  `otf` error because MSv4 stores have no MSv2 virtual-model keywords.
- `tasks.uvsub`: subtracts (or adds when `reverse=True`) the `model` data group
  (or default Stokes I point-source model) into `corrected`, creating `corrected`
  from `base` if needed.
- `tasks.initweights`: initializes per-channel MSv4 `WEIGHT` for `wtmode="ones"`,
  `"nyq"`, and `"weight"` (with `dowtsp=True`); `sigma`, `delwtsp`, `delsigsp`,
  and `tsys` modes raise a typed `wtmode` error on MSv4.
- `tasks.statwt`: estimates statistical weights in block or sliding time/channel
  bins over `base` (`"data"`), `corrected`, or residual visibilities and updates
  `WEIGHT` and low-weight `FLAG` entries when `preview=False`; mutating MSv4 runs
  require `flagbackup=False`.
- `tasks.setjy` and `tasks.ft`: require `usescratch=True` (refusing
  `usescratch=False` at `usescratch`) and write predicted component visibilities
  into the `model` data group (`setjy` supports manual, catalog, and Solar2010
  models; `ft` supports `complist` component lists).

## Fit models and solve autocorrelation gains

- `tasks.uvmodelfit`: fits a single point, Gaussian, or disk component to one
  fixed field using `corrected` (or `base` if `corrected` is absent) with `field`,
  `scan`, and whole-window `spw` selection without mutating the store.
- `tasks.accor`: solves time-interval `Accor Jones` autocorrelation amplitude
  tables using `field`, `scan`, and whole-window `spw` selectors.

## Split, transform, and concatenate observations

`tasks.split`, `tasks.mstransform`, `tasks.hanningsmooth`, and `tasks.concat`
support both MSv2 and MSv4 inputs and can emit either format
(`outformat="msv2"` or `"msv4"`). The default is `"msv2"`, with `concat`
matching the existing `concatvis` format on append.

- `tasks.hanningsmooth` selects data with `spw` and limits smoothing within
  that selection with `smooth_spw` (for example, `"0,2~4"`). Other selected
  windows retain their spectra and flags. `datacolumn="all"` is the default.
  With `datacolumn="corrected"`, the task uses observed visibilities when the
  selected data have no corrected visibilities. MSv2 output preserves input
  selection IDs on the MSv2 route. `keepmms` applies to MSv2-to-MSv2 transforms
  of multi-MSs. MSv4 output uses MSv4 processing-set partitions.
  With MSv4 input or output, specific `feed` and `array` selections and the
  `FLOAT_DATA` and `LAG_DATA` columns are unsupported. Several visibility
  data groups must share flags, weights, UVW, and field grids. With
  `datacolumn="all"`, every selected partition must contain each requested
  group present in the selection. DATA-only smoothing derives weights from
  sigma on MSv2 input and uses stored weights on MSv4. MODEL-only smoothing
  uses unit input weights.

- `tasks.split` and `tasks.mstransform` stream through the observation boundary
  with bounded batch memory for selection (`field`, `spw`, `scan`, `antenna`,
  `correlation`, `timerange`, `uvrange`, `observation`, `intent`), `datacolumn`,
  `keepflags`, `timeaverage`/`timebin`/`timespan`, `chanaverage`/`chanbin`/`width`,
  `hanning`, and continuum subtraction (`fitspw`, `fitorder`, `want_cont`). `taql`, MMS creation
  (`createmms`), `combinespws`, `reindex=False`, `ddistart > 0`, `tileshape`, `usewtspectrum=True` into `outformat="msv2"`, and `docallib` on MSv4 raise typed parameter errors without
  publishing an output.
- `tasks.mstransform(regridms=True)` can interpolate contiguous selected
  channels onto one output grid of uniform channel width per input window.
  When an input or output uses MSv4, the task can change between TOPO,
  BARY, and LSRK for one selected spectral data partition with a fixed
  J2000 or ICRS field in the first observing session at a known observatory.
  The reference grid uses the first selected MSv2 row or MSv4 integration.
  Each input integration is interpolated with its own epoch.
  Other frame changes, an explicit `phasecenter`, multiple output windows
  per input (`nspw>1`), and combinations with Hanning smoothing, time
  averaging, or continuum subtraction raise typed errors before publication.
  A regrid of several data groups requires shared flags, weights, UVW, and
  field grids. Channel averaging before regridding supports one data group
  at a time. For DATA-only regrids, MSv2 derives weights from sigma and MSv4
  uses its stored weights. MODEL-only regrids use unit weights.
- `tasks.concat` supports all four input/output format pairings (including mixed
  MSv2 and MSv4 inputs), preserves distinct fields and spectral windows within
  `freqtol` / `dirtol`, enforces compatible target format on in-place MSv4 append,
  and honors `visweightscale`.

Specialized MSv2-only or deferred calibration tasks (`wvrgcal`, `pccor`,
`appendantab`, `polcal`, `blcal`, `fringefit`, `getjyperkalma`, `plotweather`,
and single-dish calibration tasks `sdcal`, `sdgaincal`, `sdatmcor`, `sdbaseline`,
`sdfit`, `sdsmooth`) raise a typed MSv4 parameter error without modifying the
input store. MSv2-only low-level Python tools (`tools.agentflagger`,
`tools.calibrater`, `tools.imager`, `tools.singledishms`, and `tools.wvr`)
raise `NotImplementedError` on MSv4 paths.
