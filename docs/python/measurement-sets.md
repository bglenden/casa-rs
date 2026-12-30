# MeasurementSet formats

MSv2 stores use casacore tables, usually in a directory ending in `.ms`.
XRADIO MSv4 stores use schema 4.0.1 in a local Zarr v3 processing set ending
in `.ps.zarr`.

## Python format support

The matrix links each format claim to its workflow or acceptance test.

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
| `tasks.applycal(vis=…)` | Apply calibration tables to visibilities, flags, and weights | Yes | [`calflag` / `calonly` / `flagonly` / `trial` and native flag backups](#apply-calibration-tables) | [Apply, strict/trial modes, and format limits][applycal-tests] |
| `tasks.clearcal(vis=…)` | Initialize or reset `corrected` and `model` visibility data groups | Yes | [`corrected` and optional `model` data-group reset](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.delmod(vis=…)` | Delete stored scratch model data | Yes | [`scr=True` whole-store `model` group removal with `otf=False`](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.uvsub(vis=…)` | Subtract or restore the `model` group in `corrected` visibilities | Yes | Yes | [Calibration update format parity][cal-update-tests] |
| `tasks.initweights(vis=…)` | Initialize per-channel visibility weights | Yes | [`wtmode="ones"`, `"nyq"`, or `"weight"` (`dowtsp=True`)](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
| `tasks.statwt(vis=…)` | Estimate statistical weights and propagate low-weight flags | Yes | [Block/sliding variance reweighting with native flag backups](#update-and-initialize-calibration-visibilities-and-weights) | [Calibration update format parity][cal-update-tests] |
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
| `tasks.sdintimaging(vis=…)` | Joint single-dish and interferometric imaging | Yes | Interferometric cube input verified with `usedata="int"`. Single-dish inputs are separate images. | [MS format matrix][format-matrix-tests] |
| `tasks.tsdimaging(infiles=…)` | Single-dish total-power imaging | Yes | Yes (native observation boundary imaging across MSv4) | [MS format matrix][format-matrix-tests] |
| `tasks.apparentsens(vis=…)` | Apparent point-source sensitivity estimation | Yes | Yes (native observation boundary weighting across MSv4) | [MS format matrix][format-matrix-tests] |
| `tasks.widebandpbcor(vis=…)` | Wideband multi-term primary-beam correction and spectral index calculation | Yes | Yes (native observation boundary PB evaluation across MSv4) | [MS format matrix][format-matrix-tests] |
| `tasks.calibrate(vis=…)` | Unified calibration workflow (`mode=…`) | Yes | Supported solve/apply modes (`export_corrected_data` refuses MSv4 at `vis`; use `tasks.split(datacolumn="corrected")`) | [MS format matrix][format-matrix-tests] |
| `tasks.blcal(vis=…)` | Baseline calibration | Yes | M and MF for unmodeled data, whole windows, seconds or `inf`. Use `combine=""` for multiple scans. Priors, parang, model groups and frequency binning require MSv2 (#2599) | [MS format matrix][format-matrix-tests] |
| `tasks.plotweather(vis=…)` | VLA seasonal opacity | Yes | Stores without station weather, using per-window reference frequencies and earliest time. No figure in seasonal mode. Station data requires MSv2 (#2599) | [MS format matrix][format-matrix-tests] |
| `tasks.getjyperkalma(vis=…)`, `tasks.gencal(caltype="jyperk", …)` | Local Jy/K factors | Yes | Match the processing-set basename in `infile`. For `getjyperkalma` leave `JYPERKDB_URL` unset and `backup_hosts` empty. Remote services require MSv2. | [Paired gains](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_calibration_updates_formats.py) |
| `tasks.fringefit(vis=…)` | Fringe search and global fitting | Yes | Unmodeled DATA, explicit reference antenna, separate scans and windows, field/scan/whole-window selection, seconds or inf. Prior tables, combined solves and parallactic correction require MSv2. | [CASA fringe tables and application](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_fringefit_regression.py) |
| `tasks.polcal(vis=…)` | Known-source leakage | Yes | Explicit `smodel`, full polarization, one field and scan in one partition, full window, `solint="inf"`. D, Df, Dlls, Dflls, Dgen and Dfgen. No priors or append. | [CASA leakage and corrected data](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_polcal_regression.py) |
| `tasks.pccor(vis=…)` | VLBI pulse calibration | Yes | Single partition with native `phase_calibration_xds`, two receptors, complete samples, one explicit fringe table. Use the stored antenna names. Interpolated epochs and automatic fringe fits require MSv2. | [Paired pulse and cable calibration](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_fringefit_regression.py) |
| `tasks.appendantab(vis=…, outvis=…)` | VLBI station calibration | Yes | One partition, two receptors, one gain polynomial per station with common order and identical TSYS epochs across stations. Writes new `gain_curve_xds` and `system_calibration_xds` groups on a copy. Updating existing groups requires MSv2. | [Paired ANTAB outputs](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_fringefit_regression.py) |
| `tasks.sdsmooth(infile=…)` | Single-dish Gaussian and boxcar smoothing | Yes | Total-power autocorrelations, DATA or CORRECTED, reindex=True. Writes an MSv4 processing set. See [single-dish weights](#single-dish-weights) | [CASA spectra](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_sdspectra_regression.py) |
| `tasks.sdbaseline(infile=…)`, `tasks.sdfit(infile=…)` | Single-dish spectra | Yes | Total-power DATA or CORRECTED with numeric scans, reindex=True, no time or polarization averaging. Fixed baseline parameters, updateweight=False. Reports use beam zero for the missing feed axis and follow processing-set order. | [CASA fits and paired baseline products](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_sdspectra_regression.py) |
| `tasks.sdcal(infile=…)` | Position-switch sky calibration | Yes | Full total-power processing set, `calmode="ps"`, observed visibilities, numeric scan names, OFF-source intents and effective integration times. Writes an SDSKY_PS caltable. Applying solutions and other modes require MSv2. | [CASA sky solutions](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_sdcal_regression.py) |
| `tasks.sdgaincal(infile=…)` | Double-circle gains | Yes | One partition with a single total-power antenna, one channel, one or two receptors, a fixed J2000 centre and simultaneous J2000 beam samples. Uses chronological order and the phase centre when no reference direction is stored. Requires 100 usable central samples. Use MSv2 for prior tables, selectors or interpolation. | [Paired gain solutions](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_sdspectra_regression.py) |
| `tasks.sdatmcor(infile=…)` | Atmospheric correction | Yes | Requires MSv2. The XRADIO weather dataset lacks the ASDM_CALATMOSPHERE measurement epochs and ASDM_CALWVR water series used to choose corrections, even when ground parameters are overridden. | [MS format matrix][format-matrix-tests] |
| `tasks.sdtimeaverage(infile=…)`, `tasks.sdpolaverage(infile=…)` | Single-dish time and polarization averaging | Yes | Input MSv4 with MSv2 output | [MS format matrix][format-matrix-tests] |
| `tasks.importuvfits(vis=…)`, `tasks.importfitsidi(vis=…)` | Import UVFITS or FITS-IDI data into a MeasurementSet | Yes | No (MSv2 output) | [MS format matrix][format-matrix-tests] |
| `tasks.uvcontsub(vis=…)`, `tasks.phaseshift(vis=…)`, `tasks.fixvis(vis=…)`, `tasks.fixplanets(vis=…)`, `tasks.cvel2(vis=…)`, `tasks.conjugatevis(vis=…)`, `tasks.msuvbin(vis=…)` | Visibility transformation, regridding, and UV-plane binning | Yes | No (MSv2 only) | [MS format matrix][format-matrix-tests] |
| `tasks.visstat(vis=…)`, `tasks.vishead(vis=…)`, `tasks.listvis(vis=…)`, `tasks.listhistory(vis=…)`, `tasks.flagcmd(vis=…)`, `tasks.defintent(vis=…)`, `tasks.plotants(vis=…)` | MS inspection, header/intent/flag-command editing, and antenna plotting | Yes | No (MSv2 only) | [MS format matrix][format-matrix-tests] |
| `tools.ms.open(thems=…)` | Read-only summary, metadata, selection, and `getdata` | Yes | [Read-only summary](#summarize-an-observation), [metadata catalogue](#read-the-stored-catalogue), and MSv4 `nrow`/`select*`/`msselect`/`getdata`/`reset`/`msseltoindex` (writes/`ifraxis`/`average`/`taql` raise `NotImplementedError`) | [MS tool summary checks][ms-tool-summary-tests] and [MS format matrix][format-matrix-tests] |
| `tools.msmetadata.open(msfile=…)` | Read antenna, field, source, observation, scan, intent, and spectral-window metadata | Yes | [Catalogue, source, direction, baseline, scan/SPW/intent, and acquired-time queries](#read-the-stored-catalogue) (`STATE` / native subtable-row / `arrayid>=0` queries raise `NotImplementedError`) | [MS metadata format checks][msmetadata-format-tests] and [MS format matrix][format-matrix-tests] |
| `tools.agentflagger.open(msname=…)` | Low-level flagging tool | Yes | No (`NotImplementedError`; use `tasks.flagdata`) | [MS format matrix][format-matrix-tests] |
| `tools.calibrater.open(filename=…)` | Low-level calibration tool | Yes | Point-source G solves with `addcorr=False, addmodel=False`, `selectvis`, `setptmodel`, `setsolve` and `solve`. Use the modern iterator and seconds or `inf` for the solution interval (#2597) | [MS format matrix][format-matrix-tests] |
| `tools.imager.open(thems=…)` | Low-level imaging tool | Yes | Component-list `ft` with `usescratch=True` and optional `selectvis` by field, scan or whole spectral window. The first prediction writes the model group. Image and incremental prediction require MSv2 (#2597) | [MS format matrix][format-matrix-tests] |
| `tools.singledishms.open(ms_name=…)` | Low-level single-dish tool | Yes | Total-power `open`, `set_selection` and smoothing, fixed baseline fitting and line fitting with the corresponding task limits (#2600) | [MS format matrix][format-matrix-tests] |
| `tasks.wvrgcal(vis=…)`, `tools.wvr.gcal(vis=…)` | WVR sky calibration | Yes | One field and one explicitly selected four-channel radiometer partition with sky intent and autocorrelations. Set `usefieldtab=True` and `wvrspw=[id]`. Source selectors, temperature offset tables and POINTING require MSv2. | [CASA radiometer solutions and phases](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_wvrgcal_regression.py) |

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

## Choose the output format

The input format is detected from the store. Give both `outputvis` and
`outformat` to choose the destination and format explicitly. With
`outformat` omitted, `msconvert` selects the other format. Replacing an
existing destination requires `overwrite=True`.

```python
from casars import tasks

converted = tasks.msconvert(
    vis="target.ms", outputvis="target.ps.zarr", outformat="msv4"
)
print(converted.value["losses"])
```

## Conversion limits

Keep the original store until you have reviewed the completion's
`value["losses"]` and the task logs. Same-format rewrites can also omit
metadata, such as MSv2 `HISTORY` and `OBSERVATION.LOG`.

- MSv4 folds MSv2 row flags into element flags. The original row flags
  and `FLAG_CATEGORY` cannot be reconstructed from that store.
- Conversion carries the active observation and reports omitted named MSv4
  flag snapshots. Keep the original processing set for those snapshots.
  The writers require shared flags, so selecting a snapshot explicitly in
  `datagroups` raises an error.
- MSv4 carries weights. When converting to MSv2 without source `SIGMA`,
  the task derives it as `1 / sqrt(WEIGHT)` for positive weights.
- Conversion uses the stated XRADIO field and antenna names. A round trip
  can therefore change the original MSv2 names, and catalogue window IDs can
  differ when unused windows are omitted.
- MSv2 output fills missing time/baseline cells with flagged rows by default.
  Set `padding="omitted"` to skip those cells.

## Summarize flags

Use `tasks.flagdata(vis="target.ps.zarr", mode="summary")` for stored flags
and acquired samples. Combining field, scan, antenna, time, observation,
intent, correlation, and channel-range selection is supported. Use MSv2 for
`msselect`/TaQL expressions. The summary reports `array="-1"` for MSv4 and
omits padding cells whose weights are all nonfinite.
On MSv4, `savepars=True` requires an explicit `outfile`.

## Save and restore flag versions

```python
from casars import tasks

tasks.flagmanager(vis="target.ps.zarr", mode="save", versionname="before_clip")
tasks.flagmanager(vis="target.ps.zarr", mode="list")
tasks.flagmanager(vis="target.ps.zarr", mode="restore", versionname="before_clip")
```

MSv4 flag versions are independent boolean arrays in named XRADIO
`flagversion_*` data groups. Restore requires a matching layout across
partitions. After an interruption, rerun the restore with the same version
and merge mode.

A mutating `flagdata` apply makes one `flagdata_N` backup by default, even
for a list of agents. Flag-writing `applycal` and mutating `statwt` likewise
save an `applycal_N` or `statwt_N` version before writing. Use
`flagbackup=False` to skip automatic backup. Summary and
calculate calls leave versions untouched. MSv4 validates selection and
flag targets before saving. If selected groups have separate flags, backup
requires a target aligned with the data that the task will change. A group
that aliases a saved flag array refuses mutation even with backups disabled.

## Summarize an observation

```python
from casars import tasks

summary = tasks.listobs(
    "target.ms", field="J1617-7717", scan="1", spw="1", listfile="target.txt"
)
print(summary["numrecords"])
```

On MSv4, `listobs` and `msexplore(preset="none", format="json")` summarize
the base group. Use the field, scan, and spectral-window IDs reported for
the same store, and a single strict UTC time comparison such as
`timerange="<2014/09/20/10:37:40.800000"`. The time comparison excludes
centres at the bound. Scan and window predicates take numeric IDs, lists,
or ranges. Summary selection uses whole windows. Use an exact, unambiguous
field name or a catalogue field ID. An XRADIO decimal suffix can be omitted
when the alias identifies only one field.

The MSv4 summary profile requires fixed J2000 fields, decimal scan names
and the stored integration interval. A scan reused across observing sessions
can be ambiguous for a scan-keyed report. Padding has all nonfinite weights.
A fully flagged cell with any finite weight, including zero, counts as an
acquisition. MSv4 lacks native array and state IDs. `listobs` reports
`ArrayID=-1` and `StateId=-1` and supports unflagged row counts on MSv2.

```python
from casars import tools

ms = tools.ms()
ms.open("target.ps.zarr", nomodify=True)
try:
    report = ms.summary()
finally:
    ms.close()
```

A read-only MSv4 attachment supports selection and `getdata` on the stored
base, corrected, and model groups. Optional absent visibility groups return
empty arrays. Use MSv2 for writes, TaQL, Stokes conversions in
`selectpolarization`, and the `ifraxis` and `average` data layouts. Reopen
the tool if a path is exchanged for a different processing set.

`ms.getdata` on MSv2 returns the stored row `WEIGHT` and `SIGMA` for
unaveraged channels. MSv4 stores channel weights. Flagging before or after
channel averaging can produce identical MSv4 data, flags and weights from
different MSv2 row statistics. Keep the original MSv2 for exact values.

For raw reads and `selectchannel` with `width=1`, MSv4 estimates `weight`
as the mean of all finite positive channel weights in the stored window
for each row and correlation. It estimates `sigma` separately as the mean
of `1 / sqrt(w)` over those same weights. Neither flags nor channel selection
changes the estimates. Missing, nonfinite and nonpositive values contribute
to neither mean. Both estimates are zero if no weight qualifies. A row
with only nonfinite weights remains padding. With `width>1`, the tool
continues to reduce the selected bins, preferring unflagged bins.

## Export antenna declination

```python
from casars import tasks

tasks.plotms(
    vis="pointing.ps.zarr", xaxis="time", yaxis="ant-dec",
    antenna="A0_P0&&&", yframe=["j2000"], yinterp=["nearest"],
    showgui=False, plotfile="pointing.txt", expformat="txt",
)
```

Use the exact stored antenna name. The MSv4 profile requires one UTC data
set, one autocorrelation and at least four distinct J2000 beam pointing
samples. It exports MJD seconds and degrees. A sample contributes if any
element is clear. If a conversion folded a row flag into the element flags,
that sample can disappear from the MSv4 plot.

## Export UV coverage

```python
from casars import tasks

tasks.msexplore(
    vis="target.ps.zarr", preset="uv_coverage",
    avgchannel=10000, avgtime=1e9, avgscan=False, avgspw=False,
    color_by="field", plot_output="uv-coverage.txt", plot_format="txt",
)
```

Choose a channel bin covering the widest selected window. The preset
exports U and V in metres, averaging by field, scan, observing session,
window and ordered baseline. The first occupied cell anchors each time bin.
Fully flagged cells supply no visibility average, and padding supplies
neither an anchor nor a contribution. Use `preset="none"` or the CASA
`plotms` axes for other scatter plots.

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

Use stored field and antenna names and catalogue IDs from the current
store. Field names can be ambiguous and XRADIO can suffix antenna names
with stations. Window IDs can differ from an input MSv2's stored row
numbers and the channel arrays follow stored order. Metadata queries
that depend on MSv2 `STATE`, `SOURCE` or `POINTING` row identities, or
native `ARRAY_ID`, require MSv2.

Catalogue reads avoid visibility chunks. Integration-time queries use
the base weights to distinguish acquired cells from padding. With
`nrows(flagged=False)`, each acquired row contributes its unflagged
fraction by physical bandwidth. A tool returned by `ms.metadata()` stays
attached to its existing store even if the parent is reopened.

## Simulate an observation

Call `sm.open("simulation.ps.zarr", outformat="msv4")`, configure the
array, feeds and scans, and call `close()` to publish. MSv2 is the
default regardless of the destination suffix.

MSv4 requires a fresh destination, populated data and distinct antenna
names. Single-antenna SDGrid prediction writes complex autocorrelations.
Multi-antenna SDGrid prediction, corruption of a fresh SDGrid observation,
nonzero feed offsets, multiple feed IDs and generated nonfinite weights
are refused. The task reports unavailable metadata at close, including
`SIGMA`, the stated observation extent, source line metadata, pointing
targets and intervals, and independent row flags.

## Predict into an existing observation

```python
from casars.tools import simulator

sm = simulator()
sm.openfromms(ms="target.ps.zarr")
sm.setdata(fieldid=[1], spwid=[1])
sm.predict(complist="sky.cl", incremental=True)
sm.close()
```

For MSv4, use fixed J2000 fields and UVW, UTC timestamps, and matching
geometry and Jy units in each affected group. Prediction updates selected
acquisitions, including flagged samples, and keeps existing corrected and
model groups aligned. Use MSv2 for image or beam prediction, single-dish
sampling, or TaQL.

## Append to an existing observation

An MSv4 session accepts one `observe` or `observemany` after `openfromms`.
The input must have one observing session and a base Jy group. Any corrected
and model groups need matching units and shared flags, weights, UVW, and
field/source data. Use `add_observation=True` to create a second observing
session.

A single incremental component-list prediction or `simplenoise` call
scheduled before append applies to the selected original acquisitions.
A supported prediction or noise operation scheduled after append can also
select the new acquisitions. Combining prediction and noise after append
requires one incremental component-list prediction and one `simplenoise`
corruption with the same field and window selection. The order changes
when float rounding occurs. Use MSv2 for calibration corruption or
other combinations. `close()` publishes scans and changes together.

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

MSv4 supports direct `simplenoise`, `tsys-manual`, and `tsys-atm`. The Tsys
modes require stored effective integration times. The update affects base
and existing corrected visibilities and retains the model, flags and
weights. A fixed seed repeats the result within a format.

## Simulate a project

Set `outformat="msv4"` and `leakage=0` for `simobserve`. Interferometric
projects write `<project>.<configuration>.ps.zarr` and a separately named
`.noisy.ps.zarr` sibling when thermal noise is enabled. To continue an
existing interferometric MSv4 project, use `obsmode=""`, `sdantlist=""`,
`graphics="none"` and a Tsys noise mode. This preserves the original store.

For a fresh single-dish project, use `obsmode="sd"`, `sdantlist` and
`sdant`. Write noise-free data with `graphics="file"` or `"none"`;
use `"none"` with a Tsys noise model for a separate noisy store. Use
MSv2 for single-dish continuation, leakage, or interactive single-dish
graphics. File graphics use the Python `plot` extra, and single-dish
runs omit the quick PSF.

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

MSv4 `simalma` writes one store per interferometric configuration and per
total-power dish. Use distinct configuration names and separate per-array
durations where needed. A positive `pwv` writes separate noisy products.

MSv4 imaging with `simanalyze` requires one interferometric observation
with one fixed field and one window. Discovery prefers a noisy product
when both exist. Name the clean product explicitly to image it. Use MSv2
for concatenation, total-power inputs, and analysis plots.

## Import ALMA ASDM and VLA SDM

```python
from casars import tasks

tasks.importasdm(asdm="raw.asdm", vis="scan.ps.zarr", scans="1",
                 outformat="msv4", applyflags=True, flagbackup=False,
                 process_syspower=False)
```

The eager profile handles fixed-field ALMA and legacy VLA interferometric
scans with mixed auto and cross-correlations. Use `flagbackup=False` for
either output. With MSv4, use `process_syspower=False` and either apply
online flags or disable `process_flags`. MSv2 can preserve the command
history and separate row flags. MSv4 carries applied element flags and
reports projection losses, including `FLAG_CMD`, `CALDEVICE` and the full
`SOURCE` table.

Lazy access, Multi-MS, total power, ephemerides, BDF binary flags and
selected scans with `SysCal` rows are outside the current profile.
The [independent ASDM oracle][importasdm-tests] checks the written
visibilities and flags through CASA and XRADIO.

## Import VLA archives

```python
from casars import tasks

tasks.importvla(archivefiles=["AS758_C030425.xp1"], vis="vla.ps.zarr", outformat="msv4")
```

MSv4 imports require J2000 directions and UVW, times representable as
UTC/UNIX, and consistent antenna names and positions. Each archive
occurrence retains a separate observing session. MSv4 loses independent
row flags, `FLAG_CATEGORY`, `SIGMA`, MSv2 history and flag-version
snapshots. Choose MSv2 when those fields are required. The
[archive oracle][importvla-tests] verifies both outputs.

## Re-reference a calibration table

For MSv4, `rerefant` resolves `refant` in the calibration table's antenna
subtable and matches physical identities in the observation by station
and position with agreeing names.

## Smooth calibration tables

For MSv4, `smoothcal` selects named fields from the calibration table
and matches them by name, frame and phase centre. An empty selector
smooths every calibration field without binding identities to the store.

## Solve time-binned gains

For MSv4 gain calibration use `gaintype="G"` and an explicit unpolarized
point source such as `smodel=[1, 0, 0, 0]`. Set `solint` to a positive
duration for time bins or `"inf"` for one solution per scan within each
observation, field and spectral window. This route
uses stored weights, fixed fields and decimal scan numbers. Select whole
windows or one contiguous channel range per window, such as `spw="0:1~4"`.
The calibration table records the selected frequency span. Use MSv2 for
strided or disjoint channel ranges within a window.
Each solution group must fit within one partition. The output is a
CASA-format table. Use MSv2 for K delays, GSPLINE fits, prior calibration
tables, integration-length solves or combined scans and windows.

## Solve time-binned bandpass

```python
from casars import tasks

tasks.bandpass(
    vis="target.ps.zarr", caltable="bandpass.cal", bandtype="B", solint="60s",
    combine="", smodel=[1, 0, 0, 0], refant="0", minblperant=2, fillgaps=0,
)
```

For MSv4, use `combine=""` and a positive duration or `solint="inf"`
for a full scan. Each partition is solved over its full channel axis.
Keep prior calibrations
and solution-averaging controls at defaults. Use MSv2 for BPOLY, append,
combined windows, frequency binning or gap filling.

## Prescribe calibration values

`gencal` resolves the antenna and window selectors in the MSv4 observation's
namespace. With `caltype="antpos"`, supply explicit antennas and three
offsets per antenna. `antposvla` rotates the offsets from VLA coordinates to
ITRF. Automatic and file-based offsets, and the VLA-specific troposphere
check that needs `OBSERVATION.TIME_RANGE`, require MSv2.

## Write a calibration listing

`listcal` resolves selectors in the MSv4 observation. Selected field, antenna
and window IDs must identify the same physical entities in the calibration
table, including the channel grids for selected windows. An empty window
selector checks all windows referenced by the solutions.

## Transfer a flux density scale

For MSv4, `fluxscale` binds the calibration table's reference and transfer
fields to unique fixed fields by name and phase centre in the same frame.
XRADIO decimal field suffixes are allowed for unique matches. Incremental
output also checks physical identity at the calibration table's referenced
field, antenna and window IDs before writing.

## Estimate fractional polarization from gains

MSv4 `polfromgain` needs a fixed field and stored receptor angles for
the solved antennas and windows. It checks that the native IDs agree with
the calibration table and returns Stokes fractions keyed by stored field
names.

## Apply calibration tables

MSv4 `applycal` writes calibrated data to `corrected`, seeded from
`base` when needed. `calonly` and `trial` skip flag backup. The task checks
the physical antenna, field and spectral-window identities before mutation.
An explicit `gainfield` or nearest-field selection can map across fields.

## Update and initialize calibration visibilities and weights

- `clearcal` resets `corrected` from `base` and the `model` group when
  present or requested with `addmodel=True`.
- `delmod(scr=True, otf=False)` removes the entire stored model group.
  MSv4 has no MSv2 virtual model keywords.
- `uvsub` subtracts the model from `corrected`, seeding it from `base`
  when necessary. `reverse=True` adds the model back.
- `initweights` uses per-channel MSv4 weights. `statwt(preview=True)` leaves
  weights and flag versions untouched.
- `setjy` and `ft` require `usescratch=True` to write `model`. On MSv4,
  `ft` takes component lists.

## Fit models and solve autocorrelation gains

MSv4 `uvmodelfit` fits a point, Gaussian or disk to one fixed field using
`corrected` or, when absent, `base`. MSv4 `accor` writes time-interval
autocorrelation gains. Both use whole-window selection.

## Split, transform, and concatenate observations

Select the output format independently of the inputs. The default is MSv2,
except when appending to an existing `concatvis`, which uses its format.
Multiple MSv4 data groups in a transform must share flags, weights, UVW
and field grids.

- **Hanning smoothing.** Use `smooth_spw` to smooth only some of the windows
  selected by `spw`. With `datacolumn="all"`, every selected partition
  needs every requested group present in the selection. The DATA-only route
  uses MSv2 sigma-derived or MSv4 stored weights. MODEL-only operations use
  unit weights.
- **Split and transform.** MSv4 uses observation selections and groups.
  Controls reliant on MSv2 layout or native row identities include TaQL,
  MMS creation, `reindex=False`, `ddistart`, and `tileshape`. The
  [transform acceptance cases][transform-format-tests] record supported
  averaging, continuum subtraction, materialization and refusal behavior.
- **Averaging across frequency gaps.** For complete bins of consecutive,
  equal-width channels, `split(width=...)` and
  `mstransform(chanaverage=True, chanbin=...)` with MSv4 input or output
  use the arithmetic mean of the channel centres and sum the signed widths.
  Gaps add no bandwidth. Exporting these bins to MSv2 with `split(width=1)`
  keeps these labels. Averaging entirely in MSv2 follows CASA 6.7.6.14 and
  uses the midpoint and span of the outer edges, including gaps. Both paths
  use the lower of the first and last bins' edge midpoints as the reference
  frequency, even on a descending axis.
- **Channel strides.** Without averaging, `spw="0:0~7^2"` selects channels
  0, 2, 4 and 6. With MSv4 input or output, each keeps its original centre
  and width. The MSv2-only path and CASA 6.7.6.14 use the full stride span
  for the channel labels. To keep the sampled centres and widths across
  both formats, list the channels explicitly as `spw="0:0;2;4;6"`.
- **Spectral regridding.** With MSv4 input or output, changing TOPO, BARY
  or LSRK requires one selected partition, a fixed J2000 or ICRS field
  and a known observatory. The first selected acquisition anchors the
  reference grid and each acquisition uses its own epoch. Separate
  regridding from Hanning smoothing, time averaging and continuum
  subtraction. Pre-regrid channel averaging uses one group at a time.
- **Concatenation.** Mixed MSv2 and MSv4 inputs are supported. The task
  retains distinct field and window identities within `dirtol` and `freqtol`,
  applies `visweightscale`, and checks the existing store's format on append.

### Single-dish weights

For MSv4 input, `sdsmooth` and `tools.singledishms().smooth` publish MSv4
output. Use a name such as `smooth.ps.zarr`. Supply a total-power store
containing only autocorrelations. Smoothing uses the stored channel
weights, preserves flags and treats flagged input samples as zero.

MSv2 can carry distinct `SIGMA_SPECTRUM` and `WEIGHT_SPECTRUM` values.
MSv4 conversion can discard the former. To reproduce CASA smoothing of
observed DATA when those columns disagree, prepare the base group with
inverse squared observed sigmas. For corrected data use the corrected
weights. Float-only spectra, mixed baselines and simultaneous time or
polarization averaging still require MSv2 (#2600).
