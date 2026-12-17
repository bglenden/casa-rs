# Changelog

All notable high-level changes to `casa-rs` are summarized in this file.

## [1.1.0-rc1] — since `v1.0.0-rc2`

Compared with 1.0 RC2, the Python package exposes 42 additional CASA tasks,
13 additional top-level tool classes and the `casars.tools.msuvbinner`
submodule. Check the [coverage tables](docs/casa-coverage.md) for supported
modes and restrictions. This release targets headless use.

- **Imaging.** Use `sdintimaging` to combine single-dish and interferometric
  data. The [synthesis example](frontends/casars-python/examples/synthesis_cycle.py)
  shows how to run a continuum CLEAN cycle with the individual imaging tools.
  Restoring-beam fits retry singular orientations and match CASA on iteration
  exhaustion, and uncapped CLEAN cubes use actual cycle admissions (#2811).
- **Calibration.** When one scan and field are selected,
  `solint='inf'` keeps early integrations in the same solution as the
  rest of their spectral window, even when windows start at different times.
  Gain solves reject intervals with no measurable signal and retain
  exact fits to nonzero data. Delay and bandpass solution times include
  partially flagged baselines with a zero median channel weight.
  `smoothcal` follows CASA's lower-median rule for series longer than
  100 rows, including sparsely populated smoothing windows.
- PlotMS keeps observations and arrays separate in time-averaged
  channel plots by spectral window. Large spectra use file-backed
  coordinates and draw every point in batches.
- **PlotMS and deconvolution.** Plot time-averaged visibility ratios
  against UV distance. Standalone `deconvolve` products retain the
  memory estimates recorded in the gridded reference image.
- **Image analysis.** Fit sources with `imfit`, extract spectra with
  `specflux` and fit rotation measures with `rmfit`. Rotation measure
  statistics are independent of the preceding spectrum. See the
  [comparison with CASA](docs/CASA%20%28C%2B%2B%29%20bugs.md#rotation-measure-fit-statistics-can-depend-on-the-previous-spectrum).
- **MeasurementSets.** Combine MSv2 inputs with `concat`, change phase
  centres with `phaseshift` and inspect visibility statistics with `visstat`.
  For supported inputs, `concat` preserves remappable donor metadata and
  keeps each input's ASDM tables separate with provenance. See the
  [format matrix](docs/python/measurement-sets.md#python-format-support)
  for MSv2 and MSv4 restrictions.
- **Performance.** Metal gridding now combines only the active region of
  each grid. The [512-channel comparison](suites/perf/imager/evidence/issue827-l1.md)
  reports timings and the accepted differences in CLEAN models, residuals
  and convergence. All 512 restored planes met the image tolerance.
- **CASA Guide tutorials & parity fixes.** Added 27 executable Jupytext CASA
  Guide scripts under [`tutorials/`](tutorials/README.md), a paired CASA
  6.7.6.14 comparison runner with HTML summary reports, and shared imaging,
  flagging, calibration, feathering, and PlotMS parity fixes (#2804, #2805,
  #2806, #2807).

## [1.0.0-rc2] — since `v1.0.0-rc1`

- **Added `deconvolve` task:** Native image-domain deconvolution supporting Högbom, Clark, ClarkStokes, Multiscale, and multi-term `mtmfs` modes across single fields, cubes, full-Stokes images, masks, and startmodels.
- **CASA compatibility & release qualification:** Documented unimplemented CASA tasks in the compatibility reference and README, vendored the remaining upstream CASA 6.7.6.14 test suites for implemented tasks and tools, and added a unified release-qualification runner.
- **Imaging, calibration, and PlotMS improvements:** Faster image restoration, expanded Metal imaging coverage, improved VLA calibration/beam handling and `immath`/`immoments`/weighting parity, and additional PlotMS plotting modes.
- **Storage, memory, and casacore interoperability:** Bounded-memory streaming for MeasurementSet and table I/O and conversions, plus tighter on-disk casacore metadata and shape interoperability.
- **Diagnostics and packaging:** Clearer CASA-compatible parameter and input-path error reporting, along with measures setup and wheel-only release packaging fixes.

## [1.0.0-rc1]

- Initial `1.0` release candidate featuring native Rust MeasurementSet (`MSv2` and `MSv4`), calibration, flagging, simulation, image analysis, synthesis imaging, PlotMS data rendering, and CASA Python task/tool interfaces.
