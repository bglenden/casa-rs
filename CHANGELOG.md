# Changelog

All notable high-level changes to `casa-rs` are summarized in this file.

## [1.1.1] — since [1.1.0](https://github.com/bglenden/casa-rs/releases/tag/v1.1.0)

Direct fixed-shape Boolean arrays in `StManAipsIO` now start each row on
a byte boundary, matching CASA. Older files can be ambiguous. Keep originals
and read the [flag safety guidance](README.md#boolean-flags-in-older-tables)
before updating tables. [Install 1.1.1](docs/install.md) in a separate environment.

## [1.1.0] — since [1.0.0](https://github.com/bglenden/casa-rs/releases/tag/v1.0.0)

- The Python package adds 42 CASA tasks, 13 top-level tool classes and
  `casars.tools.msuvbinner`. Try joint single-dish and interferometric
  imaging with `sdintimaging` or run the [synthesis cycle example](frontends/casars-python/examples/synthesis_cycle.py).
- For image cubes with per-plane restoring beams, `imstat` now uses each
  beam area to report integrated flux. Version 1.0.0 could omit the value.
  See the [comparison with CASA](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/irc10216.md).
- Seven new [CASA Guide scripts](tutorials/README.md) bring the total to 27.
  The [comparison report](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md)
  records the measurements, accepted differences and deferred M100 case.

The implementation and dependencies match [1.1 RC1](https://github.com/bglenden/casa-rs/tree/v1.1.0-rc1).
The wheels and source distribution carry the final version.
[Install 1.1.0](https://github.com/bglenden/casa-rs/blob/v1.1.0/docs/install.md) in a separate environment to keep your
previous version available.

### Changes from 1.0 RC2 through 1.1 RC1

Check the [coverage tables](docs/casa-coverage.md) for supported modes
and restrictions. This release targets headless use.

- **Imaging.** Use `sdintimaging` to combine single-dish and interferometric
  data. The [synthesis example](frontends/casars-python/examples/synthesis_cycle.py)
  shows how to run a continuum CLEAN cycle with the individual imaging tools.
  Restoring-beam fits retry singular orientations and match CASA on iteration
  exhaustion, and uncapped CLEAN cubes use actual cycle admissions (#2811).
  Multi-term `.alpha` and `.alpha.error` threshold cutoffs now compute the
  residual peak over the primary-beam-masked residual lattice when `pblimit >= 0`
  on fresh and restarted runs, matching CASA's
  `SIImageStoreMultiTerm::calculateAlphaBeta` (#2814).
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
- **Release tooling.** Added a GitHub tag-object API fallback in
  `scripts/release_candidate.py` so rehearsal artifact reuse works even when
  shallow or `--no-tags` checkouts overwrite the local annotated tag ref
  (#2816).

### Trying 1.1.0

Use CPython 3.10–3.12 on Linux x86-64 (glibc 2.17 or later) or Apple
silicon (macOS 11 or later). These commands install the wheel with plotting
support and fetch the matching scripts in a separate checkout.

```sh
python3.12 -m venv "$HOME/venvs/casars-1.1.0"
source "$HOME/venvs/casars-1.1.0/bin/activate"
python -m pip install --prefer-binary --only-binary=casa-rs-python \
  --find-links https://github.com/bglenden/casa-rs/releases/expanded_assets/v1.1.0 \
  'casa-rs-python[plot]==1.1.0'
python -c 'import casars; print(casars.__version__)'
export CASA_RS_MEASURESPATH="$HOME/.casa-rs/1.1.0-data"
casars-update-measures --data-dir "$CASA_RS_MEASURESPATH"
git clone --depth 1 --branch v1.1.0 https://github.com/bglenden/casa-rs.git casa-rs-1.1.0
cd casa-rs-1.1.0
```

Start with the [disk simulation](https://github.com/bglenden/casa-rs/blob/v1.1.0/tutorials/README.md).
It uses the included FITS input and produces images and plots. Then try
the TW Hya automask restart or line imaging guide, or check flags,
calibrated visibilities and restored images on a disposable copy of your
own MS. Keep your original observations separate. Use `deactivate` and
reactivate the previous environment to
[roll back](https://github.com/bglenden/casa-rs/blob/v1.1.0/docs/install.md).

The [comparison notes](https://github.com/bglenden/casa-rs/blob/v1.1.0/docs/tutorial-parity/1.1-rc1.md)
and the [1.1 RC1 tutorial comparison report](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md)
cover differences in long CLEAN runs, mask boundaries and data selection.
For Antennae Band 7 on the 1.1.0 tag, [stage the verified archive](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/README.md#reproducing-antennae-band-7)
before using `--download`. The original NRAO URL returns HTTP 404.

Headless workflows exclude interactive GUIs, MPI and HPG. The raw M100
single-dish import requires unsupported ASDM options, `vla_leda44055_hi21cm_line`
(#173) remains pending, and `alma_renormalization` (#166) and
`sim_corruptions_tool` are reference-only. Please
[report problems](https://github.com/bglenden/casa-rs/issues/new) with the
OS, Python and package versions, guide or minimal reproducer, input
identifier, CPU or Metal backend, expected result and observed result.
Include a sanitized log and the CASA version when comparing.

## [1.0.0-rc2] — since `v1.0.0-rc1`

- **Added `deconvolve` task:** Native image-domain deconvolution supporting Högbom, Clark, ClarkStokes, Multiscale, and multi-term `mtmfs` modes across single fields, cubes, full-Stokes images, masks, and startmodels.
- **CASA compatibility & release qualification:** Documented unimplemented CASA tasks in the compatibility reference and README, vendored the remaining upstream CASA 6.7.6.14 test suites for implemented tasks and tools, and added a unified release-qualification runner.
- **Imaging, calibration, and PlotMS improvements:** Faster image restoration, expanded Metal imaging coverage, improved VLA calibration/beam handling and `immath`/`immoments`/weighting parity, and additional PlotMS plotting modes.
- **Storage, memory, and casacore interoperability:** Bounded-memory streaming for MeasurementSet and table I/O and conversions, plus tighter on-disk casacore metadata and shape interoperability.
- **Diagnostics and packaging:** Clearer CASA-compatible parameter and input-path error reporting, along with measures setup and wheel-only release packaging fixes.

## [1.0.0-rc1]

- Initial `1.0` release candidate featuring native Rust MeasurementSet (`MSv2` and `MSv4`), calibration, flagging, simulation, image analysis, synthesis imaging, PlotMS data rendering, and CASA Python task/tool interfaces.
