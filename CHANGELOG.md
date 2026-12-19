# Changelog

All notable high-level changes to `casa-rs` are summarized in this file.

## [1.0.0] — first stable release

- [Install 1.0.0](https://github.com/bglenden/casa-rs/blob/v1.0.0/docs/install.md)
  on Apple silicon or Linux x86-64 with CPython 3.10–3.12. This release
  uses the same implementation and dependencies as `v1.0.0-rc3`. The wheels
  and source distribution carry the final version.
- The [20-guide comparison](https://github.com/bglenden/casa-rs/blob/codex/1.0-rc3-evidence/docs/tutorial-parity/artifacts/rc3/comparison.md)
  records the CASA 6.7.6.14 results, timings and known differences.
- On cubes with per-plane restoring beams, `imstat` can omit `flux`.
  The [correction](https://github.com/bglenden/casa-rs/pull/2820) is in
  the 1.1 series. Treat a missing value as unavailable.

## [1.0.0-rc3] — since `v1.0.0-rc2`

- Added [20 CASA Guide scripts](tutorials/README.md) and a paired comparison
  runner for CASA 6.7.6.14. The [comparison notes](docs/tutorial-parity/rc3.md)
  distinguish verified products, unsupported steps and numerical differences.
- Corrected correlation flags in cube weighting, restored saved masks on
  supported Högbom cube restarts, and preserved aligned masks in feathering.
- Added automatic map geometry, field selection and pointing interpolation
  for total-power imaging. Extended the calibration, flagging and PlotMS
  paths used in the ALMA and VLA guides.
- Bounded memory for large flagging and plotting batches. Kept donor
  metadata and separate raw ASDM tables with provenance when combining
  supported MSv2 inputs.
- Corrected PlotMS autoscaling for equal axis limits and enabled time-averaged
  visibility ratios against UV distance. Fixed finite-interval gain grouping
  across missing scans. When one scan and field are selected,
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
- Preserved mixed table edits and published row counts on append.
  Repeated spectral-window selections retain all channel ranges.
  Omitted calibration mappings stay independent across calls.
- Preserved gridding memory metadata on standalone deconvolution products.
  For a native AW cache from a different request, choose another cache
  directory or request `native_cf_policy="regenerate"` explicitly.
  `generate-missing` now leaves the mismatched cache intact.
- Fixed restoring-beam Levenberg–Marquardt step validation and circular fallback
  handling, allowed uncapped CLEAN cubes to pass preflight when stopping early,
  and updated Linux FFTW plan-memory accounting within the 32 MiB plan cache.
- Applied the `.residual.tt0` primary-beam validity mask when finding the
  peak positive residual for MT-MFS `.alpha` and `.alpha.error` spectral-index
  cutoffs on fresh and restarted runs, matching CASA's
  `SIImageStoreMultiTerm::calculateAlphaBeta`.

### Trying RC3

After publication, use CPython 3.10–3.12 on Linux x86-64 (glibc 2.17 or
later) or Apple silicon. These commands install the wheel with plotting
support and fetch the matching scripts. The scripts live in the checkout.

```sh
python3.12 -m venv "$HOME/venvs/casars-rc3"
source "$HOME/venvs/casars-rc3/bin/activate"
python -m pip install --prefer-binary --only-binary=casa-rs-python \
  --find-links https://github.com/bglenden/casa-rs/releases/expanded_assets/v1.0.0-rc3 \
  'casa-rs-python[plot]==1.0.0rc3'
python -c 'import casars; print(casars.__version__)'
export CASA_RS_MEASURESPATH="$HOME/.casa-rs/rc3-data"
casars-update-measures --data-dir "$CASA_RS_MEASURESPATH"
git clone --depth 1 --branch v1.0.0-rc3 https://github.com/bglenden/casa-rs.git casa-rs-rc3
cd casa-rs-rc3
```

Start with the [disk simulation](https://github.com/bglenden/casa-rs/blob/v1.0.0-rc3/tutorials/README.md).
It uses the included FITS input and produces images and plots. Then try
the TW Hya automask restart, or check flags, calibrated visibilities and
restored images on a disposable copy of your own MS. Keep your original
observations separate. Use `deactivate` and reactivate the previous
environment to [roll back](https://github.com/bglenden/casa-rs/blob/v1.0.0-rc3/docs/install.md).

The [comparison notes](https://github.com/bglenden/casa-rs/blob/v1.0.0-rc3/docs/tutorial-parity/rc3.md)
cover differences in long CLEAN runs, mask boundaries and data selection.
The M100 raw single-dish import and the optional 1.1 steps remain outside
1.0. Please [report problems](https://github.com/bglenden/casa-rs/issues/new)
with the OS, Python and package versions, guide or minimal reproducer,
input identifier, CPU or Metal backend, expected result and observed
result. Include a sanitized log and the CASA version when comparing.

## [1.0.0-rc2] — since `v1.0.0-rc1`

- **Added `deconvolve` task:** Native image-domain deconvolution supporting Högbom, Clark, ClarkStokes, Multiscale, and multi-term `mtmfs` modes across single fields, cubes, full-Stokes images, masks, and startmodels.
- **CASA compatibility & release qualification:** Documented unimplemented CASA tasks in the compatibility reference and README, vendored the remaining upstream CASA 6.7.6.14 test suites for implemented tasks and tools, and added a unified release-qualification runner.
- **Imaging, calibration, and PlotMS improvements:** Faster image restoration, expanded Metal imaging coverage, improved VLA calibration/beam handling and `immath`/`immoments`/weighting parity, and additional PlotMS plotting modes.
- **Storage, memory, and casacore interoperability:** Bounded-memory streaming for MeasurementSet and table I/O and conversions, plus tighter on-disk casacore metadata and shape interoperability.
- **Diagnostics and packaging:** Clearer CASA-compatible parameter and input-path error reporting, along with measures setup and wheel-only release packaging fixes.

## [1.0.0-rc1]

- Initial `1.0` release candidate featuring native Rust MeasurementSet (`MSv2` and `MSv4`), calibration, flagging, simulation, image analysis, synthesis imaging, PlotMS data rendering, and CASA Python task/tool interfaces.
