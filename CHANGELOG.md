# Changelog

All notable high-level changes to `casa-rs` are summarized in this file.

## [Unreleased] — since `v1.0.0-rc1`

- **Added `deconvolve` task:** Native image-domain deconvolution supporting Högbom, Clark, ClarkStokes, Multiscale, and multi-term `mtmfs` modes across single fields, cubes, full-Stokes images, masks, and startmodels.
- **CASA compatibility & release qualification:** Documented unimplemented CASA tasks in the compatibility reference and README, vendored the remaining upstream CASA 6.7.6.14 test suites for implemented tasks and tools, and added a unified release-qualification runner.
- **Imaging, calibration, and PlotMS improvements:** Faster image restoration, expanded Metal imaging coverage, improved VLA calibration/beam handling and `immath`/`immoments`/weighting parity, and additional PlotMS plotting modes.
- **Storage, memory, and casacore interoperability:** Bounded-memory streaming for MeasurementSet and table I/O and conversions, plus tighter on-disk casacore metadata and shape interoperability.
- **Diagnostics and packaging:** Clearer CASA-compatible parameter and input-path error reporting, along with measures setup and wheel-only release packaging fixes.

## [1.0.0-rc1]

- Initial `1.0` release candidate featuring native Rust MeasurementSet (`MSv2` and `MSv4`), calibration, flagging, simulation, image analysis, synthesis imaging, PlotMS data rendering, and CASA Python task/tool interfaces.
