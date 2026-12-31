# Changelog

All notable high-level changes to `casa-rs` are summarized in this file.

## [1.3.0-rc1] — since [1.2.0](https://github.com/bglenden/casa-rs/releases/tag/v1.2.0)

Milestone 1.3 RC1 focuses on casacore/CASA hardening, bounded-memory table and
TaQL paths, measures/quanta/coordinate correctness, and MS spectral offset
fidelity. [Install 1.3.0-rc1](docs/install.md) in a separate environment to
keep your previous version available.

- **Hardened casacore storage, tables, and TaQL.** Integrates P0 Waves 1–2
  (#3394), bounded 32 KiB block-grouped nested `RefTable` exports (#3056),
  unified masked `MEDIAN`/`FRACTILE` and mixed-unit normalization (#3067,
  #3215), static vs row-dependent TaQL `WHERE` Boolean guards and datetime
  parsing fixes (#3058), and per-cell `MEAN`/`AVG(array)` plus grouped
  `ORDER BY`/`OFFSET`/`LIMIT` after `HAVING` (#3200, #3064).
- **Measures, quanta, coordinates, and MS spectral offsets (Wave 3C, #3440).**
  Restricts `meas.doppler`/`meas.redshift` unitless overloads to `Int | Float`
  (#3048); adds O(1) DE200 grid/layout validation and removes redundant
  manifest scans (#3065); aligns `MeasIERS::get` predicted-row handoff on the
  final measured UTC day (#3070); fixes checked calendar parsing and incomplete
  ISO rejection (#3071); resolves nested same-frame RV/Doppler offsets and
  requires explicit frames across frames (#3054); resolves and preserves
  `ITRF`/`WGS84` position offsets across `obs_info`, spectral conversion, and
  `synthesis_params` (#3195); and preserves fixed/variable MSv2 `reffreq`
  spectral offsets with zero-clone `MEASINFO` parsing (#3323).
- **Earlier R1.3 fixes on `release/1.3`.** Includes Wave 3A (#3424: #2959,
  #2962, #2972, #3100 NaN hinges-fences rejection, #3101 `int64` ndarray
  indices, #3324), #3047 (#3422), #3020 paged-mask rename handling, and #3392
  read-only `0444` table-mutation refusal without leaving partial writes.
- **Direct Boolean `StManAipsIO` layout warning (retained).** Releases before
  `1.1.1` and `1.2.0-rc1` can misread or miswrite fixed-shape Direct Boolean
  arrays; keep originals, avoid in-place edits, and recreate affected tables
  from source. See
  [legacy Direct Boolean arrays](libs/casacore/casa-tables/README.md#legacy-direct-boolean-arrays).
- **RC1 caveats and deferred items.** Qualified on Apple M2 (24 GB) and hosted
  Linux CI (`scope=release`); full Apple M4 CASA oracle baseline (#2871) and
  bare-metal Linux x86_64 AVX2/scalar timing (#2859) remain open RC1 caveats.
  Clean POSIX `0444` refusal (#3392) is retained. Deferred to RC2/1.4: #2965,
  P2 items (#3210, #2979, #3205, #3388), and later #3394 P0 Waves 3–4+ on
  `main` (`708e9fe7b`, `b5c62372d`).

## [1.2.0] — since [1.1.0](https://github.com/bglenden/casa-rs/releases/tag/v1.1.0)

Final `1.2.0` is promoted from
[1.2.0-rc3](https://github.com/bglenden/casa-rs/tree/v1.2.0-rc3) with no code,
dependency, or packaging changes; all six wheels and the source distribution
are rebuilt with the final version. [Install 1.2.0](docs/install.md) in a
separate environment to keep your previous version available.

- **27/27 CASA Guides & M100 single-dish unblocked.** All 27 executable CASA
  Guides pass with zero failures and zero deferred guides, including
  `alma_m100_band3_singledish` (#2841, #2861). The 27-guide performance figures
  below remain from RC1 qualification (`5.54×` aggregate / `3.33×` median
  faster than `1.1`, `11.33×` aggregate / `9.05×` median faster than CASA
  6.7.6-14 on Apple M2 across the 26 paired guides; see
  [docs/tutorial-parity/1.2.md](docs/tutorial-parity/1.2.md)).
- **W-stacking, Metal, and AVX2 performance.** Improved `wgridder` widefield
  engine with fused streaming `savemodel`, zero-atomic `bin_tile` full-Stokes
  Metal kernels, `x86_64` AVX2+FMA gridding/degridding, parallelized flagging,
  calibration, and PlotMS aggregation, and reduced MS I/O copies.
- **Selected MSv2 imaging weight binding (#3384, #3407).** Bound imaging
  weights from the selected integrations after surveying selected `MAIN` rows
  and before admitting payload reads, preserving the physical row grid for
  writeback and refusing interior missing `WEIGHT_SPECTRUM` cells in mixed
  selections. Addresses #3365.
- **Direct Boolean `StManAipsIO` layout fix & legacy table warning.** Retains
  the `1.2.0-rc2` byte-aligned row layout fix. Releases before `1.1.1` and
  `1.2.0-rc1` can misread or miswrite fixed-shape Direct Boolean arrays; keep
  originals, avoid in-place edits, and recreate affected tables from source.
  When two layouts fit the same bytes, `1.2.0-rc2` and later use CASA's
  interpretation. See
  [legacy Direct Boolean arrays](libs/casacore/casa-tables/README.md#legacy-direct-boolean-arrays).
- **Multi-MS `clearcal` lock handoff (#2876).** Retains the Python `clearcal`
  Multi-MS lock reservation handoff included since `1.2.0-rc2`.

## [1.2.0-rc3] — since [1.2.0-rc2](https://github.com/bglenden/casa-rs/tree/v1.2.0-rc2)

- Bound MSv2 imaging weights from the selected integrations (#3384) after
  surveying selected `MAIN` rows and before admitting payload reads. Preserves
  the physical row grid for writeback, refuses interior missing
  `WEIGHT_SPECTRUM` cells in mixed selections, and bounds mixed-batch reads by
  reading each weight column once and broadcasting only scalar rows. Addresses
  #3365.
- Retains the 1.2.0-rc2 Direct Boolean `StManAipsIO` layout fix and legacy
  table warning below, plus the #2876 `clearcal` Multi-MS lock reservation
  handoff. The 27-guide performance figures remain from RC1 qualification.

## [1.2.0-rc2] — since [1.2.0-rc1](https://github.com/bglenden/casa-rs/tree/v1.2.0-rc1)

- Fixed reads, writes and selected updates of fixed-shape Direct Boolean
  arrays in `StManAipsIO`. Each row now starts on a byte boundary, as in CASA.
  Releases before 1.1.1 and 1.2.0-rc1 can misinterpret these flags. Preserve
  affected tables and recreate them from source before editing. Some older
  files have [ambiguous flag values](libs/casacore/casa-tables/README.md#legacy-direct-boolean-arrays).
  The performance figures below describe the RC1 qualification runs.

## [1.2.0-rc1] — since [1.1.0](https://github.com/bglenden/casa-rs/releases/tag/v1.1.0)

Milestone 1.2 focuses on end-to-end performance, memory discipline, single-dish
total-power unblocking, and scientific parity across all 27 executable CASA
Guides.
- **Tutorial suite performance & qualification (27/27 guides, 0 deferred, 0 fail).**
  On the same 24 GB Apple M2 Mac mini across all 26 paired CASA Guides, total
  runtime dropped from **78,390.62 s (21.78 h)** for CASA 6.7.6-14 and
  **38,286.38 s (10.64 h)** for `casa-rs` 1.1 to **6,916.06 s (1h 55m 16s)** —
  **5.54× aggregate** (**3.33× median**) faster than `casa-rs` 1.1 and
  **11.33× aggregate** (**9.05× median**) faster than CASA 6.7.6-14, with
  **0** process swaps and **282/282** verified non-blank native PNG plots
  (**7,369.02 s** across all 27 guides including M100 single-dish). On Apple
  M4 (32 GB), all 27 guides finished in **3,584.41 s (59m 44s)** with **0**
  swaps, and the 8 guides with same-host M4 CASA oracles ran **8.02×
  aggregate** (**6.49× median**) faster than CASA (`5,955.65 s → 742.26 s`;
  full 27-guide M4 CASA baseline tracked in #2871). See the
  [1.2 comparison overview](docs/tutorial-parity/1.2.md) and
  [full 27-guide comparison report](docs/tutorial-parity/artifacts/1.2/comparison.md).
- **ALMA total-power single-dish unblocked (`alma_m100_band3_singledish`).**
  Guide #27 moved from `Deferred` in 1.1 to full 9-Execution-Block parity
  (#2841, #2861). Native `importasdm` now handles `asis`, `bdfflags`, and
  `flagbackup` for total-power MSv2 imports and matches CASA's
  `(time_ns / 86_400e9) * 86_400.0` integration timestamp rounding, reducing all
  four final cube NRMS errors by more than 100× to `1.03e-5..2.00e-5` (`0` mask
  diffs, `10/10` MSs, `19/19` caltables, `7/7` PNGs; **5.88×** faster than M4
  CASA in the full sweep, **7.20×** quiet). See
  [alma-m100-singledish.md](docs/tutorial-parity/alma-m100-singledish.md).
- **Widefield W-stacking (`wgridder`) & Metal imaging.** Added an improved
  W-stacking widefield engine with fused single-traversal streaming `savemodel`
  (#2838, #2864, #2866), zero-atomic `bin_tile` full-Stokes Metal Spheroidal-7
  kernels (#2837, #2863), deterministic `svd_hi` publishing (#2862), half-plane
  full-Stokes IQUV FFTs, an explicit GPU backend lease seam (#2840, #2857), and
  an exact `1e-6` Parseval/L1 mosaic convolution-function support bound (#2865).
  On the 24 GB M2 Mac mini, `vla_3c129_pband_continuum` now runs in
  **1,764.36 s** (**8.41×** vs 1.1, **17.18×** vs CASA, `0` spills; **749.65 s**
  on M4), while `vla_3c75_polarization` runs in **1,562.73 s** (**5.13×** vs
  1.1, **13.46×** vs CASA; **844.57 s** on M4).
- **CPU, x86_64 SIMD, calibration, flagging, PlotMS, and MS I/O.** Added
  `x86_64` AVX2+FMA gridding and degridding kernels (#2839, #2856), parallelized
  flagging (`tfcrop`, `rflag`, `clip`, `manual`), calibration (`gaincal`,
  `bandpass`, `applycal`, `sdcal`, `sdbaseline`), and PlotMS aggregation, and
  eliminated redundant table reads and copies across `split`, `concat`,
  `mstransform`, `uvcontsub`, and `statwt`.
- **Scientific parity & offline operation.** Per-step MT-MFS residual refresh
  (#2858) and the `4.0`-turn Fresnel W-stacking crossover (#2866) improved
  `vla_g55_imaging` from `93/121` to `100/121` passing images against the
  preserved CASA 6.7.6-14 oracle, while PSF/sumwt fixes improved
  `vla_irc10216_spectral_line` from `15/45` to `25/45`. Added
  `CASA_RS_VLA_ANTPOS_DIR` for fully offline VLA `gencal(caltype="antpos")`
  execution (#2855, [install guide](docs/install.md#offline-vla-antenna-position-baseline-archive))
  and consolidated the CASA Guide replay harness with `--casa-reference-root`
  support (#2845, #2860).

## [1.1.1] — since [1.1.0](https://github.com/bglenden/casa-rs/releases/tag/v1.1.0)

Direct fixed-shape Boolean arrays in `StManAipsIO` now start each row on
a byte boundary, matching CASA. Older files can be ambiguous. Keep originals
and read the [flag safety guidance](README.md#legacy-direct-boolean-arrays)
before updating tables. [Install 1.1.1](https://github.com/bglenden/casa-rs/blob/v1.1.1/docs/install.md)
in a separate environment.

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
[Install 1.1.0](docs/install.md) in a separate environment to keep your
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
