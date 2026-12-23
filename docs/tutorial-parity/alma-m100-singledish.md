# ALMA M100 Band 3 single-dish reduction

Truth class: current descriptive
Last reality check: 2026-12-23
Verification: just docs-check

[Guide revision 42088](https://casaguides.nrao.edu/index.php?title=M100_Band3_SingleDish_6.6.6&oldid=42088) ·
`tutorials/alma_m100_band3_singledish.py` ·
[Data archive](https://bulk.cv.nrao.edu/almadata/public/casaguides/M100_Band3_Single_Dish_6.6.6/) ·
[Issue #2841](https://github.com/bglenden/casa-rs/issues/2841)

## Scope, thresholds, and runtime

This report records the full 9-Execution-Block (9-EB) paired comparison between
CASA 6.7.6-14 and `casa-rs` (commit `a6d98b965a` plus the `importasdm`
timestamp-precision fix in `libs/casacore/casa-ms/src/asdm_import/archive.rs`)
on `tutorials/alma_m100_band3_singledish.py`
using the public uncalibrated ALMA Total Power archive:

| Public archive | Size (bytes) | SHA-256 |
| --- | ---: | --- |
| `M100_Band3_TP_UncalibratedData.tgz` | `5,801,353,526` | `65155c3eee58014cde5ceb4432bc3785a7d5bdc294f1291f0c8820a40a6e32b2` |

Both engines execute all 94 task calls across all 9 science ASDMs
(`importasdm`, `listobs`, `gencal`, `plotbandpass`, `flagdata`, `sdcal`,
`plotms`, `split`, `applycal`, `sdbaseline`, `tsdimaging`, `imcontsub`,
`immoments`, `imstat`, and `msmetadata`) with exit code `0`, zero `task_gaps`,
zero `plotms_errors`, and zero `deferred` steps. Optional third-party
`analysisUtils` calls (`aU.getTPSampling`) and the optional amplitude-calibrator
Jy/K derivation (`CASA_RS_TUTORIAL_RUN_AMPCAL=1`) are omitted identically on
both engines, which both use the guide's published daily Jy/K table and
`maxsize = 253.0` arcsec (`cell = 5.64` arcsec, `imsize = 90`).

Original repository acceptance thresholds are retained unchanged throughout:
normalized RMS (NRMS) `<= 0.001` on numerical arrays, `0` flag, row-flag, and
image-mask disagreements, exact brightness units and coordinate axes, and
`rtol = 1e-3` on `imstat` summaries.

| Engine | Wall time (s) | Speedup vs. CASA | Conditions |
| --- | ---: | ---: | --- |
| CASA 6.7.6-14 | `1,128.93` | `1.00×` | M4 (9 EBs, 94 calls) |
| `casa-rs` (`archive.rs` fix) | `255.89` | `4.41×` | M4 under concurrent swarm load |
| `casa-rs` (quiet baseline, `273_r12w3`) | `156.76` | **`7.20×`** | Quiet M4 (`352.31 s` total CPU) |

### Summary verdict

* **All 27 MeasurementSets** (`9` raw `.ms`, `9` `.ms.cal.split`, `9` `.ms.bl`),
  all `1,227,552` `POINTING` rows, **all 19 calibration tables** (`1` `.ms.tsys`,
  `9` `.ms.nlc`, `9` `.ms.jy`), **`listobs`**, **all 4 final images**
  (`tsdimaging` `.image` and `.weight`, `imcontsub` `.bl`, `immoments` `.integ`),
  and **all 7 PNG figures** (`3` `plotbandpass` + `4` `plotms`) **pass strictly**
  (`<= 2.00e-5` image NRMS, `<= 3.97e-6` calibrated visibility NRMS, `0.0`
  caltable NRMS, `0` flag and mask disagreements).
* **`imstat`** `npts`, `max`, `min`, `rms`, and `sum` pass strictly
  (`4.81e-7`–`2.40e-5` relative difference). Only **`imstat.flux`** exceeds
  `rtol = 1e-3` at **`1.099e-3`–`1.100e-3`**, caused entirely by the documented
  intentional `TheoreticalBeam` SF-kernel beam width (`56.7297"` vs. CASA's
  `56.6986"`, `0.055%` width -> `0.110%` beam area; see
  [CASA behavior notes](<../CASA (C++) bugs.md#tsdimagings-theoretical-beam-models-the-kernels-not-the-gridders>)).

## 1-ULP `importasdm` timestamp root cause and fix

The initial paired run on `a6d98b965a` achieved strict parity on all 27 MSs
(`<= 3.97e-6` NRMS, `0` flag diffs), all 19 caltables (`0.0` NRMS), and all 7
PNGs, yet all 4 single-dish image products initially exceeded `0.001` NRMS
despite `0` mask disagreements (`2.154e-3` `.image`, `2.582e-3` `.weight`,
`2.076e-3` `.bl`, `1.349e-3` `.integ`), with a `+0.0100`-pixel (`+0.056"`)
RA-only centroid shift in `.weight` and `.image`.

Isolation established the exact mechanism:

1. Isolated native `imcontsub` (`0.0` NRMS), `immoments` (`6.04e-10` NRMS), and
   9-EB `tsdimaging` on CASA's 9 `.ms.bl` inputs (`1.96e-5` `.image`,
   `1.08e-5` `.weight`) all passed 50–100× below threshold, proving the
   imaging, baseline-subtraction, and moment tasks were not the source.
2. All `1,227,552` `POINTING` rows across the 9 EBs matched CASA bit-for-bit
   (`time_max = 0.0 s`, `direction_max = 0.000000"`). However, in ALMA M100 TP
   data `MAIN.INTERVAL = 1.008 s = 21 × 0.048 s` (`POINTING.INTERVAL`), so
   every science integration midpoint `MAIN.TIME` lands mathematically
   dead-center on the half-interval boundary between adjacent `48 ms` pointing
   knots (`pt[k] + 0.024 s = pt[k+1] - 0.024 s`). Because
   `MAIN.INTERVAL > POINTING.INTERVAL`, both CASA's `SDGrid::getXYPos`
   (`MSPointingColumns::pointingIndex`) and `casa-rs` (`pointing.rs`) perform
   step-function interval lookup (`|pt[i] - t| <= 0.024 + eps`) rather than
   spline interpolation.
3. `casa-rs` `importasdm` (`libs/casacore/casa-ms/src/asdm_import/archive.rs`)
   previously converted `MAIN.TIME` as `time_ns as f64 * 1e-9`. Because `1e-9`
   rounds up by `+6.23e-17` relative in IEEE-754 binary64, `MAIN.TIME` was
   biased `+1 ULP` (`+9.537e-7 s`) above CASA's
   `ArrayTime(time_ns).getMJD() * 86400.0` (`sdm_cmpt.cc:5665`) on
   `16,395 / 50,900` SPW 3 M100 rows (`3` rows `-1 ULP`), flipping
   `4,768 / 50,900` rows (`9.37%`) across the `0.024 s` tie from `pt[k]` to
   `pt[k+1]` (`+48 ms` / `+0.56"` along the RA raster scan). Similarly,
   `interval_ns as f64 * 1e-9` introduced `2.22e-16 s` drift on `INTERVAL` and
   `EXPOSURE`.
4. Updating `integration_time` in `archive.rs` to match CASA's exact
   `(time_ns as f64 / 86_400_000_000_000.0) * 86_400.0` and
   `interval_ns as f64 / 1_000_000_000.0` formulas reduced `MAIN.TIME`,
   `INTERVAL`, and `EXPOSURE` differences to `0.0 s` across all 9 EBs,
   eliminated all `4,768` pointing knot flips, and dropped every cube product
   by **>100×** to `1.03e-5`–`2.00e-5` NRMS end-to-end.

## MeasurementSet parity (27 MSs across 9 EBs)

### `listobs` and raw imported + `sdcal` MSs (`uid___*.ms`)

`listobs` on `uid___A002_X85c183_X36f.ms` matches identically on fields (`2`:
`J1215+1654`, `M100`), scans (`15`), per-scan row counts (`76,161` total),
spectral window sets, and field/state IDs. (Per-scan `listobs` summary
`IntegrationTime` reflects the known CASA `listobs` averaging convention; raw
`MAIN.INTERVAL` and `MAIN.EXPOSURE` columns agree to `0.0 s`.)

Each raw MS contains 25 variable-shape spectral windows (4-channel WVR,
124-channel pointing, 128-channel Tsys, 4080-channel science, and 1-channel
channel-average windows), so comparison partitions by `DATA_DESC_ID` and keys
by `(TIME, FIELD_ID, ANTENNA1, ANTENNA2)`. Across all 9 raw `.ms` datasets
(`627,670` rows total, `1,227,552` `POINTING` rows):

* `0` sample flag disagreements and `0` row-flag disagreements.
* `DATA NRMS`: `6.04e-23`–`8.90e-23`.
* `CORRECTED_DATA NRMS` (after `sdcal(calmode='ps,tsys,apply')`):
  `3.16e-16`–`5.22e-16`.
* `WEIGHT NRMS`: `7.34e-13`–`1.16e-12`; `SIGMA NRMS`: `8.14e-8`.
* On `uid___A002_X85c183_X36f.ms` (`202,446,660` samples, `188,866,101`
  unflagged): `time_max_abs_s = 0.0`, `uvw_max_m = 5.95e-8`.

### Split + NLC MSs (`.ms.cal.split`) and baselined + Jy/K MSs (`.ms.bl`)

All 9 `.ms.cal.split` datasets (`split` + `gencal(.nlc)` + `applycal`) agree
with `0` flag and `0` row-flag diffs (`DATA` `9.00e-8`–`9.59e-8`,
`CORRECTED_DATA` `1.20e-7`–`1.24e-7`, `WEIGHT` `2.81e-5`–`2.95e-5`, `SIGMA`
`1.53e-5`–`1.56e-5`).

After `sdbaseline(blfunc='poly', order=1)`, PM02 flagging on `X2ab`/`X577`, and
daily Jy/K scaling (`gencal(.jy)` + `applycal`), all 9 final `.ms.bl` inputs to
`tsdimaging` pass strictly in `compare_products.py`:

| MeasurementSet (`.ms.bl`) | Rows | Unflagged samples | Flag / row-flag diffs | `TIME` / `INTERVAL` max diff (s) | `DATA` NRMS | `CORRECTED_DATA` NRMS | `WEIGHT` NRMS | `SIGMA` NRMS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `uid___A002_X85c183_X36f.ms.bl` | 24,456 | 186,347,520 | 0 / 0 | `0.0` / `0.0` | `3.957e-6` | `3.966e-6` | `3.064e-5` | `1.556e-5` |
| `uid___A002_X85c183_X60b.ms.bl` | 24,456 | 186,332,160 | 0 / 0 | `0.0` / `0.0` | `3.964e-6` | `3.970e-6` | `3.036e-5` | `1.540e-5` |
| `uid___A002_X8602fa_X2ab.ms.bl` | 24,456 | 123,601,920 | 0 / 0 | `0.0` / `0.0` | `3.655e-6` | `3.652e-6` | `3.031e-5` | `1.541e-5` |
| `uid___A002_X8602fa_X577.ms.bl` | 24,456 | 123,148,800 | 0 / 0 | `0.0` / `0.0` | `3.296e-6` | `3.294e-6` | `3.068e-5` | `1.557e-5` |
| `uid___A002_X864236_X2d4.ms.bl` | 16,304 | 124,035,840 | 0 / 0 | `0.0` / `0.0` | `3.653e-6` | `3.643e-6` | `3.052e-5` | `1.548e-5` |
| `uid___A002_X864236_X693.ms.bl` | 16,304 | 123,659,520 | 0 / 0 | `0.0` / `0.0` | `3.673e-6` | `3.666e-6` | `3.021e-5` | `1.539e-5` |
| `uid___A002_X86fcfa_X664.ms.bl` | 24,456 | 178,632,960 | 0 / 0 | `0.0` / `0.0` | `3.356e-6` | `3.351e-6` | `3.038e-5` | `1.542e-5` |
| `uid___A002_X86fcfa_X96c.ms.bl` | 24,456 | 178,529,280 | 0 / 0 | `0.0` / `0.0` | `3.474e-6` | `3.474e-6` | `3.004e-5` | `1.527e-5` |
| `uid___A002_X86fcfa_Xd9.ms.bl` | 24,456 | 178,882,560 | 0 / 0 | `0.0` / `0.0` | `3.634e-6` | `3.630e-6` | `3.047e-5` | `1.548e-5` |

## Calibration tables (19 tables)

Every calibration table matches CASA 6.7.6-14 bit-for-bit (`0` flag
disagreements, `0.0` `CPARAM`/`FPARAM` NRMS, `0.0` `SNR` NRMS):

| Calibration table group | Count | Rows per table | Unflagged samples per table | Flag diffs | Parameter NRMS | `SNR` NRMS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `uid___A002_X85c183_X36f.ms.tsys` (`gencal` `tsys`) | 1 | 60 | 15,360 | 0 | `0.0` | `0.0` |
| `uid___*.ms.nlc` (`gencal` `amp`, 3-ant / 2-ant EBs) | 9 | 12 / 8 | 24 / 16 | 0 | `0.0` | `0.0` |
| `uid___*.ms.jy` (`gencal` `amp`, 3-ant / 2-ant EBs) | 9 | 12 / 8 | 24 / 16 | 0 | `0.0` | `0.0` |

## Single-dish cube, baseline subtraction, and moment 0

All 4 image products produced by `tsdimaging`, `imcontsub`, and `immoments`
pass strictly with `0` mask disagreements, identical shapes and brightness
units, and identical direction/spectral WCS reference values, pixels,
increments, projections, and rest frequency (`115.271204 GHz`):

| Product | Shape | Valid pixels | Mask diffs | Pre-fix NRMS (`* 1e-9`) | Post-fix NRMS | `max_abs` | `max_rel` (to peak) | Per-channel NRMS range | Unit |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `M100_TP_CO_cube.spw3.image.image` | `[90, 90, 1, 70]` | 136,080 | 0 | `2.154e-3` | **`1.998e-5`** | `8.032e-4` | `9.585e-5` | `9.95e-6`–`1.96e-4` | `Jy/beam` |
| `M100_TP_CO_cube.spw3.image.weight` | `[90, 90, 1, 70]` | 567,000 | 0 | `2.582e-3` | **`1.864e-5`** | `2.354e-3` | `5.340e-5` | `1.86e-5` | `""` |
| `M100_TP_CO_cube.spw3.image.bl` | `[90, 90, 1, 70]` | 136,080 | 0 | `2.076e-3` | **`1.945e-5`** | `8.986e-4` | `1.038e-4` | `1.06e-5`–`2.48e-4` | `Jy/beam` |
| `M100_TP_CO_cube.spw3.image.integ` | `[90, 90, 1, 1]` | 1,944 | 0 | `1.349e-3` | **`1.035e-5`** | `2.972e-2` | `2.801e-5` | — | `Jy/beam.km/s` |

Isolated controls running native `imcontsub` and `immoments` directly on CASA's
cubes confirm `0.0` NRMS on `.bl` and `6.04e-10` NRMS on `.integ` (`0` mask
diffs).

Two minor metadata differences are documented and do not affect pixel values or
WCS geometry:

* **Restoring beam (`TheoreticalBeam` SF kernel):** `casa-rs` computes
  `56.729745" × 56.729745"` (`PA = 0.0°`) directly from the gridder's own SF
  `KernelTable`, whereas CASA's `sdbeamutil.TheoreticalBeam` approximates the
  SF kernel with SciPy's `pro_ang1(0, 0, 5.356π/2)` and reports
  `56.698573" × 56.698573"` (`PA = 0.000127°`, `5.50e-4` narrower). This
  behavior is documented in
  [CASA behavior notes](<../CASA (C++) bugs.md#tsdimagings-theoretical-beam-models-the-kernels-not-the-gridders>)
  (`#938`).
* **Observation epoch header (`obsdate`):** On multi-EB `tsdimaging`, CASA
  records the final EB's epoch (`MJD 56855.9805725` UTC, 2014-07-17) in the
  image coordinate `obsinfo`, whereas `casa-rs` records the earliest EB's epoch
  (`MJD 56839.9166347` UTC, 2014-07-01). Spectral LSRK channel frequencies and
  pixel values agree to `<= 2.00e-5` NRMS.

### `imstat` summary and documented `imstat.flux` disposition

| Image | Metric | CASA 6.7.6-14 | `casa-rs` | Relative diff | Status |
| --- | --- | ---: | ---: | ---: | --- |
| `M100_TP_CO_cube.spw3.image.image` | `npts` / `max` / `min` / `rms` / `sum` | `136,080` / `8.379900` / `-0.878113` / `1.287986` / `63,738.54` | `136,080` / `8.379887` / `-0.878116` / `1.287985` / `63,738.43` | `0.0`–`3.19e-6` | PASS |
| `M100_TP_CO_cube.spw3.image.image` | `flux` (Jy) | `2,784.6642` | `2,781.5999` | `1.100e-3` | Known disposition (`#938`) |
| `M100_TP_CO_cube.spw3.image.bl` | `npts` / `max` / `min` / `rms` / `sum` | `136,080` / `8.655355` / `-0.776497` / `1.358052` / `81,079.61` | `136,080` / `8.655333` / `-0.776495` / `1.358051` / `81,079.57` | `4.81e-7`–`2.64e-6` | PASS |
| `M100_TP_CO_cube.spw3.image.bl` | `flux` (Jy) | `3,542.2758` | `3,538.3824` | `1.099e-3` | Known disposition (`#938`) |
| `M100_TP_CO_cube.spw3.image.integ` | `npts` / `max` / `min` / `rms` / `sum` | `1,944` / `1,061.3472` / `-10.945032` / `286.63135` / `405,398.05` | `1,944` / `1,061.3408` / `-10.944769` / `286.63090` / `405,397.86` | `4.82e-7`–`2.40e-5` | PASS |
| `M100_TP_CO_cube.spw3.image.integ` | `flux` (Jy·km/s) | `3,542.2758` | `3,538.3824` | `1.099e-3` | Known disposition (`#938`) |

Because `flux = sum / (beam_area / pixel_area)` and `sum` agrees to
`4.8e-7`–`1.8e-6`, the `1.099e-3`–`1.100e-3` `imstat.flux` difference equals
`(56.729745 / 56.698573)^2 - 1 = 1.100e-3` to four significant digits. The
comparator keeps its original `rtol = 1e-3` threshold and records these three
`imstat.flux` entries under `known_disposition_products` in `registry.json`.

## Plots (7/7 paired PNGs pass)

All 7 PNG figures emitted by CASA 6.7.6-14 and `casa-rs` pass validation with
matching pixel dimensions and non-blank content, and were visually inspected
side-by-side:

| Plot | Task | Size (px) | Visual verification |
| --- | --- | --- | --- |
| `uid___A002_X85c183_X36f.ms.tsys.plots.overlayTime/*.DA61.spw09.png` | `plotbandpass` | `864 × 648` | All 4 SPWs (`9,11,13,15`), `XX`/`YY` Tsys curves, 5 time overlays, PWV `1.67 mm` ATM transmission curve, and FDM bars match CASA |
| `uid___A002_X85c183_X36f.ms.tsys.plots.overlayTime/*.PM03.spw09.png` | `plotbandpass` | `864 × 648` | Same |
| `uid___A002_X85c183_X36f.ms.tsys.plots.overlayTime/*.PM04.spw09.png` | `plotbandpass` | `864 × 648` | Same |
| `vis.png` & `vis_Scan6,7,9,10,12,13,15.png` | `plotms` | `751 × 567` | All 7 M100 scan panels (`6,7,9,10,12,13,15`) in SPW 23 match amplitude envelopes and CO J=1-0 line peak |
| `vis_bl.png` & `vis_bl_Scan6,7,9,10,12,13,15.png` | `plotms` | `751 × 567` | Post-`sdbaseline` scan panels in SPW 3 match flattened baseline envelopes and CO J=1-0 line peak |

Minor follow-up polish noted during visual inspection: native `plotbandpass`
and multi-panel `plotms` subplot titles use a slightly larger font than CASA,
causing adjacent subplot titles to overlap slightly without affecting the data
panels.

## Verified CASA 6.7.6-14 compact oracle archive

The full CASA working directory occupies `78 GB` across 27 raw and intermediate
MeasurementSets (all verified live against `casa-rs` above). A compact
`2.10 MiB` (`2,200,509` bytes, `573` files) verified CASA 6.7.6-14 oracle
archive (`casa_compact.tar.gz`, SHA-256
`d3a17bbbb34cd3e1b603bae122e86c62288c20d7f942691f754261f7914a62da`) containing
all 4 final images, all 19 calibration tables, all 7 PNG figures, `listobs`,
`summary.json`, `casa.log`, the pinned tutorial script, and
`oracle_manifest.json` is archived at
`/Volumes/home/casa-rs/tutorial-data/oracles/r12/alma_m100_band3_singledish/`.
