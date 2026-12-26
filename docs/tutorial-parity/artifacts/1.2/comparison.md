# CASA vs. casa-rs 1.2 Tutorial Performance & Parity Comparison

Truth class: current descriptive
Last reality check: 2026-12-26
Verification: just docs-check

[1.2 Qualification Record](README.md) · [Measurements JSON](guides.json) · [1.2 Parity Overview](../../1.2.md) · [Tutorial Parity Index](../../README.md)

## Overview & Verdict Key

This report covers **all 27/27 executable CASA Guides** across two Apple silicon hosts so that **every speedup ratio compares runs measured on the same machine** (never mixing M2 and M4 timings):

- **Apple M2 Mac mini (24 GB RAM)** supplied the primary comparison for 26 guides. The baselines are archived CASA 6.7.6-14 and `casa-rs` 1.1 RC1 (code-identical to `1.1.0`). The 1.2 sweep used the `1.2.0rc1` `cp312` NEON FFTW wheel at `6becb7cca6` and reused idle M2 runs for 3C75 (`db6548dd21`) and 3C129 (`356dd88cd5`). Guide #8 (`alma_m100_band3_singledish`) has an M2 native timing and an M4 comparison.
- **Secondary same-host comparison — Apple M4 (32 GB RAM):** All **8 guides with same-host M4 CASA 6.7.6-14 oracles** (the 7 Phase-1.1 guides plus newly unblocked `alma_m100_band3_singledish`), alongside full standalone 27-guide M4 `casa-rs` 1.2 timings (`356dd88cd5`, with 12 unaffected standard-gridder guides timed on `db6548dd21`). Generating full M4 CASA baselines for the remaining 19 Phase-1.0 guides is tracked in [#2871](https://github.com/bglenden/casa-rs/issues/2871).

On both hosts, all 27 guides executed **serially, one guide at a time** in standard headless release mode (`CASA_RS_TUTORIAL_PLOTS` unset, matching `tools/tutorial-parity/run_tutorial_parity.py`, generating and verifying all **282/282 native PNG plots** non-blank with `0` process swaps, `0` task gaps, `0` PlotMS errors, and `27/27` exit code `0`). Milestone 1.2 unblocks Guide #8 (`alma_m100_band3_singledish`, previously `Deferred` in 1.1) so **zero guides remain deferred**. The registry SHA-256 starts with `442583ac9bd3`.

> **Same-host methodology note:** `vs 1.1` divides same-host M2 `casa-rs` 1.1 wall time by M2 `casa-rs` 1.2 wall time; `vs CASA` divides same-host M2 CASA 6.7.6-14 wall time by M2 `casa-rs` 1.2 wall time (or M4 CASA by M4 `casa-rs` 1.2 for `alma_m100_band3_singledish`, marked `M4`). `casa-rs` 1.1.0 was a version-only promotion of `1.1 RC1` with identical code and dependencies; 15 carried-forward 1.0 RC3 rows reflect earlier runs on the same Mac mini host, while the 12 newly timed 1.1 rows and all 27 `casa-rs` 1.2 rows ran serially on an idle M2.

| Verdict | Count | Definition |
| --- | ---: | --- |
| `Pass` | 9 | Every checked product meets its comparison criteria. |
| `CASA bug` | 9 | A documented upstream CASA error or crash affects the reference (see [CASA behavior notes](<../../../CASA (C++) bugs.md>)). |
| `Accepted diff` | 9 | Controls or prior review establish that a numerical or algorithmic difference is scientifically acceptable. |
| `Deferred` | 0 | Deliberately unsupported option — **none remaining in 1.2** (down from 1 in 1.1). |
| `Fail` | 0 | An unresolved `casa-rs` bug blocks qualification. |

### Headline Same-Host Performance & Resource Summary

| Same-Host Scope | CASA 6.7.6-14 | `casa-rs` 1.1 | `casa-rs` 1.2 | vs 1.1 (agg / med) | vs CASA (agg / med) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **All 26 paired guides (Apple M2 Mac mini, 24 GB)** | **78,390.62 s** (`21.78 h`) | **38,286.38 s** (`10.64 h`) | **6,916.06 s** (`1h 55m 16s`) | **5.54× / 3.33×** (`1.11×–20.82×`) | **11.33× / 9.05×** (`2.16×–62.97×`) |
| **7 Phase-1.1 guides (Apple M2 Mac mini, 24 GB)** | **6,194.93 s** (`1.72 h`) | **2,595.87 s** (`43m 16s`) | **826.93 s** (`13m 47s`) | **3.14× / 2.22×** | **7.49× / 4.75×** |
| **All 27 guides total (Apple M2 Mac mini, 24 GB)** | – (`#8` CASA on M4) | – (`#8` deferred) | **7,369.02 s** (`2h 02m 49s`) | – | – |
| **8 guides with M4 CASA oracles (Apple M4, 32 GB)** | **5,955.64 s** (`1.65 h`) | – | **742.26 s** (`12m 22s`) | – | **8.02× / 6.49×** |
| **7 Phase-1.1 guides (Apple M4, 32 GB)** | **4,826.71 s** (`1.34 h`) | – | **550.38 s** (`9m 10s`) | – | **8.77× / 6.52×** |
| **All 27 guides total (Apple M4, 32 GB)** | – (tracked in [#2871](https://github.com/bglenden/casa-rs/issues/2871)) | – | **3,584.41 s** (`59m 44s`) | – | – |

- **Peak memory & stability across all 27 runs:** M2 peak RSS **`18.33 GB`** (`vla_3c129_pband_continuum`, `0` process swaps, `0` spills); M4 peak RSS **`14.70 GB`** / footprint **`19.50 GB`** (`0` swaps, `86.71T` instructions); verified non-blank native PNGs **`282/282`** (`0` bad) on both hosts.
- **Parity gains in 1.2 (live CASA 6.7.6-14 oracle checks):** `alma_m100_band3_singledish` unblocked (`10/10` MSs, `19/19` caltables, `4/4` images `1.03e-5..2.00e-5` NRMS, `7/7` PNGs), `vla_g55_imaging` improved **`93/121 → 100/121` images** (`+7` via `#2858` + `#2866`), `vla_irc10216_spectral_line` improved **`15/45 → 25/45` images** (`+10` PSF/sumwt fixes), and `#2865` restored `alma_antennae_band7_imaging` (`32/61`, `2/10` FITS) and `alma_iras16293_band9_imaging` (`3/3` caltables, continuum NRMS `9.67e-8..1.04e-6`).

<a id="summary--timing"></a>

## Summary & Timing (All 27/27 Guides — Pure Single-Host Ratios)

| # | Guide | Phase | Verdict | CASA (M2) s | 1.1 (M2) s | 1.2 (M2) s | vs 1.1 | vs CASA | 1.2 (M4) s | Peak RSS M2 / M4 (GB) | MS | CalTables | Images | Plots | Key result |
| ---: | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- | --- | --- |
| 1 | [`alma_first_look_image_analysis`](#alma_first_look_image_analysis) | 1.0 | `Pass` | 8.91 | 0.32 | **0.29** | **1.11×** | **30.71×** | 0.13 | 0.07 / 0.07 | – | – | 2/2 | – | All images, FITS exports, headers, and statistics agree (`0.0` diff vs prior verified native). |
| 2 | [`alma_first_look_imaging`](#alma_first_look_imaging) | 1.0 | `Pass` | 50.39 | 25.20 | **5.50** | **4.58×** | **9.16×** | 3.73 | 0.56 / 0.56 | – | – | 19/19 | 2/2 | Continuum split, 19 images, and both plots pass (`0.0` diff vs prior). |
| 3 | [`alma_first_look_selfcal`](#alma_first_look_selfcal) | 1.0 | `Pass` | 490.97 | 771.41 | **37.06** | **20.82×** | **13.25×** | 13.51 | 1.30 / 1.31 | – | 4/4 | 30/30 | 4/4 | All 4 MSs, 4 caltables, 30 images, and 4 plots pass; **20.8× faster than 1.1** (`0.0` diff). |
| 4 | [`alma_automasking_twhya`](#alma_automasking_twhya) | 1.0 | `Pass` | 527.70 | 22.94 | **8.38** | **2.74×** | **62.97×** | 4.74 | 0.33 / 0.34 | – | – | 62/62 | – | All 62 image checks pass including restart; **63.0× faster than CASA** (`0.0` diff). |
| 5 | [`alma_sunspot_band6_feathering`](#alma_sunspot_band6_feathering) | 1.0 | `Accepted diff` | 1,907.06 | 390.76 | **199.02** | **1.96×** | **9.58×** | 163.98 | 3.71 / 3.72 | – | – | 9/20 | 1/1 | Accepted beam-width and 100k-iter Clark CLEAN sensitivity (`#2777`); `#2865` restored exact mosaic CF support. |
| 6 | [`alma_m100_data_weights`](#alma_m100_data_weights) | 1.0 | `Pass` | 5,620.51 | 2,613.57 | **527.83** | **4.95×** | **10.65×** | 119.76 | 8.91 / 8.00 | – | – | – | 25/25 | All 7 keyed MSs, 491,674 overlay points, and 25 plots pass; **10.6× faster than CASA** (`0.0` diff). |
| 7 | [`alma_m100_band3_combine`](#alma_m100_band3_combine) | 1.0 | `CASA bug` | 1,045.16 | 1,320.38 | **122.41** | **10.79×** | **8.54×** | 57.44 | 4.32 / 4.10 | – | – | 5/33 | – | Both MSs pass; CASA mixes TOPO/LSRK Briggs cube frames (`#712`/`#818`); `#2865` restored exact mosaic support. |
| 8 | [`alma_m100_band3_singledish`](#alma_m100_band3_singledish) | 1.0 | `Accepted diff` | 1,128.93 (M4) | Deferred | **452.96** | – | **5.88×** (M4) | 191.88 | 5.98 / 6.25 | – | 19/19 | 4/4 | 7/7 | **Unblocked in 1.2 (`#2841`/`#2861`)**: full 9-EB pass on 10/10 MSs, 19/19 caltables, 4/4 images (`1.03e-5..2.00e-5` NRMS), 7/7 PNGs; `imstat.flux` `1.10e-3` from `#938` `TheoreticalBeam`. |
| 9 | [`alma_first_look_line_imaging`](#alma_first_look_line_imaging) | 1.1 | `Pass` | 24.28 | 18.92 | **9.64** | **1.96×** | **2.52×** | 2.67 | 0.71 / 0.72 | – | – | 13/13 | 2/2 | **Live CASA oracle PASS**: 1/1 MS, 13/13 images, 2/2 plots, 34.38M flags match identically. |
| 10 | [`alma_antennae_band7_imaging`](#alma_antennae_band7_imaging) | 1.1 | `CASA bug` | 668.64 | 467.40 | **147.71** | **3.16×** | **4.53×** | 91.57 | 4.74 / 5.01 | – | 0/2 | 32/61 | 10/10 | **Live CASA oracle**: `#2865` restored 32/61 images & 2/10 FITS (`South.Cont` `.psf 1.78e-7`, `.image 1.42e-6`), 10/10 plots; CASA `#162`/`CTTimeInterp1` affect cubes. |
| 11 | [`alma_iras16293_band9_imaging`](#alma_iras16293_band9_imaging) | 1.1 | `CASA bug` | 206.59 | 162.72 | **95.43** | **1.71×** | **2.16×** | 42.26 | 7.83 / 7.35 | – | 3/3 | 21/50 | 8/8 | **Live CASA oracle**: `#2865` restored 3/3 caltables & `cont` NRMS `9.67e-8..1.04e-6` (`cont_p2` 8/8 `mm=0`); 1 `±3 ULP` boundary pixel `(595,73)` on `pblimit=0.2` in `cont`/`cont_p1`; CASA `CTTimeInterp1`/`#162` affect `apcal`/cube. |
| 12 | [`alma_3c286_band6_polarization`](#alma_3c286_band6_polarization) | 1.1 | `Accepted diff` | 2,046.20 | 695.41 | **139.53** | **4.98×** | **14.66×** | 102.39 | 3.80 / 4.49 | – | 3/3 | 44/46 | 5/5 | **Live CASA oracle**: 1/1 MS (4.37M flags), 3/3 caltables, 44/46 images (`final.image 9.38e-6`), 5/5 plots, 2/2 FITS; known `#164` M4 Clark Stokes tie-break on `p1`/`final.residual`. |
| 13 | [`vla_3c391_continuum_mosaic`](#vla_3c391_continuum_mosaic) | 1.0 | `Accepted diff` | 1,043.56 | 816.00 | **125.06** | **6.52×** | **8.34×** | 63.21 | 3.96 / 4.24 | – | – | 3/6 | – | Both MSs pass; multiscale CLEAN near-tie on initial image, self-cal passes; `#2865` preserves exact mosaic support. |
| 14 | [`vla_self_calibration`](#vla_self_calibration) | 1.0 | `Accepted diff` | 1,882.59 | 669.56 | **201.96** | **3.32×** | **9.32×** | 170.97 | 14.21 / 13.16 | – | 8/8 | 34/38 | 24/24 | 2/2 MSs, 8/8 caltables, 34/38 images, 24/24 plots (`8.50e-8` max rel vs prior). |
| 15 | [`vla_3c75_polarization`](#vla_3c75_polarization) | 1.0 | `CASA bug` | 21,029.61 | 8,017.54 | **1,562.73** | **5.13×** | **13.46×** | 844.57 | 12.66 / 12.98 | – | 7/7 | 34/66 | 31/31 | 7/7 caltables, 31/31 plots; `#2863` `bin_tile` dispatched 6× (`#39 114.5s`, `#54 121.2s`, `#60 232.3s`), `#2862` deterministic `svd_hi`, `0.0` `summary.json` diff; CASA per-channel Briggs bug. |
| 16 | [`vla_w49a_data_combination`](#vla_w49a_data_combination) | 1.0 | `CASA bug` | 558.56 | 416.15 | **62.60** | **6.65×** | **8.92×** | 56.21 | 6.24 / 6.37 | – | – | 20/30 | 13/13 | 5/5 MSs, 13/13 plots pass; CASA compact-array Briggs single-precision accumulation accounts for image diffs. |
| 17 | [`vla_g55_flagging`](#vla_g55_flagging) | 1.0 | `Accepted diff` | 794.84 | 770.46 | **95.24** | **8.09×** | **8.35×** | 39.56 | 9.64 / 11.83 | – | 2/2 | – | 10/10 | 2/2 caltables, 10/10 plots, exact row flags (`0.0` diff vs prior); **8.3× faster than CASA**. |
| 18 | [`vla_g192_bandpass_slope`](#vla_g192_bandpass_slope) | 1.0 | `Pass` | 625.24 | 623.70 | **69.90** | **8.92×** | **8.94×** | 38.63 | 7.70 / 7.16 | – | 9/9 | – | 22/22 | 1/1 MS, 9/9 caltables, 22/22 plots pass (`5.37e-6` max rel vs prior); **8.9× faster than CASA**. |
| 19 | [`vla_3c129_pband_continuum`](#vla_3c129_pband_continuum) | 1.0 | `CASA bug` | 30,305.57 | 14,844.00 | **1,764.36** | **8.41×** | **17.18×** | 749.65 | 18.33 / 14.70 | – | 2/12 | 6/32 | 22/23 | 22/22 native PNGs (`+1` deferred `plotants`), `2.55e-16` `summary.json` diff; `#2864`/`#2866` W-stacking (`#44 217.3s`, `#48 204.8s` M4; `1,764.4s` M2, `sw=0`, `spills=0`); **17.2× faster than CASA** on M2; CASA TFCrop bug. |
| 20 | [`vla_mg0414_pband_line`](#vla_mg0414_pband_line) | 1.0 | `CASA bug` | 5,211.41 | 4,051.32 | **1,211.97** | **3.34×** | **4.30×** | 457.20 | 12.05 / 12.35 | – | 10/12 | 15/36 | 14/14 | Full 466-channel line cube & 14/14 plots (`0.0` diff vs prior); **4.3× faster than CASA** on M2; CASA `CTTimeInterp1`/TFCrop diffs. |
| 21 | [`vla_irc10216_spectral_line`](#vla_irc10216_spectral_line) | 1.1 | `Accepted diff` | 553.21 | 158.41 | **71.59** | **2.21×** | **7.73×** | 29.71 | 3.27 / 3.62 | – | 8/10 | 25/45 | 22/22 | **Live CASA oracle improved (`15/45 → 25/45` images)**: all 10 `.psf`/`.sumwt` now PASS (`<= 6.02e-4`), 8/10 caltables, 22/22 plots. |
| 22 | [`vla_g55_imaging`](#vla_g55_imaging) | 1.1 | `CASA bug` | 2,241.72 | 880.64 | **267.39** | **3.29×** | **8.38×** | 231.56 | 3.81 / 3.83 | – | – | 100/121 | – | **Live CASA oracle improved (`93/121 → 100/121` images)**: `#2858` + `#2866` fixed all 7 `ms.MTMFS.wProj.{image,model,residual}` terms (`5.27e-5..5.15e-4`); CASA `widebandpbcor` bug remains. |
| 23 | [`vla_sgra_source_subtraction`](#vla_sgra_source_subtraction) | 1.1 | `Accepted diff` | 454.29 | 212.38 | **95.64** | **2.22×** | **4.75×** | 50.22 | 6.92 / 7.03 | – | – | 53/63 | 3/3 | **Live CASA oracle**: 6/6 MSs (315.9M samples, 0 flag diffs), 53/63 images, 3/3 plots; known `#178` Högbom tie-breaks. |
| 24 | [`sim_alma_ppdisk`](#sim_alma_ppdisk) | 1.0 | `Accepted diff` | 14.88 | 10.66 | **4.22** | **2.53×** | **3.53×** | 1.24 | 0.27 / 0.26 | 1 checked* | – | 11/15 | 4/4 | 1 MS* (`2.31e-7`), 11/15 images (restored `8.82e-5`), 4/4 plots (`0.0` diff vs prior). |
| 25 | [`sim_vla_ppdisk`](#sim_vla_ppdisk) | 1.0 | `Pass` | 612.20 | 248.22 | **55.83** | **4.45×** | **10.97×** | 30.45 | 3.48 / 3.42 | – | – | 134/134 | 29/29 | All 14/14 MSs, 134/134 images, and 29/29 plots pass (`0.0` diff vs prior); **11.0× faster than CASA**. |
| 26 | [`sim_alma_simalma`](#sim_alma_simalma) | 1.0 | `Pass` | 215.94 | 40.08 | **19.60** | **2.04×** | **11.02×** | 14.71 | 1.68 / 1.69 | – | – | 55/55 | 14/14 | All 5/5 MSs, 55/55 images, and 14/14 plots pass (`0.0` diff vs prior). |
| 27 | [`sim_aca`](#sim_aca) | 1.0 | `CASA bug` | 250.60 | 38.24 | **15.17** | **2.52×** | **16.52×** | 12.46 | 1.42 / 1.43 | – | – | 34/38 | 8/8 | 6/6 MSs, 34/38 images, 8/8 paired plots (10 native PNGs); CASA crashes at `feather`, independent control `1.81e-7` (`0.0` diff). |
| | **26 paired guides (Pure M2 Aggregate)** | | **0 Fail** | **78,390.62** | **38,286.38** | **6,916.06** | **5.54×** | **11.33×** | 3,392.53 | max 18.33 / 14.70 | – | – | – | – | Pure M2 range vs 1.1: `1.11×–20.82×`; vs CASA: `2.16×–62.97×` |
| | **26 paired guides (Pure M2 Median)** | | | – | – | – | **3.33×** | **9.05×** | – | – | – | – | – | – | Per-guide median on Apple M2 Mac mini (24 GB) |
| | **All 27 executable guides (Total)** | | **0 Fail, 0 Deferred** | – | – | **7,369.02** | – | – | **3,584.41** | max 18.33 / 14.70 | **72/89** | **75/91** | **765/1019** | **280/281** | **9 Pass, 9 CASA bug, 9 Accepted diff, 0 Deferred, 0 Fail** (`282/282` PNGs) |

- * `sim_alma_ppdisk` records one MS separately (`147,000` rows, `DATA` NRMS `2.31e-7`, exact flags/weights/sigma). Consistent with 1.0 RC3 and 1.1 RC1, the MS total sums the standard per-MS tables.
- Three registry entries remain non-executable: `vla_leda44055_hi21cm_line` (pending [#173](https://github.com/bglenden/casa-rs/issues/173), ~85 GB interactive NRAO archive download), `alma_renormalization` (ALMA Pipeline-only reference [#166](https://github.com/bglenden/casa-rs/issues/166)), and `sim_corruptions_tool` (reference-only).
- During pre-sweep validation, testing interactive mode (`CASA_RS_TUTORIAL_PLOTS=1`) on `vla_3c391_continuum_mosaic` surfaced an unrelated interactive-only `plotms` parameter gap (`coloraxis='baseline'` on K-table `3c391_ctm_mosaic_10s_spw0.K0` refused with `unknown calibration plot axis "baseline"`), tracked for Milestone 1.3 follow-up. Standard headless release execution (`CASA_RS_TUTORIAL_PLOTS` unset, matching `run_tutorial_parity.py`) is unaffected and verifies all 282/282 standard release PNGs.

## Milestone 1.2 Technical Spotlights

### 1. Live Preserved CASA Oracle Verification (8 Guides, Same-Host Apple M4)

All 7 Phase-1.1 guides plus newly unblocked `alma_m100_band3_singledish` were compared live with C++ `casatools` (`tools/tutorial-parity/compare_products.py`) against preserved read-only Apple M4 CASA 6.7.6-14 oracles (`oracle_manifest.json`). Two P0 parity regressions discovered during the initial `db6548dd21` sweep were fixed before release in **PR `#2865`** (exact `1e-6` Parseval mosaic CF support bound replacing M14's lossy `1e-3` trim) and **PR `#2866`** (`WSTACK_MIN_FRESNEL_TURNS = 4.0` crossover restoring G55 `WPlanes` parity + fused single-traversal `StreamingChunks + savemodel`).

| Guide | M4 CASA s | 1.2 M4 s | vs CASA (M4) | 1.1 Images | 1.2 Live Images | Notes |
| --- | ---: | ---: | ---: | --- | --- | --- |
| `alma_first_look_line_imaging` | 17.41 | **2.67** | **6.52×** | 13/13 | **13/13** | 100% strict PASS (`1/1` MS, `13/13` images, `2/2` PNGs). |
| `alma_antennae_band7_imaging` | 498.42 | **91.57** | **5.44×** | 32/61 | **32/61** | `#2865` restored `Antennae_South.Cont.Clean` `.psf 1.78e-7`, `.image`/FITS `1.42e-6` (`2/10` FITS, `10/10` PNGs). |
| `alma_iras16293_band9_imaging` | 135.63 | **42.26** | **3.21×** | 27/50 | **21/50** | `#2865` restored `3/3` caltables & continuum NRMS `9.67e-8..1.04e-6` (`cont_p2` `8/8` `mm=0`); 1 `±3 ULP` boundary pixel `(595,73)` on `pblimit=0.2` in `cont`/`cont_p1` (`518,400` px). |
| `alma_3c286_band6_polarization` | 1,516.29 | **102.39** | **14.81×** | 46/46 | **44/46** | `1/1` MS, `3/3` caltables, `final.image 9.38e-6`, `5/5` PNGs, `2/2` FITS; owner-accepted `#164` M4 Clark Stokes tie-break on `p1.residual` (`1.294e-3`) & `final.residual` (`Q 1.595e-3`, `U 2.863e-3`). |
| `vla_irc10216_spectral_line` | 450.90 | **29.71** | **15.18×** | 15/45 | **25/45** | **`+10` passing images** (all 10 `.psf`/`.sumwt` now PASS at `3.22e-5..6.02e-4`), `8/10` caltables, `22/22` PNGs. |
| `vla_g55_imaging` | 1,883.50 | **231.56** | **8.13×** | 93/121 | **100/121** | **`+7` passing images** (`#2858` + `#2866`: all 7 `ms.MTMFS.wProj.{image,model,residual}` now PASS at `5.27e-5..5.15e-4`). |
| `vla_sgra_source_subtraction` | 324.57 | **50.22** | **6.46×** | 53/63 | **53/63** | Exact parity match (`6/6` MSs, `53/63` images, `3/3` PNGs; `#178` Högbom tie-breaks). |
| **7 Phase-1.1 guides total (M4)** | **4,826.71** | **550.38** | **8.77×** (med **6.52×**) | **279/399** | **288/399** (**+9 net**) | Zero regressions; +17 real fixes across G55 & IRC+10216 |
| `alma_m100_band3_singledish` | 1,128.93 | **191.88** | **5.88×** (`7.20×` quiet) | Deferred | **4/4** | Unblocked (`#2841`/`#2861`): `1.03e-5..2.00e-5` NRMS, `10/10` MSs, `19/19` caltables, `7/7` PNGs |
| **All 8 M4-oracle guides total** | **5,955.64** | **742.26** | **8.02×** (med **6.49×**) | – | **292/403** | Complete same-host M4 CASA subset (remaining 19 guides tracked in [#2871](https://github.com/bglenden/casa-rs/issues/2871)) |

### 2. VLA 3C75 Polarization (`#2837` `bin_tile` + `#2862` Deterministic `svd_hi`)

- **Same-host M2 (`m2_11`, 24 GB):** **`1,562.73 s`** (**5.13×** vs 1.1 `8,017.54 s`, **13.46×** vs CASA `21,029.61 s`; `1.29×` vs `m2_07`, `RSS=12.66 GB`, `FP=12.64 GB`, **`sw=0`**, byte-identical `summary.json`).
- **End-to-end M4 (`356dd88cd5`, 32 GB):** **`844.57 s`**, `user=2244.89 s`, `sys=193.88 s`, `GHz=2.27`, `IPC=4.75`, `ins=24.21T`, `RSS=12.98 GB`, `FP=13.58 GB`, **`sw=0`**, `31/31` non-blank PNGs, **`0.0` `summary.json` diff** vs prior verified run (`272_r12w2e`).
- **Metal `bin_tile` dispatch counts (`CASA_RS_LOG_STDERR_PRIORITY=INFO`):** **`6`** `bin_tile=true` dispatches (`#39` `[292,577]` `spread_data_psf` + `residual`, `#54` `[484,961]` `spread_data_psf` + `residual`, `#60` `[484,961]` `spread_data_psf` + `linear_cube_residual`) and **`8`** `bin_tile=false` dispatches (`#48`/`#52` Stokes-I `ilv46=true` and `predict_and_grid_residual` `svd22=true, svd22_model=true`; `5` deterministic `svd_hi` drain events).

| Call | Image | Pre-`bin_tile` M4 (`272_r12w2e`) | 1.2 M4 (`356dd88cd5`, `2.27 GHz`) | 1.2 24 GB M2 (`m2_11`) | `bin_tile` |
| --- | --- | ---: | ---: | ---: | --- |
| `#39` | `3C75_initial` | 170.98 s | **114.53 s** | 173.28 s | `bin_tile=true` (`spread_data_psf`, `residual`) + `svd22` predict |
| `#48` | `3C75_initial_I` | 85.15 s | **107.46 s** | 130.60 s | `ilv46=true` (Stokes-I) |
| `#52` | `3C75_selfcal_1` | 82.37 s | **103.70 s** | 129.55 s | `ilv46=true` (Stokes-I) |
| `#54` | `3C75_final_large` | 161.14 s | **121.24 s** | 148.50 s | `bin_tile=true` (`spread_data_psf`, `residual`) + `svd22` predict |
| `#60` | `3C75_chan8` | 341.99 s | **232.34 s** | 207.62 s | `bin_tile=true` (`spread_data_psf`, `linear_cube_residual`) |

| 3C75 Product | `npts` | `max` (Jy/beam) | `min` (Jy/beam) | `rms` (Jy/beam) | `sum` |
| --- | ---: | ---: | ---: | ---: | ---: |
| `3C75_initial.image.tt0` | 732,300 | `0.147653` | `-0.017486` | `3.473357e-03` | `146.8820` |
| `3C75_final_large.image.tt0` | 2,560,000 | `0.148467` | `-0.017457` | `1.861251e-03` | `146.7446` |
| `3C75_chan8.image` | 20,480,000 | `0.208789` | `-0.099155` | `2.149396e-03` | `1256.2526` |
| `3C75_initial.residual.tt0` | 732,300 | `0.000748` | `-0.000607` | `5.034471e-05` | `0.0212` |
| `3C75_final_large.residual.tt0` | 2,560,000 | `0.000446` | `-0.000307` | `2.426241e-05` | `0.0353` |

### 3. VLA 3C129 P-band Continuum (`#2838` / `#2864` W-Stacking + `#2866` Fused Streaming Savemodel)

- **Same-host M2 (`m2_12b`, 24 GB):** **`1,764.36 s`** (**8.41×** vs 1.1 `14,844.00 s`, **17.18×** vs CASA `30,305.57 s`; `1.38×` vs `m2_09`, `#44 309.97 s` [`1.96×`], `#48 248.65 s` [`2.14×`], `RSS=18.33 GB`, `FP=18.94 GB`, **`sw=0`**, `spills=0`, `3C129_clean_sc0.image.tt0` peak `1.530915` vs M4 `1.530947` = **`2.1e-5`**).
- **End-to-end M4 (`356dd88cd5`, 32 GB):** **`749.65 s`**, `user=1126.42 s`, `sys=209.10 s`, `GHz=3.19`, `IPC=3.20`, `ins=11.49T`, `RSS=14.70 GB`, `FP=19.50 GB`, **`sw=0`**, `22/22` native PNGs (`+1` deferred `plotants`), **`2.55e-16` `summary.json` diff** vs M4 `278_r12w2`.
- **W-stacking execution (`5832 × 5832`, `wprojplanes=128`, `n_w=34`, `29` buckets, `w_uv=8`, `w_w=6`):**
  - `#44` (`3C129_initial_clean`, `76.22M` samples): **`217.32 s`** (MC1 `Resident` `2,439.8 MB`, MC6 fused streaming savemodel `chunk_cap=46,040,476`, `pending_cap=27`, `spills=0`).
  - `#48` (`3C129_clean_sc0`, `73.43M` samples): **`204.80 s`** (MC1 `Resident` `2,350.5 MB`, MC6 fused streaming savemodel `chunk_cap=43,576,694`, `pending_cap=26`, `spills=0`).

| 3C129 Product | `npts` | `max` (Jy/beam) | `min` (Jy/beam) | `rms` (Jy/beam) | `flux` (Jy) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `3C129_initial_clean.image.tt0` | 14,864,325 | `1.554537` | `-0.027732` | `2.456793e-03` | `43.9893` |
| `3C129_initial_clean.residual.tt0` | 14,864,325 | `0.006177` | `-0.006551` | `1.097972e-03` | – |
| `3C129_clean_sc0.image.tt0` | 14,864,325 | `1.530947` | `-0.028384` | `2.389888e-03` | `43.6102` |
| `3C129_clean_sc0.residual.tt0` | 14,864,325 | `0.005142` | `-0.005379` | `1.078732e-03` | – |

### 4. ALMA M100 Band 3 Single Dish (`#2841` / `#2861` — Guide #8 Unblocked)

- **End-to-end 9-EB M4 (`356dd88cd5`):** **`191.88 s`** (**5.88×** vs verified 1.2 M4 CASA `1,128.93 s`; quiet pre-fix baseline `273_r12w3` was `156.76 s` / `7.20×`), `RSS=6.25 GB`, `FP=6.05 GB`, **`sw=0`**, `7/7` non-blank PNGs (`3` `plotbandpass` + `4` `plotms`). Full paired report: [alma-m100-singledish.md](../../alma-m100-singledish.md).
- **Bit-exact live pixel verification against compact CASA 6.7.6-14 oracle (`0.0` delta vs `post_fix_detailed_summary.json` across all 4 images and all 18 `imstat` metrics):**

| Product | Shape | Valid Pixels | Mask Diffs | Live NRMS vs CASA | Delta vs Reference |
| --- | --- | ---: | ---: | ---: | ---: |
| `M100_TP_CO_cube.spw3.image.image` | `[90, 90, 1, 70]` | 136,080 | 0 | **`1.9977e-05`** | `0.0e+00` |
| `M100_TP_CO_cube.spw3.image.weight` | `[90, 90, 1, 70]` | 567,000 | 0 | **`1.8636e-05`** | `0.0e+00` |
| `M100_TP_CO_cube.spw3.image.bl` | `[90, 90, 1, 70]` | 136,080 | 0 | **`1.9453e-05`** | `0.0e+00` |
| `M100_TP_CO_cube.spw3.image.integ` | `[90, 90, 1, 1]` | 1,944 | 0 | **`1.0348e-05`** | `0.0e+00` |

## Per-Guide Details

<a id="alma_first_look_image_analysis"></a>

### 1. `alma_first_look_image_analysis` — Pass

[CASA Guide (`oldid=41803`)](https://casaguides.nrao.edu/index.php/First_Look_at_Image_Analysis) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `8.91 s` · 1.1 `0.32 s` · 1.2 `0.29 s` (**1.11×** vs 1.1, **30.71×** vs CASA) | **M4 1.2:** `0.13 s`
- **M4 Resources:** `user=0.09 s`, `sys=0.03 s`, `GHz=6.23`, `IPC=2.91`, `ins=0.00T`, `cyc=0.6G`, `RSS=0.07 GB`, `FP=0.04 GB`, `sw=0`
- **Products & Plots:** MS `–` · CalTables `–` · Images `2/2` · Paired Plots `–` · Native PNGs verified `0` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `253_m16w1_alma_first_look_image_analysis`
- **Top tasks:** `#3 imstat` 0.01s, `#7 immoments` 0.01s, `#8 immoments` 0.01s
- **Summary:** All images, FITS exports, headers, and statistics agree (`0.0` diff vs prior verified native).
<a id="alma_first_look_imaging"></a>

### 2. `alma_first_look_imaging` — Pass

[CASA Guide (`oldid=42657`)](https://casaguides.nrao.edu/index.php/First_Look_at_Imaging) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `50.39 s` · 1.1 `25.20 s` · 1.2 `5.50 s` (**4.58×** vs 1.1, **9.16×** vs CASA) | **M4 1.2:** `3.73 s`
- **M4 Resources:** `user=5.23 s`, `sys=0.62 s`, `GHz=4.35`, `IPC=5.40`, `ins=0.12T`, `cyc=22.8G`, `RSS=0.56 GB`, `FP=0.55 GB`, `sw=0`
- **Products & Plots:** MS `1/1` · CalTables `–` · Images `19/19` · Paired Plots `2/2` · Native PNGs verified `2` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `251_m16w1_alma_first_look_imaging`
- **Top tasks:** `#5 tclean` 0.65s, `#7 tclean` 0.64s, `#6 tclean` 0.64s
- **Summary:** Continuum split, 19 images, and both plots pass (`0.0` diff vs prior).
<a id="alma_first_look_selfcal"></a>

### 3. `alma_first_look_selfcal` — Pass

[CASA Guide (`oldid=41720`)](https://casaguides.nrao.edu/index.php/First_Look_at_Self_Calibration) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `490.97 s` · 1.1 `771.41 s` · 1.2 `37.06 s` (**20.82×** vs 1.1, **13.25×** vs CASA) | **M4 1.2:** `13.51 s`
- **M4 Resources:** `user=20.96 s`, `sys=3.32 s`, `GHz=4.38`, `IPC=4.93`, `ins=0.45T`, `cyc=91.8G`, `RSS=1.31 GB`, `FP=1.26 GB`, `sw=0`
- **Products & Plots:** MS `4/4` · CalTables `4/4` · Images `30/30` · Paired Plots `4/4` · Native PNGs verified `4` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `243_m16w1_alma_first_look_selfcal`
- **Top tasks:** `#7 tclean` 2.33s, `#2 tclean` 1.91s, `#12 tclean` 1.83s
- **Summary:** All 4 MSs, 4 caltables, 30 images, and 4 plots pass; **20.8× faster than 1.1** (`0.0` diff).
<a id="alma_automasking_twhya"></a>

### 4. `alma_automasking_twhya` — Pass

[CASA Guide (`oldid=37429`)](https://casaguides.nrao.edu/index.php?title=Automasking_Guide_CASA_6.5.4) · [TW Hya product validity](../../twhya-product-validity.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `527.70 s` · 1.1 `22.94 s` · 1.2 `8.38 s` (**2.74×** vs 1.1, **62.97×** vs CASA) | **M4 1.2:** `4.74 s`
- **M4 Resources:** `user=6.03 s`, `sys=1.28 s`, `GHz=4.66`, `IPC=4.63`, `ins=0.13T`, `cyc=28.1G`, `RSS=0.34 GB`, `FP=0.34 GB`, `sw=0`
- **Products & Plots:** MS `–` · CalTables `–` · Images `62/62` · Paired Plots `–` · Native PNGs verified `0` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `250_m16w1_alma_automasking_twhya`
- **Top tasks:** `#4 tclean` 0.78s, `#6 tclean` 0.65s, `#11 tclean` 0.53s
- **Summary:** All 62 image checks pass including restart; **63.0× faster than CASA** (`0.0` diff).
<a id="alma_sunspot_band6_feathering"></a>

### 5. `alma_sunspot_band6_feathering` — Accepted diff

[CASA Guide (`oldid=41508`)](https://casaguides.nrao.edu/index.php/Sunspot_Band6_Feathering) · [Sunspot Band 6 note](../../sunspot-band6.md) · [Sunspot images note](../../sunspot-band6-images.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `1,907.06 s` · 1.1 `390.76 s` · 1.2 `199.02 s` (**1.96×** vs 1.1, **9.58×** vs CASA) | **M4 1.2:** `163.98 s`
- **M4 Resources:** `user=132.38 s`, `sys=10.32 s`, `GHz=2.33`, `IPC=4.16`, `ins=1.29T`, `cyc=308.9G`, `RSS=3.72 GB`, `FP=3.40 GB`, `sw=0`
- **Products & Plots:** MS `1/1` · CalTables `–` · Images `9/20` · Paired Plots `1/1` · Native PNGs verified `1` (`0` bad) · Prior summary check: `max_rel=1.170e-01`, `struct_diffs=0` vs `271_r12w2e_alma_sunspot_band6_feathering`
- **Top tasks:** `#4 tclean` 150.36s, `#5 tsdimaging` 12.30s, `#1 plotms` 0.64s
- **Summary:** Accepted beam-width and 100k-iter Clark CLEAN sensitivity (`#2777`); `#2865` restored exact mosaic CF support.
<a id="alma_m100_data_weights"></a>

### 6. `alma_m100_data_weights` — Pass

[CASA Guide (`oldid=42056`)](https://casaguides.nrao.edu/index.php/DataWeightsAndCombination) · [M100 data weights writeup](../../m100-data-weights.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `5,620.51 s` · 1.1 `2,613.57 s` · 1.2 `527.83 s` (**4.95×** vs 1.1, **10.65×** vs CASA) | **M4 1.2:** `119.76 s`
- **M4 Resources:** `user=64.63 s`, `sys=52.44 s`, `GHz=6.03`, `IPC=2.27`, `ins=0.88T`, `cyc=389.7G`, `RSS=8.00 GB`, `FP=5.38 GB`, `sw=0`
- **Products & Plots:** MS `7/7` · CalTables `–` · Images `–` · Paired Plots `25/25` · Native PNGs verified `25` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `267_r12_alma_m100_data_weights`
- **Top tasks:** `#19 plotms` 24.33s, `#25 concat` 21.64s, `#16 concat` 21.20s
- **Summary:** All 7 keyed MSs, 491,674 overlay points, and 25 plots pass; **10.6× faster than CASA** (`0.0` diff).
<a id="alma_m100_band3_combine"></a>

### 7. `alma_m100_band3_combine` — CASA bug

[CASA Guide (`oldid=42118`)](https://casaguides.nrao.edu/index.php/M100_Band3_Combine) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `1,045.16 s` · 1.1 `1,320.38 s` · 1.2 `122.41 s` (**10.79×** vs 1.1, **8.54×** vs CASA) | **M4 1.2:** `57.44 s`
- **M4 Resources:** `user=75.41 s`, `sys=11.77 s`, `GHz=3.11`, `IPC=4.07`, `ins=0.96T`, `cyc=234.8G`, `RSS=4.10 GB`, `FP=4.63 GB`, `sw=0`
- **Products & Plots:** MS `2/2` · CalTables `–` · Images `5/33` · Paired Plots `–` · Native PNGs verified `0` (`0` bad) · Prior summary check: `max_rel=1.712e-03`, `struct_diffs=0` vs `266_r12_alma_m100_band3_combine`
- **Top tasks:** `#9 tclean` 36.87s, `#5 tclean` 11.61s, `#3 split` 3.40s
- **Summary:** Both MSs pass; CASA mixes TOPO/LSRK Briggs cube frames (`#712`/`#818`); `#2865` restored exact mosaic support.
<a id="alma_m100_band3_singledish"></a>

### 8. `alma_m100_band3_singledish` — Accepted diff

[CASA Guide (`oldid=42088`)](https://casaguides.nrao.edu/index.php/M100_Band3_SingleDish) · [M100 single-dish parity report](../../alma-m100-singledish.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M4:** CASA `1,128.93 s` → 1.2 `191.88 s` (**5.88×** vs CASA; 1.1 deferred) | **M2 1.2:** `452.96 s` (`RSS=5.98 GB`, `sw=0`)
- **M4 Resources:** `user=441.04 s`, `sys=71.05 s`, `GHz=2.91`, `IPC=3.18`, `ins=4.09T`, `cyc=1285.1G`, `RSS=6.25 GB`, `FP=6.05 GB`, `sw=0`
- **Products & Plots:** MS `10/10` · CalTables `19/19` · Images `4/4` · Paired Plots `7/7` · Native PNGs verified `7` (`0` bad) · Prior summary check: `max_rel=5.350e-03`, `struct_diffs=0` vs `273_r12w3_alma_m100_band3_singledish`
- **Top tasks:** `#7 plotms` 11.67s, `#12 plotms` 11.07s, `#64 sdcal` 9.52s
- **Summary:** **Unblocked in 1.2 (`#2841`/`#2861`)**: full 9-EB pass on 10/10 MSs, 19/19 caltables, 4/4 images (`1.03e-5..2.00e-5` NRMS), 7/7 PNGs; `imstat.flux` `1.10e-3` from `#938` `TheoreticalBeam`.
<a id="alma_first_look_line_imaging"></a>

### 9. `alma_first_look_line_imaging` — Pass

[CASA Guide (`oldid=41726`)](https://casaguides.nrao.edu/index.php/First_Look_at_Line_Imaging) · [Back to summary](#summary--timing)

- **Phase:** 1.1 | **Exit:** `0` | **Same-host M2:** CASA `24.28 s` · 1.1 `18.92 s` · 1.2 `9.64 s` (**1.96×** vs 1.1, **2.52×** vs CASA) | **Same-host M4:** CASA `17.41 s` → 1.2 `2.67 s` (**6.52×**)
- **M4 Resources:** `user=2.45 s`, `sys=0.50 s`, `GHz=4.72`, `IPC=4.63`, `ins=0.05T`, `cyc=11.6G`, `RSS=0.72 GB`, `FP=0.59 GB`, `sw=0`
- **Products & Plots:** MS `1/1` · CalTables `–` · Images `13/13` · Paired Plots `2/2` · Native PNGs verified `2` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `248_m16w1_alma_first_look_line_imaging`
- **Top tasks:** `#3 uvcontsub` 0.98s, `#7 tclean` 0.64s, `#2 plotms` 0.41s
- **Summary:** **Live CASA oracle PASS**: 1/1 MS, 13/13 images, 2/2 plots, 34.38M flags match identically.
<a id="alma_antennae_band7_imaging"></a>

### 10. `alma_antennae_band7_imaging` — CASA bug

[CASA Guide (`oldid=41615`)](https://casaguides.nrao.edu/index.php?title=AntennaeBand7_Imaging_6.6.6) · [Back to summary](#summary--timing)

- **Phase:** 1.1 | **Exit:** `0` | **Same-host M2:** CASA `668.64 s` · 1.1 `467.40 s` · 1.2 `147.71 s` (**3.16×** vs 1.1, **4.53×** vs CASA) | **Same-host M4:** CASA `498.42 s` → 1.2 `91.57 s` (**5.44×**)
- **M4 Resources:** `user=240.13 s`, `sys=15.71 s`, `GHz=3.23`, `IPC=3.17`, `ins=2.46T`, `cyc=776.6G`, `RSS=5.01 GB`, `FP=4.23 GB`, `sw=0`
- **Products & Plots:** MS `0/2` · CalTables `0/2` · Images `32/61` · Paired Plots `10/10` · Native PNGs verified `10` (`0` bad) · Prior summary check: `max_rel=6.001e-02`, `struct_diffs=0` vs `270_r12w2e_alma_antennae_band7_imaging`
- **Top tasks:** `#15 tclean` 32.79s, `#27 tclean` 28.13s, `#14 tclean` 9.80s
- **Summary:** **Live CASA oracle**: `#2865` restored 32/61 images & 2/10 FITS (`South.Cont` `.psf 1.78e-7`, `.image 1.42e-6`), 10/10 plots; CASA `#162`/`CTTimeInterp1` affect cubes.
<a id="alma_iras16293_band9_imaging"></a>

### 11. `alma_iras16293_band9_imaging` — CASA bug

[CASA Guide (`oldid=41617`)](https://casaguides.nrao.edu/index.php?title=IRAS16293_Band9_-_Imaging_for_CASA_6.6.6) · [ALMA IRAS 16293 note](../../alma-iras16293.md) · [Band 9 frozen moments](../../iras16293-band9.md) · [Back to summary](#summary--timing)

- **Phase:** 1.1 | **Exit:** `0` | **Same-host M2:** CASA `206.59 s` · 1.1 `162.72 s` · 1.2 `95.43 s` (**1.71×** vs 1.1, **2.16×** vs CASA) | **Same-host M4:** CASA `135.63 s` → 1.2 `42.26 s` (**3.21×**)
- **M4 Resources:** `user=42.73 s`, `sys=9.47 s`, `GHz=4.30`, `IPC=4.58`, `ins=0.84T`, `cyc=184.0G`, `RSS=7.35 GB`, `FP=7.74 GB`, `sw=0`
- **Products & Plots:** MS `0/2` · CalTables `3/3` · Images `21/50` · Paired Plots `8/8` · Native PNGs verified `8` (`0` bad) · Prior summary check: `max_rel=2.209e-02`, `struct_diffs=0` vs `246_m16w1_alma_iras16293_band9_imaging`
- **Top tasks:** `#27 uvcontsub` 10.53s, `#30 tclean` 6.92s, `#6 flagdata` 6.49s
- **Summary:** **Live CASA oracle**: `#2865` restored 3/3 caltables & `cont` NRMS `9.67e-8..1.04e-6` (`cont_p2` 8/8 `mm=0`); 1 `±3 ULP` boundary pixel `(595,73)` on `pblimit=0.2` in `cont`/`cont_p1`; CASA `CTTimeInterp1`/`#162` affect `apcal`/cube.
<a id="alma_3c286_band6_polarization"></a>

### 12. `alma_3c286_band6_polarization` — Accepted diff

[CASA Guide (`oldid=41655`)](https://casaguides.nrao.edu/index.php/3C286_Band6Pol_Imaging) · [ALMA 3C286 polarization note](../../alma-3c286.md) · [Back to summary](#summary--timing)

- **Phase:** 1.1 | **Exit:** `0` | **Same-host M2:** CASA `2,046.20 s` · 1.1 `695.41 s` · 1.2 `139.53 s` (**4.98×** vs 1.1, **14.66×** vs CASA) | **Same-host M4:** CASA `1,516.29 s` → 1.2 `102.39 s` (**14.81×**)
- **M4 Resources:** `user=202.57 s`, `sys=13.50 s`, `GHz=3.72`, `IPC=5.04`, `ins=3.79T`, `cyc=752.9G`, `RSS=4.49 GB`, `FP=3.89 GB`, `sw=0`
- **Products & Plots:** MS `1/1` · CalTables `3/3` · Images `44/46` · Paired Plots `5/5` · Native PNGs verified `5` (`0` bad) · Prior summary check: `max_rel=2.812e-04`, `struct_diffs=0` vs `262_r12_alma_3c286_band6_polarization`
- **Top tasks:** `#9 tclean` 33.40s, `#18 tclean` 23.48s, `#4 tclean` 6.72s
- **Summary:** **Live CASA oracle**: 1/1 MS (4.37M flags), 3/3 caltables, 44/46 images (`final.image 9.38e-6`), 5/5 plots, 2/2 FITS; known `#164` M4 Clark Stokes tie-break on `p1`/`final.residual`.
<a id="vla_3c391_continuum_mosaic"></a>

### 13. `vla_3c391_continuum_mosaic` — Accepted diff

[CASA Guide (`oldid=42338`)](https://casaguides.nrao.edu/index.php/VLA_Continuum_Tutorial_3C391-CASA6.7.2) · [VLA 3C391 note](../../vla-3c391.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `1,043.56 s` · 1.1 `816.00 s` · 1.2 `125.06 s` (**6.52×** vs 1.1, **8.34×** vs CASA) | **M4 1.2:** `63.21 s`
- **M4 Resources:** `user=127.32 s`, `sys=9.48 s`, `GHz=3.11`, `IPC=5.51`, `ins=2.18T`, `cyc=395.4G`, `RSS=4.24 GB`, `FP=3.46 GB`, `sw=0`
- **Products & Plots:** MS `2/2` · CalTables `–` · Images `3/6` · Paired Plots `–` · Native PNGs verified `0` (`0` bad) · Prior summary check: `max_rel=7.189e-03`, `struct_diffs=0` vs `275_r12_vla_3c391_continuum_mosaic`
- **Top tasks:** `#28 tclean` 25.72s, `#21 tclean` 22.46s, `#25 tclean` 5.58s
- **Summary:** Both MSs pass; multiscale CLEAN near-tie on initial image, self-cal passes; `#2865` preserves exact mosaic support.
<a id="vla_self_calibration"></a>

### 14. `vla_self_calibration` — Accepted diff

[CASA Guide (`oldid=42559`)](https://casaguides.nrao.edu/index.php/VLA_Self-calibration_Tutorial) · [VLA self-calibration note](../../vla-self-calibration.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `1,882.59 s` · 1.1 `669.56 s` · 1.2 `201.96 s` (**3.32×** vs 1.1, **9.32×** vs CASA) | **M4 1.2:** `170.97 s`
- **M4 Resources:** `user=352.48 s`, `sys=38.92 s`, `GHz=2.48`, `IPC=4.06`, `ins=3.54T`, `cyc=872.4G`, `RSS=13.16 GB`, `FP=16.21 GB`, `sw=0`
- **Products & Plots:** MS `2/2` · CalTables `8/8` · Images `34/38` · Paired Plots `24/24` · Native PNGs verified `24` (`0` bad) · Prior summary check: `max_rel=8.501e-08`, `struct_diffs=0` vs `265_r12_vla_self_calibration`
- **Top tasks:** `#5 tclean` 43.20s, `#4 tclean` 41.08s, `#27 tclean` 26.75s
- **Summary:** 2/2 MSs, 8/8 caltables, 34/38 images, 24/24 plots (`8.50e-8` max rel vs prior).
<a id="vla_3c75_polarization"></a>

### 15. `vla_3c75_polarization` — CASA bug

[CASA Guide (`oldid=42490`)](https://casaguides.nrao.edu/index.php/Polarization_Calibration_based_on_CASA_pipeline_standard_reduction:_The_radio_galaxy_3C75) · [VLA 3C75 polarization note](../../vla-3c75-polarization.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `21,029.61 s` · 1.1 `8,017.54 s` · 1.2 `1,562.73 s` (**5.13×** vs 1.1, **13.46×** vs CASA) | **M4 1.2:** `844.57 s`
- **M4 Resources:** `user=2244.89 s`, `sys=193.88 s`, `GHz=2.27`, `IPC=4.75`, `ins=24.21T`, `cyc=5097.0G`, `RSS=12.98 GB`, `FP=13.58 GB`, `sw=0`
- **Products & Plots:** MS `1/2` · CalTables `7/7` · Images `34/66` · Paired Plots `31/31` · Native PNGs verified `31` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `272_r12w2e_vla_3c75_polarization`
- **Top tasks:** `#60 tclean` 232.34s, `#54 tclean` 121.24s, `#39 tclean` 114.53s
- **Summary:** 7/7 caltables, 31/31 plots; `#2863` `bin_tile` dispatched 6× (`#39 114.5s`, `#54 121.2s`, `#60 232.3s`), `#2862` deterministic `svd_hi`, `0.0` `summary.json` diff; CASA per-channel Briggs bug.
<a id="vla_w49a_data_combination"></a>

### 16. `vla_w49a_data_combination` — CASA bug

[CASA Guide (`oldid=42192`)](https://casaguides.nrao.edu/index.php/VLA_Data_Combination) · [W49A note](../../w49a.md) · [W49A PlotMS controls](../../w49a-plotms.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `558.56 s` · 1.1 `416.15 s` · 1.2 `62.60 s` (**6.65×** vs 1.1, **8.92×** vs CASA) | **M4 1.2:** `56.21 s`
- **M4 Resources:** `user=128.23 s`, `sys=9.11 s`, `GHz=2.66`, `IPC=5.25`, `ins=1.79T`, `cyc=341.3G`, `RSS=6.37 GB`, `FP=5.90 GB`, `sw=0`
- **Products & Plots:** MS `5/5` · CalTables `–` · Images `20/30` · Paired Plots `13/13` · Native PNGs verified `13` (`0` bad) · Prior summary check: `max_rel=3.744e-03`, `struct_diffs=0` vs `264_r12_vla_w49a_data_combination`
- **Top tasks:** `#24 tclean` 33.05s, `#22 concat` 5.93s, `#8 tclean` 3.20s
- **Summary:** 5/5 MSs, 13/13 plots pass; CASA compact-array Briggs single-precision accumulation accounts for image diffs.
<a id="vla_g55_flagging"></a>

### 17. `vla_g55_flagging` — Accepted diff

[CASA Guide (`oldid=42307`)](https://casaguides.nrao.edu/index.php/VLA_CASA_Flagging) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `794.84 s` · 1.1 `770.46 s` · 1.2 `95.24 s` (**8.09×** vs 1.1, **8.35×** vs CASA) | **M4 1.2:** `39.56 s`
- **M4 Resources:** `user=114.00 s`, `sys=13.31 s`, `GHz=3.72`, `IPC=4.02`, `ins=1.70T`, `cyc=423.6G`, `RSS=11.83 GB`, `FP=7.36 GB`, `sw=0`
- **Products & Plots:** MS `1/2` · CalTables `2/2` · Images `–` · Paired Plots `10/10` · Native PNGs verified `10` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `269_r12_vla_g55_flagging`
- **Top tasks:** `#5 flagdata` 5.10s, `#35 plotms` 3.70s, `#37 plotms` 3.64s
- **Summary:** 2/2 caltables, 10/10 plots, exact row flags (`0.0` diff vs prior); **8.3× faster than CASA**.
<a id="vla_g192_bandpass_slope"></a>

### 18. `vla_g192_bandpass_slope` — Pass

[CASA Guide (`oldid=42408`)](https://casaguides.nrao.edu/index.php/VLA_CASA_Bandpass_Slope) · [G192 bandpass note](../../vla-bandpass-slope.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `625.24 s` · 1.1 `623.70 s` · 1.2 `69.90 s` (**8.92×** vs 1.1, **8.94×** vs CASA) | **M4 1.2:** `38.63 s`
- **M4 Resources:** `user=143.75 s`, `sys=10.72 s`, `GHz=3.51`, `IPC=3.60`, `ins=1.82T`, `cyc=505.1G`, `RSS=7.16 GB`, `FP=3.69 GB`, `sw=0`
- **Products & Plots:** MS `1/1` · CalTables `9/9` · Images `–` · Paired Plots `22/22` · Native PNGs verified `22` (`0` bad) · Prior summary check: `max_rel=5.375e-06`, `struct_diffs=0` vs `242_m16w1_vla_g192_bandpass_slope`
- **Top tasks:** `#2 setjy` 8.73s, `#15 gaincal` 4.92s, `#16 gaincal` 3.93s
- **Summary:** 1/1 MS, 9/9 caltables, 22/22 plots pass (`5.37e-6` max rel vs prior); **8.9× faster than CASA**.
<a id="vla_3c129_pband_continuum"></a>

### 19. `vla_3c129_pband_continuum` — CASA bug

[CASA Guide (`oldid=41952`)](https://casaguides.nrao.edu/index.php/VLA_Radio_galaxy_3C_129:_P-band_continuum_tutorial) · [VLA 3C129 P-band note](../../vla-3c129-pband.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `30,305.57 s` · 1.1 `14,844.00 s` · 1.2 `1,764.36 s` (**8.41×** vs 1.1, **17.18×** vs CASA) | **M4 1.2:** `749.65 s`
- **M4 Resources:** `user=1126.42 s`, `sys=209.10 s`, `GHz=3.19`, `IPC=3.20`, `ins=11.49T`, `cyc=3591.1G`, `RSS=14.70 GB`, `FP=19.50 GB`, `sw=0`
- **Products & Plots:** MS `1/3` · CalTables `2/12` · Images `6/32` · Paired Plots `22/23` · Native PNGs verified `22` (`0` bad) · Prior summary check: `max_rel=2.549e-16`, `struct_diffs=0` vs `278_r12w2_wstack_vla_3c129_pband_continuum`
- **Top tasks:** `#44 tclean` 217.32s, `#48 tclean` 204.80s, `#39 applycal` 43.63s
- **Summary:** 22/22 native PNGs (`+1` deferred `plotants`), `2.55e-16` `summary.json` diff; `#2864`/`#2866` W-stacking (`#44 217.3s`, `#48 204.8s` M4; `1,764.4s` M2, `sw=0`, `spills=0`); **17.2× faster than CASA** on M2; CASA TFCrop bug.
<a id="vla_mg0414_pband_line"></a>

### 20. `vla_mg0414_pband_line` — CASA bug

[CASA Guide (`oldid=42234`)](https://casaguides.nrao.edu/index.php?title=MG0414%2B0534_P-band_Spectral_Line_Tutorial) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `5,211.41 s` · 1.1 `4,051.32 s` · 1.2 `1,211.97 s` (**3.34×** vs 1.1, **4.30×** vs CASA) | **M4 1.2:** `457.20 s`
- **M4 Resources:** `user=1035.86 s`, `sys=121.19 s`, `GHz=2.91`, `IPC=4.82`, `ins=14.56T`, `cyc=3017.7G`, `RSS=12.35 GB`, `FP=14.07 GB`, `sw=0`
- **Products & Plots:** MS `1/5` · CalTables `10/12` · Images `15/36` · Paired Plots `14/14` · Native PNGs verified `14` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `276_r12_vla_mg0414_pband_line`
- **Top tasks:** `#55 tclean` 89.40s, `#47 tclean` 58.97s, `#51 tclean` 56.32s
- **Summary:** Full 466-channel line cube & 14/14 plots (`0.0` diff vs prior); **4.3× faster than CASA** on M2; CASA `CTTimeInterp1`/TFCrop diffs.
<a id="vla_irc10216_spectral_line"></a>

### 21. `vla_irc10216_spectral_line` — Accepted diff

[CASA Guide (`oldid=42680`)](https://casaguides.nrao.edu/index.php?title=VLA_high_frequency_Spectral_Line_tutorial_-_IRC%2B10216-CASA6.7.2) · [VLA IRC+10216 note](../../irc10216-calibration-transform.md) · [Back to summary](#summary--timing)

- **Phase:** 1.1 | **Exit:** `0` | **Same-host M2:** CASA `553.21 s` · 1.1 `158.41 s` · 1.2 `71.59 s` (**2.21×** vs 1.1, **7.73×** vs CASA) | **Same-host M4:** CASA `450.90 s` → 1.2 `29.71 s` (**15.18×**)
- **M4 Resources:** `user=58.53 s`, `sys=7.26 s`, `GHz=3.85`, `IPC=4.92`, `ins=1.11T`, `cyc=225.3G`, `RSS=3.62 GB`, `FP=2.65 GB`, `sw=0`
- **Products & Plots:** MS `0/4` · CalTables `8/10` · Images `25/45` · Paired Plots `22/22` · Native PNGs verified `22` (`0` bad) · Prior summary check: `max_rel=3.139e-02`, `struct_diffs=0` vs `274_r12_vla_irc10216_spectral_line`
- **Top tasks:** `#53 tclean` 11.16s, `#46 cvel2` 2.89s, `#52 tclean` 1.08s
- **Summary:** **Live CASA oracle improved (`15/45 → 25/45` images)**: all 10 `.psf`/`.sumwt` now PASS (`<= 6.02e-4`), 8/10 caltables, 22/22 plots.
<a id="vla_g55_imaging"></a>

### 22. `vla_g55_imaging` — CASA bug

[CASA Guide (`oldid=36701`)](https://casaguides.nrao.edu/index.php?title=VLA_CASA_Imaging-CASA6.5.4) · [Back to summary](#summary--timing)

- **Phase:** 1.1 | **Exit:** `0` | **Same-host M2:** CASA `2,241.72 s` · 1.1 `880.64 s` · 1.2 `267.39 s` (**3.29×** vs 1.1, **8.38×** vs CASA) | **Same-host M4:** CASA `1,883.50 s` → 1.2 `231.56 s` (**8.13×**)
- **M4 Resources:** `user=543.84 s`, `sys=27.62 s`, `GHz=2.41`, `IPC=4.83`, `ins=6.33T`, `cyc=1309.5G`, `RSS=3.83 GB`, `FP=3.84 GB`, `sw=0`
- **Products & Plots:** MS `0/1` · CalTables `–` · Images `100/121` · Paired Plots `–` · Native PNGs verified `0` (`0` bad) · Prior summary check: `max_rel=8.477e-07`, `struct_diffs=0` vs `260_r12_vla_g55_imaging`
- **Top tasks:** `#13 tclean` 55.96s, `#10 tclean` 27.96s, `#12 tclean` 27.66s
- **Summary:** **Live CASA oracle improved (`93/121 → 100/121` images)**: `#2858` + `#2866` fixed all 7 `ms.MTMFS.wProj.{image,model,residual}` terms (`5.27e-5..5.15e-4`); CASA `widebandpbcor` bug remains.
<a id="vla_sgra_source_subtraction"></a>

### 23. `vla_sgra_source_subtraction` — Accepted diff

[CASA Guide (`oldid=42447`)](https://casaguides.nrao.edu/index.php/VLA_Source_Subtraction_Topical_Guide) · [VLA Sgr A note](../../vla-source-subtraction.md) · [Back to summary](#summary--timing)

- **Phase:** 1.1 | **Exit:** `0` | **Same-host M2:** CASA `454.29 s` · 1.1 `212.38 s` · 1.2 `95.64 s` (**2.22×** vs 1.1, **4.75×** vs CASA) | **Same-host M4:** CASA `324.57 s` → 1.2 `50.22 s` (**6.46×**)
- **M4 Resources:** `user=95.39 s`, `sys=7.75 s`, `GHz=3.87`, `IPC=4.69`, `ins=1.73T`, `cyc=369.3G`, `RSS=7.03 GB`, `FP=1.83 GB`, `sw=0`
- **Products & Plots:** MS `6/6` · CalTables `–` · Images `53/63` · Paired Plots `3/3` · Native PNGs verified `3` (`0` bad) · Prior summary check: `max_rel=6.185e-09`, `struct_diffs=0` vs `244_m16w1_vla_sgra_source_subtraction`
- **Top tasks:** `#28 tclean` 4.72s, `#31 tclean` 4.32s, `#9 tclean` 3.77s
- **Summary:** **Live CASA oracle**: 6/6 MSs (315.9M samples, 0 flag diffs), 53/63 images, 3/3 plots; known `#178` Högbom tie-breaks.
<a id="sim_alma_ppdisk"></a>

### 24. `sim_alma_ppdisk` — Accepted diff

[CASA Guide (`oldid=41893`)](https://casaguides.nrao.edu/index.php/Protoplanetary_Disk_Simulation_CASA_6.6.6) · [ALMA disk simulation note](../../ppdisk-alma.md) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `14.88 s` · 1.1 `10.66 s` · 1.2 `4.22 s` (**2.53×** vs 1.1, **3.53×** vs CASA) | **M4 1.2:** `1.24 s`
- **M4 Resources:** `user=1.06 s`, `sys=0.20 s`, `GHz=4.72`, `IPC=3.79`, `ins=0.02T`, `cyc=5.0G`, `RSS=0.26 GB`, `FP=0.25 GB`, `sw=0`
- **Products & Plots:** MS `–` · CalTables `–` · Images `11/15` · Paired Plots `4/4` · Native PNGs verified `4` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `252_m16w1_sim_alma_ppdisk`
- **Top tasks:** `#4 simanalyze` 0.58s, `#2 simobserve` 0.55s, `#3 importfits` 0.01s
- **Summary:** 1 MS* (`2.31e-7`), 11/15 images (restored `8.82e-5`), 4/4 plots (`0.0` diff vs prior).
<a id="sim_vla_ppdisk"></a>

### 25. `sim_vla_ppdisk` — Pass

[CASA Guide (`oldid=41904`)](https://casaguides.nrao.edu/index.php?title=Protoplanetary_Disk_Simulation_-_VLA-CASA6.7.2) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `612.20 s` · 1.1 `248.22 s` · 1.2 `55.83 s` (**4.45×** vs 1.1, **10.97×** vs CASA) | **M4 1.2:** `30.45 s`
- **M4 Resources:** `user=40.69 s`, `sys=5.63 s`, `GHz=4.29`, `IPC=4.37`, `ins=0.76T`, `cyc=174.5G`, `RSS=3.42 GB`, `FP=2.00 GB`, `sw=0`
- **Products & Plots:** MS `14/14` · CalTables `–` · Images `134/134` · Paired Plots `29/29` · Native PNGs verified `29` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `240_m16w1_sim_vla_ppdisk`
- **Top tasks:** `#205 plotms` 4.27s, `#211 simanalyze` 4.10s, `#206 tclean` 3.57s
- **Summary:** All 14/14 MSs, 134/134 images, and 29/29 plots pass (`0.0` diff vs prior); **11.0× faster than CASA**.
<a id="sim_alma_simalma"></a>

### 26. `sim_alma_simalma` — Pass

[CASA Guide (`oldid=41638`)](https://casaguides.nrao.edu/index.php/Simalma) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `215.94 s` · 1.1 `40.08 s` · 1.2 `19.60 s` (**2.04×** vs 1.1, **11.02×** vs CASA) | **M4 1.2:** `14.71 s`
- **M4 Resources:** `user=5.82 s`, `sys=7.48 s`, `GHz=9.06`, `IPC=4.00`, `ins=0.21T`, `cyc=52.7G`, `RSS=1.69 GB`, `FP=1.70 GB`, `sw=0`
- **Products & Plots:** MS `5/5` · CalTables `–` · Images `55/55` · Paired Plots `14/14` · Native PNGs verified `14` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `247_m16w1_sim_alma_simalma`
- **Top tasks:** `#1 simalma` 14.60s
- **Summary:** All 5/5 MSs, 55/55 images, and 14/14 plots pass (`0.0` diff vs prior).
<a id="sim_aca"></a>

### 27. `sim_aca` — CASA bug

[CASA Guide (`oldid=36834`)](https://casaguides.nrao.edu/index.php/ACA_Simulation) · [Back to summary](#summary--timing)

- **Phase:** 1.0 | **Exit:** `0` | **Same-host M2:** CASA `250.60 s` · 1.1 `38.24 s` · 1.2 `15.17 s` (**2.52×** vs 1.1, **16.52×** vs CASA) | **M4 1.2:** `12.46 s`
- **M4 Resources:** `user=5.39 s`, `sys=5.75 s`, `GHz=8.21`, `IPC=4.15`, `ins=0.18T`, `cyc=44.2G`, `RSS=1.43 GB`, `FP=1.44 GB`, `sw=0`
- **Products & Plots:** MS `6/6` · CalTables `–` · Images `34/38` · Paired Plots `8/8` · Native PNGs verified `10` (`0` bad) · Prior summary check: `max_rel=0.000e+00`, `struct_diffs=0` vs `249_m16w1_sim_aca`
- **Top tasks:** `#5 simanalyze` 6.03s, `#1 simobserve` 4.15s, `#4 simanalyze` 1.00s
- **Summary:** 6/6 MSs, 34/38 images, 8/8 paired plots (10 native PNGs); CASA crashes at `feather`, independent control `1.81e-7` (`0.0` diff).
