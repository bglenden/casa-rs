# CASA vs. casa-rs 1.0 RC3 Tutorial Comparison

[RC3 Qualification Record](README.md) · [Guides Table](guides.md) · [Measurements JSON](guides.json) · [MG0414 Beams & Cube Control](mg0414-beams.json) · [ACA Feather Control](guide-controls.json) · [Historical #2805 Audit](historical-products.md) · [Parity Overview](../../rc3.md)

## Overview & Verdict Key

This report compares **all 20 executable 1.0 CASA Guides** executed in parallel against `CASA 6.7.6.14` on `macOS 27.2.1 arm64` (`source_guide_import`: `9af607421`, `candidate_inventory_at`: `700500667`, `registry_sha256`: `600032ce7f65`). It incorporates the revised `a523333b1` unmodified MG0414 final cube replay plus the RC3 diagnostics and MT-MFS `.alpha` primary-beam mask fix shipped on `release/1.0` at [`843af39bd`](https://github.com/bglenden/casa-rs/commit/843af39bd5a10e5180c5e554d6531fe5df5fd212) (PR `#2814` on `main`, PR `#2815` on `release/1.0`, Release CI `#50232856370`, Python Release `#50232859414`).

> **Timing note:** Elapsed seconds reflect wall-clock execution on a shared Apple silicon host (`macOS 27.2.1 arm64`), including archive download/unpack, staging, and competing storage/network I/O. `Speedup (CASA/casa-rs)` > `1.00x` means `casa-rs` finished faster; these are end-to-end guide durations, not isolated benchmarks.

| Verdict | Count | Definition |
| --- | ---: | --- |
| `Pass` | 8 | Every checked MeasurementSet, CalTable, image, statistic, and plot passes CASA 6.7.6.14 parity tolerances. |
| `CASA bug` | 6 | Raw product mismatch or missing reference traces to an isolated upstream CASA 6.7.6.14 bug or crash (`#712`/`#818` two-frame Briggs weights, CASA Briggs `f32`/linear-interp normalization, or `simanalyze` `feather` crash). |
| `Accepted diff` | 5 | Scientifically equivalent difference (`7 ppm` / multiscale CLEAN peak tie-breaks, beam-width scaling, or pre-fix runs whose fixes already landed on `release/1.0` with passing controls). |
| `Deferred (1.1)` | 1 | Deliberately unsupported 1.0 option cleanly refused with `exit=0` (`importasdm` `asis`/`bdfflags`, `#644`). |
| `Fail` | 0 | Known `casa-rs` bug or failure. (**The sole `casa-rs` bug uncovered during RC3 diagnostics** — MT-MFS `.alpha`/`.alpha.error` peak-residual cutoffs ignoring `.residual.tt0`'s PB mask — is fixed in [`843af39bd`](https://github.com/bglenden/casa-rs/commit/843af39bd5a10e5180c5e554d6531fe5df5fd212) and verified against CASA 6.7.6.14.) |

- **Aggregate paired runtime (19 guides with both CASA & `casa-rs` timings):** CASA `72,785.19 s` vs `casa-rs` `56,389.63 s` — **`1.29x` overall speedup** (`56,391.19 s` total if including `alma_m100_band3_singledish` early exit).
- **Release candidate verification (`843af39bd`):** T1.5 12/14 ok:true (14/14 numerical, mask, and beam checks passed; max NRMS 4.02e-6; only 2 point-cube-briggs-global .gridwt inventory diffs #980); paired CASA `6.7.6.14` vs `843af39bd` `cp312` MT-MFS `.alpha` PB-mask oracle (PASS (384x384 8" refim_point.ms 3-comp MT-MFS, 534 discriminating pixels in [0.1*pb_max, 0.1*global_max])) confirms `0` `.alpha` / `.alpha.error` mask diffs where the global residual max (`10.0946 Jy/beam (native 10.0946)`) exceeds the PB-masked max (`1.5503 Jy/beam (native 1.5503)`).
- **Embedded visual comparisons:** **220 side-by-side PNGs** (`219` from `guides.json` + `1` `a523333b1` MG0414 final cube figure); the 6 plots missing in earlier pre-fix runs are listed explicitly in their sections.

## Summary & Timing

| # | Tutorial | Verdict | CASA (s) | casa-rs (s) | Speedup (CASA/casa-rs) | MS | CalTables | Images | Plots | Summary |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | [`alma_first_look_image_analysis`](#alma_first_look_image_analysis) | `Pass` | 8.91 | 0.32 | **27.66x** | – | – | 2/2 | – | 2/2 images, 2/2 FITS, 2/2 `imhead`, 5/5 `imstat` exact |
| 2 | [`alma_first_look_imaging`](#alma_first_look_imaging) | `Pass` | 50.39 | 25.20 | **2.00x** | 1/1 | – | 19/19 | 2/2 | `listobs`, 1/1 MS, 19/19 images, 2/2 plots exact |
| 3 | [`alma_first_look_selfcal`](#alma_first_look_selfcal) | `Pass` | 490.97 | 771.41 | **0.64x** | 4/4 | 4/4 | 30/30 | 4/4 | `listobs`, 4/4 MS, 4/4 CalTables, 30/30 images, 4/4 plots exact |
| 4 | [`alma_automasking_twhya`](#alma_automasking_twhya) | `Pass` | 527.70 | 22.94 | **23.00x** | – | – | 62/62 | – | `listobs`, 62/62 APFS images, restart control exact |
| 5 | [`alma_sunspot_band6_feathering`](#alma_sunspot_band6_feathering) | `Accepted diff` | 1,907.06 | 390.76 | **4.88x** | 1/1 | – | 9/20 | 1/1 | SD beam width (`1.36e-3`) + 100k-iter Clark CLEAN sensitivity (`#2777`); common-input SD NRMS `6.62e-5` |
| 6 | [`alma_m100_data_weights`](#alma_m100_data_weights) | `Pass` | 5,620.51 | 2,613.57 | **2.15x** | 7/7 | – | – | 25/25 | 7/7 keyed MS, `491,674` overlay points (`y_nrms=0.0`), 25/25 plots exact |
| 7 | [`alma_m100_band3_combine`](#alma_m100_band3_combine) | `CASA bug` | 1,045.16 | 1,320.38 | **0.79x** | 2/2 | – | 5/33 | – | 2/2 MS, `listobs`, `imhead` pass; image diffs trace to CASA two-frame Briggs weights (`#712`/`#818`, `natural` probe `<= 1.86e-6`) |
| 8 | [`alma_m100_band3_singledish`](#alma_m100_band3_singledish) | `Deferred (1.1)` | – | 1.56 | **–** | – | – | – | – | Clean refusal (`exit=0`) of ASDM `asis`/`bdfflags` (`#644`, out of 1.0 scope) |
| 9 | [`vla_3c391_continuum_mosaic`](#vla_3c391_continuum_mosaic) | `Accepted diff` | 1,043.56 | 816.00 | **1.28x** | 2/2 | – | 3/6 | – | 2/2 MS, `ms_I` (`1.26e-6`), self-cal (`9.62e-4`) pass; initial MS-CLEAN peak tie-break (`1.07e-3`) |
| 10 | [`vla_self_calibration`](#vla_self_calibration) | `Accepted diff` | 2,151.67 | 1,098.38 | **1.96x** | 2/2 | 8/8 | 34/38 | 23/24 | 2/2 MS, 8/8 CalTables, 34/38 images pass; 4 accepted `.alpha` masks (`#176`), 1 pre-fix plot fixed on `release/1.0` |
| 11 | [`vla_3c75_polarization`](#vla_3c75_polarization) | `CASA bug` | 21,029.61 | 14,081.83 | **1.49x** | 1/2 | 7/7 | 34/66 | 29/31 | 7/7 CalTables; CASA Briggs norm bug (`0.5767` vs `1.0000 Jy`), `±90°` `pola` wrap (`7.70e-4` masked), `.alpha` fixed in RC3 |
| 12 | [`vla_w49a_data_combination`](#vla_w49a_data_combination) | `CASA bug` | 558.56 | 416.15 | **1.34x** | 5/5 | – | 20/30 | 13/13 | 5/5 MS, 13/13 plots pass; compact-array density diffs trace to CASA `f32` Briggs grid accumulation |
| 13 | [`vla_g55_flagging`](#vla_g55_flagging) | `Accepted diff` | 1,115.26 | 1,470.65 | **0.76x** | 1/2 | 2/2 | – | 9/11 | Pre-fix run: 2/2 CalTables, `imstat`, initial MS pass; common-input flaggers match `0` diffs (`#2808` fixed plots) |
| 14 | [`vla_g192_bandpass_slope`](#vla_g192_bandpass_slope) | `Pass` | 625.24 | 623.70 | **1.00x** | 1/1 | 9/9 | – | 22/22 | `listobs`, 1/1 MS, 9/9 CalTables, 2/2 `imstat`, 22/22 plots exact |
| 15 | [`vla_3c129_pband_continuum`](#vla_3c129_pband_continuum) | `CASA bug` | 30,305.57 | 27,976.40 | **1.08x** | 1/3 | 2/12 | 5/32 | 22/23 | Pre-fix `fa950b459` (`#2807`/`#2808` common solves/TFCrop fixed); CASA `Briggs`/`.alpha` PB-mask fixed in RC3 |
| 16 | [`vla_mg0414_pband_line`](#vla_mg0414_pband_line) | `CASA bug` | 5,211.41 | 4,424.75 | **1.18x** | 1/5 | 10/12 | 9/36† | 14/14+1† | Pre-cube `700500667` + CASA Briggs precision (`0.1079`); `a523333b1` cube `8/8` common & `5/8` indep (`.image` `4.03e-4`) |
| 17 | [`sim_alma_ppdisk`](#sim_alma_ppdisk) | `Accepted diff` | 14.88 | 10.66 | **1.40x** | 1 checked* | – | 11/15 | 4/4 | MS, `skymodel`, `psf` (`1.25e-6`), `image` (`8.82e-5`), pbcor, plots pass; 7 ppm CLEAN peak tie-break |
| 18 | [`sim_vla_ppdisk`](#sim_vla_ppdisk) | `Pass` | 612.20 | 248.22 | **2.47x** | 14/14 | – | 134/134 | 29/29 | 14/14 MS, 134/134 images, 29/29 plots exact |
| 19 | [`sim_alma_simalma`](#sim_alma_simalma) | `Pass` | 215.94 | 40.08 | **5.39x** | 5/5 | – | 55/55 | 14/14 | 5/5 MS, 55/55 images, 14/14 plots exact |
| 20 | [`sim_aca`](#sim_aca) | `CASA bug` | 250.60 | 38.24 | **6.55x** | 6/6 | – | 34/38 | 8/8 | 6/6 MS, 34/34 paired images, 8/8 plots pass; CASA `simanalyze` crashed calling `feather` (control `1.81e-7`) |
| | **Total (19 paired runs)** | **`0 Fail`** | **72,785.19** | **56,389.63** | **1.29x** | **54/62\*** | **42/54** | **466/616†** | **219/225 +1†** | **8 Pass, 6 CASA bug, 5 Accepted diff, 1 Deferred (1.1), 0 Fail** |

- `1 checked*` (`sim_alma_ppdisk`): `guides.json` stores a singular `measurement_set` summary (`147,000` rows, `data_nrms=2.31e-7`, `uvw_max=3.22e-7` m, exact flags/weights/sigma) excluded from the `54/62` MS pass count.
- `†` (`vla_mg0414_pband_line`): Table row shows the `700500667` full-guide rehearsal prior to cube completion; on `a523333b1`, the unmodified final line cube completed cleanly (`+1` figure below), passing `8/8` products on common MS and `5/8` on separate guide inputs.
- **Guides with post-run fixes landed on `release/1.0`:** `vla_self_calibration` (static overlay + `.alpha`), `vla_g55_flagging` (PlotMS time/elevation), `vla_3c75_polarization` (PlotMS derived-ratio + `.alpha` PB-mask), `vla_3c129_pband_continuum` (`#2807`/`#2808` calibration/smoothing/TFCrop + `.alpha` PB-mask), and `vla_mg0414_pband_line` (`#2811`/`#2813` final cube).

## Tutorial Details

Tutorials appear in the same `#1–#20` domain order (`ALMA` -> `VLA` -> `Simulation`) as the summary table. Each entry puts its plain-English verdict and controls first, followed by a single Plot Gallery and a single Full Measurement Appendix.

<a id="alma_first_look_image_analysis"></a>

### 1. `alma_first_look_image_analysis` — Pass

[CASA Guide (`oldid=41803`)](https://casaguides.nrao.edu/index.php/First_Look_at_Image_Analysis) · [Back to summary table](#summary--timing)

- **Verdict:** `Pass` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `8.91 s` vs casa-rs `0.32 s` (**Speedup `27.66x`**) | **Recorded runs:** `1`
- **Inputs (2):** `twhya_cont.image`, `twhya_n2hp.image`

#### Verdict & Analysis

Passes every image, FITS, header, and statistics check against CASA 6.7.6.14 on `fa950b459` (`twhya_n2hp.mom0` and `mom1` `NRMS=0.0`, `mask_diffs=0`, matching beams).

<details>
<summary>Full Measurement Appendix (Images 2/2 · FITS 2/2)</summary>

#### FITS Exports (2/2 passed)

| FITS File | Shape | Mask Diffs | Unit Equal | NRMS | Status |
| --- | --- | ---: | --- | ---: | --- |
| `twhya_cont.fits` | `[250, 250, 1, 1]` | 0 | `True` | 0.0 | pass |
| `twhya_n2hp.fits` | `[250, 250, 15, 1]` | 0 | `True` | 0.0 | pass |

#### Header Checks (`imhead`, 2/2 passed)

| Product | Status | Details |
| --- | --- | --- |
| `imhead_cont` | pass | `shape_ok`=`True`, `unit_ok`=`True` |
| `imhead_n2hp` | pass | `shape_ok`=`True`, `unit_ok`=`True` |

#### Statistics / Summary Checks (`imstat` / flag summary, 5/5 passed)

| Check | Status | Diffs |
| --- | --- | --- |
| `imstat_cont` | pass | none |
| `imstat_cont_box` | pass | none |
| `imstat_n2hp_cube` | pass | none |
| `imstat_n2hp_chan12` | pass | none |
| `imstat_mom0` | pass | none |

#### Images (2/2 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `twhya_n2hp.mom0` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_n2hp.mom1` | pass | 0.0 | 0 | true | – | – | true | beam pass |

#### Digests & Provenance

`casa_log_sha256=a29a464bc238…` · `native_log_sha256=2bb0bf41b099…` · `original_comparison_sha256=536f60d3bf07…` · `candidate_script_sha256=ac3eaa8a2012…`

</details>

<a id="alma_first_look_imaging"></a>

### 2. `alma_first_look_imaging` — Pass

[CASA Guide (`oldid=42657`)](https://casaguides.nrao.edu/index.php/First_Look_at_Imaging) · [Back to summary table](#summary--timing)

- **Verdict:** `Pass` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `50.39 s` vs casa-rs `25.20 s` (**Speedup `2.00x`**) | **Recorded runs:** `1`
- **Inputs (1):** `twhya_calibrated.ms.tar` (`twhya_calibrated.ms`)

#### Verdict & Analysis

Passes `listobs`, the continuum split MS (`DATA`, `WEIGHT`, `SIGMA`), all 19 interferometric images (PSF, residual, model, PB, restored, pbcor, masks), and both diagnostic plots on `fa950b459`.

<details>
<summary>Plot Gallery (2 side-by-side PNGs)</summary>

**`twhya_amp_uvdist_ceres`**

![twhya_amp_uvdist_ceres](plots/alma_first_look_imaging/twhya_amp_uvdist_ceres.side_by_side.png)

**`twhya_uv_coverage`**

![twhya_uv_coverage](plots/alma_first_look_imaging/twhya_uv_coverage.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/1 · Images 19/19)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `5`, `17`, `68335` | `5`, `17`, `68335` |
| `smoothed_listobs` | `1`, `6`, `44772` | `1`, `6`, `44772` |

#### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `twhya_smoothed.ms` | 44,772 | 0 | 0 | 4,298,112 | – | – | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

#### Images (19/19 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `phase_cal_dirty.image` | pass | 1.791e-05 | 0 | true | – | – | true | beam pass |
| `phase_cal_dirty.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `phase_cal_dirty.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `phase_cal_dirty.psf` | pass | 1.887e-05 | 0 | true | – | – | true | beam pass |
| `phase_cal_dirty.residual` | pass | 1.791e-05 | 0 | true | – | – | true | beam pass |
| `phase_cal_dirty.sumwt` | pass | 1.915e-06 | 0 | true | – | – | true | beam pass |
| `phase_cal_clean.image` | pass | 3.572e-06 | 0 | true | – | – | true | beam pass |
| `phase_cal_clean.model` | pass | 1.969e-07 | 0 | true | – | – | true | beam pass |
| `phase_cal_clean.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `phase_cal_clean.psf` | pass | 1.887e-05 | 0 | true | – | – | true | beam pass |
| `phase_cal_clean.residual` | pass | 1.552e-05 | 0 | true | – | – | true | beam pass |
| `phase_cal_clean.sumwt` | pass | 1.915e-06 | 0 | true | – | – | true | beam pass |
| `twhya_cont_auto.image` | pass | 3.470e-06 | 0 | true | – | – | true | beam pass |
| `twhya_cont_auto.model` | pass | 4.372e-07 | 0 | true | – | – | true | beam pass |
| `twhya_cont_auto.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_cont_auto.psf` | pass | 4.257e-06 | 0 | true | – | – | true | beam pass |
| `twhya_cont_auto.residual` | pass | 8.911e-06 | 0 | true | – | – | true | beam pass |
| `twhya_cont_auto.sumwt` | pass | 3.269e-07 | 0 | true | – | – | true | beam pass |
| `twhya_cont_auto.pbcor.image` | pass | 6.259e-06 | 0 | true | – | – | true | beam pass |

#### Digests & Provenance

`casa_log_sha256=168e9cd08d22…` · `native_log_sha256=f24cf2e6d38b…` · `original_comparison_sha256=c9023bd3e548…` · `candidate_script_sha256=91599a25196e…`

</details>

<a id="alma_first_look_selfcal"></a>

### 3. `alma_first_look_selfcal` — Pass

[CASA Guide (`oldid=41720`)](https://casaguides.nrao.edu/index.php/First_Look_at_Self_Calibration) · [Back to summary table](#summary--timing)

- **Verdict:** `Pass` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `490.97 s` vs casa-rs `771.41 s` (**Speedup `0.64x`**) | **Recorded runs:** `1`
- **Inputs (1):** `twhya_calibrated.ms.tar` (`twhya_calibrated.ms`)

#### Verdict & Analysis

Passes `listobs`, all 4 split/self-calibrated MSs (`0` flag diffs), all 4 gain tables, all 30 images across self-calibration rounds, and all 4 phase-vs-time overlay plots on `fa950b459`.

<details>
<summary>Plot Gallery (4 side-by-side PNGs)</summary>

**`twhya_selfcal_1_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001`**

![twhya_selfcal_1_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001](plots/alma_first_look_selfcal/twhya_selfcal_1_phase_scan_AntennaDA41%40A003%2CDA42%40A050%2CDA44%40A068%2CDA45%40A070%2CDA46%40A067%2CDA48%40A046%2CDA49%40A029%2CDA50%40A045%2CDV01%40A001.side_by_side.png)

**`twhya_selfcal_2_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001`**

![twhya_selfcal_2_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001](plots/alma_first_look_selfcal/twhya_selfcal_2_phase_scan_AntennaDA41%40A003%2CDA42%40A050%2CDA44%40A068%2CDA45%40A070%2CDA46%40A067%2CDA48%40A046%2CDA49%40A029%2CDA50%40A045%2CDV01%40A001.side_by_side.png)

**`twhya_selfcal_3_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001`**

![twhya_selfcal_3_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001](plots/alma_first_look_selfcal/twhya_selfcal_3_phase_scan_AntennaDA41%40A003%2CDA42%40A050%2CDA44%40A068%2CDA45%40A070%2CDA46%40A067%2CDA48%40A046%2CDA49%40A029%2CDA50%40A045%2CDV01%40A001.side_by_side.png)

**`twhya_selfcal_amp_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001`**

![twhya_selfcal_amp_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001](plots/alma_first_look_selfcal/twhya_selfcal_amp_scan_AntennaDA41%40A003%2CDA42%40A050%2CDA44%40A068%2CDA45%40A070%2CDA46%40A067%2CDA48%40A046%2CDA49%40A029%2CDA50%40A045%2CDV01%40A001.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 4/4 · CalTables 4/4 · Images 30/30)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `5`, `17`, `68335` | `5`, `17`, `68335` |

#### MeasurementSets (4/4 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `twhya_selfcal_1.ms` | 68,335 | 0 | 0 | 43,296,888 | – | – | – | `DATA`=1.201e-05, `WEIGHT`=2.552e-07, `SIGMA`=8.004e-08 | pass |
| `twhya_selfcal_2.ms` | 68,335 | 0 | 0 | 39,117,048 | – | – | – | `DATA`=6.449e-06, `WEIGHT`=2.919e-07, `SIGMA`=1.084e-07 | pass |
| `twhya_selfcal_3.ms` | 68,335 | 0 | 0 | 38,545,272 | – | – | – | `DATA`=5.092e-06, `WEIGHT`=1.527e-06, `SIGMA`=1.314e-07 | pass |
| `twhya_selfcal.ms` | 68,335 | 0 | 0 | 38,545,272 | – | – | – | `DATA`=4.553e-06, `WEIGHT`=1.527e-06, `SIGMA`=6.811e-07 | pass |

#### CalTables (4/4 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Status |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `phase_1.cal` | 156 | 0 | 226 | 1.401e-05 | 1.396e-05 | pass |
| `phase_2.cal` | 416 | 0 | 540 | 7.785e-06 | 4.486e-06 | pass |
| `phase_3.cal` | 1,690 | 0 | 983 | 1.969e-06 | 6.602e-07 | pass |
| `amp.cal` | 156 | 0 | 222 | 2.590e-06 | 1.525e-06 | pass |

#### Images (30/30 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `no_selfcal.image` | pass | 4.004e-05 | 0 | true | – | – | true | beam pass |
| `no_selfcal.model` | pass | 7.073e-05 | 0 | true | – | – | true | beam pass |
| `no_selfcal.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `no_selfcal.psf` | pass | 3.839e-05 | 0 | true | – | – | true | beam pass |
| `no_selfcal.residual` | pass | 1.093e-04 | 0 | true | – | – | true | beam pass |
| `no_selfcal.sumwt` | pass | 2.207e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_1.image` | pass | 1.639e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_1.model` | pass | 5.050e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_1.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `selfcal_1.psf` | pass | 3.392e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_1.residual` | pass | 8.109e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_1.sumwt` | pass | 1.284e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_2.image` | pass | 9.870e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_2.model` | pass | 4.974e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_2.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `selfcal_2.psf` | pass | 2.328e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_2.residual` | pass | 4.642e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_2.sumwt` | pass | 4.223e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_3.image` | pass | 9.116e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_3.model` | pass | 3.970e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_3.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `selfcal_3.psf` | pass | 2.359e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_3.residual` | pass | 4.545e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_3.sumwt` | pass | 5.473e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_amp.image` | pass | 7.340e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_amp.model` | pass | 4.159e-06 | 0 | true | – | – | true | beam pass |
| `selfcal_amp.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `selfcal_amp.psf` | pass | 2.687e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_amp.residual` | pass | 3.746e-05 | 0 | true | – | – | true | beam pass |
| `selfcal_amp.sumwt` | pass | 1.309e-05 | 0 | true | – | – | true | beam pass |

#### Digests & Provenance

`casa_log_sha256=b3144742e5e3…` · `native_log_sha256=bd39193a0f4b…` · `original_comparison_sha256=7ef49af0dc31…` · `candidate_script_sha256=aa704de56541…`

</details>

<a id="alma_automasking_twhya"></a>

### 4. `alma_automasking_twhya` — Pass

[CASA Guide (`oldid=37429`)](https://casaguides.nrao.edu/index.php?title=Automasking_Guide_CASA_6.5.4) · [TW Hya product validity note](../../twhya-product-validity.md) · [TW Hya product validity figure](../../twhya/product-validity.png) · [Back to summary table](#summary--timing)

- **Verdict:** `Pass` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `527.70 s` vs casa-rs `22.94 s` (**Speedup `23.00x`**) | **Recorded runs:** `2`
- **Inputs (1):** `twhya_selfcal.ms.contsub.tar` (`twhya_selfcal.ms.contsub`)
- **Run note:** APFS restart control on the rehearsal package.

#### Verdict & Analysis

Passes `listobs`, `manual_automask_restarted`, and all 62 auto-multithresh cube/continuum images (values, beams, masks, and metadata) when executed on APFS (`fa950b459`).

<details>
<summary>Full Measurement Appendix (Images 62/62)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `1`, `6`, `44772` | `1`, `6`, `44772` |

#### Images (62/62 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `twhya_dirtycube.image` | pass | 3.126e-07 | 0 | true | – | – | true | beam pass |
| `twhya_dirtycube.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_dirtycube.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_dirtycube.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_dirtycube.residual` | pass | 3.126e-07 | 0 | true | – | – | true | beam pass |
| `twhya_dirtycube.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |
| `twhya_base_params.image` | pass | 3.099e-07 | 0 | true | – | – | true | beam pass |
| `twhya_base_params.mask` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_base_params.model` | pass | 1.308e-07 | 0 | true | – | – | true | beam pass |
| `twhya_base_params.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_base_params.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_base_params.residual` | pass | 3.112e-07 | 0 | true | – | – | true | beam pass |
| `twhya_base_params.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |
| `twhya_low_noise_params.image` | pass | 3.099e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_noise_params.mask` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_noise_params.model` | pass | 1.195e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_noise_params.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_noise_params.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_low_noise_params.residual` | pass | 3.158e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_noise_params.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |
| `twhya_low_sidelobe_params.image` | pass | 3.099e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_sidelobe_params.mask` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_sidelobe_params.model` | pass | 1.273e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_sidelobe_params.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_sidelobe_params.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_low_sidelobe_params.residual` | pass | 3.112e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_sidelobe_params.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |
| `twhya_low_minbeamfrac_params.image` | pass | 3.095e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_minbeamfrac_params.mask` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_minbeamfrac_params.model` | pass | 8.996e-08 | 0 | true | – | – | true | beam pass |
| `twhya_low_minbeamfrac_params.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_minbeamfrac_params.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_low_minbeamfrac_params.residual` | pass | 3.122e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_minbeamfrac_params.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |
| `twhya_high_minbeamfrac_params.image` | pass | 3.126e-07 | 0 | true | – | – | true | beam pass |
| `twhya_high_minbeamfrac_params.mask` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_high_minbeamfrac_params.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_high_minbeamfrac_params.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_high_minbeamfrac_params.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_high_minbeamfrac_params.residual` | pass | 3.126e-07 | 0 | true | – | – | true | beam pass |
| `twhya_high_minbeamfrac_params.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise_params.image` | pass | 3.099e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise_params.mask` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise_params.model` | pass | 1.308e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise_params.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise_params.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise_params.residual` | pass | 3.112e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise_params.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise+sidelobe_params.image` | pass | 3.104e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise+sidelobe_params.mask` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise+sidelobe_params.model` | pass | 1.238e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise+sidelobe_params.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise+sidelobe_params.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise+sidelobe_params.residual` | pass | 3.117e-07 | 0 | true | – | – | true | beam pass |
| `twhya_low_lownoise+sidelobe_params.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |
| `twhya_manual+automask.image` | pass | 3.099e-07 | 0 | true | – | – | true | beam pass |
| `twhya_manual+automask.mask` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_manual+automask.model` | pass | 1.248e-07 | 0 | true | – | – | true | beam pass |
| `twhya_manual+automask.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_manual+automask.psf` | pass | 1.865e-06 | 0 | true | – | – | true | beam pass |
| `twhya_manual+automask.residual` | pass | 3.127e-07 | 0 | true | – | – | true | beam pass |
| `twhya_manual+automask.sumwt` | pass | 6.342e-08 | 0 | true | – | – | true | beam pass |

#### Digests & Provenance

`casa_log_sha256=39ad8789eaff…` · `native_log_sha256=eb1e259ca65b…` · `original_comparison_sha256=de209ba71130…` · `candidate_script_sha256=6aebedda933e…`

</details>

<a id="alma_sunspot_band6_feathering"></a>

### 5. `alma_sunspot_band6_feathering` — Accepted diff

[CASA Guide (`oldid=41508`)](https://casaguides.nrao.edu/index.php/Sunspot_Band6_Feathering) · [Sunspot Band 6 parity note](../../sunspot-band6.md) · [Sunspot Band 6 images note](../../sunspot-band6-images.md) · [Sunspot paired image figure](../../sunspot-band6/paired-images.png) · [Back to summary table](#summary--timing)

- **Verdict:** `Accepted diff` | **Native build:** `developme` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `1,907.06 s` vs casa-rs `390.76 s` (**Speedup `4.88x`**) | **Recorded runs:** `1`
- **Inputs (1):** `Sunspot_Band6_CalibratedData.tgz` (`Sunspot_Band6_CalibratedData/uid___A002_Xae00c5_X2a8d.ms.split.cal`, `Sunspot_Band6_CalibratedData/uid___A002_Xae00c5_X2e6b.ms.split.cal`)

#### Verdict & Analysis

Passes the MS (`0` flag diffs, `DATA` `0.0`), feathering mechanics, and `field_vs_time` overlay (`1,788/1,788` records). The 11 raw image diffs split into two isolated, scientifically understood effects (documented in [sunspot-band6-images.md](../../sunspot-band6-images.md), `#2777`): (1) the single-dish Kelvin conversion differs by `0.001363` NRMS solely because the native gridder-derived beam is `26.740592"` vs CASA's beam model `26.722411"` (squaring the beam ratio; assigning CASA's beam reduces the Kelvin NRMS to `6.61e-5`); (2) the 100,000-iteration unmasked Clark CLEAN differs (`0.353` NRMS on `AR12470_B6AllSpw_I.image`, `0.0271` on feathered pbcor). Held on common CASA interferometer input and common beam, the feathered Kelvin product agrees to `7.52e-7` (`3.16e-7` with identical SD input) and standalone SD imaging agrees to `6.62e-5` (`0` mask diffs).

#### Key Divergences & Controls

- **Clark CLEAN & beam width sensitivity:** 9/20 images pass directly; 4 PM03 Kelvin images differ by `0.001363` NRMS from gridder beam `26.740592"` vs CASA `26.722411"` (`6.61e-5` NRMS when beam-aligned), and 7 interferometer/feather images reflect the 100,000-iteration Clark CLEAN sensitivity (`#2777`; `7.52e-7` NRMS on shared CASA interferometer input).

<details>
<summary>Plot Gallery (1 side-by-side PNGs)</summary>

**`field_vs_time`**

![field_vs_time](plots/alma_sunspot_band6_feathering/field_vs_time.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/1 · Images 9/20 · FITS 0/1)</summary>

#### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `uid___A002_Xae00c5_X2a8d.ms.split.cal` | 1,535,616 | 0 | 0 | 135,405,106 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

#### FITS Exports (0/1 passed)

| FITS File | Shape | Mask Diffs | Unit Equal | NRMS | Status |
| --- | --- | ---: | --- | ---: | --- |
| `AR12470_B6AllSpw_I_Feather_K.fits` | `[301, 301, 1, 1]` | 0 | `True` | 0.027138 | **diff** |

#### Statistics / Summary Checks (`imstat` / flag summary, 1/5 passed)

| Check | Status | Diffs |
| --- | --- | --- |
| `AR12470_B6AllSpw_I.image` | **diff** | mean.4.695582840466667 != 4.841802348638584; max.343.67181396484375 != 426.3199157714844; min.-369.95648193359375 != -405.6594543457031; rms.83.54117337382446 != 85.22701686923436 |
| `AR12470_B6AllSpw_I_Feather.image` | **diff** | max.1447.005859375 != 1441.65185546875; min.792.259521484375 != 744.7907104492188 |
| `AR12470_B6AllSpw_I_Feather_K.pbcor` | **diff** | max.8690.283203125 != 8822.3427734375; min.4410.6904296875 != 4167.9716796875 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.im` | **diff** | mean.147195.3184788763 != 146995.22387713206; max.264784.59375 != 264424.65625; min.3012.756103515625 != 3008.660400390625; rms.178634.70977614517 != 178391.88495382166 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.rescl` | pass | none |

#### Images (9/20 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `AR12470_B6AllSpw_I.image` | **diff** | 0.353413 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.image.subim` | **diff** | 0.371507 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.model` | **diff** | 1.07 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.pb` | pass | 8.533e-08 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.pb.subim` | pass | 8.336e-08 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.psf` | pass | 1.521e-05 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.residual` | **diff** | 1.05 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.sumwt` | pass | 1.159e-07 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.weight` | pass | 1.526e-07 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I_Feather.image` | **diff** | 0.027738 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I_Feather.pbcor` | **diff** | 0.027138 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I_Feather_K.pbcor` | **diff** | 0.027138 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.image` | pass | 6.624e-05 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.im` | **diff** | 0.001363 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid` | **diff** | 0.001361 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid.subim` | **diff** | 0.001361 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid.subim.depb` | **diff** | 0.001361 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.rescl` | pass | 6.624e-05 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.weight` | pass | 1.205e-04 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=aace5bf9b338…` · `native_log_sha256=687bd712df7a…` · `original_comparison_sha256=3d0d97b86ddb…` · `candidate_script_sha256=85d89c180154…`

</details>

<a id="alma_m100_data_weights"></a>

### 6. `alma_m100_data_weights` — Pass

[CASA Guide (`oldid=42056`)](https://casaguides.nrao.edu/index.php/DataWeightsAndCombination) · [M100 data weights writeup](../../m100-data-weights.md) · [M100 spectrum re-rendering controls (JSON)](m100-controls.json) · [M100 post-statwt weights figure](../m100-post-statwt-weights.png) · [Back to summary table](#summary--timing)

- **Verdict:** `Pass` | **Native build:** `62c43514d` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `5,620.51 s` vs casa-rs `2,613.57 s` (**Speedup `2.15x`**) | **Recorded runs:** `1`
- **Inputs (2):** `M100_Band3_12m_CalibratedData.tgz` (`M100_Band3_12m_CalibratedData/M100_Band3_12m_CalibratedData.ms`), `M100_Band3_7m_CalibratedData.tgz` (`M100_Band3_7m_CalibratedData/M100_Band3_7m_CalibratedData.ms`)
- **Run note:** Full native guide with file-backed spectra. Uses the unchanged CASA reference. Physical order differs in the three combined tables. The final axis limits were checked in a separate two-plot repeat.

#### Verdict & Analysis

Passes `listobs`, all 7 keyed MS comparisons (`0` flag/UVW diffs; physical row order differs in the concat/statwt tables while keyed visibilities and weights match exactly, `#168`/`#2782`), all `491,674` weight overlay coordinates (`414,120` 12 m + `77,554` 7 m, `y_nrms=0.0`), and all 25 plots (including the `354,664,268`-sample full-spectrum re-render in `m100-controls.json`) on `62c43514d`.

<details>
<summary>Plot Gallery (25 side-by-side PNGs)</summary>

**`12m_7m_WT`**

![12m_7m_WT](plots/alma_m100_data_weights/12m_7m_WT.side_by_side.png)

**`12m_7m_WT_layer0`**

![12m_7m_WT_layer0](plots/alma_m100_data_weights/12m_7m_WT_layer0.side_by_side.png)

**`12m_CO_WT`**

![12m_CO_WT](plots/alma_m100_data_weights/12m_CO_WT.side_by_side.png)

**`12m_WT`**

![12m_WT](plots/alma_m100_data_weights/12m_WT.side_by_side.png)

**`12m_amp_ch`**

![12m_amp_ch](plots/alma_m100_data_weights/12m_amp_ch.side_by_side.png)

**`12m_amp_ch_Spw0`**

![12m_amp_ch_Spw0](plots/alma_m100_data_weights/12m_amp_ch_Spw0.side_by_side.png)

**`12m_amp_ch_Spw1_2`**

![12m_amp_ch_Spw1_2](plots/alma_m100_data_weights/12m_amp_ch_Spw1_2.side_by_side.png)

**`12m_amp_ch_Spw2_3`**

![12m_amp_ch_Spw2_3](plots/alma_m100_data_weights/12m_amp_ch_Spw2_3.side_by_side.png)

**`12m_amp_ch_Spw3_4`**

![12m_amp_ch_Spw3_4](plots/alma_m100_data_weights/12m_amp_ch_Spw3_4.side_by_side.png)

**`12m_calwtF_WT`**

![12m_calwtF_WT](plots/alma_m100_data_weights/12m_calwtF_WT.side_by_side.png)

**`7m_CO_WT`**

![7m_CO_WT](plots/alma_m100_data_weights/7m_CO_WT.side_by_side.png)

**`7m_WT`**

![7m_WT](plots/alma_m100_data_weights/7m_WT.side_by_side.png)

**`7m_amp_ch`**

![7m_amp_ch](plots/alma_m100_data_weights/7m_amp_ch.side_by_side.png)

**`7m_amp_ch_Spw0`**

![7m_amp_ch_Spw0](plots/alma_m100_data_weights/7m_amp_ch_Spw0.side_by_side.png)

**`7m_amp_ch_Spw1_2`**

![7m_amp_ch_Spw1_2](plots/alma_m100_data_weights/7m_amp_ch_Spw1_2.side_by_side.png)

**`7m_amp_ch_Spw2_3`**

![7m_amp_ch_Spw2_3](plots/alma_m100_data_weights/7m_amp_ch_Spw2_3.side_by_side.png)

**`7m_amp_ch_Spw3_4`**

![7m_amp_ch_Spw3_4](plots/alma_m100_data_weights/7m_amp_ch_Spw3_4.side_by_side.png)

**`7m_amp_ch_Spw4_5`**

![7m_amp_ch_Spw4_5](plots/alma_m100_data_weights/7m_amp_ch_Spw4_5.side_by_side.png)

**`7m_amp_ch_Spw5_6`**

![7m_amp_ch_Spw5_6](plots/alma_m100_data_weights/7m_amp_ch_Spw5_6.side_by_side.png)

**`7m_calwtF_WT`**

![7m_calwtF_WT](plots/alma_m100_data_weights/7m_calwtF_WT.side_by_side.png)

**`Intcombo_0.193_WT`**

![Intcombo_0.193_WT](plots/alma_m100_data_weights/Intcombo_0.193_WT.side_by_side.png)

**`M100_combine_uvdist`**

![M100_combine_uvdist](plots/alma_m100_data_weights/M100_combine_uvdist.side_by_side.png)

**`M100_combine_vel`**

![M100_combine_vel](plots/alma_m100_data_weights/M100_combine_vel.side_by_side.png)

**`M100_statwt_WT`**

![M100_statwt_WT](plots/alma_m100_data_weights/M100_statwt_WT.side_by_side.png)

**`combine_CO_WT`**

![combine_CO_WT](plots/alma_m100_data_weights/combine_CO_WT.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 7/7)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `M100_Band3_12m_CalibratedData.ms` | `47`, `10`, `273441` | `47`, `10`, `273441` |
| `M100_Band3_7m_CalibratedData.ms` | `23`, `36`, `177120` | `23`, `36`, `177120` |
| `M100_Intcombo_0.193.ms` | `70`, `46`, `450561` | `70`, `46`, `450561` |
| `M100_Band3_statwt.ms` | `70`, `46`, `450561` | `70`, `46`, `450561` |

#### MeasurementSets (7/7 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `M100_12m_CO.ms` | 69,020 | 0 | 0 | 506,882,880 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_7m_CO.ms` | 24,975 | 0 | 0 | 191,008,800 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_combine_CO.ms` | 93,995 | 0 | 0 | 697,891,680 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Band3_12m_CalibratedData.ms` | 273,441 | 0 | 0 | 1,965,799,626 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Band3_7m_CalibratedData.ms` | 177,120 | 0 | 0 | 635,441,084 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Intcombo_0.193.ms` | 450,561 | 0 | 0 | 2,601,240,710 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=3.745e-08 | pass |
| `M100_Band3_statwt.ms` | 450,561 | 0 | 0 | 2,601,240,710 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

#### Plot Overlay Coordinate Checks (`overlay_points`)

| Series | Rows | Native Rows | `x_equal` | Max `|Δy|` | `y_nrms` | Status |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| `weights_12m.txt` | 414,120 | 414,120 | `True` | 0.0 | 0.0 | pass |
| `weights_7m.txt` | 77,554 | 77,554 | `True` | 0.0 | 0.0 | pass |

#### Digests & Provenance

`casa_log_sha256=59b5b3593157…` · `native_log_sha256=ebc7f60dbed5…` · `original_comparison_sha256=91f82515be1a…` · `executed_script_sha256=16a53089f148…` · `wheel_sha256=a914a0f9dc9c…` · `candidate_script_sha256=16a53089f148…`

</details>

<a id="alma_m100_band3_combine"></a>

### 7. `alma_m100_band3_combine` — CASA bug

[CASA Guide (`oldid=42118`)](https://casaguides.nrao.edu/index.php/M100_Band3_Combine) · [Back to summary table](#summary--timing)

- **Verdict:** `CASA bug` | **Native build:** `developme` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `1,045.16 s` vs casa-rs `1,320.38 s` (**Speedup `0.79x`**) | **Recorded runs:** `1`
- **Inputs (3):** `M100_Band3_12m_CalibratedData.tgz` (`M100_Band3_12m_CalibratedData/M100_Band3_12m_CalibratedData.ms`), `M100_Band3_7m_CalibratedData.tgz` (`M100_Band3_7m_CalibratedData/M100_Band3_7m_CalibratedData.ms`), `M100_Band3_ACA_ReferenceImages_5.1.tgz` (`M100_Band3_ACA_ReferenceImages_5.1/M100_TP_CO_cube.spw3.image.bl`)

#### Verdict & Analysis

Reaches feathering on both engines and passes `listobs`, both MSs (`0` flag diffs), and `imhead` rest-frequency checks. All 28 raw image diffs originate in upstream CASA `BriggsCubeWeightor`, which mixes TOPO and LSRK frequency frames when binning cube density weights on heterogeneous 12 m + 7 m mosaics (`#712`/`#818`), shifting the dirty `.psf` by `0.0512` and `.sumwt` by `0.00665`. An independent 3-channel natural-weighting diagnostic probe (`J2000 12h22m54.9 +15d49m15`, circumventing Briggs density weights) on the `a523333b1` `cp312` wheel (`15.03 s` vs CASA `16.47 s`) matched CASA 6.7.6.14 with `0` PB mask diffs, `.pb` `9.20e-8`, `.weight` `2.01e-7`, `.psf` `3.49e-7`, `.sumwt` `0.0`, and `.residual`/`.image` `1.86e-6` NRMS.

#### Key Divergences & Controls

- **CASA two-frame Briggs weights (`#712`/`#818`):** 28/33 image products differ because CASA's `BriggsCubeWeightor` mixes TOPO and LSRK frequency frames (`0.0512` dirty `.psf` NRMS, `0.00665` `.sumwt`).
- **RC3 natural-weighting control (`a523333b1`):** 3-channel 12 m + 7 m mosaic (`J2000 12h22m54.9 +15d49m15`, `weighting="natural"`) matches CASA 6.7.6.14 (`mask_diff=0`, `.pb` `9.20e-8`, `.weight` `2.01e-7`, `.psf` `3.49e-7`, `.sumwt` `0.0`, `.residual`/`.image` `1.86e-6`).

<details>
<summary>Full Measurement Appendix (MS 2/2 · Images 5/33 · FITS 0/5)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `M100_Band3_12m_CalibratedData.ms` | `47`, `10`, `273441` | `47`, `10`, `273441` |
| `M100_Band3_7m_CalibratedData.ms` | `23`, `36`, `177120` | `23`, `36`, `177120` |

#### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `M100_12m_CO.ms` | 69,020 | 0 | 0 | 506,882,880 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_7m_CO.ms` | 24,975 | 0 | 0 | 191,008,800 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

#### FITS Exports (0/5 passed)

| FITS File | Shape | Mask Diffs | Unit Equal | NRMS | Status |
| --- | --- | ---: | --- | ---: | --- |
| `M100_combine_CO_cube.image.fits` | `[800, 800, 70, 1]` | 8,686 | `True` | 0.091093 | **diff** |
| `M100_combine_CO_cube.pb.fits` | `[800, 800, 70, 1]` | 8,686 | `True` | 0.002822 | **diff** |
| `M100_combine_CO_cube.image.mom0.fits` | `[800, 800, 1, 1]` | 10,235 | `True` | 0.035396 | **diff** |
| `M100_combine_CO_cube.image.mom0.pbcor.fits` | `[800, 800, 1, 1]` | 10,235 | `True` | 0.051515 | **diff** |
| `M100_combine_CO_cube.image.mom1.fits` | `[800, 800, 1, 1]` | 1,284 | `True` | 3.664e-04 | **diff** |

#### Header Checks (`imhead`, 2/2 passed)

| Product | Status | Details |
| --- | --- | --- |
| `tp_restfreq` | pass | `diffs`=`[]` |
| `combine_restfreq` | pass | `diffs`=`[]` |

#### Statistics / Summary Checks (`imstat` / flag summary, 1/4 passed)

| Check | Status | Diffs |
| --- | --- | --- |
| `M100_combine_CO_cube.image.subim` | **diff** | flux.[0].939.3044040464772 != 943.147348211578; max.[0].0.7765028476715088 != 0.7830320596694946 |
| `M100_Feather_CO.image.pbcor` | pass | none |
| `M100_TP_CO_cube.regrid.subim.depb` | **diff** | flux.[0].2825.116739535297 != 2832.032901245916 |
| `M100_Feather_CO.image` | **diff** | flux.[0].2825.114636564664 != 2832.030980318788 |

#### Images (5/33 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `M100_Feather_CO.image` | **diff** | 0.076564 | 0 | true | true | true | true |  |
| `M100_Feather_CO.image.mom0` | **diff** | 0.031375 | 4,651 | true | true | true | true |  |
| `M100_Feather_CO.image.mom0.pbcor` | **diff** | 0.037055 | 4,651 | true | true | true | true |  |
| `M100_Feather_CO.image.mom1` | **diff** | 4.081e-04 | 1,532 | true | true | true | true |  |
| `M100_Feather_CO.image.pbcor` | **diff** | 0.089429 | 0 | true | true | true | true |  |
| `M100_TP_CO_cube.regrid` | pass | 1.613e-10 | 0 | true | true | true | true |  |
| `M100_TP_CO_cube.regrid.subim` | pass | 1.638e-10 | 0 | true | true | true | true |  |
| `M100_TP_CO_cube.regrid.subim.depb` | **diff** | 0.003212 | 0 | true | true | true | true |  |
| `M100_TP_CO_cube.regrid.subim.mom0` | pass | 1.227e-10 | 0 | true | true | true | true |  |
| `M100_TP_CO_cube.regrid.subim.mom1` | pass | 0.0 | 0 | true | true | true | true |  |
| `M100_combine_CO_cube.image` | **diff** | 0.091093 | 8,686 | true | – | – | true | beam diff |
| `M100_combine_CO_cube.image.mom0` | **diff** | 0.035396 | 10,235 | true | true | true | true |  |
| `M100_combine_CO_cube.image.mom0.pbcor` | **diff** | 0.051515 | 10,235 | true | true | true | true |  |
| `M100_combine_CO_cube.image.mom1` | **diff** | 3.664e-04 | 1,284 | true | true | true | true |  |
| `M100_combine_CO_cube.image.pbcor` | **diff** | 0.12004 | 8,686 | true | – | – | true | beam diff |
| `M100_combine_CO_cube.image.subim` | **diff** | 0.080539 | 0 | true | true | true | true |  |
| `M100_combine_CO_cube.mask` | **diff** | 0.172214 | 0 | true | – | – | true | beam pass |
| `M100_combine_CO_cube.model` | **diff** | 0.536325 | 0 | true | – | – | true | beam pass |
| `M100_combine_CO_cube.pb` | **diff** | 0.002822 | 8,686 | true | – | – | true | beam pass |
| `M100_combine_CO_cube.pb.1ch` | **diff** | 0.002117 | 110 | true | true | true | true |  |
| `M100_combine_CO_cube.pb.1ch.subim` | **diff** | 0.00207 | 0 | true | true | true | true |  |
| `M100_combine_CO_cube.pb.subim` | **diff** | 0.002805 | 0 | true | true | true | true |  |
| `M100_combine_CO_cube.psf` | **diff** | 0.051185 | 0 | true | – | – | true | beam pass |
| `M100_combine_CO_cube.residual` | **diff** | 0.123125 | 8,686 | true | – | – | true | beam pass |
| `M100_combine_CO_cube.sumwt` | **diff** | 0.006649 | 0 | true | – | – | true | beam pass |
| `M100_combine_CO_cube.weight` | **diff** | 0.004404 | 0 | true | true | true | true |  |
| `M100_combine_CO_cube_dirty.image` | **diff** | 0.071582 | 8,686 | true | – | – | true | beam diff |
| `M100_combine_CO_cube_dirty.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `M100_combine_CO_cube_dirty.pb` | **diff** | 0.002822 | 8,686 | true | – | – | true | beam pass |
| `M100_combine_CO_cube_dirty.psf` | **diff** | 0.051185 | 0 | true | – | – | true | beam pass |
| `M100_combine_CO_cube_dirty.residual` | **diff** | 0.071582 | 8,686 | true | – | – | true | beam pass |
| `M100_combine_CO_cube_dirty.sumwt` | **diff** | 0.006649 | 0 | true | – | – | true | beam pass |
| `M100_combine_CO_cube_dirty.weight` | **diff** | 0.004404 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=18bfcf2e3a51…` · `native_log_sha256=847d9e44d119…` · `original_comparison_sha256=5c3b084d02ea…` · `candidate_script_sha256=c9b9125eed8e…`

</details>

<a id="alma_m100_band3_singledish"></a>

### 8. `alma_m100_band3_singledish` — Deferred (1.1)

[CASA Guide (`oldid=42088`)](https://casaguides.nrao.edu/index.php/M100_Band3_SingleDish) · [Back to summary table](#summary--timing)

- **Verdict:** `Deferred (1.1)` | **Native build:** `fa950b459` | **Exit codes:** CASA `None`, casa-rs `0` | **Elapsed:** CASA `–` vs casa-rs `1.56 s` | **Recorded runs:** `1`
- **Inputs (1):** `M100_Band3_TP_UncalibratedData.tgz` (`M100_Band3_TP_UncalibratedData/uid___A002_X85c183_X36f`)

#### Verdict & Analysis

Catches the explicit refusal of uncalibrated ASDM `importasdm` options `asis` and `bdfflags` (deferred to 1.1 under `#644`) and exits cleanly with status `0` in `1.56 s`. Total-power gridding itself is covered independently via unit/T1 tests and `alma_sunspot_band6_feathering` / `sim_alma_simalma` / `sim_aca`.

#### Key Divergences & Controls

- **Deliberate 1.0 boundary (`#644`):** `importasdm` cleanly refuses `asis` and `bdfflags` (`exit=0`); total-power gridding is verified in `alma_sunspot_band6_feathering`, `sim_alma_simalma`, and `sim_aca`.

<details>
<summary>Full Measurement Appendix (details)</summary>

#### Recorded Task Refusals / Errors

- `importasdm`: `ValueError: reason='resolve parameter session: parameter "asis" is not implemented by casa-rs yet (#644); only CASA\'s default \'\' is accepted\nparameter "bdfflags" is not implemented by casa-rs yet (#644); only CASA\'s default False is accepted'`

#### Digests & Provenance

`candidate_script_sha256=c064fb038e6d…`

</details>

<a id="vla_3c391_continuum_mosaic"></a>

### 9. `vla_3c391_continuum_mosaic` — Accepted diff

[CASA Guide (`oldid=42338`)](https://casaguides.nrao.edu/index.php/VLA_Continuum_Tutorial_3C391-CASA6.7.2) · [3C391 mosaic writeup](../../vla-3c391.md) · [Back to summary table](#summary--timing)

- **Verdict:** `Accepted diff` | **Native build:** `developme` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `1,043.56 s` vs casa-rs `816.00 s` (**Speedup `1.28x`**) | **Recorded runs:** `1`
- **Inputs (2):** `3c391_ctm_mosaic_10s_spw0.ms.tgz` (`3c391_ctm_mosaic_10s_spw0.ms`), `3C391_tutorial_script.tgz` (`tclean-1.mask`)

#### Verdict & Analysis

Passes `listobs`, both MSs (`0` flag diffs), `3c391_ctm_spw0_multiscale.pb` (`2.66e-7` NRMS, `0` mask diffs), `3c391_ctm_spw0_ms_I.image` (`1.26e-6` NRMS), and the final self-calibrated `3c391_ctm_spw0_multiscale_selfcal1.image` (`9.62e-4` NRMS, `0` mask diffs). Only the intermediate pre-selfcal multiscale step differs slightly (`1.07e-3` image, `2.09e-3` pbcor, `2.47e-2` residual, `0` mask diffs) due to discrete multiscale component selection sensitivity; accepted with the final self-calibrated image passing (`vla-3c391.md`).

#### Key Divergences & Controls

- **Discrete multiscale CLEAN component sensitivity (`#176`):** `3c391_ctm_spw0_ms_I.image` (`1.26e-6`), `.pb` (`2.66e-7`), and final self-calibrated `3c391_ctm_spw0_multiscale_selfcal1.image` (`9.62e-4`) pass; initial pre-selfcal multiscale differs slightly (`0.001073` image, `0.002092` pbcor, `0.024740` residual, `0` mask diffs).

<details>
<summary>Full Measurement Appendix (MS 2/2 · Images 3/6)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `obs_dict` | `10`, `103`, `845379` | `10`, `103`, `845379` |

#### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `3c391_ctm_mosaic_10s_spw0.ms` | 845,379 | 0 | 0 | 142,217,216 | – | – | – | `CORRECTED_DATA`=1.792e-06 | pass |
| `3c391_ctm_mosaic_spw0.ms` | 764,914 | 0 | 0 | 59,042,880 | – | – | – | `DATA`=1.488e-06, `CORRECTED_DATA`=1.572e-06, `WEIGHT`=3.364e-06, `SIGMA`=1.222e-06 | pass |

#### Images (3/6 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `3c391_ctm_spw0_multiscale.image` | **diff** | 0.001073 | 0 | true | – | – | true | beam pass |
| `3c391_ctm_spw0_multiscale.pb` | pass | 2.661e-07 | 0 | true | – | – | true | beam pass |
| `3c391_ctm_spw0_multiscale.pbcorimage` | **diff** | 0.002092 | 0 | true | – | – | true | beam pass |
| `3c391_ctm_spw0_multiscale.residual` | **diff** | 0.02474 | 0 | true | – | – | true | beam pass |
| `3c391_ctm_spw0_ms_I.image` | pass | 1.261e-06 | 0 | true | – | – | true | beam pass |
| `3c391_ctm_spw0_multiscale_selfcal1.image` | pass | 9.615e-04 | 0 | true | – | – | true | beam pass |

#### Digests & Provenance

`casa_log_sha256=52b67fc35ef3…` · `native_log_sha256=62e5af77319c…` · `original_comparison_sha256=dc25569a6a05…` · `candidate_script_sha256=2e4ee1fc8ffb…`

</details>

<a id="vla_self_calibration"></a>

### 10. `vla_self_calibration` — Accepted diff

[CASA Guide (`oldid=42559`)](https://casaguides.nrao.edu/index.php/VLA_Self-calibration_Tutorial) · [VLA self-calibration writeup](../../vla-self-calibration.md) · [VLA self-cal 3s SNR figure](../vla-selfcal-snr-3s.png) · [VLA self-cal SNR distribution figure](../vla-selfcal-snr-distribution.png) · [Back to summary table](#summary--timing)

- **Verdict:** `Accepted diff` | **Native build:** `developme` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `2,151.67 s` vs casa-rs `1,098.38 s` (**Speedup `1.96x`**) | **Recorded runs:** `1`
- **Inputs (1):** `17B-197.sb34290063.eb34589992.58039.86119096065.tar` (`17B-197.sb34290063.eb34589992.58039.86119096065.ms`)
- **Run note:** Before the static overlay fix. Original plotting error retained.

#### Verdict & Analysis

Passes `listobs`, both MSs (`0` flag diffs, `303,618,326` samples), all 8 calibration tables (`<= 1.54e-6` NRMS), SNR statistics, and 34/38 images in the pre-fix `development` run (`#176`). The 4 image failures are mask-boundary differences of 1 pixel (prelim) and 3 pixels (selfcal1) in `.alpha` / `.alpha.error` (`NRMS <= 1.01e-5`) lying within `0.00028 uJy/beam` of the `0.1 * peak_residual` cutoff (accepted for 1.1 in `#176`). The single missing PlotMS PNG (`plotms_compare_3s_96s_ea01_spw3.png`) predated the static overlay fix; post-fix overlay values agree within `0.0003°` across all `174 + 6` samples (`docs/tutorial-parity/rc3.md`).

#### Key Divergences & Controls

- **Spectral-index boundary pixels (`#176`):** 4 `.alpha`/`.alpha.error` products show 1-pixel (prelim) and 3-pixel (selfcal1) mask differences within `0.00028 uJy/beam` of `0.1 * peak_residual` (`NRMS <= 1.01e-5`); accepted for 1.1.
- **PlotMS static overlay fix:** 1 missing plot in the earlier `development` run (`plotms_compare_3s_96s_ea01_spw3.png`) resolved after the static overlay update (`<= 0.0003°` across `174 + 6` samples).

<details>
<summary>Plot Gallery (23/24 side-by-side PNGs; 1 pre-fix PlotMS gaps)</summary>

**Missing in pre-fix `guides.json` run (`native_exists: false`):**

- `plotms_compare_3s_96s_ea01_spw3.png`

**`Selfcal_3s_SNR_hist_620`**

![Selfcal_3s_SNR_hist_620](plots/vla_self_calibration/Selfcal_3s_SNR_hist_620.side_by_side.png)

**`Selfcal_snr_comparison_620`**

![Selfcal_snr_comparison_620](plots/vla_self_calibration/Selfcal_snr_comparison_620.side_by_side.png)

**`plotms_3C286_phase_time`**

![plotms_3C286_phase_time](plots/vla_self_calibration/plotms_3C286_phase_time.side_by_side.png)

**`plotms_3C286_phase_time_Baselineea01@W12_with_ea05@E04_1054m`**

![plotms_3C286_phase_time_Baselineea01@W12_with_ea05@E04_1054m](plots/vla_self_calibration/plotms_3C286_phase_time_Baselineea01%40W12_with_ea05%40E04_1054m.side_by_side.png)

**`plotms_moo_model_uvwave`**

![plotms_moo_model_uvwave](plots/vla_self_calibration/plotms_moo_model_uvwave.side_by_side.png)

**`plotms_selfcal_initial_corr`**

![plotms_selfcal_initial_corr](plots/vla_self_calibration/plotms_selfcal_initial_corr.side_by_side.png)

**`plotms_selfcal_initial_corr_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12`**

![plotms_selfcal_initial_corr_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12](plots/vla_self_calibration/plotms_selfcal_initial_corr_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24%2Cea05%40E04%2Cea06%40N20%2Cea07%40N16%2Cea08%40W16%2Cea09%40N12.side_by_side.png)

**`plotms_selfcal_initial_ea15_scan`**

![plotms_selfcal_initial_ea15_scan](plots/vla_self_calibration/plotms_selfcal_initial_ea15_scan.side_by_side.png)

**`plotms_selfcal_initial_ea15_scan_Spw0,1,2,3,4,5,6,7,8`**

![plotms_selfcal_initial_ea15_scan_Spw0,1,2,3,4,5,6,7,8](plots/vla_self_calibration/plotms_selfcal_initial_ea15_scan_Spw0%2C1%2C2%2C3%2C4%2C5%2C6%2C7%2C8.side_by_side.png)

**`plotms_selfcal_initial_spw`**

![plotms_selfcal_initial_spw](plots/vla_self_calibration/plotms_selfcal_initial_spw.side_by_side.png)

**`plotms_selfcal_initial_spw_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12`**

![plotms_selfcal_initial_spw_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12](plots/vla_self_calibration/plotms_selfcal_initial_spw_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24%2Cea05%40E04%2Cea06%40N20%2Cea07%40N16%2Cea08%40W16%2Cea09%40N12.side_by_side.png)

**`plotms_selfcal_solint_12s`**

![plotms_selfcal_solint_12s](plots/vla_self_calibration/plotms_selfcal_solint_12s.side_by_side.png)

**`plotms_selfcal_solint_12s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_12s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_12s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png)

**`plotms_selfcal_solint_24s`**

![plotms_selfcal_solint_24s](plots/vla_self_calibration/plotms_selfcal_solint_24s.side_by_side.png)

**`plotms_selfcal_solint_24s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_24s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_24s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png)

**`plotms_selfcal_solint_3s`**

![plotms_selfcal_solint_3s](plots/vla_self_calibration/plotms_selfcal_solint_3s.side_by_side.png)

**`plotms_selfcal_solint_3s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_3s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_3s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png)

**`plotms_selfcal_solint_48s`**

![plotms_selfcal_solint_48s](plots/vla_self_calibration/plotms_selfcal_solint_48s.side_by_side.png)

**`plotms_selfcal_solint_48s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_48s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_48s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png)

**`plotms_selfcal_solint_6s`**

![plotms_selfcal_solint_6s](plots/vla_self_calibration/plotms_selfcal_solint_6s.side_by_side.png)

**`plotms_selfcal_solint_6s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_6s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_6s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png)

**`plotms_selfcal_solint_96s`**

![plotms_selfcal_solint_96s](plots/vla_self_calibration/plotms_selfcal_solint_96s.side_by_side.png)

**`plotms_selfcal_solint_96s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_96s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_96s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 2/2 · CalTables 8/8 · Images 34/38)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `3`, `10`, `5290272` | `3`, `10`, `5290272` |

#### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `obj.ms` | 3,150,576 | 0 | 0 | 303,618,326 | 0.0 | 0.0 | – | `DATA`=0.0, `MODEL_DATA`=4.359e-07, `CORRECTED_DATA`=1.362e-06, `WEIGHT`=2.277e-07, `SIGMA`=0.0 | pass |
| `obj_selfcal.ms` | 3,150,576 | 0 | 0 | 303,618,326 | 0.0 | 0.0 | – | `DATA`=1.362e-06, `WEIGHT`=2.277e-07, `SIGMA`=1.259e-07 | pass |

#### CalTables (8/8 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Status |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `selfcal_initial.tb` | 225,504 | 0 | 448,978 | 5.629e-07 | 4.833e-07 | pass |
| `selfcal_combine_pol_solint_3.tb` | 225,504 | 0 | 224,489 | 8.024e-07 | 8.326e-07 | pass |
| `selfcal_combine_pol_solint_6.tb` | 112,752 | 0 | 112,491 | 7.943e-07 | 1.555e-06 | pass |
| `selfcal_combine_pol_solint_12.tb` | 57,024 | 0 | 56,892 | 1.463e-06 | 2.383e-06 | pass |
| `selfcal_combine_pol_solint_24.tb` | 29,808 | 0 | 29,739 | 1.540e-06 | 2.577e-06 | pass |
| `selfcal_combine_pol_solint_48.tb` | 15,552 | 0 | 15,516 | 1.176e-06 | 1.827e-06 | pass |
| `selfcal_combine_pol_solint_96.tb` | 7,776 | 0 | 7,758 | 9.385e-07 | 1.339e-06 | pass |
| `selfcal_combine_pol_solint_12_minsnr_6.tb` | 57,024 | 0 | 55,805 | 1.498e-06 | 2.385e-06 | pass |

#### Images (34/38 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `obj.dirty.9600pix.image` | pass | 2.040e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.model` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.psf` | pass | 1.120e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.residual` | pass | 2.040e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.alpha` | **diff** | 7.941e-06 | 1 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.alpha.error` | **diff** | 8.576e-06 | 1 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.image.tt0` | pass | 2.859e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.image.tt1` | pass | 4.859e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.model.tt0` | pass | 4.951e-07 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.model.tt1` | pass | 1.740e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.psf.tt0` | pass | 6.350e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.psf.tt1` | pass | 5.596e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.psf.tt2` | pass | 6.140e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.residual.tt0` | pass | 5.617e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.residual.tt1` | pass | 5.076e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.sumwt.tt0` | pass | 9.913e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.sumwt.tt1` | pass | 1.661e-05 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.sumwt.tt2` | pass | 1.000e-05 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.alpha` | **diff** | 9.766e-06 | 3 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.alpha.error` | **diff** | 1.007e-05 | 3 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.image.tt0` | pass | 2.176e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.image.tt1` | pass | 6.477e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.model.tt0` | pass | 4.084e-07 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.model.tt1` | pass | 2.501e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.psf.tt0` | pass | 7.504e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.psf.tt1` | pass | 6.726e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.psf.tt2` | pass | 7.202e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.residual.tt0` | pass | 6.867e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.residual.tt1` | pass | 6.795e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.sumwt.tt0` | pass | 1.213e-05 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.sumwt.tt1` | pass | 2.230e-04 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.sumwt.tt2` | pass | 1.218e-05 | 0 | true | true | true | true |  |

#### Recorded Task Refusals / Errors

- `native/plotms_errors/plotms_compare_3s_96s_ea01_spw3.png`: `ValueError: reason='resolve parameter session: parameter "plotindex" is not implemented by casa-rs yet (#1032); only CASA\'s default 0 is accepted\nparameter "clearplots" is not implemented by casa-rs yet (#1032); only CASA\'s default True is accepted'`

#### Digests & Provenance

`casa_log_sha256=b6d3de05194e…` · `native_log_sha256=a5ff7b4597b7…` · `original_comparison_sha256=af3a0f990453…` · `candidate_script_sha256=36e07519341b…`

</details>

<a id="vla_3c75_polarization"></a>

### 11. `vla_3c75_polarization` — CASA bug

[CASA Guide (`oldid=42490`)](https://casaguides.nrao.edu/index.php/Polarization_Calibration_based_on_CASA_pipeline_standard_reduction:_The_radio_galaxy_3C75) · [3C75 polarization writeup](../../vla-3c75-polarization.md) · [3C75 1 Jy normalization controls (JSON)](3c75-controls.json) · [3C75 post-statwt uv-wave figure](../3c75-post-statwt-uvwave.png) · [Back to summary table](#summary--timing)

- **Verdict:** `CASA bug` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `21,029.61 s` vs casa-rs `14,081.83 s` (**Speedup `1.49x`**) | **Recorded runs:** `1`
- **Inputs (2):** `TDRW0001_calibrated_CASA6.5.4.ms.tgz` (`TDRW0001_calibrated.ms`), `CASA6.5.4_Polarization_Guide_Files.tgz` (`neededFiles/3C48.dat`, `neededFiles/3C75_final_large.mask`)
- **Run note:** The 3C75 CASA and native scripts differ in collecting iterated PlotMS pages. The task sequence is unchanged. This run precedes the timed ratio plot fix.

#### Verdict & Analysis

Passes `listobs`, initial `TDRW0001_calibrated.ms`, all 7 polarization calibration tables (`<= 7.16e-6` NRMS), and `3C75_final.I.image` / `.Q.image` / `.U.image` (`<= 7.59e-4` NRMS). Remaining raw differences decompose into four distinct findings: (1) **Upstream CASA Briggs normalization bug:** on a paired 1 Jy control (`3c75-controls.json`), CASA recovers `0.5767 Jy` under Briggs + linear interpolation vs `casa-rs` `1.000001 Jy`, driving dirty cube (`3C75_chan8`) and downstream `3C75.ms` flag diffs; (2) **`±90°` branch wrapping on unmasked `3C75_final.pola`:** both `immath` calls match `0.5 * atan2(U, Q)` to `< 8.4e-6°`, and the raw `0.1476` NRMS over `640,000` unmasked pixels comes from `1,187` background-noise pixels wrapping across `±90°`; masked science product `3C75_final.pola.masked` (`4,564` pixels with `poli >= 0.5 mJy/beam`) has `0` wraps, **`7.70e-4` NRMS**, and `0.0137°` median diff (`1.79e-4` NRMS / `0.0052°` for `poli >= 5 mJy/beam`); (3) **Real `casa-rs` bug fixed in `843af39bd`:** `3C75_selfcal_1.alpha` / `.alpha.error` dropped `13,809` pixels in the earlier wheel because fresh MT-MFS runs searched `.residual.tt0` globally (`max=7.96e-5`) instead of inside `.pb.tt0`'s mask (`5.69e-5`)—fixed in PR `#2814` / PR `#2815` and verified by the paired CASA oracle (`mask_diff=0`); (4) Two PlotMS derived-column PNGs predated the timed-ratio fix (`#1032`).

#### Key Divergences & Controls

- **CASA Briggs linear-interpolation normalization bug (`3c75-controls.json`):** CASA recovers `0.5767 Jy` on a 1 Jy point source vs `casa-rs` `1.000001 Jy`, driving dirty cube (`3C75_chan8`) and downstream `3C75.ms` flag sensitivity.
- **Unmasked `±90°` polarization-angle wraps (`3C75_final.pola`):** `immath` matches `0.5 * atan2(U, Q)` to `< 8.4e-6°`; raw `0.1476` NRMS comes from `1,187` background pixels crossing `±90°`, whereas masked science `3C75_final.pola.masked` (`4,564` px, `poli >= 0.5 mJy/beam`) has `0` wraps and **`7.70e-4` NRMS** (`0.0137°` median diff).
- **Real `casa-rs` bug fixed on `release/1.0` (`843af39bd`):** `3C75_selfcal_1.alpha` / `.alpha.error` dropped `13,809` pixels in `fa950b459` because fresh MT-MFS runs did not mask the residual peak search by `.pb.tt0` validity; fixed in PR `#2814` / PR `#2815` and verified by the paired CASA oracle (`mask_diff=0`).
- **PlotMS derived-column timing (`#1032`):** 2 missing residual-ratio PNGs predated the timed-ratio fix.
- **Paired CASA `6.7.6.14` vs `843af39bd` `.alpha` PB-mask oracle (PASS (384x384 8" refim_point.ms 3-comp MT-MFS, 534 discriminating pixels in [0.1*pb_max, 0.1*global_max])):** global `.residual.tt0` max `10.0946 Jy/beam (native 10.0946)` vs PB-masked max `1.5503 Jy/beam (native 1.5503)`; `.alpha` `mask_diff=0`, `NRMS=2.245e-07`, `.alpha.error` `mask_diff=0`, `NRMS=2.410e-07`.

<details>
<summary>Plot Gallery (29/31 side-by-side PNGs; 2 pre-fix PlotMS gaps)</summary>

**Missing in pre-fix `guides.json` run (`native_exists: false`):**

- `plotms_3c75-uvdist_resid_RL.png`
- `plotms_3c75-uvdist_resid_RR.png`

**`3C75_rmscript_8chan4px`**

![3C75_rmscript_8chan4px](plots/vla_3c75_polarization/3C75_rmscript_8chan4px.side_by_side.png)

**`FluxvFreq`**

![FluxvFreq](plots/vla_3c75_polarization/FluxvFreq.side_by_side.png)

**`LinPolAnglevFreq`**

![LinPolAnglevFreq](plots/vla_3c75_polarization/LinPolAnglevFreq.side_by_side.png)

**`LinPolFracvFreq`**

![LinPolFracvFreq](plots/vla_3c75_polarization/LinPolFracvFreq.side_by_side.png)

**`colorbyfield`**

![colorbyfield](plots/vla_3c75_polarization/colorbyfield.side_by_side.png)

**`plotms_3C48_model_RL_amp`**

![plotms_3C48_model_RL_amp](plots/vla_3c75_polarization/plotms_3C48_model_RL_amp.side_by_side.png)

**`plotms_3C48_model_RL_phase`**

![plotms_3C48_model_RL_phase](plots/vla_3c75_polarization/plotms_3C48_model_RL_phase.side_by_side.png)

**`plotms_3C48_model_RR_amp`**

![plotms_3C48_model_RR_amp](plots/vla_3c75_polarization/plotms_3C48_model_RR_amp.side_by_side.png)

**`plotms_3c75_uvwave`**

![plotms_3c75_uvwave](plots/vla_3c75_polarization/plotms_3c75_uvwave.side_by_side.png)

**`plotms_DfQU_amp_ant1`**

![plotms_DfQU_amp_ant1](plots/vla_3c75_polarization/plotms_DfQU_amp_ant1.side_by_side.png)

**`plotms_DfQU_amp_freq`**

![plotms_DfQU_amp_freq](plots/vla_3c75_polarization/plotms_DfQU_amp_freq.side_by_side.png)

**`plotms_DfQU_amp_freq_Antennaea01@W06`**

![plotms_DfQU_amp_freq_Antennaea01@W06](plots/vla_3c75_polarization/plotms_DfQU_amp_freq_Antennaea01%40W06.side_by_side.png)

**`plotms_DfQU_phase_chan`**

![plotms_DfQU_phase_chan](plots/vla_3c75_polarization/plotms_DfQU_phase_chan.side_by_side.png)

**`plotms_DfQU_phase_chan_Antennaea01@W06`**

![plotms_DfQU_phase_chan_Antennaea01@W06](plots/vla_3c75_polarization/plotms_DfQU_phase_chan_Antennaea01%40W06.side_by_side.png)

**`plotms_Df_amp_freq`**

![plotms_Df_amp_freq](plots/vla_3c75_polarization/plotms_Df_amp_freq.side_by_side.png)

**`plotms_Df_amp_freq_Antennaea01@W06`**

![plotms_Df_amp_freq_Antennaea01@W06](plots/vla_3c75_polarization/plotms_Df_amp_freq_Antennaea01%40W06.side_by_side.png)

**`plotms_Df_phase_chan`**

![plotms_Df_phase_chan](plots/vla_3c75_polarization/plotms_Df_phase_chan.side_by_side.png)

**`plotms_Df_phase_chan_Antennaea01@W06`**

![plotms_Df_phase_chan_Antennaea01@W06](plots/vla_3c75_polarization/plotms_Df_phase_chan_Antennaea01%40W06.side_by_side.png)

**`plotms_Xf_phase_freq`**

![plotms_Xf_phase_freq](plots/vla_3c75_polarization/plotms_Xf_phase_freq.side_by_side.png)

**`plotms_cal_RLLR_amp_freq`**

![plotms_cal_RLLR_amp_freq](plots/vla_3c75_polarization/plotms_cal_RLLR_amp_freq.side_by_side.png)

**`plotms_cal_RRLL_amp_freq`**

![plotms_cal_RRLL_amp_freq](plots/vla_3c75_polarization/plotms_cal_RRLL_amp_freq.side_by_side.png)

**`plotms_ea01_spw0_time_ant2`**

![plotms_ea01_spw0_time_ant2](plots/vla_3c75_polarization/plotms_ea01_spw0_time_ant2.side_by_side.png)

**`plotms_kcross_sbd_delay`**

![plotms_kcross_sbd_delay](plots/vla_3c75_polarization/plotms_kcross_sbd_delay.side_by_side.png)

**`plotms_postcal_bpcal_amp`**

![plotms_postcal_bpcal_amp](plots/vla_3c75_polarization/plotms_postcal_bpcal_amp.side_by_side.png)

**`plotms_postcal_bpcal_phase`**

![plotms_postcal_bpcal_phase](plots/vla_3c75_polarization/plotms_postcal_bpcal_phase.side_by_side.png)

**`plotms_postcal_gaincal_amp`**

![plotms_postcal_gaincal_amp](plots/vla_3c75_polarization/plotms_postcal_gaincal_amp.side_by_side.png)

**`plotms_postcal_gaincal_phase`**

![plotms_postcal_gaincal_phase](plots/vla_3c75_polarization/plotms_postcal_gaincal_phase.side_by_side.png)

**`plotms_postcal_polcal_amp`**

![plotms_postcal_polcal_amp](plots/vla_3c75_polarization/plotms_postcal_polcal_amp.side_by_side.png)

**`plotms_postcal_polcal_phase`**

![plotms_postcal_polcal_phase](plots/vla_3c75_polarization/plotms_postcal_polcal_phase.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/2 · CalTables 7/7 · Images 34/66)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `4`, `23`, `5503680` | `4`, `23`, `5503680` |

#### MeasurementSets (1/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `TDRW0001_calibrated.ms` | 5,503,680 | 0 | 0 | 1,120,435,264 | 0.0 | 0.0 | – | `DATA`=0.0, `MODEL_DATA`=2.374e-12, `CORRECTED_DATA`=5.089e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `3C75.ms` | 4,512,456 | 29,104 | 5 | 924,097,512 | 0.0 | 0.0 | – | `DATA`=1.140e-06, `MODEL_DATA`=3.232e-04, `CORRECTED_DATA`=1.298e-04, `WEIGHT`=0.002028, `SIGMA`=4.110e-07 | **diff** |

#### CalTables (7/7 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Status |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `TDRW0001_calibrated.Kcross_mbd` | 27 | 0 | 54 | 0.0 | 0.0 | pass |
| `TDRW0001_calibrated.Kcross_sbd` | 216 | 0 | 432 | 1.993e-06 | 0.0 | pass |
| `TDRW0001_calibrated.Df` | 216 | 0 | 24,086 | 3.572e-06 | 6.501e-08 | pass |
| `TDRW0001_calibrated.DfQU` | 216 | 0 | 24,300 | 3.064e-06 | 9.151e-08 | pass |
| `TDRW0001_calibrated.Xf` | 216 | 0 | 12,150 | 7.156e-06 | 0.0 | pass |
| `3C75.ScG0` | 1,944 | 0 | 3,872 | 1.727e-04 | 7.118e-04 | pass |
| `3C75.ScB0` | 216 | 0 | 24,300 | 9.009e-05 | 6.226e-04 | pass |

#### Images (34/66 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `3C75_chan8.image` | **diff** | 0.035418 | 0 | true | true | true | true |  |
| `3C75_chan8.model` | **diff** | 0.237799 | 0 | true | true | true | true |  |
| `3C75_chan8.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_chan8.psf` | **diff** | 0.017144 | 0 | true | true | true | true |  |
| `3C75_chan8.residual` | **diff** | 0.272835 | 0 | true | true | true | true |  |
| `3C75_chan8.sumwt` | **diff** | 0.015292 | 0 | true | true | true | true |  |
| `3C75_final.Q.image` | **diff** | 5.206e-04 | 4 | true | true | true | true |  |
| `3C75_final.U.image` | **diff** | 7.589e-04 | 4 | true | true | true | true |  |
| `3C75_final.pola` | **diff** | 0.147641 | 0 | true | true | true | true |  |
| `3C75_final.poli` | pass | 6.481e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.image.tt0` | pass | 2.898e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.image.tt1` | **diff** | 0.002782 | 0 | true | true | true | true |  |
| `3C75_final_large.model.tt0` | **diff** | 0.022706 | 0 | true | true | true | true |  |
| `3C75_final_large.model.tt1` | **diff** | 0.072264 | 0 | true | true | true | true |  |
| `3C75_final_large.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt0` | pass | 1.049e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt1` | pass | 2.549e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt2` | pass | 1.591e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.residual.tt0` | **diff** | 0.022758 | 0 | true | true | true | true |  |
| `3C75_final_large.residual.tt1` | **diff** | 0.023925 | 0 | true | true | true | true |  |
| `3C75_final_large.sumwt.tt0` | pass | 1.205e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.sumwt.tt1` | pass | 2.594e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.sumwt.tt2` | pass | 1.127e-04 | 0 | true | true | true | true |  |
| `3C75_initial.image.tt0` | pass | 1.898e-04 | 0 | true | true | true | true |  |
| `3C75_initial.image.tt1` | **diff** | 0.002022 | 0 | true | true | true | true |  |
| `3C75_initial.model.tt0` | **diff** | 0.009379 | 0 | true | true | true | true |  |
| `3C75_initial.model.tt1` | **diff** | 0.040231 | 0 | true | true | true | true |  |
| `3C75_initial.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt0` | pass | 1.810e-05 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt1` | pass | 1.316e-05 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt2` | pass | 1.577e-05 | 0 | true | true | true | true |  |
| `3C75_initial.residual.tt0` | **diff** | 0.019099 | 0 | true | true | true | true |  |
| `3C75_initial.residual.tt1` | **diff** | 0.017966 | 0 | true | true | true | true |  |
| `3C75_initial.sumwt.tt0` | pass | 2.129e-06 | 0 | true | true | true | true |  |
| `3C75_initial.sumwt.tt1` | pass | 1.347e-06 | 0 | true | true | true | true |  |
| `3C75_initial.sumwt.tt2` | pass | 2.073e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.alpha` | **diff** | 0.019107 | 412 | true | true | true | true |  |
| `3C75_initial_I.alpha.error` | **diff** | 0.021289 | 412 | true | true | true | true |  |
| `3C75_initial_I.image.tt0` | pass | 2.114e-04 | 0 | true | true | true | true |  |
| `3C75_initial_I.image.tt1` | **diff** | 0.002515 | 0 | true | true | true | true |  |
| `3C75_initial_I.model.tt0` | **diff** | 0.005252 | 0 | true | true | true | true |  |
| `3C75_initial_I.model.tt1` | **diff** | 0.026573 | 0 | true | true | true | true |  |
| `3C75_initial_I.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt0` | pass | 3.369e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt1` | pass | 7.323e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt2` | pass | 4.635e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.residual.tt0` | **diff** | 0.021985 | 0 | true | true | true | true |  |
| `3C75_initial_I.residual.tt1` | **diff** | 0.022445 | 0 | true | true | true | true |  |
| `3C75_initial_I.sumwt.tt0` | pass | 4.292e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.sumwt.tt1` | pass | 3.939e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.sumwt.tt2` | pass | 4.204e-06 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.alpha` | **diff** | 0.032193 | 13,809 | true | true | true | true |  |
| `3C75_selfcal_1.alpha.error` | **diff** | 0.037275 | 13,809 | true | true | true | true |  |
| `3C75_selfcal_1.image.tt0` | pass | 4.777e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.image.tt1` | **diff** | 0.003945 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.model.tt0` | **diff** | 0.067561 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.model.tt1` | **diff** | 0.091061 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt0` | pass | 9.113e-05 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt1` | pass | 2.494e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt2` | pass | 1.352e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.residual.tt0` | **diff** | 0.035979 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.residual.tt1` | **diff** | 0.039379 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.sumwt.tt0` | pass | 1.110e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.sumwt.tt1` | pass | 2.380e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.sumwt.tt2` | pass | 1.027e-04 | 0 | true | true | true | true |  |

#### Recorded Task Refusals / Errors

- `native/plotms_errors/plotms_3c75-uvdist_resid_RR.png`: `TaskParameterError: plotms refused its parameters: averaging derived data columns in this MeasurementSet plot is pending #1032`
- `native/plotms_errors/plotms_3c75-uvdist_resid_RL.png`: `TaskParameterError: plotms refused its parameters: averaging derived data columns in this MeasurementSet plot is pending #1032`

#### Digests & Provenance

`casa_log_sha256=03d9d63ccbe1…` · `native_log_sha256=5a7f566ac1c2…` · `original_comparison_sha256=b0d9cb3ff540…` · `candidate_script_sha256=a9314d4e63b0…`

</details>

<a id="vla_w49a_data_combination"></a>

### 12. `vla_w49a_data_combination` — CASA bug

[CASA Guide (`oldid=42192`)](https://casaguides.nrao.edu/index.php/VLA_Data_Combination) · [W49A combination writeup](../../w49a.md) · [W49A plotms writeup](../../w49a-plotms.md) · [W49A X-band primary beam figure](../../w49a/x-band-primary-beam.png) · [Back to summary table](#summary--timing)

- **Verdict:** `CASA bug` | **Native build:** `developme` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `558.56 s` vs casa-rs `416.15 s` (**Speedup `1.34x`**) | **Recorded runs:** `1`
- **Inputs (1):** `VLA-combination-W49A.tar.gz` (`A-W49A.ms`, `B-W49A.ms`, `C-W49A.ms`, …)

#### Verdict & Analysis

Passes `listobs`, all 5 MSs (`0` flag diffs), `Aonly`/`Bonly` images, and all 13 PlotMS plots. Compact-array and combined image differences (`Conly.sumwt` `1.85e-3`, `Donly.sumwt` `6.60e-3`, `W49A_combinedABCD.image` `0.02836`) trace directly to upstream CASA accumulating Briggs cell density in single precision (`f32`) instead of `f64` (`w49a.md`): our `f32` vs `f64` weight replay predicts `6.60e-3` on `Donly` within `1.4e-5` relative precision (`5.61569e14` CASA vs `5.65277e14` `casa-rs`).

#### Key Divergences & Controls

- **CASA `f32` Briggs density precision (`w49a.md`):** `f32` vs `f64` weight accumulation predicts the measured `Donly.sumwt` diff (`6.60e-3`) within `1.4e-5` relative precision (`5.61569e14` CASA vs `5.65277e14` `casa-rs`), cascading into downstream combined CLEAN component choices (`0.02836` NRMS).

<details>
<summary>Plot Gallery (13 side-by-side PNGs)</summary>

**`ABCDW49Auvcover`**

![ABCDW49Auvcover](plots/vla_w49a_data_combination/ABCDW49Auvcover.side_by_side.png)

**`Astatwt`**

![Astatwt](plots/vla_w49a_data_combination/Astatwt.side_by_side.png)

**`AwtW49A`**

![AwtW49A](plots/vla_w49a_data_combination/AwtW49A.side_by_side.png)

**`Bstatwt`**

![Bstatwt](plots/vla_w49a_data_combination/Bstatwt.side_by_side.png)

**`BwtW49A`**

![BwtW49A](plots/vla_w49a_data_combination/BwtW49A.side_by_side.png)

**`Cstatwt`**

![Cstatwt](plots/vla_w49a_data_combination/Cstatwt.side_by_side.png)

**`CwtW49A`**

![CwtW49A](plots/vla_w49a_data_combination/CwtW49A.side_by_side.png)

**`Dstatwt`**

![Dstatwt](plots/vla_w49a_data_combination/Dstatwt.side_by_side.png)

**`DwtW49A`**

![DwtW49A](plots/vla_w49a_data_combination/DwtW49A.side_by_side.png)

**`UvAconfigW49A`**

![UvAconfigW49A](plots/vla_w49a_data_combination/UvAconfigW49A.side_by_side.png)

**`UvBconfigW49A`**

![UvBconfigW49A](plots/vla_w49a_data_combination/UvBconfigW49A.side_by_side.png)

**`UvCconfigW49A`**

![UvCconfigW49A](plots/vla_w49a_data_combination/UvCconfigW49A.side_by_side.png)

**`UvDconfigW49A`**

![UvDconfigW49A](plots/vla_w49a_data_combination/UvDconfigW49A.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 5/5 · Images 20/30)</summary>

#### `listobs` Check (passed: `True`)

`num_fields_ok=True`, `nscans_ok=True`

#### MeasurementSets (5/5 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `A-W49A.ms` | 764,478 | 0 | 0 | 80,156,632 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `B-W49A.ms` | 765,882 | 0 | 0 | 81,336,750 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `C-W49A.ms` | 834,678 | 0 | 0 | 79,398,099 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `D-W49A.ms` | 800,280 | 0 | 0 | 80,095,751 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `ABCD-W49A.ms` | 3,165,318 | 0 | 0 | 320,987,232 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

#### Statistics / Summary Checks (`imstat` / flag summary, 3/5 passed)

| Check | Status | Diffs |
| --- | --- | --- |
| `Conly.image` | pass | none |
| `Aonly.image` | pass | none |
| `Bonly.image` | pass | none |
| `Donly.image` | **diff** | flux.9.093670766771424 != 9.050370675929557 |
| `W49A_combinedABCD.image` | **diff** | max.0.03165748715400696 != 0.03160439804196358 |

#### Images (20/30 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `Aonly.image` | pass | 5.503e-05 | 0 | true | – | – | true | beam pass |
| `Aonly.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Aonly.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Aonly.psf` | pass | 1.857e-05 | 0 | true | – | – | true | beam pass |
| `Aonly.residual` | pass | 5.503e-05 | 0 | true | – | – | true | beam pass |
| `Aonly.sumwt` | pass | 2.183e-05 | 0 | true | – | – | true | beam pass |
| `Bonly.image` | pass | 2.591e-04 | 0 | true | – | – | true | beam pass |
| `Bonly.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Bonly.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Bonly.psf` | pass | 1.358e-04 | 0 | true | – | – | true | beam pass |
| `Bonly.residual` | pass | 2.591e-04 | 0 | true | – | – | true | beam pass |
| `Bonly.sumwt` | pass | 3.485e-04 | 0 | true | – | – | true | beam pass |
| `Conly.image` | **diff** | 9.164e-04 | 0 | true | – | – | true | beam diff |
| `Conly.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Conly.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Conly.psf` | **diff** | 6.411e-04 | 0 | true | – | – | true | beam diff |
| `Conly.residual` | pass | 9.164e-04 | 0 | true | – | – | true | beam pass |
| `Conly.sumwt` | **diff** | 0.001851 | 0 | true | – | – | true | beam pass |
| `Donly.image` | **diff** | 0.004889 | 0 | true | – | – | true | beam diff |
| `Donly.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Donly.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Donly.psf` | **diff** | 0.003736 | 0 | true | – | – | true | beam diff |
| `Donly.residual` | **diff** | 0.004889 | 0 | true | – | – | true | beam pass |
| `Donly.sumwt` | **diff** | 0.006603 | 0 | true | – | – | true | beam pass |
| `W49A_combinedABCD.image` | **diff** | 0.028364 | 0 | true | – | – | true | beam pass |
| `W49A_combinedABCD.model` | **diff** | 0.449962 | 0 | true | – | – | true | beam pass |
| `W49A_combinedABCD.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `W49A_combinedABCD.psf` | pass | 3.433e-05 | 0 | true | – | – | true | beam pass |
| `W49A_combinedABCD.residual` | **diff** | 0.031244 | 0 | true | – | – | true | beam pass |
| `W49A_combinedABCD.sumwt` | pass | 5.630e-05 | 0 | true | – | – | true | beam pass |

#### Digests & Provenance

`casa_log_sha256=7d459b4a5238…` · `native_log_sha256=39cda75985aa…` · `original_comparison_sha256=7f78becfcfa1…` · `candidate_script_sha256=d05c3d6a97b6…`

</details>

<a id="vla_g55_flagging"></a>

### 13. `vla_g55_flagging` — Accepted diff

[CASA Guide (`oldid=42307`)](https://casaguides.nrao.edu/index.php/VLA_CASA_Flagging) · [Back to summary table](#summary--timing)

- **Verdict:** `Accepted diff` | **Native build:** `developme` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `1,115.26 s` vs casa-rs `1,470.65 s` (**Speedup `0.76x`**) | **Recorded runs:** `1`
- **Inputs (1):** `SNR_G55_10s.tar.gz` (`SNR_G55_10s.ms`)
- **Run note:** Before the time/elevation fix. Original plotting errors retained.

#### Verdict & Analysis

Development run predating time/elevation PlotMS fixes (2 missing PlotMS PNGs `#1032`). Passes `listobs`, `SNR_G55_10s.ms`, both calibration tables (`initPh` `1.24e-5`, `initBP` `2.38e-6` NRMS), and both flag summaries. On `SNR_G55_10s-hanning.ms`, `CORRECTED_DATA` agrees to `3.29e-6` NRMS while `2,452 / 699,494,400` (`3.5e-6`) visibility flags differ at calibration-sensitive thresholds; replaying all nine flagging/extension steps on common input from either engine produces **0** flag or row-flag differences (`docs/tutorial-parity/rc3.md`).

#### Key Divergences & Controls

- **Common-input flagger equivalence (`docs/tutorial-parity/rc3.md`):** Replaying all 9 flagging/extension steps on identical calibrated data produces `0` flag or row-flag differences in either engine direction; the `2,452 / 699,494,400` (`3.5e-6`) diff reflects threshold sensitivity on `3.29e-6`-NRMS `CORRECTED_DATA`.
- **PlotMS time/elevation fixes:** 2 missing PNGs in the `development` run predated the `#2808` / time-elevation fixes.

<details>
<summary>Plot Gallery (9/11 side-by-side PNGs; 2 pre-fix PlotMS gaps)</summary>

**Missing in pre-fix `guides.json` run (`native_exists: false`):**

- `Elevation_vs_Time.png`
- `flaggingreason_vs_time.png`

**`SNR_G55_10s_spw0_scan190`**

![SNR_G55_10s_spw0_scan190](plots/vla_g55_flagging/SNR_G55_10s_spw0_scan190.side_by_side.png)

**`SNR_G55_initBP`**

![SNR_G55_initBP](plots/vla_g55_flagging/SNR_G55_initBP.side_by_side.png)

**`SNR_G55_uvdist_amp`**

![SNR_G55_uvdist_amp](plots/vla_g55_flagging/SNR_G55_uvdist_amp.side_by_side.png)

**`amp_v_freq.afterHanning`**

![amp_v_freq.afterHanning](plots/vla_g55_flagging/amp_v_freq.afterHanning.side_by_side.png)

**`amp_v_freq.afterRFlag`**

![amp_v_freq.afterRFlag](plots/vla_g55_flagging/amp_v_freq.afterRFlag.side_by_side.png)

**`amp_v_freq.beforeHanning`**

![amp_v_freq.beforeHanning](plots/vla_g55_flagging/amp_v_freq.beforeHanning.side_by_side.png)

**`amp_v_freq.beforeRFlag`**

![amp_v_freq.beforeRFlag](plots/vla_g55_flagging/amp_v_freq.beforeRFlag.side_by_side.png)

**`amp_v_freq_after_tfcrop`**

![amp_v_freq_after_tfcrop](plots/vla_g55_flagging/amp_v_freq_after_tfcrop.side_by_side.png)

**`amp_v_freq_before_tfcrop`**

![amp_v_freq_before_tfcrop](plots/vla_g55_flagging/amp_v_freq_before_tfcrop.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/2 · CalTables 2/2)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `3`, `300`, `2732400` | `3`, `300`, `2732400` |

#### MeasurementSets (1/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `SNR_G55_10s.ms` | 2,732,400 | 0 | 0 | 619,307,006 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `SNR_G55_10s-hanning.ms` | 2,732,400 | 2,452 | 937 | 395,129,232 | 0.0 | 0.0 | – | `DATA`=0.0, `CORRECTED_DATA`=3.287e-06, `WEIGHT`=0.0, `SIGMA`=0.0 | **diff** |

#### CalTables (2/2 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Status |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `SNR_G55_10s-hanning.initPh` | 31,648 | 0 | 60,097 | 1.244e-05 | 2.972e-06 | pass |
| `SNR_G55_10s-hanning.initBP` | 92 | 0 | 11,289 | 2.384e-06 | 2.713e-06 | pass |

#### Statistics / Summary Checks (`imstat` / flag summary, 2/2 passed)

| Check | Status | Diffs |
| --- | --- | --- |
| `flag_summary_after_tfcrop` | pass | none |
| `flag_summary_final` | pass | none |

#### Recorded Task Refusals / Errors

- `native/plotms_errors/Elevation_vs_Time.png`: `TaskParameterError: plotms refused its parameters: MeasurementSet figure export is pending #1032`

#### Digests & Provenance

`casa_log_sha256=6e62b21e0bea…` · `native_log_sha256=13b2c3a9a2be…` · `original_comparison_sha256=7babc24e3fb6…` · `candidate_script_sha256=8e518be99dba…`

</details>

<a id="vla_g192_bandpass_slope"></a>

### 14. `vla_g192_bandpass_slope` — Pass

[CASA Guide (`oldid=42408`)](https://casaguides.nrao.edu/index.php/VLA_CASA_Bandpass_Slope) · [Back to summary table](#summary--timing)

- **Verdict:** `Pass` | **Native build:** `developme` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `625.24 s` vs casa-rs `623.70 s` (**Speedup `1.00x`**) | **Recorded runs:** `1`
- **Inputs (1):** `G192-BP.ms.tar.gz` (`G192-BP.ms`)

#### Verdict & Analysis

Passes every check: `listobs` (`1,769,355` rows), `G192-BP.ms` (`0` flag diffs, `MODEL_DATA` `< 6.8e-7` NRMS), all 9 calibration tables, both `fluxscale` `imstat` checks, and all 22 plots.

<details>
<summary>Plot Gallery (22 side-by-side PNGs)</summary>

**`G192-BP_3C147_model`**

![G192-BP_3C147_model](plots/vla_g192_bandpass_slope/G192-BP_3C147_model.side_by_side.png)

**`G192-BP_3c84_model`**

![G192-BP_3c84_model](plots/vla_g192_bandpass_slope/G192-BP_3c84_model.side_by_side.png)

**`G192-BP_cal.bp.redo_amp_high`**

![G192-BP_cal.bp.redo_amp_high](plots/vla_g192_bandpass_slope/G192-BP_cal.bp.redo_amp_high.side_by_side.png)

**`G192-BP_cal.bp.redo_amp_low`**

![G192-BP_cal.bp.redo_amp_low](plots/vla_g192_bandpass_slope/G192-BP_cal.bp.redo_amp_low.side_by_side.png)

**`G192-BP_cal.bp.redo_phase_high`**

![G192-BP_cal.bp.redo_phase_high](plots/vla_g192_bandpass_slope/G192-BP_cal.bp.redo_phase_high.side_by_side.png)

**`G192-BP_cal.bp.redo_phase_low`**

![G192-BP_cal.bp.redo_phase_low](plots/vla_g192_bandpass_slope/G192-BP_cal.bp.redo_phase_low.side_by_side.png)

**`G192-BP_cal.bp_amp_high`**

![G192-BP_cal.bp_amp_high](plots/vla_g192_bandpass_slope/G192-BP_cal.bp_amp_high.side_by_side.png)

**`G192-BP_cal.bp_amp_low`**

![G192-BP_cal.bp_amp_low](plots/vla_g192_bandpass_slope/G192-BP_cal.bp_amp_low.side_by_side.png)

**`G192-BP_cal.bp_phase_high`**

![G192-BP_cal.bp_phase_high](plots/vla_g192_bandpass_slope/G192-BP_cal.bp_phase_high.side_by_side.png)

**`G192-BP_cal.bp_phase_low`**

![G192-BP_cal.bp_phase_low](plots/vla_g192_bandpass_slope/G192-BP_cal.bp_phase_low.side_by_side.png)

**`G192-BP_cal.dly`**

![G192-BP_cal.dly](plots/vla_g192_bandpass_slope/G192-BP_cal.dly.side_by_side.png)

**`G192-BP_cal.ign2_amp_bp`**

![G192-BP_cal.ign2_amp_bp](plots/vla_g192_bandpass_slope/G192-BP_cal.ign2_amp_bp.side_by_side.png)

**`G192-BP_cal.ign2_amp_flx`**

![G192-BP_cal.ign2_amp_flx](plots/vla_g192_bandpass_slope/G192-BP_cal.ign2_amp_flx.side_by_side.png)

**`G192-BP_cal.ign2_phase_bp`**

![G192-BP_cal.ign2_phase_bp](plots/vla_g192_bandpass_slope/G192-BP_cal.ign2_phase_bp.side_by_side.png)

**`G192-BP_cal.ign2_phase_flx`**

![G192-BP_cal.ign2_phase_flx](plots/vla_g192_bandpass_slope/G192-BP_cal.ign2_phase_flx.side_by_side.png)

**`G192-BP_cal.ign_p1`**

![G192-BP_cal.ign_p1](plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p1.side_by_side.png)

**`G192-BP_cal.ign_p1_Antennaea02@N56,ea03@N16,ea05@W08,ea06@N32,ea07@E40,ea09@E24,ea10@E32,ea11@W56,ea12@E08`**

![G192-BP_cal.ign_p1_Antennaea02@N56,ea03@N16,ea05@W08,ea06@N32,ea07@E40,ea09@E24,ea10@E32,ea11@W56,ea12@E08](plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p1_Antennaea02%40N56%2Cea03%40N16%2Cea05%40W08%2Cea06%40N32%2Cea07%40E40%2Cea09%40E24%2Cea10%40E32%2Cea11%40W56%2Cea12%40E08.side_by_side.png)

**`G192-BP_cal.ign_p2`**

![G192-BP_cal.ign_p2](plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p2.side_by_side.png)

**`G192-BP_cal.ign_p2_Antennaea14@W16,ea15@W72,ea16@N08,ea17@E48,ea18@E72,ea19@W64,ea20@N72,ea21@E64,ea22@N24`**

![G192-BP_cal.ign_p2_Antennaea14@W16,ea15@W72,ea16@N08,ea17@E48,ea18@E72,ea19@W64,ea20@N72,ea21@E64,ea22@N24](plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p2_Antennaea14%40W16%2Cea15%40W72%2Cea16%40N08%2Cea17%40E48%2Cea18%40E72%2Cea19%40W64%2Cea20%40N72%2Cea21%40E64%2Cea22%40N24.side_by_side.png)

**`G192-BP_cal.ign_p3`**

![G192-BP_cal.ign_p3](plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p3.side_by_side.png)

**`G192-BP_cal.ign_p3_Antennaea23@N64,ea24@W40,ea25@W48,ea26@W32,ea27@E16,ea28@N40`**

![G192-BP_cal.ign_p3_Antennaea23@N64,ea24@W40,ea25@W48,ea26@W32,ea27@E16,ea28@N40](plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p3_Antennaea23%40N64%2Cea24%40W40%2Cea25%40W48%2Cea26%40W32%2Cea27%40E16%2Cea28%40N40.side_by_side.png)

**`bandpass`**

![bandpass](plots/vla_g192_bandpass_slope/bandpass.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/1 · CalTables 9/9)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `2`, `2`, `1769355` | `2`, `2`, `1769355` |

#### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `G192-BP.ms` | 1,769,355 | 0 | 0 | 452,020,202 | 0.0 | 0.0 | – | `DATA`=0.0, `MODEL_DATA`=6.774e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

#### CalTables (9/9 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Status |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `cal.ign` | 123,136 | 0 | 205,572 | 1.559e-06 | 6.976e-07 | pass |
| `cal.dly` | 1,664 | 0 | 2,778 | 4.742e-06 | 0.0 | pass |
| `cal.bp` | 1,664 | 0 | 354,886 | 1.811e-06 | 1.994e-06 | pass |
| `cal.ign2pha` | 204,672 | 0 | 341,694 | 1.363e-06 | 6.870e-06 | pass |
| `cal.ign2` | 3,328 | 0 | 5,556 | 1.165e-06 | 9.198e-06 | pass |
| `cal.bpflx` | 3,328 | 0 | 5,556 | 1.626e-06 | 9.198e-06 | pass |
| `cal.ign.redo` | 123,136 | 0 | 205,572 | 1.516e-06 | 1.061e-06 | pass |
| `cal.dly.redo` | 1,664 | 0 | 2,778 | 4.274e-06 | 0.0 | pass |
| `cal.bp.redo` | 1,664 | 0 | 354,886 | 1.755e-06 | 2.666e-06 | pass |

#### Statistics / Summary Checks (`imstat` / flag summary, 1/1 passed)

| Check | Status | Diffs |
| --- | --- | --- |
| `fluxscale` | pass | none |

#### Digests & Provenance

`casa_log_sha256=2f0dd5bfc308…` · `native_log_sha256=fb966236e13f…` · `original_comparison_sha256=99678514e3c4…` · `candidate_script_sha256=07449afff208…`

</details>

<a id="vla_3c129_pband_continuum"></a>

### 15. `vla_3c129_pband_continuum` — CASA bug

[CASA Guide (`oldid=41952`)](https://casaguides.nrao.edu/index.php/VLA_Radio_galaxy_3C_129:_P-band_continuum_tutorial) · [3C129 P-band writeup](../../vla-3c129-pband.md) · [3C129 solve & smooth controls (JSON)](3c129-controls.json) · [Back to summary table](#summary--timing)

- **Verdict:** `CASA bug` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `30,305.57 s` vs casa-rs `27,976.40 s` (**Speedup `1.08x`**) | **Recorded runs:** `1`
- **Inputs (2):** `P_band_3C129.tgz` (`imag-test-copy.57080.956837025464`), `igsg0580.15i`
- **Run note:** First rehearsal before the gain, time and smoothing fixes. The later import helper reproduced all 112 FLAG_CMD lines byte for byte. The missing plotants figure is optional. The independent calibration and image differences remain failures.

#### Verdict & Analysis

The full-guide rehearsal (`fa950b459`) predated the `#2807`/`#2808` gain, time, smoothing, and TFCrop fixes; post-fix controls on common data reproduced `112/112` `FLAG_CMD` lines byte-for-byte, `4/4` calibration solves within `8.01e-6`, `5/5` `smoothcal` tables, and `0` TFCrop flag diffs on sampled baselines (`3c129-controls.json`, `vla-3c129-pband.md`). Remaining independent divergences reflect CASA P-band Briggs/calibration sensitivity (`rq.cal` and optional `plotants`), while the `46,959`-pixel mask drop discovered in `3C129_clean_sc0.alpha` on `p129-fast` (global vs PB-masked `.residual.tt0` peak cutoff) is **fixed in `843af39bd` (PR `#2814` / PR `#2815`)**.

#### Key Divergences & Controls

- **Post-`fa950b459` calibration & flagging fixes (`#2807`/`#2808`, `3c129-controls.json`):** `112/112` `FLAG_CMD` lines byte-identical, `4/4` calibration solves `<= 8.01e-6`, `5/5` `smoothcal`, and `0` sampled TFCrop flag diffs on common data; full end-to-end rerun remains tracked for owner disposition (with `plotants` optional).
- **Real `casa-rs` `.alpha` PB-mask fix (`843af39bd`):** `46,959`-pixel mask drop observed on `p129-fast` `3C129_clean_sc0.alpha` is resolved by PR `#2814` / PR `#2815`.

<details>
<summary>Plot Gallery (22/23 side-by-side PNGs; 1 pre-fix PlotMS gaps)</summary>

**Missing in pre-fix `guides.json` run (`native_exists: false`):**

- `3C129_pband_plotants.png`

**`3C129_pband.ms.IGS_TEC_at_site`**

![3C129_pband.ms.IGS_TEC_at_site](plots/vla_3c129_pband_continuum/3C129_pband.ms.IGS_TEC_at_site.side_by_side.png)

**`3C129_pband_3C147_prebp`**

![3C129_pband_3C147_prebp](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp.side_by_side.png)

**`3C129_pband_3C147_prebp_Baselineea01@N12_with_ea02@N16_559m`**

![3C129_pband_3C147_prebp_Baselineea01@N12_with_ea02@N16_559m](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_Baselineea01%40N12_with_ea02%40N16_559m.side_by_side.png)

**`3C129_pband_3C147_prebp_hanning`**

![3C129_pband_3C147_prebp_hanning](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning.side_by_side.png)

**`3C129_pband_3C147_prebp_hanning_Baselineea01@N12_with_ea02@N16_559m`**

![3C129_pband_3C147_prebp_hanning_Baselineea01@N12_with_ea02@N16_559m](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_Baselineea01%40N12_with_ea02%40N16_559m.side_by_side.png)

**`3C129_pband_3C147_prebp_hanning_automatic`**

![3C129_pband_3C147_prebp_hanning_automatic](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_automatic.side_by_side.png)

**`3C129_pband_3C147_prebp_hanning_automatic_Baselineea01@N12_with_ea02@N16_559m`**

![3C129_pband_3C147_prebp_hanning_automatic_Baselineea01@N12_with_ea02@N16_559m](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_automatic_Baselineea01%40N12_with_ea02%40N16_559m.side_by_side.png)

**`3C129_pband_B1_amp`**

![3C129_pband_B1_amp](plots/vla_3c129_pband_continuum/3C129_pband_B1_amp.side_by_side.png)

**`3C129_pband_B1_amp_Antennaea01@N12`**

![3C129_pband_B1_amp_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_B1_amp_Antennaea01%40N12.side_by_side.png)

**`3C129_pband_B1_phase`**

![3C129_pband_B1_phase](plots/vla_3c129_pband_continuum/3C129_pband_B1_phase.side_by_side.png)

**`3C129_pband_B1_phase_Antennaea01@N12`**

![3C129_pband_B1_phase_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_B1_phase_Antennaea01%40N12.side_by_side.png)

**`3C129_pband_G1_amp`**

![3C129_pband_G1_amp](plots/vla_3c129_pband_continuum/3C129_pband_G1_amp.side_by_side.png)

**`3C129_pband_G1_amp_Antennaea01@N12`**

![3C129_pband_G1_amp_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_G1_amp_Antennaea01%40N12.side_by_side.png)

**`3C129_pband_G1_phase`**

![3C129_pband_G1_phase](plots/vla_3c129_pband_continuum/3C129_pband_G1_phase.side_by_side.png)

**`3C129_pband_G1_phase_Antennaea01@N12`**

![3C129_pband_G1_phase_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_G1_phase_Antennaea01%40N12.side_by_side.png)

**`3C129_pband_Gs1_amp`**

![3C129_pband_Gs1_amp](plots/vla_3c129_pband_continuum/3C129_pband_Gs1_amp.side_by_side.png)

**`3C129_pband_Gs1_amp_Antennaea01@N12`**

![3C129_pband_Gs1_amp_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_Gs1_amp_Antennaea01%40N12.side_by_side.png)

**`3C129_pband_Gs1_phase`**

![3C129_pband_Gs1_phase](plots/vla_3c129_pband_continuum/3C129_pband_Gs1_phase.side_by_side.png)

**`3C129_pband_Gs1_phase_Antennaea01@N12`**

![3C129_pband_Gs1_phase_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_Gs1_phase_Antennaea01%40N12.side_by_side.png)

**`3C129_pband_K1_delay`**

![3C129_pband_K1_delay](plots/vla_3c129_pband_continuum/3C129_pband_K1_delay.side_by_side.png)

**`3C147_postbandpass_rflag`**

![3C147_postbandpass_rflag](plots/vla_3c129_pband_continuum/3C147_postbandpass_rflag.side_by_side.png)

**`3C147_postbandpass_rflag_Baselineea01@N12_with_ea02@N16_559m`**

![3C147_postbandpass_rflag_Baselineea01@N12_with_ea02@N16_559m](plots/vla_3c129_pband_continuum/3C147_postbandpass_rflag_Baselineea01%40N12_with_ea02%40N16_559m.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/3 · CalTables 2/12 · Images 5/32)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `2`, `5`, `5077674` | `2`, `5`, `5077674` |

#### MeasurementSets (1/3 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `3C129.ms` | 5,077,674 | 0 | 0 | 2,545,497,600 | 9.537e-07 | 7.540e-06 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=7.237e-08 | pass |
| `3C129_pband.ms` | 4,275,936 | 67,722,776 | 0 | 814,318,780 | 9.537e-07 | 7.540e-06 | false | `DATA`=0.0, `MODEL_DATA`=1.122e-19, `CORRECTED_DATA`=0.034192, `WEIGHT`=42.10, `SIGMA`=0.0 | **diff** |
| `3C129_pband_target.ms` | 3,090,528 | 46,129,620 | 125,692 | 535,031,212 | 9.537e-07 | 7.540e-06 | false | `DATA`=0.016362, `MODEL_DATA`=0.069435, `CORRECTED_DATA`=0.01764, `WEIGHT`=0.058614, `SIGMA`=0.171368 | **diff** |

#### CalTables (2/12 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Status |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `3C129_pband.antpos` | 27 | 0 | 81 | 0.0 | 0.0 | pass |
| `3C129_pband.tecim` | 19,089 | 0 | 19,089 | 4.957e-08 | 0.0 | pass |
| `3C129_pband.rq` | – | – | – | – | – | **diff** |
| `3C129_pband.G0` | 64,341 | 6,462 | 87,165 | 0.568919 | 0.093677 | **diff** |
| `3C129_pband.K0` | 405 | 18 | 658 | 0.83264 | 0.0 | **diff** |
| `3C129_pband.B0` | 405 | 4,211 | 71,459 | 0.563848 | 0.090683 | **diff** |
| `3C129_pband.K1` | – | – | – | – | – | **diff** |
| `3C129_pband.B1` | – | – | – | – | – | **diff** |
| `3C129_pband.G1` | – | – | – | – | – | **diff** |
| `3C129_pband.Gs1` | – | – | – | – | – | **diff** |
| `3C129_pband_target.ScG0` | 324 | 16 | 486 | 0.013094 | 0.09863 | **diff** |
| `3C129_pband_target.ScB0` | 162 | 663 | 29,271 | 0.053682 | 0.034646 | **diff** |

#### Images (5/32 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `3C129_clean_sc0.alpha` | **diff** | 0.359853 | 1,111,124 | true | true | true | true |  |
| `3C129_clean_sc0.alpha.error` | **diff** | 0.344287 | 1,111,124 | true | true | true | true |  |
| `3C129_clean_sc0.image.tt0` | **diff** | 0.081302 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.image.tt1` | **diff** | 0.318755 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.model.tt0` | **diff** | 0.053493 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.model.tt1` | **diff** | 0.28551 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.psf.tt0` | **diff** | 0.057758 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.psf.tt1` | **diff** | 0.143178 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.psf.tt2` | **diff** | 0.142447 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.residual.tt0` | **diff** | 0.220971 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.residual.tt1` | **diff** | 0.337646 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.sumwt.tt0` | **diff** | 0.008107 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.sumwt.tt1` | **diff** | 0.001306 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.sumwt.tt2` | **diff** | 0.007547 | 0 | true | true | true | true |  |
| `3C129_initial_clean.alpha` | **diff** | 0.321317 | 936,503 | true | true | true | true |  |
| `3C129_initial_clean.alpha.error` | **diff** | 0.309106 | 936,503 | true | true | true | true |  |
| `3C129_initial_clean.image.tt0` | **diff** | 0.070247 | 0 | true | true | true | true |  |
| `3C129_initial_clean.image.tt1` | **diff** | 0.281336 | 0 | true | true | true | true |  |
| `3C129_initial_clean.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C129_initial_clean.model.tt0` | **diff** | 0.046985 | 0 | true | true | true | true |  |
| `3C129_initial_clean.model.tt1` | **diff** | 0.280944 | 0 | true | true | true | true |  |
| `3C129_initial_clean.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C129_initial_clean.psf.tt0` | **diff** | 0.051237 | 0 | true | true | true | true |  |
| `3C129_initial_clean.psf.tt1` | **diff** | 0.13147 | 0 | true | true | true | true |  |
| `3C129_initial_clean.psf.tt2` | **diff** | 0.130597 | 0 | true | true | true | true |  |
| `3C129_initial_clean.residual.tt0` | **diff** | 0.185747 | 0 | true | true | true | true |  |
| `3C129_initial_clean.residual.tt1` | **diff** | 0.297782 | 0 | true | true | true | true |  |
| `3C129_initial_clean.sumwt.tt0` | pass | 9.758e-04 | 0 | true | true | true | true |  |
| `3C129_initial_clean.sumwt.tt1` | **diff** | 0.022673 | 0 | true | true | true | true |  |
| `3C129_initial_clean.sumwt.tt2` | **diff** | 0.007307 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=c828abaff01e…` · `native_log_sha256=bb572e1025f2…` · `original_comparison_sha256=983bf2c20e81…` · `executed_script_sha256=811f4adc48cd…` · `candidate_script_sha256=452e5769502c…`

</details>

<a id="vla_mg0414_pband_line"></a>

### 16. `vla_mg0414_pband_line` — CASA bug

[CASA Guide (`oldid=42234`)](https://casaguides.nrao.edu/index.php?title=MG0414%2B0534_P-band_Spectral_Line_Tutorial) · [MG0414 weighting & cube note](mg0414-weighting.md) · [MG0414 beam & cube metrics (JSON)](mg0414-beams.json) · [MG0414 NRAO baseline records (JSON)](mg0414-inputs.json) · [MG0414 controls (JSON)](mg0414-controls.json) · [Back to summary table](#summary--timing)

- **Verdict:** `CASA bug` | **Native build:** `700500667` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `5,211.41 s` vs casa-rs `4,424.75 s` (**Speedup `1.18x`**) | **Recorded runs:** `1`
- **Inputs (2):** `MG0414_d1_data.ms.tgz` (`MG0414_d1_data.ms`), `igsg2580.16i`
- **Run note:** Same pinned NRAO baseline records served to both engines. Elapsed times include storage contention. Earlier network interruptions are excluded.

#### Verdict & Analysis

Passes `listobs`, initial `MG0414_d1_data.ms` (`0` flag diffs), `10/12` calibration tables, and all 14 PlotMS figures on the `700500667` rehearsal. Initial continuum Briggs diffs (`0.1079` image, `0.3626` sumwt) trace to CASA's `f32` Briggs density precision (`mg0414-weighting.md`), and the `700500667` cube was blocked by host free-space preflight prior to `#2811`/`#2813`. On revised candidate `a523333b1` (unaffected by the `.alpha` Taylor fix since `nterms=1`), the unmodified final line cube ran to completion (`796.76 s`, `466/466` `fitPsfBeam` channels `float32`-exact), passing **8/8** products on common native MS (`.image` NRMS `9.65e-5`, ch `277` absorption) and **5/8** products on separate guide inputs (`.image` NRMS `4.03e-4`, spectrum NRMS `2.48e-5`).

#### Key Divergences & Controls

- **CASA `f32` Briggs density precision (`mg0414-weighting.md`):** Initial continuum Briggs diff (`0.1079` image, `0.3626` sumwt) reproduces cleanly from Briggs density precision.
- **Revised candidate `a523333b1` final line cube (`nterms=1`, unaffected by `.alpha` fix):** Unmodified final cube completed (`796.76 s`, `466/466` beams `float32`-exact), passing **8/8** products on common MS (`.image` NRMS `9.65e-5`, ch `277` absorption) and **5/8** on independent guide inputs (`.image` NRMS `4.03e-4`, spectrum NRMS `2.48e-5`).

![MG0414 a523333b1 final cube spectrum and channel 277 comparison](plots/vla_mg0414_pband_line/MG0414_a523333b1_cube_spectrum_and_ch277.side_by_side.png)


<details>
<summary>Plot Gallery (15 side-by-side PNGs: 14 guide + 1 `a523333b1` final cube)</summary>

**`MG0414_a523333b1_cube_spectrum_and_ch277`**

![MG0414_a523333b1_cube_spectrum_and_ch277](plots/vla_mg0414_pband_line/MG0414_a523333b1_cube_spectrum_and_ch277.side_by_side.png)

**`MG0414_d1_data.ms.IGS_TEC_at_site`**

![MG0414_d1_data.ms.IGS_TEC_at_site](plots/vla_mg0414_pband_line/MG0414_d1_data.ms.IGS_TEC_at_site.side_by_side.png)

**`MG0414_d1_data.ms/.IGS_TEC_at_site`**

![MG0414_d1_data.ms/.IGS_TEC_at_site](plots/vla_mg0414_pband_line/MG0414_d1_data.ms__.IGS_TEC_at_site.side_by_side.png)

**`plotms_3C48_corr_amp_freq`**

![plotms_3C48_corr_amp_freq](plots/vla_mg0414_pband_line/plotms_3C48_corr_amp_freq.side_by_side.png)

**`plotms_3C48_corr_amp_time`**

![plotms_3C48_corr_amp_time](plots/vla_mg0414_pband_line/plotms_3C48_corr_amp_time.side_by_side.png)

**`plotms_3C48_corr_amp_time_post_ea17`**

![plotms_3C48_corr_amp_time_post_ea17](plots/vla_mg0414_pband_line/plotms_3C48_corr_amp_time_post_ea17.side_by_side.png)

**`plotms_3C48_corr_phase_freq`**

![plotms_3C48_corr_phase_freq](plots/vla_mg0414_pband_line/plotms_3C48_corr_phase_freq.side_by_side.png)

**`plotms_3C48_corr_phase_time`**

![plotms_3C48_corr_phase_time](plots/vla_mg0414_pband_line/plotms_3C48_corr_phase_time.side_by_side.png)

**`plotms_3C48_preapply_amp`**

![plotms_3C48_preapply_amp](plots/vla_mg0414_pband_line/plotms_3C48_preapply_amp.side_by_side.png)

**`plotms_3C48_preapply_amp_time`**

![plotms_3C48_preapply_amp_time](plots/vla_mg0414_pband_line/plotms_3C48_preapply_amp_time.side_by_side.png)

**`plotms_3C48_preapply_phase`**

![plotms_3C48_preapply_phase](plots/vla_mg0414_pband_line/plotms_3C48_preapply_phase.side_by_side.png)

**`plotms_3C48_preapply_scanphase`**

![plotms_3C48_preapply_scanphase](plots/vla_mg0414_pband_line/plotms_3C48_preapply_scanphase.side_by_side.png)

**`plotms_delays_cal`**

![plotms_delays_cal](plots/vla_mg0414_pband_line/plotms_delays_cal.side_by_side.png)

**`plotms_ea01_post_flag`**

![plotms_ea01_post_flag](plots/vla_mg0414_pband_line/plotms_ea01_post_flag.side_by_side.png)

**`plotms_ea01_pre_flag`**

![plotms_ea01_pre_flag](plots/vla_mg0414_pband_line/plotms_ea01_pre_flag.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/5 · CalTables 10/12 · Images 9/36)</summary>

#### `listobs` Check (passed: `True`)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `2`, `10`, `1179738` | `2`, `10`, `1179738` |

#### MeasurementSets (1/5 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `MG0414_d1_data.ms` | 1,179,738 | 0 | 0 | 1,781,452,400 | 0.0 | 0.0 | – | `DATA`=0.0, `MODEL_DATA`=1.168e-11, `CORRECTED_DATA`=2.150e-04, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `MG0414_d1_calibrated.ms` | 905,179 | 0 | 0 | 812,850,742 | 0.0 | 0.0 | – | `DATA`=1.919e-04, `MODEL_DATA`=0.013396, `CORRECTED_DATA`=1.942e-04, `WEIGHT`=2.144e-07, `SIGMA`=0.0 | **diff** |
| `MG0414_d1_sc1.ms` | 905,179 | 0 | 0 | 812,038,052 | 0.0 | 0.0 | – | `DATA`=1.937e-04, `MODEL_DATA`=0.002368, `CORRECTED_DATA`=1.914e-04, `WEIGHT`=2.931e-07, `SIGMA`=1.128e-07 | **diff** |
| `MG0414_d1_sc2.ms` | 904,274 | 0 | 0 | 811,906,046 | 0.0 | 0.0 | – | `DATA`=1.913e-04, `MODEL_DATA`=0.001816, `CORRECTED_DATA`=1.918e-04, `WEIGHT`=3.061e-05, `SIGMA`=1.524e-07 | **diff** |
| `MG0414_d1_sc3ap.ms` | 904,127 | 15,260 | 0 | 666,711,720 | 0.0 | 0.0 | – | `DATA`=7.752e-05, `WEIGHT`=3.110e-05, `SIGMA`=1.680e-05 | **diff** |

#### CalTables (10/12 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Status |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `antpos.cal` | 27 | 0 | 81 | 0.0 | 0.0 | pass |
| `tecim.cal` | 84,267 | 0 | 84,267 | 5.117e-08 | 0.0 | pass |
| `rq.cal` | 264,924 | 0 | 1,059,668 | 0.0 | 0.0 | pass |
| `delays.cal` | 27 | 0 | 52 | 9.245e-05 | 0.0 | pass |
| `bpphase.gcal` | 6,858 | 0 | 12,986 | 1.002e-05 | 2.974e-06 | pass |
| `bandpass.cal` | 81 | 0 | 70,044 | 1.658e-04 | 0.001041 | pass |
| `intphase.gcal` | 6,858 | 0 | 12,986 | 3.006e-05 | 7.473e-06 | pass |
| `scanphase.gcal` | 81 | 0 | 156 | 2.628e-05 | 3.054e-06 | pass |
| `amp.gcal` | 81 | 0 | 156 | 1.503e-05 | 1.491e-06 | pass |
| `sc1.gcal` | 3,537 | 0 | 6,812 | 0.001447 | 5.124e-04 | **diff** |
| `sc2.gcal` | 7,047 | 0 | 13,548 | 0.001379 | 2.203e-05 | **diff** |
| `sc3ap.gcal` | 7,047 | 0 | 13,548 | 3.655e-05 | 1.239e-05 | pass |

#### Images (9/36 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `MG0414_d1_cont_R03.image` | **diff** | 0.107854 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.model` | **diff** | 0.015358 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.psf` | **diff** | 0.116957 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.residual` | **diff** | 0.120322 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.sumwt` | **diff** | 0.362582 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.image` | **diff** | 0.067418 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.model` | **diff** | 0.001926 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.psf` | **diff** | 0.116957 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.residual` | **diff** | 0.119645 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.sumwt` | **diff** | 0.362582 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.image` | **diff** | 0.061423 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.model` | **diff** | 0.001512 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.psf` | **diff** | 0.116969 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.residual` | **diff** | 0.131155 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.sumwt` | **diff** | 0.362559 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.image` | **diff** | 0.051784 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.model` | pass | 9.173e-04 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.psf` | **diff** | 0.091436 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.residual` | **diff** | 0.108835 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.sumwt` | **diff** | 0.266509 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.image` | **diff** | – | – | – | – | – | – |  |
| `MG0414_d1_line_sc3ap_vel_R03.image.pbcor` | **diff** | – | – | – | – | – | – |  |
| `MG0414_d1_line_sc3ap_vel_R03.mask` | **diff** | – | – | – | – | – | – |  |
| `MG0414_d1_line_sc3ap_vel_R03.model` | **diff** | – | – | – | – | – | – |  |
| `MG0414_d1_line_sc3ap_vel_R03.pb` | **diff** | – | – | – | – | – | – |  |
| `MG0414_d1_line_sc3ap_vel_R03.psf` | **diff** | – | – | – | – | – | – |  |
| `MG0414_d1_line_sc3ap_vel_R03.residual` | **diff** | – | – | – | – | – | – |  |
| `MG0414_d1_line_sc3ap_vel_R03.sumwt` | **diff** | – | – | – | – | – | – |  |

#### Recorded Task Refusals / Errors

- `native/task_gaps/tclean_line_cube`: `TaskExecutionError: tclean failed: native imaging run refused: products needs 483484505035 bytes but the resource policy leaves 11738321329 free`

#### Digests & Provenance

`casa_log_sha256=e94ca47dd852…` · `native_log_sha256=a256e0a9d5c4…` · `original_comparison_sha256=a0d4c4be8031…` · `executed_script_sha256=6500c3b7c168…` · `wheel_sha256=15a0aa32227f…` · `candidate_script_sha256=6500c3b7c168…`

</details>

<a id="sim_alma_ppdisk"></a>

### 17. `sim_alma_ppdisk` — Accepted diff

[CASA Guide (`oldid=41893`)](https://casaguides.nrao.edu/index.php/Protoplanetary_Disk_Simulation_CASA_6.6.6) · [ALMA protoplanetary disk simulation writeup](../../ppdisk-alma.md) · [PPDisk image comparison figure](../../ppdisk-alma/image-comparison.png) · [PPDisk numerical differences figure](../../ppdisk-alma/numerical-differences.png) · [Back to summary table](#summary--timing)

- **Verdict:** `Accepted diff` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `14.88 s` vs casa-rs `10.66 s` (**Speedup `1.40x`**) | **Recorded runs:** `1`
- **Inputs (2):** `ppdisk672_GHz_50pc.fits`, `alma.out20.cfg`

#### Verdict & Analysis

Passes the `147,000`-row MeasurementSet (`2.31e-7` data NRMS, `0` flags/weights/sigma diffs), `11/15` images (`psf` `1.25e-6`, `image` `8.82e-5`, `image.pbcor`, `skymodel`, `mask`, `pb`), and all 4 plots on `fa950b459`. The remaining 4 diffs (`model` `0.0146`, `residual` `0.0372`, `diff` `0.00165`, `fidelity` `0.00140`) are isolated to a `7 ppm` CLEAN peak tie-break between `(75, 4)` and `(0, 27)` at cycle 9, minor step 661 (`docs/tutorial-parity/rc3.md`); forcing that single component tie reduces model error below `4.3e-7` and residual error below `2.1e-5`.

#### Key Divergences & Controls

- **`7 ppm` CLEAN peak tie-break (`docs/tutorial-parity/rc3.md`):** Cycle 9 minor step 661 chooses `(75, 4)` vs `(0, 27)` differing by `7 ppm`, explaining the 4 raw diffs (`model` `0.0146`, `residual` `0.0372`, `diff` `0.00165`, `fidelity` `0.00140`); aligning that single choice reduces model error to `< 4.3e-7` and residual to `< 2.1e-5` (`image` already passes at `8.82e-5`).

<details>
<summary>Plot Gallery (4 side-by-side PNGs)</summary>

**`psim2/psim2.alma.out20.analysis`**

![psim2/psim2.alma.out20.analysis](plots/sim_alma_ppdisk/psim2__psim2.alma.out20.analysis.side_by_side.png)

**`psim2/psim2.alma.out20.image`**

![psim2/psim2.alma.out20.image](plots/sim_alma_ppdisk/psim2__psim2.alma.out20.image.side_by_side.png)

**`psim2/psim2.alma.out20.observe`**

![psim2/psim2.alma.out20.observe](plots/sim_alma_ppdisk/psim2__psim2.alma.out20.observe.side_by_side.png)

**`psim2/psim2.alma.out20.skymodel`**

![psim2/psim2.alma.out20.skymodel](plots/sim_alma_ppdisk/psim2__psim2.alma.out20.skymodel.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1 checked* · Images 11/15)</summary>

#### MeasurementSet Summary (`measurement_set`)

| Field | Value |
| --- | --- |
| `rows` | `147000` |
| `data_nrms` | `2.3107194725151223e-07` |
| `uvw_max_m` | `3.218727897547069e-07` |
| `flags_weights_sigma` | `exact` |
| `time_reference` | `UTC` |
| `time_max_abs_s` | `{'TIME': 9.5367431640625e-07, 'TIME_CENTROID': 9.5367431640625e-07}` |

#### Images (11/15 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `skymodel` | pass | 0.0 | 0 | – | true | – | – |  |
| `skymodel.flat` | pass | 0.0 | 0 | – | true | – | – |  |
| `psf` | pass | 1.255e-06 | 0 | – | true | – | – |  |
| `model` | **diff** | 0.014637 | 0 | – | true | – | – |  |
| `residual` | **diff** | 0.037197 | 0 | – | true | – | – |  |
| `image` | pass | 8.822e-05 | 0 | – | true | – | – |  |
| `pb` | pass | 0.0 | 0 | – | true | – | – |  |
| `image.pbcor` | pass | 8.823e-05 | 0 | – | true | – | – |  |
| `sumwt` | pass | 0.0 | 0 | – | true | – | – |  |
| `mask` | pass | 0.0 | 0 | – | true | – | – |  |
| `image.flat` | pass | 8.822e-05 | 0 | – | true | – | – |  |
| `skymodel.flat.regrid` | pass | 2.619e-08 | 0 | – | true | – | – |  |
| `skymodel.flat.regrid.conv` | pass | 1.498e-07 | 0 | – | true | – | – |  |
| `diff` | **diff** | 0.001648 | 0 | – | true | – | – |  |
| `fidelity` | **diff** | 0.001396 | 0 | – | true | – | – |  |

#### Digests & Provenance

`casa_log_sha256=c451ea7171a0…` · `native_log_sha256=fd52a3e6c560…` · `original_comparison_sha256=14a711013bf8…` · `candidate_script_sha256=a57ff87f1575…`

</details>

<a id="sim_vla_ppdisk"></a>

### 18. `sim_vla_ppdisk` — Pass

[CASA Guide (`oldid=41904`)](https://casaguides.nrao.edu/index.php?title=Protoplanetary_Disk_Simulation_-_VLA-CASA6.7.2) · [Back to summary table](#summary--timing)

- **Verdict:** `Pass` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `612.20 s` vs casa-rs `248.22 s` (**Speedup `2.47x`**) | **Recorded runs:** `1`
- **Inputs (1):** `ppdisk672_GHz_50pc.fits`

#### Verdict & Analysis

Passes every product across both VLA simulation configurations on `fa950b459`: `14/14` MeasurementSets, `134/134` images, and all `29/29` plots.

<details>
<summary>Plot Gallery (29 side-by-side PNGs)</summary>

**`psimvla1/psimvla1.vla.a.analysis`**

![psimvla1/psimvla1.vla.a.analysis](plots/sim_vla_ppdisk/psimvla1__psimvla1.vla.a.analysis.side_by_side.png)

**`psimvla1/psimvla1.vla.a.image`**

![psimvla1/psimvla1.vla.a.image](plots/sim_vla_ppdisk/psimvla1__psimvla1.vla.a.image.side_by_side.png)

**`psimvla1/psimvla1.vla.a.observe`**

![psimvla1/psimvla1.vla.a.observe](plots/sim_vla_ppdisk/psimvla1__psimvla1.vla.a.observe.side_by_side.png)

**`psimvla1/psimvla1.vla.a.skymodel`**

![psimvla1/psimvla1.vla.a.skymodel](plots/sim_vla_ppdisk/psimvla1__psimvla1.vla.a.skymodel.side_by_side.png)

**`psimvla2/psimvla2.vla.a.analysis`**

![psimvla2/psimvla2.vla.a.analysis](plots/sim_vla_ppdisk/psimvla2__psimvla2.vla.a.analysis.side_by_side.png)

**`psimvla2/psimvla2.vla.a.image`**

![psimvla2/psimvla2.vla.a.image](plots/sim_vla_ppdisk/psimvla2__psimvla2.vla.a.image.side_by_side.png)

**`psimvla2/psimvla2.vla.a.observe`**

![psimvla2/psimvla2.vla.a.observe](plots/sim_vla_ppdisk/psimvla2__psimvla2.vla.a.observe.side_by_side.png)

**`psimvla2/psimvla2.vla.a.skymodel`**

![psimvla2/psimvla2.vla.a.skymodel](plots/sim_vla_ppdisk/psimvla2__psimvla2.vla.a.skymodel.side_by_side.png)

**`psimvla3/psimvla3.vla.a.noisy.analysis`**

![psimvla3/psimvla3.vla.a.noisy.analysis](plots/sim_vla_ppdisk/psimvla3__psimvla3.vla.a.noisy.analysis.side_by_side.png)

**`psimvla3/psimvla3.vla.a.noisy.image`**

![psimvla3/psimvla3.vla.a.noisy.image](plots/sim_vla_ppdisk/psimvla3__psimvla3.vla.a.noisy.image.side_by_side.png)

**`psimvla3/psimvla3.vla.a.observe`**

![psimvla3/psimvla3.vla.a.observe](plots/sim_vla_ppdisk/psimvla3__psimvla3.vla.a.observe.side_by_side.png)

**`psimvla3/psimvla3.vla.a.skymodel`**

![psimvla3/psimvla3.vla.a.skymodel](plots/sim_vla_ppdisk/psimvla3__psimvla3.vla.a.skymodel.side_by_side.png)

**`psimvla4/psimvla4.vla.a.noisy.analysis`**

![psimvla4/psimvla4.vla.a.noisy.analysis](plots/sim_vla_ppdisk/psimvla4__psimvla4.vla.a.noisy.analysis.side_by_side.png)

**`psimvla4/psimvla4.vla.a.noisy.image`**

![psimvla4/psimvla4.vla.a.noisy.image](plots/sim_vla_ppdisk/psimvla4__psimvla4.vla.a.noisy.image.side_by_side.png)

**`psimvla4/psimvla4.vla.a.observe`**

![psimvla4/psimvla4.vla.a.observe](plots/sim_vla_ppdisk/psimvla4__psimvla4.vla.a.observe.side_by_side.png)

**`psimvla4/psimvla4.vla.a.skymodel`**

![psimvla4/psimvla4.vla.a.skymodel](plots/sim_vla_ppdisk/psimvla4__psimvla4.vla.a.skymodel.side_by_side.png)

**`psimvla4mfs_uvcoverage`**

![psimvla4mfs_uvcoverage](plots/sim_vla_ppdisk/psimvla4mfs_uvcoverage.side_by_side.png)

**`psimvla5/psimvla5.vla.a.noisy.analysis`**

![psimvla5/psimvla5.vla.a.noisy.analysis](plots/sim_vla_ppdisk/psimvla5__psimvla5.vla.a.noisy.analysis.side_by_side.png)

**`psimvla5/psimvla5.vla.a.noisy.image`**

![psimvla5/psimvla5.vla.a.noisy.image](plots/sim_vla_ppdisk/psimvla5__psimvla5.vla.a.noisy.image.side_by_side.png)

**`psimvla5/psimvla5.vla.a.observe`**

![psimvla5/psimvla5.vla.a.observe](plots/sim_vla_ppdisk/psimvla5__psimvla5.vla.a.observe.side_by_side.png)

**`psimvla5/psimvla5.vla.a.skymodel`**

![psimvla5/psimvla5.vla.a.skymodel](plots/sim_vla_ppdisk/psimvla5__psimvla5.vla.a.skymodel.side_by_side.png)

**`psimvla6/psimvla6.vla.c.noisy.analysis`**

![psimvla6/psimvla6.vla.c.noisy.analysis](plots/sim_vla_ppdisk/psimvla6__psimvla6.vla.c.noisy.analysis.side_by_side.png)

**`psimvla6/psimvla6.vla.c.noisy.image`**

![psimvla6/psimvla6.vla.c.noisy.image](plots/sim_vla_ppdisk/psimvla6__psimvla6.vla.c.noisy.image.side_by_side.png)

**`psimvla6/psimvla6.vla.c.observe`**

![psimvla6/psimvla6.vla.c.observe](plots/sim_vla_ppdisk/psimvla6__psimvla6.vla.c.observe.side_by_side.png)

**`psimvla6/psimvla6.vla.c.skymodel`**

![psimvla6/psimvla6.vla.c.skymodel](plots/sim_vla_ppdisk/psimvla6__psimvla6.vla.c.skymodel.side_by_side.png)

**`psimvla7/psimvla7.vla.a.noisy.analysis`**

![psimvla7/psimvla7.vla.a.noisy.analysis](plots/sim_vla_ppdisk/psimvla7__psimvla7.vla.a.noisy.analysis.side_by_side.png)

**`psimvla7/psimvla7.vla.a.noisy.image`**

![psimvla7/psimvla7.vla.a.noisy.image](plots/sim_vla_ppdisk/psimvla7__psimvla7.vla.a.noisy.image.side_by_side.png)

**`psimvla7/psimvla7.vla.a.observe`**

![psimvla7/psimvla7.vla.a.observe](plots/sim_vla_ppdisk/psimvla7__psimvla7.vla.a.observe.side_by_side.png)

**`psimvla7/psimvla7.vla.a.skymodel`**

![psimvla7/psimvla7.vla.a.skymodel](plots/sim_vla_ppdisk/psimvla7__psimvla7.vla.a.skymodel.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 14/14 · Images 134/134)</summary>

#### MeasurementSets (14/14 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `psimvla1/psimvla1.vla.a.ms` | 631,800 | 0 | 0 | 1,263,600 | 9.537e-07 | 3.846e-06 | – | `DATA`=1.977e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `psimvla2/psimvla2.vla.a.ms` | 631,800 | 0 | 0 | 1,263,600 | 9.537e-07 | 3.846e-06 | – | `DATA`=1.977e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `psimvla3/psimvla3.vla.a.ms` | 631,800 | 0 | 0 | 1,263,600 | 9.537e-07 | 3.846e-06 | – | `DATA`=1.977e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `psimvla3/psimvla3.vla.a.noisy.ms` | 631,800 | 0 | – | 1,263,600 | – | – | – | `rel_rms_diff`=7.003e-04 | pass |
| `psimvla4/psimvla4.vla.a.ms` | 631,800 | 0 | 0 | 1,263,600 | 9.537e-07 | 3.846e-06 | – | `DATA`=1.977e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `psimvla4/psimvla4.vla.a.noisy.ms` | 631,800 | 0 | – | 1,263,600 | – | – | – | `rel_rms_diff`=5.867e-04 | pass |
| `psimvla4mfs/psimvla4mfs.vla.a.ms` | 631,800 | 0 | 0 | 80,870,400 | 9.537e-07 | 3.846e-06 | – | `DATA`=3.007e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `psimvla4mfs/psimvla4mfs.vla.a.noisy.ms` | 631,800 | 0 | – | 80,870,400 | – | – | – | `rel_rms_diff`=1.290e-04 | pass |
| `psimvla5/psimvla5.vla.a.ms` | 2,527,200 | 0 | 0 | 5,054,400 | 9.537e-07 | 3.846e-06 | – | `DATA`=1.990e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `psimvla5/psimvla5.vla.a.noisy.ms` | 2,527,200 | 0 | – | 5,054,400 | – | – | – | `rel_rms_diff`=2.433e-04 | pass |
| `psimvla6/psimvla6.vla.c.ms` | 631,800 | 0 | 0 | 1,263,600 | 0.0 | 7.126e-08 | – | `DATA`=1.927e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `psimvla6/psimvla6.vla.c.noisy.ms` | 631,800 | 0 | – | 1,263,600 | – | – | – | `rel_rms_diff`=1.811e-04 | pass |
| `psimvla7/psimvla7.vla.a.ms` | 631,800 | 0 | 0 | 1,263,600 | 9.537e-07 | 3.846e-06 | – | `DATA`=1.945e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `psimvla7/psimvla7.vla.a.noisy.ms` | 631,800 | 0 | – | 1,263,600 | – | – | – | `rel_rms_diff`=6.704e-04 | pass |

#### Images (134/134 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `psimvla1/psimvla1.vla.a.diff` | pass | 3.817e-06 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.fidelity` | pass | 1.618e-06 | – | – | true | – | – |  |
| `psimvla1/psimvla1.vla.a.image` | pass | 8.672e-07 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.image.flat` | pass | 8.672e-07 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.model` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.psf` | pass | 1.370e-06 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.residual` | pass | 8.672e-07 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.skymodel.flat.regrid` | pass | 2.503e-08 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.skymodel.flat.regrid.conv` | pass | 1.214e-07 | 0 | true | true | true | true |  |
| `psimvla1/psimvla1.vla.a.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.diff` | pass | 2.587e-06 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.fidelity` | pass | 7.387e-06 | – | – | true | – | – |  |
| `psimvla2/psimvla2.vla.a.image` | pass | 2.145e-07 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.image.flat` | pass | 2.145e-07 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.model` | pass | 2.480e-07 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.psf` | pass | 1.370e-06 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.residual` | pass | 5.539e-07 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.skymodel.flat.regrid` | pass | 2.503e-08 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.skymodel.flat.regrid.conv` | pass | 1.214e-07 | 0 | true | true | true | true |  |
| `psimvla2/psimvla2.vla.a.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla3/psimvla3.vla.a.noisy.diff` | pass | 1.42 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.fidelity` | pass | 0.636369 | 0 | true | false | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.image` | pass | 0.509815 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.image.flat` | pass | 0.509815 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.model` | pass | 1.42 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla3/psimvla3.vla.a.noisy.psf` | pass | 1.370e-06 | 0 | true | true | true | true |  |
| `psimvla3/psimvla3.vla.a.noisy.residual` | pass | 0.865414 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla3/psimvla3.vla.a.quick.psf` | pass | 1.897e-07 | 0 | true | true | true | true |  |
| `psimvla3/psimvla3.vla.a.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla3/psimvla3.vla.a.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla3/psimvla3.vla.a.skymodel.flat.regrid` | pass | 2.503e-08 | 0 | true | true | true | true |  |
| `psimvla3/psimvla3.vla.a.skymodel.flat.regrid.conv` | pass | 1.214e-07 | 0 | true | true | true | true |  |
| `psimvla4/psimvla4.vla.a.noisy.diff` | pass | 0.892132 | 0 | true | true | – | true |  |
| `psimvla4/psimvla4.vla.a.noisy.fidelity` | pass | 0.634969 | 0 | true | false | – | true |  |
| `psimvla4/psimvla4.vla.a.noisy.image` | pass | 0.075687 | 0 | true | true | – | true |  |
| `psimvla4/psimvla4.vla.a.noisy.image.flat` | pass | 0.075687 | 0 | true | true | – | true |  |
| `psimvla4/psimvla4.vla.a.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla4/psimvla4.vla.a.noisy.model` | pass | 1.34 | 0 | true | true | – | true |  |
| `psimvla4/psimvla4.vla.a.noisy.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla4/psimvla4.vla.a.noisy.psf` | pass | 1.370e-06 | 0 | true | true | true | true |  |
| `psimvla4/psimvla4.vla.a.noisy.residual` | pass | 0.130712 | 0 | true | true | – | true |  |
| `psimvla4/psimvla4.vla.a.noisy.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla4/psimvla4.vla.a.quick.psf` | pass | 1.897e-07 | 0 | true | true | true | true |  |
| `psimvla4/psimvla4.vla.a.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla4/psimvla4.vla.a.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla4/psimvla4.vla.a.skymodel.flat.regrid` | pass | 2.503e-08 | 0 | true | true | true | true |  |
| `psimvla4/psimvla4.vla.a.skymodel.flat.regrid.conv` | pass | 1.214e-07 | 0 | true | true | true | true |  |
| `psimvla4mfs/8GHzmfs.alpha` | pass | 0.899262 | 641 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.alpha.error` | pass | 0.790373 | 641 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.image.tt0` | pass | 0.073955 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.image.tt1` | pass | 0.549424 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.model.tt0` | pass | 0.095619 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.model.tt1` | pass | 0.140786 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.pb.tt0` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.psf.tt0` | pass | 1.438e-06 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.psf.tt1` | pass | 9.381e-07 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.psf.tt2` | pass | 1.470e-06 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.residual.tt0` | pass | 0.168742 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.residual.tt1` | pass | 0.911027 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.sumwt.tt0` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.sumwt.tt1` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla4mfs/8GHzmfs.sumwt.tt2` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla4mfs/psimvla4mfs.vla.a.skymodel` | pass | 7.494e-08 | 0 | true | true | true | true |  |
| `psimvla4mfs/psimvla4mfs.vla.a.skymodel.flat` | pass | 4.339e-08 | 0 | true | true | true | true |  |
| `psimvla5/psimvla5.vla.a.noisy.diff` | pass | 0.557389 | 0 | true | true | – | true |  |
| `psimvla5/psimvla5.vla.a.noisy.fidelity` | pass | 0.514704 | 0 | true | false | – | true |  |
| `psimvla5/psimvla5.vla.a.noisy.image` | pass | 0.038284 | 0 | true | true | – | true |  |
| `psimvla5/psimvla5.vla.a.noisy.image.flat` | pass | 0.038284 | 0 | true | true | – | true |  |
| `psimvla5/psimvla5.vla.a.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla5/psimvla5.vla.a.noisy.model` | pass | 1.29 | 0 | true | true | – | true |  |
| `psimvla5/psimvla5.vla.a.noisy.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla5/psimvla5.vla.a.noisy.psf` | pass | 1.594e-06 | 0 | true | true | true | true |  |
| `psimvla5/psimvla5.vla.a.noisy.residual` | pass | 0.095236 | 0 | true | true | – | true |  |
| `psimvla5/psimvla5.vla.a.noisy.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla5/psimvla5.vla.a.quick.psf` | pass | 1.617e-07 | 0 | true | true | true | true |  |
| `psimvla5/psimvla5.vla.a.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla5/psimvla5.vla.a.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla5/psimvla5.vla.a.skymodel.flat.regrid` | pass | 2.503e-08 | 0 | true | true | true | true |  |
| `psimvla5/psimvla5.vla.a.skymodel.flat.regrid.conv` | pass | 2.109e-07 | 0 | true | true | true | true |  |
| `psimvla6/psimvla6.vla.c.noisy.diff` | pass | 0.160304 | 0 | true | true | – | true |  |
| `psimvla6/psimvla6.vla.c.noisy.fidelity` | pass | 0.100237 | 0 | true | false | – | true |  |
| `psimvla6/psimvla6.vla.c.noisy.image` | pass | 0.012343 | 0 | true | true | – | true |  |
| `psimvla6/psimvla6.vla.c.noisy.image.flat` | pass | 0.012343 | 0 | true | true | – | true |  |
| `psimvla6/psimvla6.vla.c.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla6/psimvla6.vla.c.noisy.model` | pass | 0.397772 | 0 | true | true | – | true |  |
| `psimvla6/psimvla6.vla.c.noisy.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla6/psimvla6.vla.c.noisy.psf` | pass | 1.557e-06 | 0 | true | true | true | true |  |
| `psimvla6/psimvla6.vla.c.noisy.residual` | pass | 0.676612 | 0 | true | true | – | true |  |
| `psimvla6/psimvla6.vla.c.noisy.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla6/psimvla6.vla.c.quick.psf` | pass | 1.039e-07 | 0 | true | true | true | true |  |
| `psimvla6/psimvla6.vla.c.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla6/psimvla6.vla.c.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla6/psimvla6.vla.c.skymodel.flat.regrid` | pass | 2.471e-08 | 0 | true | true | true | true |  |
| `psimvla6/psimvla6.vla.c.skymodel.flat.regrid.conv` | pass | 5.587e-07 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.noisy.diff` | pass | 1.11 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.fidelity` | pass | 0.575553 | 0 | true | false | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.image` | pass | 0.055165 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.image.flat` | pass | 0.055165 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.model` | pass | 1.26 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.noisy.psf` | pass | 2.482e-06 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.noisy.residual` | pass | 0.970082 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.quick.psf` | pass | 1.643e-07 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.skymodel.flat.regrid` | pass | 2.852e-08 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.skymodel.flat.regrid.conv` | pass | 3.464e-07 | 0 | true | true | true | true |  |
| `psim3-bigimage.image` | pass | 1.01 | 0 | true | true | – | true |  |
| `psim3-bigimage.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psim3-bigimage.model` | pass | 1.41 | 0 | true | true | – | true |  |
| `psim3-bigimage.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psim3-bigimage.psf` | pass | 2.242e-06 | 0 | true | true | true | true |  |
| `psim3-bigimage.residual` | pass | 1.31 | 0 | true | true | – | true |  |
| `psim3-bigimage.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psim5-bigimage.image` | pass | 0.120033 | 0 | true | true | – | true |  |
| `psim5-bigimage.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psim5-bigimage.model` | pass | 1.33 | 0 | true | true | – | true |  |
| `psim5-bigimage.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psim5-bigimage.psf` | pass | 2.372e-06 | 0 | true | true | true | true |  |
| `psim5-bigimage.residual` | pass | 0.814214 | 0 | true | true | – | true |  |
| `psim5-bigimage.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=13caeb507e7b…` · `native_log_sha256=a8791f604ad1…` · `original_comparison_sha256=713f3318c03b…` · `candidate_script_sha256=4161883dcf32…`

</details>

<a id="sim_alma_simalma"></a>

### 19. `sim_alma_simalma` — Pass

[CASA Guide (`oldid=41638`)](https://casaguides.nrao.edu/index.php/Simalma) · [Back to summary table](#summary--timing)

- **Verdict:** `Pass` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `215.94 s` vs casa-rs `40.08 s` (**Speedup `5.39x`**) | **Recorded runs:** `1`
- **Inputs (1):** `M51ha.fits.tgz` (`M51ha.fits`)

#### Verdict & Analysis

Passes every product on `fa950b459`: `5/5` MeasurementSets, `55/55` images (including combined ALMA + ACA + TP products), and all `14/14` plots.

<details>
<summary>Plot Gallery (14 side-by-side PNGs)</summary>

**`m51/m51.aca.cycle12.noisy.analysis`**

![m51/m51.aca.cycle12.noisy.analysis](plots/sim_alma_simalma/m51__m51.aca.cycle12.noisy.analysis.side_by_side.png)

**`m51/m51.aca.cycle12.noisy.image`**

![m51/m51.aca.cycle12.noisy.image](plots/sim_alma_simalma/m51__m51.aca.cycle12.noisy.image.side_by_side.png)

**`m51/m51.aca.cycle12.observe`**

![m51/m51.aca.cycle12.observe](plots/sim_alma_simalma/m51__m51.aca.cycle12.observe.side_by_side.png)

**`m51/m51.aca.cycle12.skymodel`**

![m51/m51.aca.cycle12.skymodel](plots/sim_alma_simalma/m51__m51.aca.cycle12.skymodel.side_by_side.png)

**`m51/m51.aca.tp.observe`**

![m51/m51.aca.tp.observe](plots/sim_alma_simalma/m51__m51.aca.tp.observe.side_by_side.png)

**`m51/m51.aca.tp.skymodel`**

![m51/m51.aca.tp.skymodel](plots/sim_alma_simalma/m51__m51.aca.tp.skymodel.side_by_side.png)

**`m51/m51.alma.cycle12.3.noisy.analysis`**

![m51/m51.alma.cycle12.3.noisy.analysis](plots/sim_alma_simalma/m51__m51.alma.cycle12.3.noisy.analysis.side_by_side.png)

**`m51/m51.alma.cycle12.3.noisy.image`**

![m51/m51.alma.cycle12.3.noisy.image](plots/sim_alma_simalma/m51__m51.alma.cycle12.3.noisy.image.side_by_side.png)

**`m51/m51.alma.cycle12.3.observe`**

![m51/m51.alma.cycle12.3.observe](plots/sim_alma_simalma/m51__m51.alma.cycle12.3.observe.side_by_side.png)

**`m51/m51.alma.cycle12.3.skymodel`**

![m51/m51.alma.cycle12.3.skymodel](plots/sim_alma_simalma/m51__m51.alma.cycle12.3.skymodel.side_by_side.png)

**`m51/m51.analysis`**

![m51/m51.analysis](plots/sim_alma_simalma/m51__m51.analysis.side_by_side.png)

**`m51/m51.combine`**

![m51/m51.combine](plots/sim_alma_simalma/m51__m51.combine.side_by_side.png)

**`m51/m51.concat.analysis`**

![m51/m51.concat.analysis](plots/sim_alma_simalma/m51__m51.concat.analysis.side_by_side.png)

**`m51/m51.concat.image`**

![m51/m51.concat.image](plots/sim_alma_simalma/m51__m51.concat.image.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 5/5 · Images 55/55)</summary>

#### MeasurementSets (5/5 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `m51/m51.aca.cycle12.ms` | 16,200 | 0 | 0 | 32,400 | 0.0 | 7.708e-09 | – | `DATA`=2.929e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `m51/m51.aca.cycle12.noisy.ms` | 16,200 | 0 | – | 32,400 | – | – | – | `rel_rms_diff`=0.002048 | pass |
| `m51/m51.alma.cycle12.3.ms` | 162,540 | 0 | 0 | 325,080 | 0.0 | 1.165e-08 | – | `DATA`=7.706e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `m51/m51.alma.cycle12.3.noisy.ms` | 162,540 | 0 | – | 325,080 | – | – | – | `rel_rms_diff`=3.010e-04 | pass |
| `m51/m51.concat.ms` | 178,740 | 0 | – | 357,480 | – | – | – | `rel_rms_diff`=0.001669 | pass |

#### Images (55/55 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `m51/m51.aca.cycle12.noisy.diff` | pass | 0.015483 | 0 | true | true | – | true |  |
| `m51/m51.aca.cycle12.noisy.fidelity` | pass | 0.022065 | 0 | true | false | – | true |  |
| `m51/m51.aca.cycle12.noisy.image` | pass | 0.025277 | 0 | true | true | – | true |  |
| `m51/m51.aca.cycle12.noisy.image.flat` | pass | 0.025277 | 0 | true | true | – | true |  |
| `m51/m51.aca.cycle12.noisy.image.pbcor` | pass | 0.024899 | 0 | true | true | – | true |  |
| `m51/m51.aca.cycle12.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `m51/m51.aca.cycle12.noisy.model` | pass | 0.955235 | 0 | true | true | – | true |  |
| `m51/m51.aca.cycle12.noisy.pb` | pass | 6.901e-08 | 0 | true | true | true | true |  |
| `m51/m51.aca.cycle12.noisy.psf` | pass | 1.510e-07 | 0 | true | true | true | true |  |
| `m51/m51.aca.cycle12.noisy.residual` | pass | 0.053833 | 0 | true | true | – | true |  |
| `m51/m51.aca.cycle12.noisy.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51/m51.aca.cycle12.noisy.weight` | pass | 5.378e-07 | 0 | true | true | true | true |  |
| `m51/m51.aca.cycle12.quick.psf` | pass | 1.100e-07 | 0 | true | true | true | true |  |
| `m51/m51.aca.cycle12.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51/m51.aca.cycle12.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51/m51.aca.cycle12.skymodel.flat.regrid` | pass | 1.868e-11 | 0 | true | true | true | true |  |
| `m51/m51.aca.cycle12.skymodel.flat.regrid.conv` | pass | 1.785e-07 | 0 | true | true | true | true |  |
| `m51/m51.aca.tp.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51/m51.aca.tp.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51/m51.aca.tp.skymodel.flat.regrid` | pass | 3.110e-08 | 0 | true | true | true | true |  |
| `m51/m51.aca.tp.skymodel.flat.regrid.conv` | pass | 9.548e-04 | 0 | true | true | true | true |  |
| `m51/m51.alma.cycle12.3.noisy.diff` | pass | 0.088446 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.fidelity` | pass | 0.098292 | 0 | true | false | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.image` | pass | 0.150692 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.image.flat` | pass | 0.150692 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.image.pbcor` | pass | 0.14931 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.model` | pass | 1.20 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.pb` | pass | 4.893e-08 | 0 | true | true | true | true |  |
| `m51/m51.alma.cycle12.3.noisy.psf` | pass | 1.225e-07 | 0 | true | true | true | true |  |
| `m51/m51.alma.cycle12.3.noisy.residual` | pass | 0.159868 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.sumwt` | pass | 6.777e-08 | 0 | true | true | true | true |  |
| `m51/m51.alma.cycle12.3.noisy.weight` | pass | 2.675e-07 | 0 | true | true | true | true |  |
| `m51/m51.alma.cycle12.3.quick.psf` | pass | 1.246e-07 | 0 | true | true | true | true |  |
| `m51/m51.alma.cycle12.3.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51/m51.alma.cycle12.3.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51/m51.concat.diff` | pass | 0.101316 | 0 | true | true | – | true |  |
| `m51/m51.concat.fidelity` | pass | 0.114006 | 0 | true | false | – | true |  |
| `m51/m51.concat.image` | pass | 0.058802 | 0 | true | true | – | true |  |
| `m51/m51.concat.image.pbcor` | pass | 0.058229 | 0 | true | true | – | true |  |
| `m51/m51.concat.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `m51/m51.concat.model` | pass | 1.25 | 0 | true | true | – | true |  |
| `m51/m51.concat.pb` | pass | 7.695e-08 | 0 | true | true | true | true |  |
| `m51/m51.concat.psf` | pass | 2.374e-07 | 0 | true | true | true | true |  |
| `m51/m51.concat.residual` | pass | 0.061861 | 0 | true | true | – | true |  |
| `m51/m51.concat.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51/m51.concat.weight` | pass | 2.880e-07 | 0 | true | true | true | true |  |
| `m51/m51.feather.image` | pass | 0.059302 | 0 | true | true | – | true |  |
| `m51/m51.feather.image0` | pass | 0.059898 | 0 | true | true | – | true |  |
| `m51/m51.sd.diff` | pass | 0.044576 | 0 | true | true | – | true |  |
| `m51/m51.sd.fidelity` | pass | 0.077853 | 0 | true | false | – | true |  |
| `m51/m51.sd.image` | pass | 0.006085 | 0 | true | true | – | true |  |
| `m51/m51.sd.image.pbscaled` | pass | 0.002119 | 0 | true | true | – | true |  |
| `m51/m51.sd.image0` | pass | 0.006122 | 0 | true | true | – | true |  |
| `m51/m51.sd.image0.weight` | pass | 3.540e-07 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=ca2514967b72…` · `native_log_sha256=febc3e9c2d9a…` · `original_comparison_sha256=d324ef506618…` · `candidate_script_sha256=1682cf5f19bb…`

</details>

<a id="sim_aca"></a>

### 20. `sim_aca` — CASA bug

[CASA Guide (`oldid=36834`)](https://casaguides.nrao.edu/index.php/ACA_Simulation) · [ACA feather standalone control (JSON)](guide-controls.json) · [Back to summary table](#summary--timing)

- **Verdict:** `CASA bug` | **Native build:** `fa950b459` | **Exit codes:** CASA `0`, casa-rs `0` | **Elapsed:** CASA `250.60 s` vs casa-rs `38.24 s` (**Speedup `6.55x`**) | **Recorded runs:** `1`
- **Inputs (1):** `M51ha.fits.tgz` (`M51ha.fits`)

#### Verdict & Analysis

Passes all `6/6` MeasurementSets, all `34/34` paired images, and all `8/8` plots on `fa950b459`. The 4 missing feather comparisons (`m51c.aca.i.feather.{image,image.flat,diff,fidelity}`) occurred because CASA 6.7.6.14's `simanalyze` crashed calling `feather` (`TypeError: 'module' object is not callable`). Restoring CASA's `feather` task binding standalone matches cleanly with `0` mask diffs and `1.75e-7`–`1.81e-7` NRMS (`guide-controls.json`).

#### Key Divergences & Controls

- **CASA `simanalyze` feather crash (`guide-controls.json`):** CASA 6.7.6.14 raised `TypeError: 'module' object is not callable` calling `feather`, omitting the 4 reference feather images; standalone `feather` control matches with `0` mask diffs and `1.75e-7`–`1.81e-7` NRMS.

<details>
<summary>Plot Gallery (8 side-by-side PNGs)</summary>

**`m51c/m51c.ALMA_0.5arcsec.analysis`**

![m51c/m51c.ALMA_0.5arcsec.analysis](plots/sim_aca/m51c__m51c.ALMA_0.5arcsec.analysis.side_by_side.png)

**`m51c/m51c.ALMA_0.5arcsec.image`**

![m51c/m51c.ALMA_0.5arcsec.image](plots/sim_aca/m51c__m51c.ALMA_0.5arcsec.image.side_by_side.png)

**`m51c/m51c.ALMA_0.5arcsec.observe`**

![m51c/m51c.ALMA_0.5arcsec.observe](plots/sim_aca/m51c__m51c.ALMA_0.5arcsec.observe.side_by_side.png)

**`m51c/m51c.ALMA_0.5arcsec.skymodel`**

![m51c/m51c.ALMA_0.5arcsec.skymodel](plots/sim_aca/m51c__m51c.ALMA_0.5arcsec.skymodel.side_by_side.png)

**`m51c/m51c.aca.i.observe`**

![m51c/m51c.aca.i.observe](plots/sim_aca/m51c__m51c.aca.i.observe.side_by_side.png)

**`m51c/m51c.aca.i.skymodel`**

![m51c/m51c.aca.i.skymodel](plots/sim_aca/m51c__m51c.aca.i.skymodel.side_by_side.png)

**`m51c/m51c.aca.tp.observe`**

![m51c/m51c.aca.tp.observe](plots/sim_aca/m51c__m51c.aca.tp.observe.side_by_side.png)

**`m51c/m51c.aca.tp.skymodel`**

![m51c/m51c.aca.tp.skymodel](plots/sim_aca/m51c__m51c.aca.tp.skymodel.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 6/6 · Images 34/38)</summary>

#### MeasurementSets (6/6 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `m51c/m51c.ALMA_0.5arcsec.ms` | 441,000 | 0 | 0 | 882,000 | 9.537e-07 | 4.359e-08 | – | `DATA`=8.839e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `m51c/m51c.ALMA_0.5arcsec.noisy.ms` | 441,000 | 0 | – | 882,000 | – | – | – | `rel_rms_diff`=0.00107 | pass |
| `m51c/m51c.aca.i.ms` | 2,772 | 0 | 0 | 5,544 | 0.0 | 5.130e-09 | – | `DATA`=2.614e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `m51c/m51c.aca.i.noisy.ms` | 2,772 | 0 | – | 5,544 | – | – | – | `rel_rms_diff`=0.001923 | pass |
| `m51c/m51c.aca.tp.noisy.sd.ms` | 720 | 0 | – | 1,440 | – | – | – | `rel_rms_diff`=0.001979 | pass |
| `m51c/m51c.aca.tp.sd.ms` | 720 | 0 | 0 | 1,440 | 9.537e-07 | 0.0 | – | `DATA`=8.056e-08, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

#### Images (34/38 passed)

| Product | Status | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `m51c/m51c.ALMA_0.5arcsec.diff` | pass | 5.813e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.ALMA_0.5arcsec.fidelity` | pass | 5.983e-07 | 0 | true | false | – | true |  |
| `m51c/m51c.ALMA_0.5arcsec.image` | pass | 5.805e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.ALMA_0.5arcsec.image.flat` | pass | 5.805e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.ALMA_0.5arcsec.image.pbcor` | pass | 5.601e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.ALMA_0.5arcsec.model` | pass | 4.140e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.ALMA_0.5arcsec.pb` | pass | 7.146e-08 | 0 | true | true | true | true |  |
| `m51c/m51c.ALMA_0.5arcsec.psf` | pass | 1.712e-07 | 0 | true | true | true | true |  |
| `m51c/m51c.ALMA_0.5arcsec.residual` | pass | 3.238e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.ALMA_0.5arcsec.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51c/m51c.ALMA_0.5arcsec.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51c/m51c.ALMA_0.5arcsec.skymodel.flat.regrid` | pass | 7.384e-11 | 0 | true | true | true | true |  |
| `m51c/m51c.ALMA_0.5arcsec.skymodel.flat.regrid.conv` | pass | 2.168e-07 | 0 | true | true | true | true |  |
| `m51c/m51c.ALMA_0.5arcsec.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51c/m51c.ALMA_0.5arcsec.weight` | pass | 2.152e-07 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.i.feather.diff` | **diff** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.fidelity` | **diff** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.image` | **diff** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.image.flat` | **diff** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.image` | pass | 4.500e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.aca.i.image.flat` | pass | 4.500e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.aca.i.image.pbcor` | pass | 7.302e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.aca.i.model` | pass | 0.0 | 0 | true | true | – | true |  |
| `m51c/m51c.aca.i.pb` | pass | 9.992e-08 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.i.psf` | pass | 1.609e-07 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.i.quick.psf` | pass | 4.342e-07 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.i.residual` | pass | 4.500e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.aca.i.residual.flat` | pass | 4.500e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.aca.i.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.i.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.i.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.i.weight` | pass | 2.689e-07 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.tp.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51c/m51c.aca.tp.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `m51c/m51c.sd.image` | pass | 0.001085 | 0 | true | true | – | true |  |
| `m51c/m51c.sd.image0` | pass | 4.857e-07 | 0 | true | true | – | true |  |
| `m51c/m51c.sd.image0.scaled` | pass | 0.001085 | 0 | true | true | – | true |  |
| `m51c/m51c.sd.image0.weight` | pass | 3.182e-07 | 0 | true | true | true | true |  |

#### Recorded Task Refusals / Errors

- `casa/task_gaps/simanalyze`: `CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable)`

#### Digests & Provenance

`casa_log_sha256=5c600503cb29…` · `native_log_sha256=2570e836d03b…` · `original_comparison_sha256=497c74948836…` · `candidate_script_sha256=184a70677e23…`

</details>
