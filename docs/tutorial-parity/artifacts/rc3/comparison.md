# 1.0 RC3 Tutorial Parity Comparison: CASA 6.7.6.14 vs casa-rs

[RC3 Qualification Record](README.md) · [Guides Table](guides.md) · [Measurements JSON](guides.json) · [MG0414 Beams & Cube Control](mg0414-beams.json) · [ACA Feather Control](guide-controls.json) · [Historical #2805 Audit](historical-products.md) · [Parity Overview](../../rc3.md)

## Overview

This report compares **all 20 executable 1.0 CASA Guides** executed in parallel against `CASA 6.7.6.14` on `macOS 27.2.1 arm64` (`source_guide_import`: `9af607421`, `candidate_inventory_at`: `700500667`, `registry_sha256`: `600032ce7f65`). It also includes the follow-up **unmodified MG0414 final cube** run executed on the revised `release/1.0` candidate `a523333b1` (`casa_rs_python-1.0.0rc3-cp312-cp312-macosx_11_0_arm64.whl`).

> **Timing note:** Elapsed seconds were measured on a shared Apple silicon host (`macOS 27.2.1 arm64`), including setup, download/unpack or table staging, and competing storage/network I/O — these are recorded execution durations, not controlled microbenchmarks.

- **Guide outcomes:** `8` pass, `11` raw failures, `1` unsupported (`alma_m100_band3_singledish` catches unsupported ASDM `importasdm` options `asis`/`bdfflags`, `#644`).
- **Product checks across latest guide runs:** `54/62` MeasurementSets (plus `sim_alma_ppdisk` singular `measurement_set` check), `42/54` CalTables, `466/616` image products, `219/225` guide plots.
- **Visual comparisons embedded below:** **220 side-by-side PNGs** (`219` guide plots from `guides.json` plus `1` revised `a523333b1` MG0414 final cube cutout/spectrum figure), organized in collapsible per-guide galleries below; the `6` guide plots marked `native_exists: false` are listed explicitly in their sections.
- **Paired elapsed totals (19 guides with both CASA & Native timings):** CASA `72,785.19 s` vs Native `56,389.63 s` (`0.77x` of CASA elapsed total; Native total including `alma_m100_band3_singledish` early exit = `56,391.19 s`).

## Summary & Timing

| # | Tutorial | Native Build | CASA (s) | Native (s) | Ratio (Native/CASA) | MS | CalTables | Images | Plots | Raw Verdict |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | [`alma_first_look_image_analysis`](#alma_first_look_image_analysis) | `fa950b459` | 8.91 | 0.32 | 0.04x | – | – | 2/2 | – | `pass` |
| 2 | [`alma_first_look_imaging`](#alma_first_look_imaging) | `fa950b459` | 50.39 | 25.20 | 0.50x | 1/1 | – | 19/19 | 2/2 | `pass` |
| 3 | [`alma_first_look_selfcal`](#alma_first_look_selfcal) | `fa950b459` | 490.97 | 771.41 | 1.57x | 4/4 | 4/4 | 30/30 | 4/4 | `pass` |
| 4 | [`alma_automasking_twhya`](#alma_automasking_twhya) | `fa950b459` | 527.70 | 22.94 | 0.04x | – | – | 62/62 | – | `pass` |
| 5 | [`alma_sunspot_band6_feathering`](#alma_sunspot_band6_feathering) | `development` | 1,907.06 | 390.76 | 0.20x | 1/1 | – | 9/20 | 1/1 | `failed` |
| 6 | [`alma_m100_data_weights`](#alma_m100_data_weights) | `62c43514d` | 5,620.51 | 2,613.57 | 0.47x | 7/7 | – | – | 25/25 | `pass` |
| 7 | [`alma_m100_band3_combine`](#alma_m100_band3_combine) | `development` | 1,045.16 | 1,320.38 | 1.26x | 2/2 | – | 5/33 | – | `failed` |
| 8 | [`alma_m100_band3_singledish`](#alma_m100_band3_singledish) | `fa950b459` | – | 1.56 | – | – | – | – | – | `unsupported` |
| 9 | [`vla_3c391_continuum_mosaic`](#vla_3c391_continuum_mosaic) | `development` | 1,043.56 | 816.00 | 0.78x | 2/2 | – | 3/6 | – | `failed` |
| 10 | [`vla_self_calibration`](#vla_self_calibration) | `development` | 2,151.67 | 1,098.38 | 0.51x | 2/2 | 8/8 | 34/38 | 23/24 | `failed` |
| 11 | [`vla_3c75_polarization`](#vla_3c75_polarization) | `fa950b459` | 21,029.61 | 14,081.83 | 0.67x | 1/2 | 7/7 | 34/66 | 29/31 | `failed` |
| 12 | [`vla_w49a_data_combination`](#vla_w49a_data_combination) | `development` | 558.56 | 416.15 | 0.75x | 5/5 | – | 20/30 | 13/13 | `failed` |
| 13 | [`vla_g55_flagging`](#vla_g55_flagging) | `development` | 1,115.26 | 1,470.65 | 1.32x | 1/2 | 2/2 | – | 9/11 | `failed` |
| 14 | [`vla_g192_bandpass_slope`](#vla_g192_bandpass_slope) | `development` | 625.24 | 623.70 | 1.00x | 1/1 | 9/9 | – | 22/22 | `pass` |
| 15 | [`vla_3c129_pband_continuum`](#vla_3c129_pband_continuum) | `fa950b459` | 30,305.57 | 27,976.40 | 0.92x | 1/3 | 2/12 | 5/32 | 22/23 | `failed` |
| 16 | [`vla_mg0414_pband_line`](#vla_mg0414_pband_line) | `700500667` | 5,211.41 | 4,424.75 | 0.85x | 1/5 | 10/12 | 9/36† | 14/14+1† | `failed` |
| 17 | [`sim_alma_ppdisk`](#sim_alma_ppdisk) | `fa950b459` | 14.88 | 10.66 | 0.72x | 1 checked* | – | 11/15 | 4/4 | `failed` |
| 18 | [`sim_vla_ppdisk`](#sim_vla_ppdisk) | `fa950b459` | 612.20 | 248.22 | 0.41x | 14/14 | – | 134/134 | 29/29 | `pass` |
| 19 | [`sim_alma_simalma`](#sim_alma_simalma) | `fa950b459` | 215.94 | 40.08 | 0.19x | 5/5 | – | 55/55 | 14/14 | `pass` |
| 20 | [`sim_aca`](#sim_aca) | `fa950b459` | 250.60 | 38.24 | 0.15x | 6/6 | – | 34/38 | 8/8 | `failed` |
| | **Total (19 paired runs)** | | **72,785.19** | **56,389.63** | **0.77x** | **54/62**\* | **42/54** | **466/616**† | **219/225** +1† | **8/20 pass** |

- `1 checked*` (`sim_alma_ppdisk`): `guides.json` records a singular `measurement_set` dictionary without a boolean `passed` field (`data_nrms = 2.31e-07`, `uvw_max = 3.22e-07` m, exact flags/weights/sigma); it is excluded from the `54/62` MS pass total above.
- `†` (`vla_mg0414_pband_line`): Table row reflects the `700500667` full-guide rehearsal (`9/36` images before cube resource preflight). On the revised candidate `a523333b1`, the unmodified final line cube ran to completion (`+1` figure in gallery), passing `8/8` products on common native MS and `5/8` products (including `.image` NRMS `4.03e-04`) on separate guide inputs.

## alma_first_look_image_analysis

[CASA Guide (`oldid=41803`)](https://casaguides.nrao.edu/index.php/First_Look_at_Image_Analysis) · [Back to summary table](#summary--timing)

- **Raw verdict:** `pass` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `8.91 s` vs Native `0.32 s` (ratio `0.04x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (2):** `twhya_cont.image`, `twhya_n2hp.image`

### FITS Exports (2/2 passed)

| FITS File | Shape | Mask Diffs | Unit Equal | NRMS | Passed |
| --- | --- | ---: | --- | ---: | --- |
| `twhya_cont.fits` | `[250, 250, 1, 1]` | 0 | `True` | 0.0 | pass |
| `twhya_n2hp.fits` | `[250, 250, 15, 1]` | 0 | `True` | 0.0 | pass |

### Header Checks (`imhead`, 2/2 passed)

| Product | Passed | Details |
| --- | --- | --- |
| `imhead_cont` | pass | `shape_ok`=`True`, `unit_ok`=`True` |
| `imhead_n2hp` | pass | `shape_ok`=`True`, `unit_ok`=`True` |

### Statistics / Summary Checks (`imstat` / flag summary, 5/5 passed)

| Check | Passed | Diffs |
| --- | --- | --- |
| `imstat_cont` | pass | none |
| `imstat_cont_box` | pass | none |
| `imstat_n2hp_cube` | pass | none |
| `imstat_n2hp_chan12` | pass | none |
| `imstat_mom0` | pass | none |

### Images (2/2 passed)

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `twhya_n2hp.mom0` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `twhya_n2hp.mom1` | pass | 0.0 | 0 | true | – | – | true | beam pass |

## alma_first_look_imaging

[CASA Guide (`oldid=42657`)](https://casaguides.nrao.edu/index.php/First_Look_at_Imaging) · [Back to summary table](#summary--timing)

- **Raw verdict:** `pass` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `50.39 s` vs Native `25.20 s` (ratio `0.50x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/FirstLook_TWHya_Band7_6.6.6/twhya_calibrated.ms.tar', 'filename': 'twhya_calibrated.ms.tar', 'sha256': 'f0cfeee5b9dec09ac9ed4d3e4e048d5eb28023c11cbc8295c09ddefe6b8a97b2', 'extract': True, 'requires': ['twhya_calibrated.ms']}`

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `5`, `17`, `68335` | `5`, `17`, `68335` |
| `smoothed_listobs` | `1`, `6`, `44772` | `1`, `6`, `44772` |

### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `twhya_smoothed.ms` | 44,772 | 0 | 0 | 4,298,112 | – | – | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

### Images (19/19 passed)

<details>
<summary>All 19 image comparisons (19/19 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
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

</details>

### Plot Comparisons (2/2 guide checks passed)

<details>
<summary>Side-by-side plot gallery (2 images)</summary>

**`twhya_amp_uvdist_ceres.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_first_look_imaging/twhya_amp_uvdist_ceres.side_by_side.png" width="100%" alt="twhya_amp_uvdist_ceres.png side-by-side comparison">

**`twhya_uv_coverage.png`** — CASA `567x567` px · Native `751x567` px · Combined `1367x663` px

<img src="plots/alma_first_look_imaging/twhya_uv_coverage.side_by_side.png" width="100%" alt="twhya_uv_coverage.png side-by-side comparison">

</details>

## alma_first_look_selfcal

[CASA Guide (`oldid=41720`)](https://casaguides.nrao.edu/index.php/First_Look_at_Self_Calibration) · [Back to summary table](#summary--timing)

- **Raw verdict:** `pass` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `490.97 s` vs Native `771.41 s` (ratio `1.57x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/FirstLook_TWHya_Band7_6.6.6/twhya_calibrated.ms.tar', 'filename': 'twhya_calibrated.ms.tar', 'sha256': 'f0cfeee5b9dec09ac9ed4d3e4e048d5eb28023c11cbc8295c09ddefe6b8a97b2', 'extract': True, 'requires': ['twhya_calibrated.ms']}`

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `5`, `17`, `68335` | `5`, `17`, `68335` |

### MeasurementSets (4/4 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `twhya_selfcal_1.ms` | 68,335 | 0 | 0 | 43,296,888 | – | – | – | `DATA`=1.201e-05, `WEIGHT`=2.552e-07, `SIGMA`=8.004e-08 | pass |
| `twhya_selfcal_2.ms` | 68,335 | 0 | 0 | 39,117,048 | – | – | – | `DATA`=6.449e-06, `WEIGHT`=2.919e-07, `SIGMA`=1.084e-07 | pass |
| `twhya_selfcal_3.ms` | 68,335 | 0 | 0 | 38,545,272 | – | – | – | `DATA`=5.092e-06, `WEIGHT`=1.527e-06, `SIGMA`=1.314e-07 | pass |
| `twhya_selfcal.ms` | 68,335 | 0 | 0 | 38,545,272 | – | – | – | `DATA`=4.553e-06, `WEIGHT`=1.527e-06, `SIGMA`=6.811e-07 | pass |

### CalTables (4/4 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `phase_1.cal` | 156 | 0 | 226 | 1.401e-05 | 1.396e-05 | pass |
| `phase_2.cal` | 416 | 0 | 540 | 7.785e-06 | 4.486e-06 | pass |
| `phase_3.cal` | 1,690 | 0 | 983 | 1.969e-06 | 6.602e-07 | pass |
| `amp.cal` | 156 | 0 | 222 | 2.590e-06 | 1.525e-06 | pass |

### Images (30/30 passed)

<details>
<summary>All 30 image comparisons (30/30 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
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

</details>

### Plot Comparisons (4/4 guide checks passed)

<details>
<summary>Side-by-side plot gallery (4 images)</summary>

**`twhya_selfcal_1_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/alma_first_look_selfcal/twhya_selfcal_1_phase_scan_AntennaDA41%40A003%2CDA42%40A050%2CDA44%40A068%2CDA45%40A070%2CDA46%40A067%2CDA48%40A046%2CDA49%40A029%2CDA50%40A045%2CDV01%40A001.side_by_side.png" width="100%" alt="twhya_selfcal_1_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001.png side-by-side comparison">

**`twhya_selfcal_2_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/alma_first_look_selfcal/twhya_selfcal_2_phase_scan_AntennaDA41%40A003%2CDA42%40A050%2CDA44%40A068%2CDA45%40A070%2CDA46%40A067%2CDA48%40A046%2CDA49%40A029%2CDA50%40A045%2CDV01%40A001.side_by_side.png" width="100%" alt="twhya_selfcal_2_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001.png side-by-side comparison">

**`twhya_selfcal_3_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/alma_first_look_selfcal/twhya_selfcal_3_phase_scan_AntennaDA41%40A003%2CDA42%40A050%2CDA44%40A068%2CDA45%40A070%2CDA46%40A067%2CDA48%40A046%2CDA49%40A029%2CDA50%40A045%2CDV01%40A001.side_by_side.png" width="100%" alt="twhya_selfcal_3_phase_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001.png side-by-side comparison">

**`twhya_selfcal_amp_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/alma_first_look_selfcal/twhya_selfcal_amp_scan_AntennaDA41%40A003%2CDA42%40A050%2CDA44%40A068%2CDA45%40A070%2CDA46%40A067%2CDA48%40A046%2CDA49%40A029%2CDA50%40A045%2CDV01%40A001.side_by_side.png" width="100%" alt="twhya_selfcal_amp_scan_AntennaDA41@A003,DA42@A050,DA44@A068,DA45@A070,DA46@A067,DA48@A046,DA49@A029,DA50@A045,DV01@A001.png side-by-side comparison">

</details>

## alma_automasking_twhya

[CASA Guide (`oldid=37429`)](https://casaguides.nrao.edu/index.php?title=Automasking_Guide_CASA_6.5.4) · [TW Hya product validity note](../../twhya-product-validity.md) · [TW Hya product validity figure](../../twhya/product-validity.png) · [Back to summary table](#summary--timing)

- **Raw verdict:** `pass` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `527.70 s` vs Native `22.94 s` (ratio `0.04x`) | **Recorded runs in `guides.json`:** `2`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/ALMA_firstlooks/twhya_selfcal.ms.contsub.tar', 'filename': 'twhya_selfcal.ms.contsub.tar', 'sha256': 'e9574e6c86e7c9348cf15ff9037ed642e0256933ab79428802b0f8fc67bb8e1d', 'extract': True, 'requires': ['twhya_selfcal.ms.contsub']}`
- **Special check:** `manual_automask_restarted = true` (APFS restart control verified).
- **Run note:** APFS restart control on the rehearsal package.

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `1`, `6`, `44772` | `1`, `6`, `44772` |

### Images (62/62 passed)

<details>
<summary>All 62 image comparisons (62/62 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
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

</details>

## alma_sunspot_band6_feathering

[CASA Guide (`oldid=41508`)](https://casaguides.nrao.edu/index.php/Sunspot_Band6_Feathering) · [Sunspot Band 6 parity note](../../sunspot-band6.md) · [Sunspot Band 6 images note](../../sunspot-band6-images.md) · [Sunspot paired image figure](../../sunspot-band6/paired-images.png) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `development` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `1,907.06 s` vs Native `390.76 s` (ratio `0.20x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/Sunspot_Band6_6.6.6/Sunspot_Band6_CalibratedData.tgz', 'filename': 'Sunspot_Band6_CalibratedData.tgz', 'sha256': '7f472ec825a9e851d6c6070a89f9df7ed0362915c421200c27fe01d35d2c6080', 'extract': True, 'requires': ['Sunspot_Band6_CalibratedData/uid___A002_Xae00c5_X2a8d.ms.split.cal', 'Sunspot_Band6_CalibratedData/uid___A002_Xae00c5_X2e6b.ms.split.cal']}`

### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `uid___A002_Xae00c5_X2a8d.ms.split.cal` | 1,535,616 | 0 | 0 | 135,405,106 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

### FITS Exports (0/1 passed)

| FITS File | Shape | Mask Diffs | Unit Equal | NRMS | Passed |
| --- | --- | ---: | --- | ---: | --- |
| `AR12470_B6AllSpw_I_Feather_K.fits` | `[301, 301, 1, 1]` | 0 | `True` | 0.027138 | **FAIL** |

### Statistics / Summary Checks (`imstat` / flag summary, 1/5 passed)

| Check | Passed | Diffs |
| --- | --- | --- |
| `AR12470_B6AllSpw_I.image` | **FAIL** | mean.4.695582840466667 != 4.841802348638584; max.343.67181396484375 != 426.3199157714844; min.-369.95648193359375 != -405.6594543457031; rms.83.54117337382446 != 85.22701686923436 |
| `AR12470_B6AllSpw_I_Feather.image` | **FAIL** | max.1447.005859375 != 1441.65185546875; min.792.259521484375 != 744.7907104492188 |
| `AR12470_B6AllSpw_I_Feather_K.pbcor` | **FAIL** | max.8690.283203125 != 8822.3427734375; min.4410.6904296875 != 4167.9716796875 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.im` | **FAIL** | mean.147195.3184788763 != 146995.22387713206; max.264784.59375 != 264424.65625; min.3012.756103515625 != 3008.660400390625; rms.178634.70977614517 != 178391.88495382166 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.rescl` | pass | none |

### Images (9/20 passed)

**Failing / non-matching image products (11/20):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `AR12470_B6AllSpw_I.image` | **FAIL** | 0.353413 | 0 | true | true | true | true | nrms=0.353413 |
| `AR12470_B6AllSpw_I.image.subim` | **FAIL** | 0.371507 | 0 | true | true | true | true | nrms=0.371507 |
| `AR12470_B6AllSpw_I.model` | **FAIL** | 1.074657 | 0 | true | true | true | true | nrms=1.074657 |
| `AR12470_B6AllSpw_I.residual` | **FAIL** | 1.048270 | 0 | true | true | true | true | nrms=1.048270 |
| `AR12470_B6AllSpw_I_Feather.image` | **FAIL** | 0.027738 | 0 | true | true | true | true | nrms=0.027738 |
| `AR12470_B6AllSpw_I_Feather.pbcor` | **FAIL** | 0.027138 | 0 | true | true | true | true | nrms=0.027138 |
| `AR12470_B6AllSpw_I_Feather_K.pbcor` | **FAIL** | 0.027138 | 0 | true | true | true | true | nrms=0.027138 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.im` | **FAIL** | 0.001363 | 0 | true | true | true | true | nrms=0.001363 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid` | **FAIL** | 0.001361 | 0 | true | true | true | true | nrms=0.001361 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid.subim` | **FAIL** | 0.001361 | 0 | true | true | true | true | nrms=0.001361 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid.subim.depb` | **FAIL** | 0.001361 | 0 | true | true | true | true | nrms=0.001361 |

<details>
<summary>All 20 image comparisons (9/20 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `AR12470_B6AllSpw_I.image` | **FAIL** | 0.353413 | 0 | true | true | true | true | nrms=0.353413 |
| `AR12470_B6AllSpw_I.image.subim` | **FAIL** | 0.371507 | 0 | true | true | true | true | nrms=0.371507 |
| `AR12470_B6AllSpw_I.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.model` | **FAIL** | 1.074657 | 0 | true | true | true | true | nrms=1.074657 |
| `AR12470_B6AllSpw_I.pb` | pass | 8.533e-08 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.pb.subim` | pass | 8.336e-08 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.psf` | pass | 1.521e-05 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.residual` | **FAIL** | 1.048270 | 0 | true | true | true | true | nrms=1.048270 |
| `AR12470_B6AllSpw_I.sumwt` | pass | 1.159e-07 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I.weight` | pass | 1.526e-07 | 0 | true | true | true | true |  |
| `AR12470_B6AllSpw_I_Feather.image` | **FAIL** | 0.027738 | 0 | true | true | true | true | nrms=0.027738 |
| `AR12470_B6AllSpw_I_Feather.pbcor` | **FAIL** | 0.027138 | 0 | true | true | true | true | nrms=0.027138 |
| `AR12470_B6AllSpw_I_Feather_K.pbcor` | **FAIL** | 0.027138 | 0 | true | true | true | true | nrms=0.027138 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.image` | pass | 6.624e-05 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.im` | **FAIL** | 0.001363 | 0 | true | true | true | true | nrms=0.001363 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid` | **FAIL** | 0.001361 | 0 | true | true | true | true | nrms=0.001361 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid.subim` | **FAIL** | 0.001361 | 0 | true | true | true | true | nrms=0.001361 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid.subim.depb` | **FAIL** | 0.001361 | 0 | true | true | true | true | nrms=0.001361 |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.rescl` | pass | 6.624e-05 | 0 | true | true | true | true |  |
| `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.weight` | pass | 1.205e-04 | 0 | true | true | true | true |  |

</details>

### Plot Comparisons (1/1 guide checks passed)

<details>
<summary>Side-by-side plot gallery (1 image)</summary>

**`field_vs_time.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_sunspot_band6_feathering/field_vs_time.side_by_side.png" width="100%" alt="field_vs_time.png side-by-side comparison">

</details>

## alma_m100_data_weights

[CASA Guide (`oldid=42056`)](https://casaguides.nrao.edu/index.php/DataWeightsAndCombination) · [M100 data weights writeup](../../m100-data-weights.md) · [M100 spectrum re-rendering controls (JSON)](m100-controls.json) · [M100 post-statwt weights figure](../m100-post-statwt-weights.png) · [Back to summary table](#summary--timing)

- **Raw verdict:** `pass` | **Native build:** `62c43514d9a71b469459b4fcdbc0d35f35429eda` (macOS development wheel, git tree) | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `5,620.51 s` vs Native `2,613.57 s` (ratio `0.47x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (2):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/M100_Band3_Combine_6.6.6/M100_Band3_12m_CalibratedData.tgz', 'filename': 'M100_Band3_12m_CalibratedData.tgz', 'sha256': 'cc44820a6f1b6262b909aade2f9c13eafa4956e7de34949e8e0599a2adac35d1', 'extract': True, 'copy': False, 'requires': ['M100_Band3_12m_CalibratedData/M100_Band3_12m_CalibratedData.ms']}`, `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/M100_Band3_Combine_6.6.6/M100_Band3_7m_CalibratedData.tgz', 'filename': 'M100_Band3_7m_CalibratedData.tgz', 'sha256': 'c1f2ff5971eaa6697e56b86ed7ca0e0f4ef9fe784855a9f617440b26e047dece', 'extract': True, 'copy': False, 'requires': ['M100_Band3_7m_CalibratedData/M100_Band3_7m_CalibratedData.ms']}`
- **Run note:** Full native guide with file-backed spectra. Uses the unchanged CASA reference. Physical order differs in the three combined tables. The final axis limits were checked in a separate two-plot repeat.

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `M100_Band3_12m_CalibratedData.ms` | `47`, `10`, `273441` | `47`, `10`, `273441` |
| `M100_Band3_7m_CalibratedData.ms` | `23`, `36`, `177120` | `23`, `36`, `177120` |
| `M100_Intcombo_0.193.ms` | `70`, `46`, `450561` | `70`, `46`, `450561` |
| `M100_Band3_statwt.ms` | `70`, `46`, `450561` | `70`, `46`, `450561` |

### Overlay Coordinate Comparison (`overlay_points`)

| Overlay File | Rows (CASA / Native / Expected) | `x_equal` | Max `|Δy|` | `y` NRMS | Passed |
| --- | --- | --- | ---: | ---: | --- |
| `weights_12m.txt` | 414,120 / 414,120 / 414,120 | `True` | 0.0 | 0.0 | `True` |
| `weights_7m.txt` | 77,554 / 77,554 / 77,554 | `True` | 0.0 | 0.0 | `True` |

### MeasurementSets (7/7 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `M100_12m_CO.ms` | 69,020 | 0 | 0 | 506,882,880 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_7m_CO.ms` | 24,975 | 0 | 0 | 191,008,800 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_combine_CO.ms` | 93,995 | 0 | 0 | 697,891,680 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Band3_12m_CalibratedData.ms` | 273,441 | 0 | 0 | 1,965,799,626 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Band3_7m_CalibratedData.ms` | 177,120 | 0 | 0 | 635,441,084 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Intcombo_0.193.ms` | 450,561 | 0 | 0 | 2,601,240,710 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=3.745e-08 | pass |
| `M100_Band3_statwt.ms` | 450,561 | 0 | 0 | 2,601,240,710 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

### Plot Comparisons (25/25 guide checks passed)

<details>
<summary>Side-by-side plot gallery (25 images)</summary>

**`12m_7m_WT.png`** — CASA `751x567` px · Native `800x600` px · Combined `1644x696` px

<img src="plots/alma_m100_data_weights/12m_7m_WT.side_by_side.png" width="100%" alt="12m_7m_WT.png side-by-side comparison">

**`12m_7m_WT_layer0.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_7m_WT_layer0.side_by_side.png" width="100%" alt="12m_7m_WT_layer0.png side-by-side comparison">

**`12m_CO_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_CO_WT.side_by_side.png" width="100%" alt="12m_CO_WT.png side-by-side comparison">

**`12m_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_WT.side_by_side.png" width="100%" alt="12m_WT.png side-by-side comparison">

**`12m_amp_ch.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_amp_ch.side_by_side.png" width="100%" alt="12m_amp_ch.png side-by-side comparison">

**`12m_amp_ch_Spw0.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_amp_ch_Spw0.side_by_side.png" width="100%" alt="12m_amp_ch_Spw0.png side-by-side comparison">

**`12m_amp_ch_Spw1_2.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_amp_ch_Spw1_2.side_by_side.png" width="100%" alt="12m_amp_ch_Spw1_2.png side-by-side comparison">

**`12m_amp_ch_Spw2_3.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_amp_ch_Spw2_3.side_by_side.png" width="100%" alt="12m_amp_ch_Spw2_3.png side-by-side comparison">

**`12m_amp_ch_Spw3_4.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_amp_ch_Spw3_4.side_by_side.png" width="100%" alt="12m_amp_ch_Spw3_4.png side-by-side comparison">

**`12m_calwtF_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/12m_calwtF_WT.side_by_side.png" width="100%" alt="12m_calwtF_WT.png side-by-side comparison">

**`7m_CO_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_CO_WT.side_by_side.png" width="100%" alt="7m_CO_WT.png side-by-side comparison">

**`7m_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_WT.side_by_side.png" width="100%" alt="7m_WT.png side-by-side comparison">

**`7m_amp_ch.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_amp_ch.side_by_side.png" width="100%" alt="7m_amp_ch.png side-by-side comparison">

**`7m_amp_ch_Spw0.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_amp_ch_Spw0.side_by_side.png" width="100%" alt="7m_amp_ch_Spw0.png side-by-side comparison">

**`7m_amp_ch_Spw1_2.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_amp_ch_Spw1_2.side_by_side.png" width="100%" alt="7m_amp_ch_Spw1_2.png side-by-side comparison">

**`7m_amp_ch_Spw2_3.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_amp_ch_Spw2_3.side_by_side.png" width="100%" alt="7m_amp_ch_Spw2_3.png side-by-side comparison">

**`7m_amp_ch_Spw3_4.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_amp_ch_Spw3_4.side_by_side.png" width="100%" alt="7m_amp_ch_Spw3_4.png side-by-side comparison">

**`7m_amp_ch_Spw4_5.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_amp_ch_Spw4_5.side_by_side.png" width="100%" alt="7m_amp_ch_Spw4_5.png side-by-side comparison">

**`7m_amp_ch_Spw5_6.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_amp_ch_Spw5_6.side_by_side.png" width="100%" alt="7m_amp_ch_Spw5_6.png side-by-side comparison">

**`7m_calwtF_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/7m_calwtF_WT.side_by_side.png" width="100%" alt="7m_calwtF_WT.png side-by-side comparison">

**`Intcombo_0.193_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/Intcombo_0.193_WT.side_by_side.png" width="100%" alt="Intcombo_0.193_WT.png side-by-side comparison">

**`M100_combine_uvdist.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/M100_combine_uvdist.side_by_side.png" width="100%" alt="M100_combine_uvdist.png side-by-side comparison">

**`M100_combine_vel.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/M100_combine_vel.side_by_side.png" width="100%" alt="M100_combine_vel.png side-by-side comparison">

**`M100_statwt_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/M100_statwt_WT.side_by_side.png" width="100%" alt="M100_statwt_WT.png side-by-side comparison">

**`combine_CO_WT.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/alma_m100_data_weights/combine_CO_WT.side_by_side.png" width="100%" alt="combine_CO_WT.png side-by-side comparison">

</details>

## alma_m100_band3_combine

[CASA Guide (`oldid=42118`)](https://casaguides.nrao.edu/index.php/M100_Band3_Combine) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `development` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `1,045.16 s` vs Native `1,320.38 s` (ratio `1.26x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (3):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/M100_Band3_Combine_6.6.6/M100_Band3_12m_CalibratedData.tgz', 'filename': 'M100_Band3_12m_CalibratedData.tgz', 'sha256': 'cc44820a6f1b6262b909aade2f9c13eafa4956e7de34949e8e0599a2adac35d1', 'extract': True, 'copy': False, 'requires': ['M100_Band3_12m_CalibratedData/M100_Band3_12m_CalibratedData.ms']}`, `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/M100_Band3_Combine_6.6.6/M100_Band3_7m_CalibratedData.tgz', 'filename': 'M100_Band3_7m_CalibratedData.tgz', 'sha256': 'c1f2ff5971eaa6697e56b86ed7ca0e0f4ef9fe784855a9f617440b26e047dece', 'extract': True, 'copy': False, 'requires': ['M100_Band3_7m_CalibratedData/M100_Band3_7m_CalibratedData.ms']}`, `{'kind': 'tar', 'url': 'https://almascience.nrao.edu/almadata/sciver/M100Band3ACA/M100_Band3_ACA_ReferenceImages_5.1.tgz', 'filename': 'M100_Band3_ACA_ReferenceImages_5.1.tgz', 'sha256': 'e6bdeb95c2f2847f0e917c894d887f2ebe4803662981b4db71a2a1c6c54bf2ba', 'extract': True, 'copy': False, 'requires': ['M100_Band3_ACA_ReferenceImages_5.1/M100_TP_CO_cube.spw3.image.bl']}`

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `M100_Band3_12m_CalibratedData.ms` | `47`, `10`, `273441` | `47`, `10`, `273441` |
| `M100_Band3_7m_CalibratedData.ms` | `23`, `36`, `177120` | `23`, `36`, `177120` |

### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `M100_12m_CO.ms` | 69,020 | 0 | 0 | 506,882,880 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_7m_CO.ms` | 24,975 | 0 | 0 | 191,008,800 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

### FITS Exports (0/5 passed)

| FITS File | Shape | Mask Diffs | Unit Equal | NRMS | Passed |
| --- | --- | ---: | --- | ---: | --- |
| `M100_combine_CO_cube.image.fits` | `[800, 800, 70, 1]` | 8,686 | `True` | 0.091093 | **FAIL** |
| `M100_combine_CO_cube.pb.fits` | `[800, 800, 70, 1]` | 8,686 | `True` | 0.002822 | **FAIL** |
| `M100_combine_CO_cube.image.mom0.fits` | `[800, 800, 1, 1]` | 10,235 | `True` | 0.035396 | **FAIL** |
| `M100_combine_CO_cube.image.mom0.pbcor.fits` | `[800, 800, 1, 1]` | 10,235 | `True` | 0.051515 | **FAIL** |
| `M100_combine_CO_cube.image.mom1.fits` | `[800, 800, 1, 1]` | 1,284 | `True` | 3.664e-04 | **FAIL** |

### Header Checks (`imhead`, 2/2 passed)

| Product | Passed | Details |
| --- | --- | --- |
| `tp_restfreq` | pass | `diffs`=`[]` |
| `combine_restfreq` | pass | `diffs`=`[]` |

### Statistics / Summary Checks (`imstat` / flag summary, 1/4 passed)

| Check | Passed | Diffs |
| --- | --- | --- |
| `M100_combine_CO_cube.image.subim` | **FAIL** | flux.[0].939.3044040464772 != 943.147348211578; max.[0].0.7765028476715088 != 0.7830320596694946 |
| `M100_Feather_CO.image.pbcor` | pass | none |
| `M100_TP_CO_cube.regrid.subim.depb` | **FAIL** | flux.[0].2825.116739535297 != 2832.032901245916 |
| `M100_Feather_CO.image` | **FAIL** | flux.[0].2825.114636564664 != 2832.030980318788 |

### Images (5/33 passed)

**Failing / non-matching image products (28/33):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `M100_Feather_CO.image` | **FAIL** | 0.076564 | 0 | true | true | true | true | nrms=0.076564 |
| `M100_Feather_CO.image.mom0` | **FAIL** | 0.031375 | 4,651 | true | true | true | true | mask diffs=4,651 |
| `M100_Feather_CO.image.mom0.pbcor` | **FAIL** | 0.037055 | 4,651 | true | true | true | true | mask diffs=4,651 |
| `M100_Feather_CO.image.mom1` | **FAIL** | 4.081e-04 | 1,532 | true | true | true | true | mask diffs=1,532 |
| `M100_Feather_CO.image.pbcor` | **FAIL** | 0.089429 | 0 | true | true | true | true | nrms=0.089429 |
| `M100_TP_CO_cube.regrid.subim.depb` | **FAIL** | 0.003212 | 0 | true | true | true | true | nrms=0.003212 |
| `M100_combine_CO_cube.image` | **FAIL** | 0.091093 | 8,686 | true | – | – | true | mask diffs=8,686; beam mismatch; nrms=0.091093 |
| `M100_combine_CO_cube.image.mom0` | **FAIL** | 0.035396 | 10,235 | true | true | true | true | mask diffs=10,235 |
| `M100_combine_CO_cube.image.mom0.pbcor` | **FAIL** | 0.051515 | 10,235 | true | true | true | true | mask diffs=10,235 |
| `M100_combine_CO_cube.image.mom1` | **FAIL** | 3.664e-04 | 1,284 | true | true | true | true | mask diffs=1,284 |
| `M100_combine_CO_cube.image.pbcor` | **FAIL** | 0.120040 | 8,686 | true | – | – | true | mask diffs=8,686; beam mismatch; nrms=0.120040 |
| `M100_combine_CO_cube.image.subim` | **FAIL** | 0.080539 | 0 | true | true | true | true | nrms=0.080539 |
| `M100_combine_CO_cube.mask` | **FAIL** | 0.172214 | 0 | true | – | – | true | nrms=0.172214 |
| `M100_combine_CO_cube.model` | **FAIL** | 0.536325 | 0 | true | – | – | true | nrms=0.536325 |
| `M100_combine_CO_cube.pb` | **FAIL** | 0.002822 | 8,686 | true | – | – | true | mask diffs=8,686; nrms=0.002822 |
| `M100_combine_CO_cube.pb.1ch` | **FAIL** | 0.002117 | 110 | true | true | true | true | mask diffs=110 |
| `M100_combine_CO_cube.pb.1ch.subim` | **FAIL** | 0.002070 | 0 | true | true | true | true | nrms=0.002070 |
| `M100_combine_CO_cube.pb.subim` | **FAIL** | 0.002805 | 0 | true | true | true | true | nrms=0.002805 |
| `M100_combine_CO_cube.psf` | **FAIL** | 0.051185 | 0 | true | – | – | true | nrms=0.051185 |
| `M100_combine_CO_cube.residual` | **FAIL** | 0.123125 | 8,686 | true | – | – | true | mask diffs=8,686; nrms=0.123125 |
| `M100_combine_CO_cube.sumwt` | **FAIL** | 0.006649 | 0 | true | – | – | true | nrms=0.006649 |
| `M100_combine_CO_cube.weight` | **FAIL** | 0.004404 | 0 | true | true | true | true | nrms=0.004404 |
| `M100_combine_CO_cube_dirty.image` | **FAIL** | 0.071582 | 8,686 | true | – | – | true | mask diffs=8,686; beam mismatch; nrms=0.071582 |
| `M100_combine_CO_cube_dirty.pb` | **FAIL** | 0.002822 | 8,686 | true | – | – | true | mask diffs=8,686; nrms=0.002822 |
| `M100_combine_CO_cube_dirty.psf` | **FAIL** | 0.051185 | 0 | true | – | – | true | nrms=0.051185 |
| `M100_combine_CO_cube_dirty.residual` | **FAIL** | 0.071582 | 8,686 | true | – | – | true | mask diffs=8,686; nrms=0.071582 |
| `M100_combine_CO_cube_dirty.sumwt` | **FAIL** | 0.006649 | 0 | true | – | – | true | nrms=0.006649 |
| `M100_combine_CO_cube_dirty.weight` | **FAIL** | 0.004404 | 0 | true | true | true | true | nrms=0.004404 |

<details>
<summary>All 33 image comparisons (5/33 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `M100_Feather_CO.image` | **FAIL** | 0.076564 | 0 | true | true | true | true | nrms=0.076564 |
| `M100_Feather_CO.image.mom0` | **FAIL** | 0.031375 | 4,651 | true | true | true | true | mask diffs=4,651 |
| `M100_Feather_CO.image.mom0.pbcor` | **FAIL** | 0.037055 | 4,651 | true | true | true | true | mask diffs=4,651 |
| `M100_Feather_CO.image.mom1` | **FAIL** | 4.081e-04 | 1,532 | true | true | true | true | mask diffs=1,532 |
| `M100_Feather_CO.image.pbcor` | **FAIL** | 0.089429 | 0 | true | true | true | true | nrms=0.089429 |
| `M100_TP_CO_cube.regrid` | pass | 1.613e-10 | 0 | true | true | true | true |  |
| `M100_TP_CO_cube.regrid.subim` | pass | 1.638e-10 | 0 | true | true | true | true |  |
| `M100_TP_CO_cube.regrid.subim.depb` | **FAIL** | 0.003212 | 0 | true | true | true | true | nrms=0.003212 |
| `M100_TP_CO_cube.regrid.subim.mom0` | pass | 1.227e-10 | 0 | true | true | true | true |  |
| `M100_TP_CO_cube.regrid.subim.mom1` | pass | 0.0 | 0 | true | true | true | true |  |
| `M100_combine_CO_cube.image` | **FAIL** | 0.091093 | 8,686 | true | – | – | true | mask diffs=8,686; beam mismatch; nrms=0.091093 |
| `M100_combine_CO_cube.image.mom0` | **FAIL** | 0.035396 | 10,235 | true | true | true | true | mask diffs=10,235 |
| `M100_combine_CO_cube.image.mom0.pbcor` | **FAIL** | 0.051515 | 10,235 | true | true | true | true | mask diffs=10,235 |
| `M100_combine_CO_cube.image.mom1` | **FAIL** | 3.664e-04 | 1,284 | true | true | true | true | mask diffs=1,284 |
| `M100_combine_CO_cube.image.pbcor` | **FAIL** | 0.120040 | 8,686 | true | – | – | true | mask diffs=8,686; beam mismatch; nrms=0.120040 |
| `M100_combine_CO_cube.image.subim` | **FAIL** | 0.080539 | 0 | true | true | true | true | nrms=0.080539 |
| `M100_combine_CO_cube.mask` | **FAIL** | 0.172214 | 0 | true | – | – | true | nrms=0.172214 |
| `M100_combine_CO_cube.model` | **FAIL** | 0.536325 | 0 | true | – | – | true | nrms=0.536325 |
| `M100_combine_CO_cube.pb` | **FAIL** | 0.002822 | 8,686 | true | – | – | true | mask diffs=8,686; nrms=0.002822 |
| `M100_combine_CO_cube.pb.1ch` | **FAIL** | 0.002117 | 110 | true | true | true | true | mask diffs=110 |
| `M100_combine_CO_cube.pb.1ch.subim` | **FAIL** | 0.002070 | 0 | true | true | true | true | nrms=0.002070 |
| `M100_combine_CO_cube.pb.subim` | **FAIL** | 0.002805 | 0 | true | true | true | true | nrms=0.002805 |
| `M100_combine_CO_cube.psf` | **FAIL** | 0.051185 | 0 | true | – | – | true | nrms=0.051185 |
| `M100_combine_CO_cube.residual` | **FAIL** | 0.123125 | 8,686 | true | – | – | true | mask diffs=8,686; nrms=0.123125 |
| `M100_combine_CO_cube.sumwt` | **FAIL** | 0.006649 | 0 | true | – | – | true | nrms=0.006649 |
| `M100_combine_CO_cube.weight` | **FAIL** | 0.004404 | 0 | true | true | true | true | nrms=0.004404 |
| `M100_combine_CO_cube_dirty.image` | **FAIL** | 0.071582 | 8,686 | true | – | – | true | mask diffs=8,686; beam mismatch; nrms=0.071582 |
| `M100_combine_CO_cube_dirty.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `M100_combine_CO_cube_dirty.pb` | **FAIL** | 0.002822 | 8,686 | true | – | – | true | mask diffs=8,686; nrms=0.002822 |
| `M100_combine_CO_cube_dirty.psf` | **FAIL** | 0.051185 | 0 | true | – | – | true | nrms=0.051185 |
| `M100_combine_CO_cube_dirty.residual` | **FAIL** | 0.071582 | 8,686 | true | – | – | true | mask diffs=8,686; nrms=0.071582 |
| `M100_combine_CO_cube_dirty.sumwt` | **FAIL** | 0.006649 | 0 | true | – | – | true | nrms=0.006649 |
| `M100_combine_CO_cube_dirty.weight` | **FAIL** | 0.004404 | 0 | true | true | true | true | nrms=0.004404 |

</details>

## alma_m100_band3_singledish

[CASA Guide (`oldid=42088`)](https://casaguides.nrao.edu/index.php/M100_Band3_SingleDish) · [Back to summary table](#summary--timing)

- **Raw verdict:** `unsupported` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `None`, Native `0` | **Elapsed:** CASA `– s` vs Native `1.56 s` | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/M100_Band3_Single_Dish_6.6.6/M100_Band3_TP_UncalibratedData.tgz', 'filename': 'M100_Band3_TP_UncalibratedData.tgz', 'sha256': '65155c3eee58014cde5ceb4432bc3785a7d5bdc294f1291f0c8820a40a6e32b2', 'extract': True, 'copy': False, 'requires': ['M100_Band3_TP_UncalibratedData/uid___A002_X85c183_X36f']}`
- **Run task refusals/errors:**
  - `importasdm`: `ValueError: reason='resolve parameter session: parameter "asis" is not implemented by casa-rs yet (#644); only CASA\'s default \'\' is accepted\nparameter "bdfflags" is not implemented by casa-rs yet (#644); only CASA\'s default False is accepted'`

## vla_3c391_continuum_mosaic

[CASA Guide (`oldid=42338`)](https://casaguides.nrao.edu/index.php/VLA_Continuum_Tutorial_3C391-CASA6.7.2) · [3C391 mosaic writeup](../../vla-3c391.md) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `development` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `1,043.56 s` vs Native `816.00 s` (ratio `0.78x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (2):** `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/3C391/3c391_ctm_mosaic_10s_spw0.ms.tgz', 'filename': '3c391_ctm_mosaic_10s_spw0.ms.tgz', 'sha256': '9152b1ce8603a3b0ffd50ce3d3c57f53a82e6fde89fd6a4b5fa4f8c7d8481910', 'extract': True, 'requires': ['3c391_ctm_mosaic_10s_spw0.ms']}`, `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/3C391/3C391_tutorial_script.tgz', 'filename': '3C391_tutorial_script.tgz', 'sha256': '92c9c66163b4f869f3063ad02f0de305e9ca8b9b4a24426c86692cc6de188338', 'extract': True, 'requires': ['tclean-1.mask']}`
- **Reference:** `CASA 6.7.6.14` (`nrms_limit=0.001`)

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `obs_dict` | `10`, `103`, `845379` | `10`, `103`, `845379` |

### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `3c391_ctm_mosaic_10s_spw0.ms` | 845,379 | 0 | 0 | 142,217,216 | – | – | – | `CORRECTED_DATA`=1.792e-06 | pass |
| `3c391_ctm_mosaic_spw0.ms` | 764,914 | 0 | 0 | 59,042,880 | – | – | – | `DATA`=1.488e-06, `CORRECTED_DATA`=1.572e-06, `WEIGHT`=3.364e-06, `SIGMA`=1.222e-06 | pass |

### Images (3/6 passed)

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `3c391_ctm_spw0_multiscale.image` | **FAIL** | 0.001073 | 0 | true | – | – | true | nrms=0.001073 |
| `3c391_ctm_spw0_multiscale.pb` | pass | 2.661e-07 | 0 | true | – | – | true | beam pass |
| `3c391_ctm_spw0_multiscale.pbcorimage` | **FAIL** | 0.002092 | 0 | true | – | – | true | nrms=0.002092 |
| `3c391_ctm_spw0_multiscale.residual` | **FAIL** | 0.024740 | 0 | true | – | – | true | nrms=0.024740 |
| `3c391_ctm_spw0_ms_I.image` | pass | 1.261e-06 | 0 | true | – | – | true | beam pass |
| `3c391_ctm_spw0_multiscale_selfcal1.image` | pass | 9.615e-04 | 0 | true | – | – | true | beam pass |

## vla_self_calibration

[CASA Guide (`oldid=42559`)](https://casaguides.nrao.edu/index.php/VLA_Self-calibration_Tutorial) · [VLA self-calibration writeup](../../vla-self-calibration.md) · [VLA self-cal 3s SNR figure](../vla-selfcal-snr-3s.png) · [VLA self-cal SNR distribution figure](../vla-selfcal-snr-distribution.png) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `development` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `2,151.67 s` vs Native `1,098.38 s` (ratio `0.51x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/17B-197/17B-197.sb34290063.eb34589992.58039.86119096065.tar', 'filename': '17B-197.sb34290063.eb34589992.58039.86119096065.tar', 'sha256': '7af83a915fb7f4d02e842e4095c334deeb1ce08dedd6a5ffa8c408e3b1fb45f2', 'extract': True, 'copy': False, 'requires': ['17B-197.sb34290063.eb34589992.58039.86119096065.ms']}`
- **Run note:** Before the static overlay fix. Original plotting error retained.
- **Comparison task refusals/errors:**
  - `native/plotms_errors/plotms_compare_3s_96s_ea01_spw3.png`: `ValueError: reason='resolve parameter session: parameter "plotindex" is not implemented by casa-rs yet (#1032); only CASA\'s default 0 is accepted\nparameter "clearplots" is not implemented by casa-rs yet (#1032); only CASA\'s default True is accepted'`

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `3`, `10`, `5290272` | `3`, `10`, `5290272` |

### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `obj.ms` | 3,150,576 | 0 | 0 | 303,618,326 | 0.0 | 0.0 | – | `DATA`=0.0, `MODEL_DATA`=4.359e-07, `CORRECTED_DATA`=1.362e-06, `WEIGHT`=2.277e-07, `SIGMA`=0.0 | pass |
| `obj_selfcal.ms` | 3,150,576 | 0 | 0 | 303,618,326 | 0.0 | 0.0 | – | `DATA`=1.362e-06, `WEIGHT`=2.277e-07, `SIGMA`=1.259e-07 | pass |

### CalTables (8/8 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `selfcal_initial.tb` | 225,504 | 0 | 448,978 | 5.629e-07 | 4.833e-07 | pass |
| `selfcal_combine_pol_solint_3.tb` | 225,504 | 0 | 224,489 | 8.024e-07 | 8.326e-07 | pass |
| `selfcal_combine_pol_solint_6.tb` | 112,752 | 0 | 112,491 | 7.943e-07 | 1.555e-06 | pass |
| `selfcal_combine_pol_solint_12.tb` | 57,024 | 0 | 56,892 | 1.463e-06 | 2.383e-06 | pass |
| `selfcal_combine_pol_solint_24.tb` | 29,808 | 0 | 29,739 | 1.540e-06 | 2.577e-06 | pass |
| `selfcal_combine_pol_solint_48.tb` | 15,552 | 0 | 15,516 | 1.176e-06 | 1.827e-06 | pass |
| `selfcal_combine_pol_solint_96.tb` | 7,776 | 0 | 7,758 | 9.385e-07 | 1.339e-06 | pass |
| `selfcal_combine_pol_solint_12_minsnr_6.tb` | 57,024 | 0 | 55,805 | 1.498e-06 | 2.385e-06 | pass |

### `snr_stats` Check

- **Passed:** `True` | **Errors:** `[]`

### Images (34/38 passed)

**Failing / non-matching image products (4/38):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `obj.prelim_clean.3arcmin.alpha` | **FAIL** | 7.941e-06 | 1 | true | true | true | true | mask diffs=1 |
| `obj.prelim_clean.3arcmin.alpha.error` | **FAIL** | 8.576e-06 | 1 | true | true | true | true | mask diffs=1 |
| `obj.selfcal1_clean.3arcmin.alpha` | **FAIL** | 9.766e-06 | 3 | true | true | true | true | mask diffs=3 |
| `obj.selfcal1_clean.3arcmin.alpha.error` | **FAIL** | 1.007e-05 | 3 | true | true | true | true | mask diffs=3 |

<details>
<summary>All 38 image comparisons (34/38 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `obj.dirty.9600pix.image` | pass | 2.040e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.model` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.psf` | pass | 1.120e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.residual` | pass | 2.040e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.alpha` | **FAIL** | 7.941e-06 | 1 | true | true | true | true | mask diffs=1 |
| `obj.prelim_clean.3arcmin.alpha.error` | **FAIL** | 8.576e-06 | 1 | true | true | true | true | mask diffs=1 |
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
| `obj.selfcal1_clean.3arcmin.alpha` | **FAIL** | 9.766e-06 | 3 | true | true | true | true | mask diffs=3 |
| `obj.selfcal1_clean.3arcmin.alpha.error` | **FAIL** | 1.007e-05 | 3 | true | true | true | true | mask diffs=3 |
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

</details>

### Plot Comparisons (23/24 guide checks passed)

**Missing / failed native plots (1/24):**

| Expected Plot | CASA Exists | CASA Size | Native Exists | Notes |
| --- | --- | --- | --- | --- |
| `plotms_compare_3s_96s_ea01_spw3.png` | `True` | `751x567` | `False` | ValueError: reason='resolve parameter session: parameter "plotindex" is not implemented by casa-rs yet (#1032); only CASA\'s default 0 is accepted\nparameter "clearplots" is not implemented by casa-rs yet (#1032); only CASA\'s default True is accepted' |

<details>
<summary>Side-by-side plot gallery (23 images)</summary>

**`Selfcal_3s_SNR_hist_620.png`** — CASA `853x648` px · Native `853x648` px · Combined `1755x744` px

<img src="plots/vla_self_calibration/Selfcal_3s_SNR_hist_620.side_by_side.png" width="100%" alt="Selfcal_3s_SNR_hist_620.png side-by-side comparison">

**`Selfcal_snr_comparison_620.png`** — CASA `834x656` px · Native `834x656` px · Combined `1717x752` px

<img src="plots/vla_self_calibration/Selfcal_snr_comparison_620.side_by_side.png" width="100%" alt="Selfcal_snr_comparison_620.png side-by-side comparison">

**`plotms_3C286_phase_time.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_self_calibration/plotms_3C286_phase_time.side_by_side.png" width="100%" alt="plotms_3C286_phase_time.png side-by-side comparison">

**`plotms_3C286_phase_time_Baselineea01@W12_with_ea05@E04_1054m.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_self_calibration/plotms_3C286_phase_time_Baselineea01%40W12_with_ea05%40E04_1054m.side_by_side.png" width="100%" alt="plotms_3C286_phase_time_Baselineea01@W12_with_ea05@E04_1054m.png side-by-side comparison">

**`plotms_moo_model_uvwave.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_self_calibration/plotms_moo_model_uvwave.side_by_side.png" width="100%" alt="plotms_moo_model_uvwave.png side-by-side comparison">

**`plotms_selfcal_initial_corr.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_initial_corr.side_by_side.png" width="100%" alt="plotms_selfcal_initial_corr.png side-by-side comparison">

**`plotms_selfcal_initial_corr_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_initial_corr_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24%2Cea05%40E04%2Cea06%40N20%2Cea07%40N16%2Cea08%40W16%2Cea09%40N12.side_by_side.png" width="100%" alt="plotms_selfcal_initial_corr_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12.png side-by-side comparison">

**`plotms_selfcal_initial_ea15_scan.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_initial_ea15_scan.side_by_side.png" width="100%" alt="plotms_selfcal_initial_ea15_scan.png side-by-side comparison">

**`plotms_selfcal_initial_ea15_scan_Spw0,1,2,3,4,5,6,7,8.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_initial_ea15_scan_Spw0%2C1%2C2%2C3%2C4%2C5%2C6%2C7%2C8.side_by_side.png" width="100%" alt="plotms_selfcal_initial_ea15_scan_Spw0,1,2,3,4,5,6,7,8.png side-by-side comparison">

**`plotms_selfcal_initial_spw.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_initial_spw.side_by_side.png" width="100%" alt="plotms_selfcal_initial_spw.png side-by-side comparison">

**`plotms_selfcal_initial_spw_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_initial_spw_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24%2Cea05%40E04%2Cea06%40N20%2Cea07%40N16%2Cea08%40W16%2Cea09%40N12.side_by_side.png" width="100%" alt="plotms_selfcal_initial_spw_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12.png side-by-side comparison">

**`plotms_selfcal_solint_12s.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_12s.side_by_side.png" width="100%" alt="plotms_selfcal_solint_12s.png side-by-side comparison">

**`plotms_selfcal_solint_12s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_12s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png" width="100%" alt="plotms_selfcal_solint_12s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png side-by-side comparison">

**`plotms_selfcal_solint_24s.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_24s.side_by_side.png" width="100%" alt="plotms_selfcal_solint_24s.png side-by-side comparison">

**`plotms_selfcal_solint_24s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_24s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png" width="100%" alt="plotms_selfcal_solint_24s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png side-by-side comparison">

**`plotms_selfcal_solint_3s.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_3s.side_by_side.png" width="100%" alt="plotms_selfcal_solint_3s.png side-by-side comparison">

**`plotms_selfcal_solint_3s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_3s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png" width="100%" alt="plotms_selfcal_solint_3s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png side-by-side comparison">

**`plotms_selfcal_solint_48s.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_48s.side_by_side.png" width="100%" alt="plotms_selfcal_solint_48s.png side-by-side comparison">

**`plotms_selfcal_solint_48s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_48s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png" width="100%" alt="plotms_selfcal_solint_48s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png side-by-side comparison">

**`plotms_selfcal_solint_6s.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_6s.side_by_side.png" width="100%" alt="plotms_selfcal_solint_6s.png side-by-side comparison">

**`plotms_selfcal_solint_6s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_6s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png" width="100%" alt="plotms_selfcal_solint_6s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png side-by-side comparison">

**`plotms_selfcal_solint_96s.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_96s.side_by_side.png" width="100%" alt="plotms_selfcal_solint_96s.png side-by-side comparison">

**`plotms_selfcal_solint_96s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_self_calibration/plotms_selfcal_solint_96s_Antennaea01%40W12%2Cea02%40W04%2Cea03%40W28%2Cea04%40E24.side_by_side.png" width="100%" alt="plotms_selfcal_solint_96s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.png side-by-side comparison">

</details>

## vla_3c75_polarization

[CASA Guide (`oldid=42490`)](https://casaguides.nrao.edu/index.php/Polarization_Calibration_based_on_CASA_pipeline_standard_reduction:_The_radio_galaxy_3C75) · [3C75 polarization writeup](../../vla-3c75-polarization.md) · [3C75 1 Jy normalization controls (JSON)](3c75-controls.json) · [3C75 post-statwt uv-wave figure](../3c75-post-statwt-uvwave.png) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `21,029.61 s` vs Native `14,081.83 s` (ratio `0.67x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (2):** `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/VLA/Polarization/TDRW0001_calibrated_CASA6.5.4.ms.tgz', 'filename': 'TDRW0001_calibrated_CASA6.5.4.ms.tgz', 'sha256': '57bfd5d976a0c8feeaf7cc55ca05d5cb2aa450fe5bc87a87635472ad3d6cb740', 'extract': True, 'copy': False, 'requires': ['TDRW0001_calibrated.ms']}`, `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/VLA/Polarization/CASA6.5.4_Polarization_Guide_Files.tgz', 'filename': 'CASA6.5.4_Polarization_Guide_Files.tgz', 'sha256': 'c2590c5bca756964dbcdeaeac4719a3f9905e13def2179afd79f4e28f76676ff', 'extract': True, 'copy': False, 'requires': ['neededFiles/3C48.dat', 'neededFiles/3C75_final_large.mask']}`
- **Run note:** The 3C75 CASA and native scripts differ in collecting iterated PlotMS pages. The task sequence is unchanged. This run precedes the timed ratio plot fix.
- **Comparison task refusals/errors:**
  - `native/plotms_errors/plotms_3c75-uvdist_resid_RR.png`: `TaskParameterError: plotms refused its parameters: averaging derived data columns in this MeasurementSet plot is pending #1032`
  - `native/plotms_errors/plotms_3c75-uvdist_resid_RL.png`: `TaskParameterError: plotms refused its parameters: averaging derived data columns in this MeasurementSet plot is pending #1032`

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `4`, `23`, `5503680` | `4`, `23`, `5503680` |

### MeasurementSets (1/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `TDRW0001_calibrated.ms` | 5,503,680 | 0 | 0 | 1,120,435,264 | 0.0 | 0.0 | – | `DATA`=0.0, `MODEL_DATA`=2.374e-12, `CORRECTED_DATA`=5.089e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `3C75.ms` | 4,512,456 | 29,104 | 5 | 924,097,512 | 0.0 | 0.0 | – | `DATA`=1.140e-06, `MODEL_DATA`=3.232e-04, `CORRECTED_DATA`=1.298e-04, `WEIGHT`=0.002028, `SIGMA`=4.110e-07 | **FAIL** |

### CalTables (7/7 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `TDRW0001_calibrated.Kcross_mbd` | 27 | 0 | 54 | 0.0 | 0.0 | pass |
| `TDRW0001_calibrated.Kcross_sbd` | 216 | 0 | 432 | 1.993e-06 | 0.0 | pass |
| `TDRW0001_calibrated.Df` | 216 | 0 | 24,086 | 3.572e-06 | 6.501e-08 | pass |
| `TDRW0001_calibrated.DfQU` | 216 | 0 | 24,300 | 3.064e-06 | 9.151e-08 | pass |
| `TDRW0001_calibrated.Xf` | 216 | 0 | 12,150 | 7.156e-06 | 0.0 | pass |
| `3C75.ScG0` | 1,944 | 0 | 3,872 | 1.727e-04 | 7.118e-04 | pass |
| `3C75.ScB0` | 216 | 0 | 24,300 | 9.009e-05 | 6.226e-04 | pass |

### Images (34/66 passed)

**Failing / non-matching image products (32/66):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `3C75_chan8.image` | **FAIL** | 0.035418 | 0 | true | true | true | true | nrms=0.035418 |
| `3C75_chan8.model` | **FAIL** | 0.237799 | 0 | true | true | true | true | nrms=0.237799 |
| `3C75_chan8.psf` | **FAIL** | 0.017144 | 0 | true | true | true | true | nrms=0.017144 |
| `3C75_chan8.residual` | **FAIL** | 0.272835 | 0 | true | true | true | true | nrms=0.272835 |
| `3C75_chan8.sumwt` | **FAIL** | 0.015292 | 0 | true | true | true | true | nrms=0.015292 |
| `3C75_final.Q.image` | **FAIL** | 5.206e-04 | 4 | true | true | true | true | mask diffs=4 |
| `3C75_final.U.image` | **FAIL** | 7.589e-04 | 4 | true | true | true | true | mask diffs=4 |
| `3C75_final.pola` | **FAIL** | 0.147641 | 0 | true | true | true | true | nrms=0.147641 |
| `3C75_final_large.image.tt1` | **FAIL** | 0.002782 | 0 | true | true | true | true | nrms=0.002782 |
| `3C75_final_large.model.tt0` | **FAIL** | 0.022706 | 0 | true | true | true | true | nrms=0.022706 |
| `3C75_final_large.model.tt1` | **FAIL** | 0.072264 | 0 | true | true | true | true | nrms=0.072264 |
| `3C75_final_large.residual.tt0` | **FAIL** | 0.022758 | 0 | true | true | true | true | nrms=0.022758 |
| `3C75_final_large.residual.tt1` | **FAIL** | 0.023925 | 0 | true | true | true | true | nrms=0.023925 |
| `3C75_initial.image.tt1` | **FAIL** | 0.002022 | 0 | true | true | true | true | nrms=0.002022 |
| `3C75_initial.model.tt0` | **FAIL** | 0.009379 | 0 | true | true | true | true | nrms=0.009379 |
| `3C75_initial.model.tt1` | **FAIL** | 0.040231 | 0 | true | true | true | true | nrms=0.040231 |
| `3C75_initial.residual.tt0` | **FAIL** | 0.019099 | 0 | true | true | true | true | nrms=0.019099 |
| `3C75_initial.residual.tt1` | **FAIL** | 0.017966 | 0 | true | true | true | true | nrms=0.017966 |
| `3C75_initial_I.alpha` | **FAIL** | 0.019107 | 412 | true | true | true | true | mask diffs=412 |
| `3C75_initial_I.alpha.error` | **FAIL** | 0.021289 | 412 | true | true | true | true | mask diffs=412 |
| `3C75_initial_I.image.tt1` | **FAIL** | 0.002515 | 0 | true | true | true | true | nrms=0.002515 |
| `3C75_initial_I.model.tt0` | **FAIL** | 0.005252 | 0 | true | true | true | true | nrms=0.005252 |
| `3C75_initial_I.model.tt1` | **FAIL** | 0.026573 | 0 | true | true | true | true | nrms=0.026573 |
| `3C75_initial_I.residual.tt0` | **FAIL** | 0.021985 | 0 | true | true | true | true | nrms=0.021985 |
| `3C75_initial_I.residual.tt1` | **FAIL** | 0.022445 | 0 | true | true | true | true | nrms=0.022445 |
| `3C75_selfcal_1.alpha` | **FAIL** | 0.032193 | 13,809 | true | true | true | true | mask diffs=13,809 |
| `3C75_selfcal_1.alpha.error` | **FAIL** | 0.037275 | 13,809 | true | true | true | true | mask diffs=13,809 |
| `3C75_selfcal_1.image.tt1` | **FAIL** | 0.003945 | 0 | true | true | true | true | nrms=0.003945 |
| `3C75_selfcal_1.model.tt0` | **FAIL** | 0.067561 | 0 | true | true | true | true | nrms=0.067561 |
| `3C75_selfcal_1.model.tt1` | **FAIL** | 0.091061 | 0 | true | true | true | true | nrms=0.091061 |
| `3C75_selfcal_1.residual.tt0` | **FAIL** | 0.035979 | 0 | true | true | true | true | nrms=0.035979 |
| `3C75_selfcal_1.residual.tt1` | **FAIL** | 0.039379 | 0 | true | true | true | true | nrms=0.039379 |

<details>
<summary>All 66 image comparisons (34/66 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `3C75_chan8.image` | **FAIL** | 0.035418 | 0 | true | true | true | true | nrms=0.035418 |
| `3C75_chan8.model` | **FAIL** | 0.237799 | 0 | true | true | true | true | nrms=0.237799 |
| `3C75_chan8.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_chan8.psf` | **FAIL** | 0.017144 | 0 | true | true | true | true | nrms=0.017144 |
| `3C75_chan8.residual` | **FAIL** | 0.272835 | 0 | true | true | true | true | nrms=0.272835 |
| `3C75_chan8.sumwt` | **FAIL** | 0.015292 | 0 | true | true | true | true | nrms=0.015292 |
| `3C75_final.Q.image` | **FAIL** | 5.206e-04 | 4 | true | true | true | true | mask diffs=4 |
| `3C75_final.U.image` | **FAIL** | 7.589e-04 | 4 | true | true | true | true | mask diffs=4 |
| `3C75_final.pola` | **FAIL** | 0.147641 | 0 | true | true | true | true | nrms=0.147641 |
| `3C75_final.poli` | pass | 6.481e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.image.tt0` | pass | 2.898e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.image.tt1` | **FAIL** | 0.002782 | 0 | true | true | true | true | nrms=0.002782 |
| `3C75_final_large.model.tt0` | **FAIL** | 0.022706 | 0 | true | true | true | true | nrms=0.022706 |
| `3C75_final_large.model.tt1` | **FAIL** | 0.072264 | 0 | true | true | true | true | nrms=0.072264 |
| `3C75_final_large.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt0` | pass | 1.049e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt1` | pass | 2.549e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt2` | pass | 1.591e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.residual.tt0` | **FAIL** | 0.022758 | 0 | true | true | true | true | nrms=0.022758 |
| `3C75_final_large.residual.tt1` | **FAIL** | 0.023925 | 0 | true | true | true | true | nrms=0.023925 |
| `3C75_final_large.sumwt.tt0` | pass | 1.205e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.sumwt.tt1` | pass | 2.594e-04 | 0 | true | true | true | true |  |
| `3C75_final_large.sumwt.tt2` | pass | 1.127e-04 | 0 | true | true | true | true |  |
| `3C75_initial.image.tt0` | pass | 1.898e-04 | 0 | true | true | true | true |  |
| `3C75_initial.image.tt1` | **FAIL** | 0.002022 | 0 | true | true | true | true | nrms=0.002022 |
| `3C75_initial.model.tt0` | **FAIL** | 0.009379 | 0 | true | true | true | true | nrms=0.009379 |
| `3C75_initial.model.tt1` | **FAIL** | 0.040231 | 0 | true | true | true | true | nrms=0.040231 |
| `3C75_initial.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt0` | pass | 1.810e-05 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt1` | pass | 1.316e-05 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt2` | pass | 1.577e-05 | 0 | true | true | true | true |  |
| `3C75_initial.residual.tt0` | **FAIL** | 0.019099 | 0 | true | true | true | true | nrms=0.019099 |
| `3C75_initial.residual.tt1` | **FAIL** | 0.017966 | 0 | true | true | true | true | nrms=0.017966 |
| `3C75_initial.sumwt.tt0` | pass | 2.129e-06 | 0 | true | true | true | true |  |
| `3C75_initial.sumwt.tt1` | pass | 1.347e-06 | 0 | true | true | true | true |  |
| `3C75_initial.sumwt.tt2` | pass | 2.073e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.alpha` | **FAIL** | 0.019107 | 412 | true | true | true | true | mask diffs=412 |
| `3C75_initial_I.alpha.error` | **FAIL** | 0.021289 | 412 | true | true | true | true | mask diffs=412 |
| `3C75_initial_I.image.tt0` | pass | 2.114e-04 | 0 | true | true | true | true |  |
| `3C75_initial_I.image.tt1` | **FAIL** | 0.002515 | 0 | true | true | true | true | nrms=0.002515 |
| `3C75_initial_I.model.tt0` | **FAIL** | 0.005252 | 0 | true | true | true | true | nrms=0.005252 |
| `3C75_initial_I.model.tt1` | **FAIL** | 0.026573 | 0 | true | true | true | true | nrms=0.026573 |
| `3C75_initial_I.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt0` | pass | 3.369e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt1` | pass | 7.323e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt2` | pass | 4.635e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.residual.tt0` | **FAIL** | 0.021985 | 0 | true | true | true | true | nrms=0.021985 |
| `3C75_initial_I.residual.tt1` | **FAIL** | 0.022445 | 0 | true | true | true | true | nrms=0.022445 |
| `3C75_initial_I.sumwt.tt0` | pass | 4.292e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.sumwt.tt1` | pass | 3.939e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.sumwt.tt2` | pass | 4.204e-06 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.alpha` | **FAIL** | 0.032193 | 13,809 | true | true | true | true | mask diffs=13,809 |
| `3C75_selfcal_1.alpha.error` | **FAIL** | 0.037275 | 13,809 | true | true | true | true | mask diffs=13,809 |
| `3C75_selfcal_1.image.tt0` | pass | 4.777e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.image.tt1` | **FAIL** | 0.003945 | 0 | true | true | true | true | nrms=0.003945 |
| `3C75_selfcal_1.model.tt0` | **FAIL** | 0.067561 | 0 | true | true | true | true | nrms=0.067561 |
| `3C75_selfcal_1.model.tt1` | **FAIL** | 0.091061 | 0 | true | true | true | true | nrms=0.091061 |
| `3C75_selfcal_1.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt0` | pass | 9.113e-05 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt1` | pass | 2.494e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt2` | pass | 1.352e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.residual.tt0` | **FAIL** | 0.035979 | 0 | true | true | true | true | nrms=0.035979 |
| `3C75_selfcal_1.residual.tt1` | **FAIL** | 0.039379 | 0 | true | true | true | true | nrms=0.039379 |
| `3C75_selfcal_1.sumwt.tt0` | pass | 1.110e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.sumwt.tt1` | pass | 2.380e-04 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.sumwt.tt2` | pass | 1.027e-04 | 0 | true | true | true | true |  |

</details>

### Plot Comparisons (29/31 guide checks passed)

**Missing / failed native plots (2/31):**

| Expected Plot | CASA Exists | CASA Size | Native Exists | Notes |
| --- | --- | --- | --- | --- |
| `plotms_3c75-uvdist_resid_RL.png` | `True` | `751x567` | `False` | TaskParameterError: plotms refused its parameters: averaging derived data columns in this MeasurementSet plot is pending #1032 |
| `plotms_3c75-uvdist_resid_RR.png` | `True` | `751x567` | `False` | TaskParameterError: plotms refused its parameters: averaging derived data columns in this MeasurementSet plot is pending #1032 |

<details>
<summary>Side-by-side plot gallery (29 images)</summary>

**`3C75_rmscript_8chan4px.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/vla_3c75_polarization/3C75_rmscript_8chan4px.side_by_side.png" width="100%" alt="3C75_rmscript_8chan4px.png side-by-side comparison">

**`FluxvFreq.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/vla_3c75_polarization/FluxvFreq.side_by_side.png" width="100%" alt="FluxvFreq.png side-by-side comparison">

**`LinPolAnglevFreq.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/vla_3c75_polarization/LinPolAnglevFreq.side_by_side.png" width="100%" alt="LinPolAnglevFreq.png side-by-side comparison">

**`LinPolFracvFreq.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/vla_3c75_polarization/LinPolFracvFreq.side_by_side.png" width="100%" alt="LinPolFracvFreq.png side-by-side comparison">

**`colorbyfield.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/colorbyfield.side_by_side.png" width="100%" alt="colorbyfield.png side-by-side comparison">

**`plotms_3C48_model_RL_amp.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_3C48_model_RL_amp.side_by_side.png" width="100%" alt="plotms_3C48_model_RL_amp.png side-by-side comparison">

**`plotms_3C48_model_RL_phase.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_3C48_model_RL_phase.side_by_side.png" width="100%" alt="plotms_3C48_model_RL_phase.png side-by-side comparison">

**`plotms_3C48_model_RR_amp.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_3C48_model_RR_amp.side_by_side.png" width="100%" alt="plotms_3C48_model_RR_amp.png side-by-side comparison">

**`plotms_3c75_uvwave.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_3c75_uvwave.side_by_side.png" width="100%" alt="plotms_3c75_uvwave.png side-by-side comparison">

**`plotms_DfQU_amp_ant1.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_DfQU_amp_ant1.side_by_side.png" width="100%" alt="plotms_DfQU_amp_ant1.png side-by-side comparison">

**`plotms_DfQU_amp_freq.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_DfQU_amp_freq.side_by_side.png" width="100%" alt="plotms_DfQU_amp_freq.png side-by-side comparison">

**`plotms_DfQU_amp_freq_Antennaea01@W06.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_DfQU_amp_freq_Antennaea01%40W06.side_by_side.png" width="100%" alt="plotms_DfQU_amp_freq_Antennaea01@W06.png side-by-side comparison">

**`plotms_DfQU_phase_chan.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_DfQU_phase_chan.side_by_side.png" width="100%" alt="plotms_DfQU_phase_chan.png side-by-side comparison">

**`plotms_DfQU_phase_chan_Antennaea01@W06.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_DfQU_phase_chan_Antennaea01%40W06.side_by_side.png" width="100%" alt="plotms_DfQU_phase_chan_Antennaea01@W06.png side-by-side comparison">

**`plotms_Df_amp_freq.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_Df_amp_freq.side_by_side.png" width="100%" alt="plotms_Df_amp_freq.png side-by-side comparison">

**`plotms_Df_amp_freq_Antennaea01@W06.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_Df_amp_freq_Antennaea01%40W06.side_by_side.png" width="100%" alt="plotms_Df_amp_freq_Antennaea01@W06.png side-by-side comparison">

**`plotms_Df_phase_chan.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_Df_phase_chan.side_by_side.png" width="100%" alt="plotms_Df_phase_chan.png side-by-side comparison">

**`plotms_Df_phase_chan_Antennaea01@W06.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_Df_phase_chan_Antennaea01%40W06.side_by_side.png" width="100%" alt="plotms_Df_phase_chan_Antennaea01@W06.png side-by-side comparison">

**`plotms_Xf_phase_freq.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_Xf_phase_freq.side_by_side.png" width="100%" alt="plotms_Xf_phase_freq.png side-by-side comparison">

**`plotms_cal_RLLR_amp_freq.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_cal_RLLR_amp_freq.side_by_side.png" width="100%" alt="plotms_cal_RLLR_amp_freq.png side-by-side comparison">

**`plotms_cal_RRLL_amp_freq.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_cal_RRLL_amp_freq.side_by_side.png" width="100%" alt="plotms_cal_RRLL_amp_freq.png side-by-side comparison">

**`plotms_ea01_spw0_time_ant2.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_ea01_spw0_time_ant2.side_by_side.png" width="100%" alt="plotms_ea01_spw0_time_ant2.png side-by-side comparison">

**`plotms_kcross_sbd_delay.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c75_polarization/plotms_kcross_sbd_delay.side_by_side.png" width="100%" alt="plotms_kcross_sbd_delay.png side-by-side comparison">

**`plotms_postcal_bpcal_amp.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_postcal_bpcal_amp.side_by_side.png" width="100%" alt="plotms_postcal_bpcal_amp.png side-by-side comparison">

**`plotms_postcal_bpcal_phase.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_postcal_bpcal_phase.side_by_side.png" width="100%" alt="plotms_postcal_bpcal_phase.png side-by-side comparison">

**`plotms_postcal_gaincal_amp.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_postcal_gaincal_amp.side_by_side.png" width="100%" alt="plotms_postcal_gaincal_amp.png side-by-side comparison">

**`plotms_postcal_gaincal_phase.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_postcal_gaincal_phase.side_by_side.png" width="100%" alt="plotms_postcal_gaincal_phase.png side-by-side comparison">

**`plotms_postcal_polcal_amp.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_postcal_polcal_amp.side_by_side.png" width="100%" alt="plotms_postcal_polcal_amp.png side-by-side comparison">

**`plotms_postcal_polcal_phase.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c75_polarization/plotms_postcal_polcal_phase.side_by_side.png" width="100%" alt="plotms_postcal_polcal_phase.png side-by-side comparison">

</details>

## vla_w49a_data_combination

[CASA Guide (`oldid=42192`)](https://casaguides.nrao.edu/index.php/VLA_Data_Combination) · [W49A combination writeup](../../w49a.md) · [W49A plotms writeup](../../w49a-plotms.md) · [W49A X-band primary beam figure](../../w49a/x-band-primary-beam.png) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `development` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `558.56 s` vs Native `416.15 s` (ratio `0.75x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/combination/VLA-combination-W49A.tar.gz', 'filename': 'VLA-combination-W49A.tar.gz', 'sha256': 'bb0314a505b9fdf718db307fbc9f17f5a21f8b88a2b78dd09c8494864a1ea24a', 'extract': True, 'requires': ['A-W49A.ms', 'B-W49A.ms', 'C-W49A.ms', 'D-W49A.ms']}`

### `listobs` Check

- `num_fields_ok`=`True`, `nscans_ok`=`True`, `passed`=`True`

### MeasurementSets (5/5 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `A-W49A.ms` | 764,478 | 0 | 0 | 80,156,632 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `B-W49A.ms` | 765,882 | 0 | 0 | 81,336,750 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `C-W49A.ms` | 834,678 | 0 | 0 | 79,398,099 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `D-W49A.ms` | 800,280 | 0 | 0 | 80,095,751 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `ABCD-W49A.ms` | 3,165,318 | 0 | 0 | 320,987,232 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

### Statistics / Summary Checks (`imstat` / flag summary, 3/5 passed)

| Check | Passed | Diffs |
| --- | --- | --- |
| `Conly.image` | pass | none |
| `Aonly.image` | pass | none |
| `Bonly.image` | pass | none |
| `Donly.image` | **FAIL** | flux.9.093670766771424 != 9.050370675929557 |
| `W49A_combinedABCD.image` | **FAIL** | max.0.03165748715400696 != 0.03160439804196358 |

### Images (20/30 passed)

**Failing / non-matching image products (10/30):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `Conly.image` | **FAIL** | 9.164e-04 | 0 | true | – | – | true | beam mismatch |
| `Conly.psf` | **FAIL** | 6.411e-04 | 0 | true | – | – | true | beam mismatch |
| `Conly.sumwt` | **FAIL** | 0.001851 | 0 | true | – | – | true | nrms=0.001851 |
| `Donly.image` | **FAIL** | 0.004889 | 0 | true | – | – | true | beam mismatch; nrms=0.004889 |
| `Donly.psf` | **FAIL** | 0.003736 | 0 | true | – | – | true | beam mismatch; nrms=0.003736 |
| `Donly.residual` | **FAIL** | 0.004889 | 0 | true | – | – | true | nrms=0.004889 |
| `Donly.sumwt` | **FAIL** | 0.006603 | 0 | true | – | – | true | nrms=0.006603 |
| `W49A_combinedABCD.image` | **FAIL** | 0.028364 | 0 | true | – | – | true | nrms=0.028364 |
| `W49A_combinedABCD.model` | **FAIL** | 0.449962 | 0 | true | – | – | true | nrms=0.449962 |
| `W49A_combinedABCD.residual` | **FAIL** | 0.031244 | 0 | true | – | – | true | nrms=0.031244 |

<details>
<summary>All 30 image comparisons (20/30 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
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
| `Conly.image` | **FAIL** | 9.164e-04 | 0 | true | – | – | true | beam mismatch |
| `Conly.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Conly.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Conly.psf` | **FAIL** | 6.411e-04 | 0 | true | – | – | true | beam mismatch |
| `Conly.residual` | pass | 9.164e-04 | 0 | true | – | – | true | beam pass |
| `Conly.sumwt` | **FAIL** | 0.001851 | 0 | true | – | – | true | nrms=0.001851 |
| `Donly.image` | **FAIL** | 0.004889 | 0 | true | – | – | true | beam mismatch; nrms=0.004889 |
| `Donly.model` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Donly.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `Donly.psf` | **FAIL** | 0.003736 | 0 | true | – | – | true | beam mismatch; nrms=0.003736 |
| `Donly.residual` | **FAIL** | 0.004889 | 0 | true | – | – | true | nrms=0.004889 |
| `Donly.sumwt` | **FAIL** | 0.006603 | 0 | true | – | – | true | nrms=0.006603 |
| `W49A_combinedABCD.image` | **FAIL** | 0.028364 | 0 | true | – | – | true | nrms=0.028364 |
| `W49A_combinedABCD.model` | **FAIL** | 0.449962 | 0 | true | – | – | true | nrms=0.449962 |
| `W49A_combinedABCD.pb` | pass | 0.0 | 0 | true | – | – | true | beam pass |
| `W49A_combinedABCD.psf` | pass | 3.433e-05 | 0 | true | – | – | true | beam pass |
| `W49A_combinedABCD.residual` | **FAIL** | 0.031244 | 0 | true | – | – | true | nrms=0.031244 |
| `W49A_combinedABCD.sumwt` | pass | 5.630e-05 | 0 | true | – | – | true | beam pass |

</details>

### Plot Comparisons (13/13 guide checks passed)

<details>
<summary>Side-by-side plot gallery (13 images)</summary>

**`ABCDW49Auvcover.png`** — CASA `623x567` px · Native `751x567` px · Combined `1423x663` px

<img src="plots/vla_w49a_data_combination/ABCDW49Auvcover.side_by_side.png" width="100%" alt="ABCDW49Auvcover.png side-by-side comparison">

**`Astatwt.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/Astatwt.side_by_side.png" width="100%" alt="Astatwt.png side-by-side comparison">

**`AwtW49A.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/AwtW49A.side_by_side.png" width="100%" alt="AwtW49A.png side-by-side comparison">

**`Bstatwt.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/Bstatwt.side_by_side.png" width="100%" alt="Bstatwt.png side-by-side comparison">

**`BwtW49A.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/BwtW49A.side_by_side.png" width="100%" alt="BwtW49A.png side-by-side comparison">

**`Cstatwt.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/Cstatwt.side_by_side.png" width="100%" alt="Cstatwt.png side-by-side comparison">

**`CwtW49A.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/CwtW49A.side_by_side.png" width="100%" alt="CwtW49A.png side-by-side comparison">

**`Dstatwt.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/Dstatwt.side_by_side.png" width="100%" alt="Dstatwt.png side-by-side comparison">

**`DwtW49A.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/DwtW49A.side_by_side.png" width="100%" alt="DwtW49A.png side-by-side comparison">

**`UvAconfigW49A.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/UvAconfigW49A.side_by_side.png" width="100%" alt="UvAconfigW49A.png side-by-side comparison">

**`UvBconfigW49A.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/UvBconfigW49A.side_by_side.png" width="100%" alt="UvBconfigW49A.png side-by-side comparison">

**`UvCconfigW49A.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/UvCconfigW49A.side_by_side.png" width="100%" alt="UvCconfigW49A.png side-by-side comparison">

**`UvDconfigW49A.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_w49a_data_combination/UvDconfigW49A.side_by_side.png" width="100%" alt="UvDconfigW49A.png side-by-side comparison">

</details>

## vla_g55_flagging

[CASA Guide (`oldid=42307`)](https://casaguides.nrao.edu/index.php/VLA_CASA_Flagging) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `development` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `1,115.26 s` vs Native `1,470.65 s` (ratio `1.32x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/SNRG55/SNR_G55_10s.tar.gz', 'filename': 'SNR_G55_10s.tar.gz', 'sha256': '936f641ec2aae8d932326a11e64a37cc38d28f798b9adacaa6898697e9af4ac6', 'extract': True, 'requires': ['SNR_G55_10s.ms']}`
- **Run note:** Before the time/elevation fix. Original plotting errors retained.
- **Comparison task refusals/errors:**
  - `native/plotms_errors/Elevation_vs_Time.png`: `TaskParameterError: plotms refused its parameters: MeasurementSet figure export is pending #1032`

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `3`, `300`, `2732400` | `3`, `300`, `2732400` |

### MeasurementSets (1/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `SNR_G55_10s.ms` | 2,732,400 | 0 | 0 | 619,307,006 | 0.0 | 0.0 | – | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `SNR_G55_10s-hanning.ms` | 2,732,400 | 2,452 | 937 | 395,129,232 | 0.0 | 0.0 | – | `DATA`=0.0, `CORRECTED_DATA`=3.287e-06, `WEIGHT`=0.0, `SIGMA`=0.0 | **FAIL** |

### CalTables (2/2 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `SNR_G55_10s-hanning.initPh` | 31,648 | 0 | 60,097 | 1.244e-05 | 2.972e-06 | pass |
| `SNR_G55_10s-hanning.initBP` | 92 | 0 | 11,289 | 2.384e-06 | 2.713e-06 | pass |

### Statistics / Summary Checks (`imstat` / flag summary, 2/2 passed)

| Check | Passed | Diffs |
| --- | --- | --- |
| `flag_summary_after_tfcrop` | pass | none |
| `flag_summary_final` | pass | none |

### Plot Comparisons (9/11 guide checks passed)

**Missing / failed native plots (2/11):**

| Expected Plot | CASA Exists | CASA Size | Native Exists | Notes |
| --- | --- | --- | --- | --- |
| `Elevation_vs_Time.png` | `True` | `751x567` | `False` | TaskParameterError: plotms refused its parameters: MeasurementSet figure export is pending #1032 |
| `flaggingreason_vs_time.png` | `True` | `1200x900` | `False` | MS figure export skipped/refused (`#1032`) |

<details>
<summary>Side-by-side plot gallery (9 images)</summary>

**`SNR_G55_10s_spw0_scan190.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g55_flagging/SNR_G55_10s_spw0_scan190.side_by_side.png" width="100%" alt="SNR_G55_10s_spw0_scan190.png side-by-side comparison">

**`SNR_G55_initBP.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g55_flagging/SNR_G55_initBP.side_by_side.png" width="100%" alt="SNR_G55_initBP.png side-by-side comparison">

**`SNR_G55_uvdist_amp.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g55_flagging/SNR_G55_uvdist_amp.side_by_side.png" width="100%" alt="SNR_G55_uvdist_amp.png side-by-side comparison">

**`amp_v_freq.afterHanning.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g55_flagging/amp_v_freq.afterHanning.side_by_side.png" width="100%" alt="amp_v_freq.afterHanning.png side-by-side comparison">

**`amp_v_freq.afterRFlag.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g55_flagging/amp_v_freq.afterRFlag.side_by_side.png" width="100%" alt="amp_v_freq.afterRFlag.png side-by-side comparison">

**`amp_v_freq.beforeHanning.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g55_flagging/amp_v_freq.beforeHanning.side_by_side.png" width="100%" alt="amp_v_freq.beforeHanning.png side-by-side comparison">

**`amp_v_freq.beforeRFlag.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g55_flagging/amp_v_freq.beforeRFlag.side_by_side.png" width="100%" alt="amp_v_freq.beforeRFlag.png side-by-side comparison">

**`amp_v_freq_after_tfcrop.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g55_flagging/amp_v_freq_after_tfcrop.side_by_side.png" width="100%" alt="amp_v_freq_after_tfcrop.png side-by-side comparison">

**`amp_v_freq_before_tfcrop.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g55_flagging/amp_v_freq_before_tfcrop.side_by_side.png" width="100%" alt="amp_v_freq_before_tfcrop.png side-by-side comparison">

</details>

## vla_g192_bandpass_slope

[CASA Guide (`oldid=42408`)](https://casaguides.nrao.edu/index.php/VLA_CASA_Bandpass_Slope) · [Back to summary table](#summary--timing)

- **Raw verdict:** `pass` | **Native build:** `development` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `625.24 s` vs Native `623.70 s` (ratio `1.00x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/G192/G192-BP.ms.tar.gz', 'filename': 'G192-BP.ms.tar.gz', 'sha256': '40a27f81c5cfaa7b8499447524bd5a712b0348052594ea361a9845a29d33cb61', 'extract': True, 'requires': ['G192-BP.ms']}`

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `2`, `2`, `1769355` | `2`, `2`, `1769355` |

### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `G192-BP.ms` | 1,769,355 | 0 | 0 | 452,020,202 | 0.0 | 0.0 | – | `DATA`=0.0, `MODEL_DATA`=6.774e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

### CalTables (9/9 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Passed |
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

### Statistics / Summary Checks (`imstat` / flag summary, 1/1 passed)

| Check | Passed | Diffs |
| --- | --- | --- |
| `fluxscale` | pass | none |

### Plot Comparisons (22/22 guide checks passed)

<details>
<summary>Side-by-side plot gallery (22 images)</summary>

**`G192-BP_3C147_model.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_3C147_model.side_by_side.png" width="100%" alt="G192-BP_3C147_model.png side-by-side comparison">

**`G192-BP_3c84_model.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_3c84_model.side_by_side.png" width="100%" alt="G192-BP_3c84_model.png side-by-side comparison">

**`G192-BP_cal.bp.redo_amp_high.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.bp.redo_amp_high.side_by_side.png" width="100%" alt="G192-BP_cal.bp.redo_amp_high.png side-by-side comparison">

**`G192-BP_cal.bp.redo_amp_low.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.bp.redo_amp_low.side_by_side.png" width="100%" alt="G192-BP_cal.bp.redo_amp_low.png side-by-side comparison">

**`G192-BP_cal.bp.redo_phase_high.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.bp.redo_phase_high.side_by_side.png" width="100%" alt="G192-BP_cal.bp.redo_phase_high.png side-by-side comparison">

**`G192-BP_cal.bp.redo_phase_low.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.bp.redo_phase_low.side_by_side.png" width="100%" alt="G192-BP_cal.bp.redo_phase_low.png side-by-side comparison">

**`G192-BP_cal.bp_amp_high.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.bp_amp_high.side_by_side.png" width="100%" alt="G192-BP_cal.bp_amp_high.png side-by-side comparison">

**`G192-BP_cal.bp_amp_low.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.bp_amp_low.side_by_side.png" width="100%" alt="G192-BP_cal.bp_amp_low.png side-by-side comparison">

**`G192-BP_cal.bp_phase_high.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.bp_phase_high.side_by_side.png" width="100%" alt="G192-BP_cal.bp_phase_high.png side-by-side comparison">

**`G192-BP_cal.bp_phase_low.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.bp_phase_low.side_by_side.png" width="100%" alt="G192-BP_cal.bp_phase_low.png side-by-side comparison">

**`G192-BP_cal.dly.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.dly.side_by_side.png" width="100%" alt="G192-BP_cal.dly.png side-by-side comparison">

**`G192-BP_cal.ign2_amp_bp.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign2_amp_bp.side_by_side.png" width="100%" alt="G192-BP_cal.ign2_amp_bp.png side-by-side comparison">

**`G192-BP_cal.ign2_amp_flx.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign2_amp_flx.side_by_side.png" width="100%" alt="G192-BP_cal.ign2_amp_flx.png side-by-side comparison">

**`G192-BP_cal.ign2_phase_bp.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign2_phase_bp.side_by_side.png" width="100%" alt="G192-BP_cal.ign2_phase_bp.png side-by-side comparison">

**`G192-BP_cal.ign2_phase_flx.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign2_phase_flx.side_by_side.png" width="100%" alt="G192-BP_cal.ign2_phase_flx.png side-by-side comparison">

**`G192-BP_cal.ign_p1.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p1.side_by_side.png" width="100%" alt="G192-BP_cal.ign_p1.png side-by-side comparison">

**`G192-BP_cal.ign_p1_Antennaea02@N56,ea03@N16,ea05@W08,ea06@N32,ea07@E40,ea09@E24,ea10@E32,ea11@W56,ea12@E08.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p1_Antennaea02%40N56%2Cea03%40N16%2Cea05%40W08%2Cea06%40N32%2Cea07%40E40%2Cea09%40E24%2Cea10%40E32%2Cea11%40W56%2Cea12%40E08.side_by_side.png" width="100%" alt="G192-BP_cal.ign_p1_Antennaea02@N56,ea03@N16,ea05@W08,ea06@N32,ea07@E40,ea09@E24,ea10@E32,ea11@W56,ea12@E08.png side-by-side comparison">

**`G192-BP_cal.ign_p2.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p2.side_by_side.png" width="100%" alt="G192-BP_cal.ign_p2.png side-by-side comparison">

**`G192-BP_cal.ign_p2_Antennaea14@W16,ea15@W72,ea16@N08,ea17@E48,ea18@E72,ea19@W64,ea20@N72,ea21@E64,ea22@N24.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p2_Antennaea14%40W16%2Cea15%40W72%2Cea16%40N08%2Cea17%40E48%2Cea18%40E72%2Cea19%40W64%2Cea20%40N72%2Cea21%40E64%2Cea22%40N24.side_by_side.png" width="100%" alt="G192-BP_cal.ign_p2_Antennaea14@W16,ea15@W72,ea16@N08,ea17@E48,ea18@E72,ea19@W64,ea20@N72,ea21@E64,ea22@N24.png side-by-side comparison">

**`G192-BP_cal.ign_p3.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p3.side_by_side.png" width="100%" alt="G192-BP_cal.ign_p3.png side-by-side comparison">

**`G192-BP_cal.ign_p3_Antennaea23@N64,ea24@W40,ea25@W48,ea26@W32,ea27@E16,ea28@N40.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_g192_bandpass_slope/G192-BP_cal.ign_p3_Antennaea23%40N64%2Cea24%40W40%2Cea25%40W48%2Cea26%40W32%2Cea27%40E16%2Cea28%40N40.side_by_side.png" width="100%" alt="G192-BP_cal.ign_p3_Antennaea23@N64,ea24@W40,ea25@W48,ea26@W32,ea27@E16,ea28@N40.png side-by-side comparison">

**`bandpass.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/vla_g192_bandpass_slope/bandpass.side_by_side.png" width="100%" alt="bandpass.png side-by-side comparison">

</details>

## vla_3c129_pband_continuum

[CASA Guide (`oldid=41952`)](https://casaguides.nrao.edu/index.php/VLA_Radio_galaxy_3C_129:_P-band_continuum_tutorial) · [3C129 P-band writeup](../../vla-3c129-pband.md) · [3C129 solve & smooth controls (JSON)](3c129-controls.json) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `30,305.57 s` vs Native `27,976.40 s` (ratio `0.92x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (2):** `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/Pband/P_band_3C129.tgz', 'filename': 'P_band_3C129.tgz', 'sha256': '552b8e2fbf91c043de447d0cc8b5ce3d1ab8e6965b14c97e82c9c9ac87236a82', 'extract': True, 'copy': False, 'requires': ['imag-test-copy.57080.956837025464']}`, `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/Pband/igsg0580.15i', 'filename': 'igsg0580.15i', 'sha256': '48f8cf44eb5f600ba196756a1a5e413709246865367dc01c53e6853d89cd6c92', 'extract': False, 'copy': False}`
- **Run note:** First rehearsal before the gain, time and smoothing fixes. The later import helper reproduced all 112 FLAG_CMD lines byte for byte. The missing plotants figure is optional. The independent calibration and image differences remain failures.

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `2`, `5`, `5077674` | `2`, `5`, `5077674` |

### MeasurementSets (1/3 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `3C129.ms` | 5,077,674 | 0 | 0 | 2,545,497,600 | 9.537e-07 | 7.540e-06 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=7.237e-08 | pass |
| `3C129_pband.ms` | 4,275,936 | 67,722,776 | 0 | 814,318,780 | 9.537e-07 | 7.540e-06 | false | `DATA`=0.0, `MODEL_DATA`=1.122e-19, `CORRECTED_DATA`=0.034192, `WEIGHT`=42.104170, `SIGMA`=0.0 | **FAIL** |
| `3C129_pband_target.ms` | 3,090,528 | 46,129,620 | 125,692 | 535,031,212 | 9.537e-07 | 7.540e-06 | false | `DATA`=0.016362, `MODEL_DATA`=0.069435, `CORRECTED_DATA`=0.017640, `WEIGHT`=0.058614, `SIGMA`=0.171368 | **FAIL** |

### CalTables (2/12 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `3C129_pband.antpos` | 27 | 0 | 81 | 0.0 | 0.0 | pass |
| `3C129_pband.tecim` | 19,089 | 0 | 19,089 | 4.957e-08 | 0.0 | pass |
| `3C129_pband.rq` | – | – | – | – | – | **FAIL** |
| `3C129_pband.G0` | 64,341 | 6,462 | 87,165 | 0.568919 | 0.093677 | **FAIL** |
| `3C129_pband.K0` | 405 | 18 | 658 | 0.832640 | 0.0 | **FAIL** |
| `3C129_pband.B0` | 405 | 4,211 | 71,459 | 0.563848 | 0.090683 | **FAIL** |
| `3C129_pband.K1` | – | – | – | – | – | **FAIL** |
| `3C129_pband.B1` | – | – | – | – | – | **FAIL** |
| `3C129_pband.G1` | – | – | – | – | – | **FAIL** |
| `3C129_pband.Gs1` | – | – | – | – | – | **FAIL** |
| `3C129_pband_target.ScG0` | 324 | 16 | 486 | 0.013094 | 0.098630 | **FAIL** |
| `3C129_pband_target.ScB0` | 162 | 663 | 29,271 | 0.053682 | 0.034646 | **FAIL** |

### Images (5/32 passed)

**Failing / non-matching image products (27/32):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `3C129_clean_sc0.alpha` | **FAIL** | 0.359853 | 1,111,124 | true | true | true | true | mask diffs=1,111,124 |
| `3C129_clean_sc0.alpha.error` | **FAIL** | 0.344287 | 1,111,124 | true | true | true | true | mask diffs=1,111,124 |
| `3C129_clean_sc0.image.tt0` | **FAIL** | 0.081302 | 0 | true | true | true | true | nrms=0.081302 |
| `3C129_clean_sc0.image.tt1` | **FAIL** | 0.318755 | 0 | true | true | true | true | nrms=0.318755 |
| `3C129_clean_sc0.model.tt0` | **FAIL** | 0.053493 | 0 | true | true | true | true | nrms=0.053493 |
| `3C129_clean_sc0.model.tt1` | **FAIL** | 0.285510 | 0 | true | true | true | true | nrms=0.285510 |
| `3C129_clean_sc0.psf.tt0` | **FAIL** | 0.057758 | 0 | true | true | true | true | nrms=0.057758 |
| `3C129_clean_sc0.psf.tt1` | **FAIL** | 0.143178 | 0 | true | true | true | true | nrms=0.143178 |
| `3C129_clean_sc0.psf.tt2` | **FAIL** | 0.142447 | 0 | true | true | true | true | nrms=0.142447 |
| `3C129_clean_sc0.residual.tt0` | **FAIL** | 0.220971 | 0 | true | true | true | true | nrms=0.220971 |
| `3C129_clean_sc0.residual.tt1` | **FAIL** | 0.337646 | 0 | true | true | true | true | nrms=0.337646 |
| `3C129_clean_sc0.sumwt.tt0` | **FAIL** | 0.008107 | 0 | true | true | true | true | nrms=0.008107 |
| `3C129_clean_sc0.sumwt.tt1` | **FAIL** | 0.001306 | 0 | true | true | true | true | nrms=0.001306 |
| `3C129_clean_sc0.sumwt.tt2` | **FAIL** | 0.007547 | 0 | true | true | true | true | nrms=0.007547 |
| `3C129_initial_clean.alpha` | **FAIL** | 0.321317 | 936,503 | true | true | true | true | mask diffs=936,503 |
| `3C129_initial_clean.alpha.error` | **FAIL** | 0.309106 | 936,503 | true | true | true | true | mask diffs=936,503 |
| `3C129_initial_clean.image.tt0` | **FAIL** | 0.070247 | 0 | true | true | true | true | nrms=0.070247 |
| `3C129_initial_clean.image.tt1` | **FAIL** | 0.281336 | 0 | true | true | true | true | nrms=0.281336 |
| `3C129_initial_clean.model.tt0` | **FAIL** | 0.046985 | 0 | true | true | true | true | nrms=0.046985 |
| `3C129_initial_clean.model.tt1` | **FAIL** | 0.280944 | 0 | true | true | true | true | nrms=0.280944 |
| `3C129_initial_clean.psf.tt0` | **FAIL** | 0.051237 | 0 | true | true | true | true | nrms=0.051237 |
| `3C129_initial_clean.psf.tt1` | **FAIL** | 0.131470 | 0 | true | true | true | true | nrms=0.131470 |
| `3C129_initial_clean.psf.tt2` | **FAIL** | 0.130597 | 0 | true | true | true | true | nrms=0.130597 |
| `3C129_initial_clean.residual.tt0` | **FAIL** | 0.185747 | 0 | true | true | true | true | nrms=0.185747 |
| `3C129_initial_clean.residual.tt1` | **FAIL** | 0.297782 | 0 | true | true | true | true | nrms=0.297782 |
| `3C129_initial_clean.sumwt.tt1` | **FAIL** | 0.022673 | 0 | true | true | true | true | nrms=0.022673 |
| `3C129_initial_clean.sumwt.tt2` | **FAIL** | 0.007307 | 0 | true | true | true | true | nrms=0.007307 |

<details>
<summary>All 32 image comparisons (5/32 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `3C129_clean_sc0.alpha` | **FAIL** | 0.359853 | 1,111,124 | true | true | true | true | mask diffs=1,111,124 |
| `3C129_clean_sc0.alpha.error` | **FAIL** | 0.344287 | 1,111,124 | true | true | true | true | mask diffs=1,111,124 |
| `3C129_clean_sc0.image.tt0` | **FAIL** | 0.081302 | 0 | true | true | true | true | nrms=0.081302 |
| `3C129_clean_sc0.image.tt1` | **FAIL** | 0.318755 | 0 | true | true | true | true | nrms=0.318755 |
| `3C129_clean_sc0.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.model.tt0` | **FAIL** | 0.053493 | 0 | true | true | true | true | nrms=0.053493 |
| `3C129_clean_sc0.model.tt1` | **FAIL** | 0.285510 | 0 | true | true | true | true | nrms=0.285510 |
| `3C129_clean_sc0.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.psf.tt0` | **FAIL** | 0.057758 | 0 | true | true | true | true | nrms=0.057758 |
| `3C129_clean_sc0.psf.tt1` | **FAIL** | 0.143178 | 0 | true | true | true | true | nrms=0.143178 |
| `3C129_clean_sc0.psf.tt2` | **FAIL** | 0.142447 | 0 | true | true | true | true | nrms=0.142447 |
| `3C129_clean_sc0.residual.tt0` | **FAIL** | 0.220971 | 0 | true | true | true | true | nrms=0.220971 |
| `3C129_clean_sc0.residual.tt1` | **FAIL** | 0.337646 | 0 | true | true | true | true | nrms=0.337646 |
| `3C129_clean_sc0.sumwt.tt0` | **FAIL** | 0.008107 | 0 | true | true | true | true | nrms=0.008107 |
| `3C129_clean_sc0.sumwt.tt1` | **FAIL** | 0.001306 | 0 | true | true | true | true | nrms=0.001306 |
| `3C129_clean_sc0.sumwt.tt2` | **FAIL** | 0.007547 | 0 | true | true | true | true | nrms=0.007547 |
| `3C129_initial_clean.alpha` | **FAIL** | 0.321317 | 936,503 | true | true | true | true | mask diffs=936,503 |
| `3C129_initial_clean.alpha.error` | **FAIL** | 0.309106 | 936,503 | true | true | true | true | mask diffs=936,503 |
| `3C129_initial_clean.image.tt0` | **FAIL** | 0.070247 | 0 | true | true | true | true | nrms=0.070247 |
| `3C129_initial_clean.image.tt1` | **FAIL** | 0.281336 | 0 | true | true | true | true | nrms=0.281336 |
| `3C129_initial_clean.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C129_initial_clean.model.tt0` | **FAIL** | 0.046985 | 0 | true | true | true | true | nrms=0.046985 |
| `3C129_initial_clean.model.tt1` | **FAIL** | 0.280944 | 0 | true | true | true | true | nrms=0.280944 |
| `3C129_initial_clean.pb.tt0` | pass | 0.0 | 0 | true | true | true | true |  |
| `3C129_initial_clean.psf.tt0` | **FAIL** | 0.051237 | 0 | true | true | true | true | nrms=0.051237 |
| `3C129_initial_clean.psf.tt1` | **FAIL** | 0.131470 | 0 | true | true | true | true | nrms=0.131470 |
| `3C129_initial_clean.psf.tt2` | **FAIL** | 0.130597 | 0 | true | true | true | true | nrms=0.130597 |
| `3C129_initial_clean.residual.tt0` | **FAIL** | 0.185747 | 0 | true | true | true | true | nrms=0.185747 |
| `3C129_initial_clean.residual.tt1` | **FAIL** | 0.297782 | 0 | true | true | true | true | nrms=0.297782 |
| `3C129_initial_clean.sumwt.tt0` | pass | 9.758e-04 | 0 | true | true | true | true |  |
| `3C129_initial_clean.sumwt.tt1` | **FAIL** | 0.022673 | 0 | true | true | true | true | nrms=0.022673 |
| `3C129_initial_clean.sumwt.tt2` | **FAIL** | 0.007307 | 0 | true | true | true | true | nrms=0.007307 |

</details>

### Plot Comparisons (22/23 guide checks passed)

**Missing / failed native plots (1/23):**

| Expected Plot | CASA Exists | CASA Size | Native Exists | Notes |
| --- | --- | --- | --- | --- |
| `3C129_pband_plotants.png` | `True` | `640x480` | `False` | optional `plotants` figure |

<details>
<summary>Side-by-side plot gallery (22 images)</summary>

**`3C129_pband.ms.IGS_TEC_at_site.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband.ms.IGS_TEC_at_site.side_by_side.png" width="100%" alt="3C129_pband.ms.IGS_TEC_at_site.png side-by-side comparison">

**`3C129_pband_3C147_prebp.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp.side_by_side.png" width="100%" alt="3C129_pband_3C147_prebp.png side-by-side comparison">

**`3C129_pband_3C147_prebp_Baselineea01@N12_with_ea02@N16_559m.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_Baselineea01%40N12_with_ea02%40N16_559m.side_by_side.png" width="100%" alt="3C129_pband_3C147_prebp_Baselineea01@N12_with_ea02@N16_559m.png side-by-side comparison">

**`3C129_pband_3C147_prebp_hanning.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning.side_by_side.png" width="100%" alt="3C129_pband_3C147_prebp_hanning.png side-by-side comparison">

**`3C129_pband_3C147_prebp_hanning_Baselineea01@N12_with_ea02@N16_559m.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_Baselineea01%40N12_with_ea02%40N16_559m.side_by_side.png" width="100%" alt="3C129_pband_3C147_prebp_hanning_Baselineea01@N12_with_ea02@N16_559m.png side-by-side comparison">

**`3C129_pband_3C147_prebp_hanning_automatic.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_automatic.side_by_side.png" width="100%" alt="3C129_pband_3C147_prebp_hanning_automatic.png side-by-side comparison">

**`3C129_pband_3C147_prebp_hanning_automatic_Baselineea01@N12_with_ea02@N16_559m.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_automatic_Baselineea01%40N12_with_ea02%40N16_559m.side_by_side.png" width="100%" alt="3C129_pband_3C147_prebp_hanning_automatic_Baselineea01@N12_with_ea02@N16_559m.png side-by-side comparison">

**`3C129_pband_B1_amp.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_B1_amp.side_by_side.png" width="100%" alt="3C129_pband_B1_amp.png side-by-side comparison">

**`3C129_pband_B1_amp_Antennaea01@N12.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_B1_amp_Antennaea01%40N12.side_by_side.png" width="100%" alt="3C129_pband_B1_amp_Antennaea01@N12.png side-by-side comparison">

**`3C129_pband_B1_phase.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_B1_phase.side_by_side.png" width="100%" alt="3C129_pband_B1_phase.png side-by-side comparison">

**`3C129_pband_B1_phase_Antennaea01@N12.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_B1_phase_Antennaea01%40N12.side_by_side.png" width="100%" alt="3C129_pband_B1_phase_Antennaea01@N12.png side-by-side comparison">

**`3C129_pband_G1_amp.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_G1_amp.side_by_side.png" width="100%" alt="3C129_pband_G1_amp.png side-by-side comparison">

**`3C129_pband_G1_amp_Antennaea01@N12.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_G1_amp_Antennaea01%40N12.side_by_side.png" width="100%" alt="3C129_pband_G1_amp_Antennaea01@N12.png side-by-side comparison">

**`3C129_pband_G1_phase.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_G1_phase.side_by_side.png" width="100%" alt="3C129_pband_G1_phase.png side-by-side comparison">

**`3C129_pband_G1_phase_Antennaea01@N12.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_G1_phase_Antennaea01%40N12.side_by_side.png" width="100%" alt="3C129_pband_G1_phase_Antennaea01@N12.png side-by-side comparison">

**`3C129_pband_Gs1_amp.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_Gs1_amp.side_by_side.png" width="100%" alt="3C129_pband_Gs1_amp.png side-by-side comparison">

**`3C129_pband_Gs1_amp_Antennaea01@N12.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_Gs1_amp_Antennaea01%40N12.side_by_side.png" width="100%" alt="3C129_pband_Gs1_amp_Antennaea01@N12.png side-by-side comparison">

**`3C129_pband_Gs1_phase.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_Gs1_phase.side_by_side.png" width="100%" alt="3C129_pband_Gs1_phase.png side-by-side comparison">

**`3C129_pband_Gs1_phase_Antennaea01@N12.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_Gs1_phase_Antennaea01%40N12.side_by_side.png" width="100%" alt="3C129_pband_Gs1_phase_Antennaea01@N12.png side-by-side comparison">

**`3C129_pband_K1_delay.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_3c129_pband_continuum/3C129_pband_K1_delay.side_by_side.png" width="100%" alt="3C129_pband_K1_delay.png side-by-side comparison">

**`3C147_postbandpass_rflag.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c129_pband_continuum/3C147_postbandpass_rflag.side_by_side.png" width="100%" alt="3C147_postbandpass_rflag.png side-by-side comparison">

**`3C147_postbandpass_rflag_Baselineea01@N12_with_ea02@N16_559m.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_3c129_pband_continuum/3C147_postbandpass_rflag_Baselineea01%40N12_with_ea02%40N16_559m.side_by_side.png" width="100%" alt="3C147_postbandpass_rflag_Baselineea01@N12_with_ea02@N16_559m.png side-by-side comparison">

</details>

## vla_mg0414_pband_line

[CASA Guide (`oldid=42234`)](https://casaguides.nrao.edu/index.php?title=MG0414%2B0534_P-band_Spectral_Line_Tutorial) · [MG0414 weighting & revised a523333b1 cube note](mg0414-weighting.md) · [MG0414 beam & cube metrics (JSON)](mg0414-beams.json) · [MG0414 NRAO baseline records (JSON)](mg0414-inputs.json) · [MG0414 controls (JSON)](mg0414-controls.json) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `700500667044b036abb045d4025b1ca7cf2914f7` (macOS arm64 installed Python 3.12 wheel) | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `5,211.41 s` vs Native `4,424.75 s` (ratio `0.85x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (2):** `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/MG0414/MG0414_d1_data.ms.tgz', 'filename': 'MG0414_d1_data.ms.tgz', 'sha256': '06c1bb339c0b824d10d7948d20f67e77519d914c11e9dba3c2cb7adef2a6503b', 'extract': True, 'copy': False, 'requires': ['MG0414_d1_data.ms']}`, `{'kind': 'tar', 'url': 'https://casa.nrao.edu/Data/EVLA/MG0414/igsg2580.16i', 'filename': 'igsg2580.16i', 'sha256': 'afc89b615b5990b7dcae49f0a4d71cc6a9157dd500a9d754a75afc30f9d0d2e4', 'extract': False, 'copy': False}`
- **Run note:** Same pinned NRAO baseline records served to both engines. Elapsed times include storage contention. Earlier network interruptions are excluded.
- **Comparison task refusals/errors:**
  - `native/task_gaps/tclean_line_cube`: `TaskExecutionError: tclean failed: native imaging run refused: products needs 483484505035 bytes but the resource policy leaves 11738321329 free`

### `listobs` Check

- **Passed:** `True`

| Key | CASA (`fields`, `scans`, `rows`) | Native (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `2`, `10`, `1179738` | `2`, `10`, `1179738` |

### MeasurementSets (1/5 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `MG0414_d1_data.ms` | 1,179,738 | 0 | 0 | 1,781,452,400 | 0.0 | 0.0 | – | `DATA`=0.0, `MODEL_DATA`=1.168e-11, `CORRECTED_DATA`=2.150e-04, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `MG0414_d1_calibrated.ms` | 905,179 | 0 | 0 | 812,850,742 | 0.0 | 0.0 | – | `DATA`=1.919e-04, `MODEL_DATA`=0.013396, `CORRECTED_DATA`=1.942e-04, `WEIGHT`=2.144e-07, `SIGMA`=0.0 | **FAIL** |
| `MG0414_d1_sc1.ms` | 905,179 | 0 | 0 | 812,038,052 | 0.0 | 0.0 | – | `DATA`=1.937e-04, `MODEL_DATA`=0.002368, `CORRECTED_DATA`=1.914e-04, `WEIGHT`=2.931e-07, `SIGMA`=1.128e-07 | **FAIL** |
| `MG0414_d1_sc2.ms` | 904,274 | 0 | 0 | 811,906,046 | 0.0 | 0.0 | – | `DATA`=1.913e-04, `MODEL_DATA`=0.001816, `CORRECTED_DATA`=1.918e-04, `WEIGHT`=3.061e-05, `SIGMA`=1.524e-07 | **FAIL** |
| `MG0414_d1_sc3ap.ms` | 904,127 | 15,260 | 0 | 666,711,720 | 0.0 | 0.0 | – | `DATA`=7.752e-05, `WEIGHT`=3.110e-05, `SIGMA`=1.680e-05 | **FAIL** |

### CalTables (10/12 passed)

| CalTable | Rows | Flag Diffs | Common Unflagged | `CPARAM` NRMS | `SNR` NRMS | Passed |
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
| `sc1.gcal` | 3,537 | 0 | 6,812 | 0.001447 | 5.124e-04 | **FAIL** |
| `sc2.gcal` | 7,047 | 0 | 13,548 | 0.001379 | 2.203e-05 | **FAIL** |
| `sc3ap.gcal` | 7,047 | 0 | 13,548 | 3.655e-05 | 1.239e-05 | pass |

### Images (9/36 passed)

**Failing / non-matching image products (27/36):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `MG0414_d1_cont_R03.image` | **FAIL** | 0.107854 | 0 | true | true | true | true | nrms=0.107854 |
| `MG0414_d1_cont_R03.model` | **FAIL** | 0.015358 | 0 | true | true | true | true | nrms=0.015358 |
| `MG0414_d1_cont_R03.psf` | **FAIL** | 0.116957 | 0 | true | true | true | true | nrms=0.116957 |
| `MG0414_d1_cont_R03.residual` | **FAIL** | 0.120322 | 0 | true | true | true | true | nrms=0.120322 |
| `MG0414_d1_cont_R03.sumwt` | **FAIL** | 0.362582 | 0 | true | true | true | true | nrms=0.362582 |
| `MG0414_d1_cont_sc1.R03.image` | **FAIL** | 0.067418 | 0 | true | true | true | true | nrms=0.067418 |
| `MG0414_d1_cont_sc1.R03.model` | **FAIL** | 0.001926 | 0 | true | true | true | true | nrms=0.001926 |
| `MG0414_d1_cont_sc1.R03.psf` | **FAIL** | 0.116957 | 0 | true | true | true | true | nrms=0.116957 |
| `MG0414_d1_cont_sc1.R03.residual` | **FAIL** | 0.119645 | 0 | true | true | true | true | nrms=0.119645 |
| `MG0414_d1_cont_sc1.R03.sumwt` | **FAIL** | 0.362582 | 0 | true | true | true | true | nrms=0.362582 |
| `MG0414_d1_cont_sc2_R03.image` | **FAIL** | 0.061423 | 0 | true | true | true | true | nrms=0.061423 |
| `MG0414_d1_cont_sc2_R03.model` | **FAIL** | 0.001512 | 0 | true | true | true | true | nrms=0.001512 |
| `MG0414_d1_cont_sc2_R03.psf` | **FAIL** | 0.116969 | 0 | true | true | true | true | nrms=0.116969 |
| `MG0414_d1_cont_sc2_R03.residual` | **FAIL** | 0.131155 | 0 | true | true | true | true | nrms=0.131155 |
| `MG0414_d1_cont_sc2_R03.sumwt` | **FAIL** | 0.362559 | 0 | true | true | true | true | nrms=0.362559 |
| `MG0414_d1_cont_sc3ap_R03.image` | **FAIL** | 0.051784 | 0 | true | true | true | true | nrms=0.051784 |
| `MG0414_d1_cont_sc3ap_R03.psf` | **FAIL** | 0.091436 | 0 | true | true | true | true | nrms=0.091436 |
| `MG0414_d1_cont_sc3ap_R03.residual` | **FAIL** | 0.108835 | 0 | true | true | true | true | nrms=0.108835 |
| `MG0414_d1_cont_sc3ap_R03.sumwt` | **FAIL** | 0.266509 | 0 | true | true | true | true | nrms=0.266509 |
| `MG0414_d1_line_sc3ap_vel_R03.image` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.image.pbcor` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.mask` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.model` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.pb` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.psf` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.residual` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.sumwt` | **FAIL** | – | – | – | – | – | – | missing in native |

<details>
<summary>All 36 image comparisons (9/36 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `MG0414_d1_cont_R03.image` | **FAIL** | 0.107854 | 0 | true | true | true | true | nrms=0.107854 |
| `MG0414_d1_cont_R03.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.model` | **FAIL** | 0.015358 | 0 | true | true | true | true | nrms=0.015358 |
| `MG0414_d1_cont_R03.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.psf` | **FAIL** | 0.116957 | 0 | true | true | true | true | nrms=0.116957 |
| `MG0414_d1_cont_R03.residual` | **FAIL** | 0.120322 | 0 | true | true | true | true | nrms=0.120322 |
| `MG0414_d1_cont_R03.sumwt` | **FAIL** | 0.362582 | 0 | true | true | true | true | nrms=0.362582 |
| `MG0414_d1_cont_sc1.R03.image` | **FAIL** | 0.067418 | 0 | true | true | true | true | nrms=0.067418 |
| `MG0414_d1_cont_sc1.R03.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.model` | **FAIL** | 0.001926 | 0 | true | true | true | true | nrms=0.001926 |
| `MG0414_d1_cont_sc1.R03.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.psf` | **FAIL** | 0.116957 | 0 | true | true | true | true | nrms=0.116957 |
| `MG0414_d1_cont_sc1.R03.residual` | **FAIL** | 0.119645 | 0 | true | true | true | true | nrms=0.119645 |
| `MG0414_d1_cont_sc1.R03.sumwt` | **FAIL** | 0.362582 | 0 | true | true | true | true | nrms=0.362582 |
| `MG0414_d1_cont_sc2_R03.image` | **FAIL** | 0.061423 | 0 | true | true | true | true | nrms=0.061423 |
| `MG0414_d1_cont_sc2_R03.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.model` | **FAIL** | 0.001512 | 0 | true | true | true | true | nrms=0.001512 |
| `MG0414_d1_cont_sc2_R03.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.psf` | **FAIL** | 0.116969 | 0 | true | true | true | true | nrms=0.116969 |
| `MG0414_d1_cont_sc2_R03.residual` | **FAIL** | 0.131155 | 0 | true | true | true | true | nrms=0.131155 |
| `MG0414_d1_cont_sc2_R03.sumwt` | **FAIL** | 0.362559 | 0 | true | true | true | true | nrms=0.362559 |
| `MG0414_d1_cont_sc3ap_R03.image` | **FAIL** | 0.051784 | 0 | true | true | true | true | nrms=0.051784 |
| `MG0414_d1_cont_sc3ap_R03.mask` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.model` | pass | 9.173e-04 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.psf` | **FAIL** | 0.091436 | 0 | true | true | true | true | nrms=0.091436 |
| `MG0414_d1_cont_sc3ap_R03.residual` | **FAIL** | 0.108835 | 0 | true | true | true | true | nrms=0.108835 |
| `MG0414_d1_cont_sc3ap_R03.sumwt` | **FAIL** | 0.266509 | 0 | true | true | true | true | nrms=0.266509 |
| `MG0414_d1_line_sc3ap_vel_R03.image` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.image.pbcor` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.mask` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.model` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.pb` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.psf` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.residual` | **FAIL** | – | – | – | – | – | – | missing in native |
| `MG0414_d1_line_sc3ap_vel_R03.sumwt` | **FAIL** | – | – | – | – | – | – | missing in native |

</details>

### Revised `a523333b1` Unmodified Final Cube Control

While the full-guide rehearsal above ran on `700500667044b036abb045d4025b1ca7cf2914f7` (stopping at `tclean_line_cube` on the resource-policy preflight: `483,484,505,035` B needed vs `11,738,321,329` B free), the revised RC3 candidate `a523333b1` (`casa_rs_python-1.0.0rc3-cp312-cp312-macosx_11_0_arm64.whl`) subsequently completed the **unmodified** final line cube call in [mg0414-beams.json](mg0414-beams.json) / [mg0414-weighting.md](mg0414-weighting.md#unmodified-last-call-on-the-revised-release-candidate-a523333b1):

- **Execution:** exit `0`, `796.7606 s` compute (`796.8897 s` wall), `iterations = 18,754`, `major_cycles = 5`, `stop = "threshold"` (`stopcode=2`, `cyclethreshold=0.016464` Jy/beam), `ru_maxrss = 3,881,385,984` B (`ps_peak = 3,581,493,248` B).
- **Per-channel restoring beams:** `466/466` channels exact `float32` match against CASA `fitPsfBeam` across `.psf`, `.image`, and `.image.pbcor` (`449` non-blank planes, `17` blank planes `51..59` & `148..155`; max `float64` diffs `1.78e-15` arcsec major / `0.0` minor / `2.84e-14` deg PA).

| Cube Product | Common Native MS NRMS | Common Pass | Separate CASA Guide Inputs NRMS | Separate Pass | Separate Planes > 0.001 |
| --- | ---: | --- | ---: | --- | ---: |
| `image` | 9.653e-05 | pass | 4.033e-04 | pass | 15/449 |
| `image.pbcor` | 9.657e-05 | pass | 4.034e-04 | pass | 15/449 |
| `mask` | 0.0 | pass | 0.0 | pass | 0/449 |
| `model` | 3.478e-04 | pass | 0.003129 | **FAIL** | 214/449 |
| `pb` | 0.0 | pass | 0.0 | pass | 0/449 |
| `psf` | 1.730e-05 | pass | 4.532e-05 | pass | 0/449 |
| `residual` | 6.345e-04 | pass | 0.003033 | **FAIL** | 235/449 |
| `sumwt` | 2.125e-06 | pass | 1.466e-04 | **FAIL** | 4/449 |

- **Channel 277 peak pixel `[131, 130]`:** Common MS gave CASA `3.1046631` vs Native `3.1046634` Jy/beam (`spectrum_nrms = 2.200e-06`); separate guide inputs gave CASA `3.1045778` vs Native `3.1046634` Jy/beam (`spectrum_nrms = 2.483e-05`). Model/residual/sumwt differences on separate guide inputs reflect retained upstream calibration/flag differences prior to the cube call.

**Revised `a523333b1` Final Cube Cutout & Spectrum (`1676x1128` px):**

<img src="plots/vla_mg0414_pband_line/MG0414_a523333b1_cube_spectrum_and_ch277.side_by_side.png" width="100%" alt="MG0414 a523333b1 final cube channel 277 and spectrum side-by-side comparison">

### Plot Comparisons (14/14 guide checks passed + 1 revised `a523333b1` cube figure)

<details>
<summary>Side-by-side plot gallery (15 images)</summary>

**Revised `a523333b1` final cube: channel 277 cutout, difference, and peak-pixel spectrum** — Combined figure `1676x1128` px (also shown above in Revised `a523333b1` section)

<img src="plots/vla_mg0414_pband_line/MG0414_a523333b1_cube_spectrum_and_ch277.side_by_side.png" width="100%" alt="Revised `a523333b1` final cube: channel 277 cutout, difference, and peak-pixel spectrum side-by-side comparison">

**`MG0414_d1_data.ms.IGS_TEC_at_site.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/vla_mg0414_pband_line/MG0414_d1_data.ms.IGS_TEC_at_site.side_by_side.png" width="100%" alt="MG0414_d1_data.ms.IGS_TEC_at_site.png side-by-side comparison">

**`MG0414_d1_data.ms/.IGS_TEC_at_site.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/vla_mg0414_pband_line/MG0414_d1_data.ms__.IGS_TEC_at_site.side_by_side.png" width="100%" alt="MG0414_d1_data.ms/.IGS_TEC_at_site.png side-by-side comparison">

**`plotms_3C48_corr_amp_freq.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_corr_amp_freq.side_by_side.png" width="100%" alt="plotms_3C48_corr_amp_freq.png side-by-side comparison">

**`plotms_3C48_corr_amp_time.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_corr_amp_time.side_by_side.png" width="100%" alt="plotms_3C48_corr_amp_time.png side-by-side comparison">

**`plotms_3C48_corr_amp_time_post_ea17.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_corr_amp_time_post_ea17.side_by_side.png" width="100%" alt="plotms_3C48_corr_amp_time_post_ea17.png side-by-side comparison">

**`plotms_3C48_corr_phase_freq.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_corr_phase_freq.side_by_side.png" width="100%" alt="plotms_3C48_corr_phase_freq.png side-by-side comparison">

**`plotms_3C48_corr_phase_time.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_corr_phase_time.side_by_side.png" width="100%" alt="plotms_3C48_corr_phase_time.png side-by-side comparison">

**`plotms_3C48_preapply_amp.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_preapply_amp.side_by_side.png" width="100%" alt="plotms_3C48_preapply_amp.png side-by-side comparison">

**`plotms_3C48_preapply_amp_time.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_preapply_amp_time.side_by_side.png" width="100%" alt="plotms_3C48_preapply_amp_time.png side-by-side comparison">

**`plotms_3C48_preapply_phase.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_preapply_phase.side_by_side.png" width="100%" alt="plotms_3C48_preapply_phase.png side-by-side comparison">

**`plotms_3C48_preapply_scanphase.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_3C48_preapply_scanphase.side_by_side.png" width="100%" alt="plotms_3C48_preapply_scanphase.png side-by-side comparison">

**`plotms_delays_cal.png`** — CASA `751x567` px · Native `640x480` px · Combined `1556x663` px

<img src="plots/vla_mg0414_pband_line/plotms_delays_cal.side_by_side.png" width="100%" alt="plotms_delays_cal.png side-by-side comparison">

**`plotms_ea01_post_flag.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_ea01_post_flag.side_by_side.png" width="100%" alt="plotms_ea01_post_flag.png side-by-side comparison">

**`plotms_ea01_pre_flag.png`** — CASA `751x567` px · Native `751x567` px · Combined `1551x663` px

<img src="plots/vla_mg0414_pband_line/plotms_ea01_pre_flag.side_by_side.png" width="100%" alt="plotms_ea01_pre_flag.png side-by-side comparison">

</details>

## sim_alma_ppdisk

[CASA Guide (`oldid=41893`)](https://casaguides.nrao.edu/index.php/Protoplanetary_Disk_Simulation_CASA_6.6.6) · [ALMA protoplanetary disk simulation writeup](../../ppdisk-alma.md) · [PPDisk image comparison figure](../../ppdisk-alma/image-comparison.png) · [PPDisk numerical differences figure](../../ppdisk-alma/numerical-differences.png) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `14.88 s` vs Native `10.66 s` (ratio `0.72x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (2):** `{'kind': 'repo_file', 'repo_path': 'libs/casacore/casa-images/tests/data/ppdisk672_GHz_50pc.fits', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/sim_inputs/ppdisk672_GHz_50pc.fits', 'filename': 'ppdisk672_GHz_50pc.fits', 'sha256': 'e4416bfa0732251d5a7fef48e6c6f9cf8426de264626b63e7ad42fa76faef70e'}`, `{'kind': 'repo_file', 'repo_path': 'libs/casa/casa-simulation/tests/data/readantenna/alma.out20.cfg', 'filename': 'alma.out20.cfg', 'sha256': '65b7e6a2f33bdb0d8cac21fd2c8e3710f43adcc371479d1c2ef0f1773dccbe8f'}`

### MeasurementSet Summary (`measurement_set`)

| Field | Value |
| --- | --- |
| `rows` | `147,000` |
| `data_nrms` | `2.311e-07` |
| `uvw_max_m` | `3.219e-07` |
| `flags_weights_sigma` | `exact` |
| `time_reference` | `UTC` |
| `time_max_abs_s` | `{"TIME": 9.5367431640625e-07, "TIME_CENTROID": 9.5367431640625e-07}` |

### Images (11/15 passed)

**Failing / non-matching image products (4/15):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `model` | **FAIL** | 0.014637 | 0 | – | true | – | – | nrms=0.014637 |
| `residual` | **FAIL** | 0.037197 | 0 | – | true | – | – | nrms=0.037197 |
| `diff` | **FAIL** | 0.001648 | 0 | – | true | – | – | nrms=0.001648 |
| `fidelity` | **FAIL** | 0.001396 | 0 | – | true | – | – | nrms=0.001396 |

<details>
<summary>All 15 image comparisons (11/15 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `skymodel` | pass | 0.0 | 0 | – | true | – | – |  |
| `skymodel.flat` | pass | 0.0 | 0 | – | true | – | – |  |
| `psf` | pass | 1.255e-06 | 0 | – | true | – | – |  |
| `model` | **FAIL** | 0.014637 | 0 | – | true | – | – | nrms=0.014637 |
| `residual` | **FAIL** | 0.037197 | 0 | – | true | – | – | nrms=0.037197 |
| `image` | pass | 8.822e-05 | 0 | – | true | – | – |  |
| `pb` | pass | 0.0 | 0 | – | true | – | – |  |
| `image.pbcor` | pass | 8.823e-05 | 0 | – | true | – | – |  |
| `sumwt` | pass | 0.0 | 0 | – | true | – | – |  |
| `mask` | pass | 0.0 | 0 | – | true | – | – |  |
| `image.flat` | pass | 8.822e-05 | 0 | – | true | – | – |  |
| `skymodel.flat.regrid` | pass | 2.619e-08 | 0 | – | true | – | – |  |
| `skymodel.flat.regrid.conv` | pass | 1.498e-07 | 0 | – | true | – | – |  |
| `diff` | **FAIL** | 0.001648 | 0 | – | true | – | – | nrms=0.001648 |
| `fidelity` | **FAIL** | 0.001396 | 0 | – | true | – | – | nrms=0.001396 |

</details>

### Plot Comparisons (4/4 guide checks passed)

<details>
<summary>Side-by-side plot gallery (4 images)</summary>

**`psim2/psim2.alma.out20.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_ppdisk/psim2__psim2.alma.out20.analysis.side_by_side.png" width="100%" alt="psim2/psim2.alma.out20.analysis.png side-by-side comparison">

**`psim2/psim2.alma.out20.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_ppdisk/psim2__psim2.alma.out20.image.side_by_side.png" width="100%" alt="psim2/psim2.alma.out20.image.png side-by-side comparison">

**`psim2/psim2.alma.out20.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_ppdisk/psim2__psim2.alma.out20.observe.side_by_side.png" width="100%" alt="psim2/psim2.alma.out20.observe.png side-by-side comparison">

**`psim2/psim2.alma.out20.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_ppdisk/psim2__psim2.alma.out20.skymodel.side_by_side.png" width="100%" alt="psim2/psim2.alma.out20.skymodel.png side-by-side comparison">

</details>

## sim_vla_ppdisk

[CASA Guide (`oldid=41904`)](https://casaguides.nrao.edu/index.php?title=Protoplanetary_Disk_Simulation_-_VLA-CASA6.7.2) · [Back to summary table](#summary--timing)

- **Raw verdict:** `pass` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `612.20 s` vs Native `248.22 s` (ratio `0.41x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'repo_file', 'repo_path': 'libs/casacore/casa-images/tests/data/ppdisk672_GHz_50pc.fits', 'url': 'https://casa.nrao.edu/Data/EVLA/simulation/ppdisk672_GHz_50pc.fits', 'filename': 'ppdisk672_GHz_50pc.fits', 'sha256': 'e4416bfa0732251d5a7fef48e6c6f9cf8426de264626b63e7ad42fa76faef70e'}`

### MeasurementSets (14/14 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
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

### Images (134/134 passed)

<details>
<summary>All 134 image comparisons (134/134 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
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
| `psimvla3/psimvla3.vla.a.noisy.diff` | pass | 1.422133 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.fidelity` | pass | 0.636369 | 0 | true | false | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.image` | pass | 0.509815 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.image.flat` | pass | 0.509815 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla3/psimvla3.vla.a.noisy.model` | pass | 1.419319 | 0 | true | true | – | true |  |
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
| `psimvla4/psimvla4.vla.a.noisy.model` | pass | 1.344618 | 0 | true | true | – | true |  |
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
| `psimvla5/psimvla5.vla.a.noisy.model` | pass | 1.293481 | 0 | true | true | – | true |  |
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
| `psimvla7/psimvla7.vla.a.noisy.diff` | pass | 1.110931 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.fidelity` | pass | 0.575553 | 0 | true | false | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.image` | pass | 0.055165 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.image.flat` | pass | 0.055165 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.model` | pass | 1.263895 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.noisy.psf` | pass | 2.482e-06 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.noisy.residual` | pass | 0.970082 | 0 | true | true | – | true |  |
| `psimvla7/psimvla7.vla.a.noisy.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.quick.psf` | pass | 1.643e-07 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.skymodel` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.skymodel.flat` | pass | 0.0 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.skymodel.flat.regrid` | pass | 2.852e-08 | 0 | true | true | true | true |  |
| `psimvla7/psimvla7.vla.a.skymodel.flat.regrid.conv` | pass | 3.464e-07 | 0 | true | true | true | true |  |
| `psim3-bigimage.image` | pass | 1.009333 | 0 | true | true | – | true |  |
| `psim3-bigimage.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psim3-bigimage.model` | pass | 1.408149 | 0 | true | true | – | true |  |
| `psim3-bigimage.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psim3-bigimage.psf` | pass | 2.242e-06 | 0 | true | true | true | true |  |
| `psim3-bigimage.residual` | pass | 1.305753 | 0 | true | true | – | true |  |
| `psim3-bigimage.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |
| `psim5-bigimage.image` | pass | 0.120033 | 0 | true | true | – | true |  |
| `psim5-bigimage.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `psim5-bigimage.model` | pass | 1.334781 | 0 | true | true | – | true |  |
| `psim5-bigimage.pb` | pass | 0.0 | 0 | true | true | true | true |  |
| `psim5-bigimage.psf` | pass | 2.372e-06 | 0 | true | true | true | true |  |
| `psim5-bigimage.residual` | pass | 0.814214 | 0 | true | true | – | true |  |
| `psim5-bigimage.sumwt` | pass | 0.0 | 0 | true | true | true | true |  |

</details>

### Plot Comparisons (29/29 guide checks passed)

<details>
<summary>Side-by-side plot gallery (29 images)</summary>

**`psimvla1/psimvla1.vla.a.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla1__psimvla1.vla.a.analysis.side_by_side.png" width="100%" alt="psimvla1/psimvla1.vla.a.analysis.png side-by-side comparison">

**`psimvla1/psimvla1.vla.a.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla1__psimvla1.vla.a.image.side_by_side.png" width="100%" alt="psimvla1/psimvla1.vla.a.image.png side-by-side comparison">

**`psimvla1/psimvla1.vla.a.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla1__psimvla1.vla.a.observe.side_by_side.png" width="100%" alt="psimvla1/psimvla1.vla.a.observe.png side-by-side comparison">

**`psimvla1/psimvla1.vla.a.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla1__psimvla1.vla.a.skymodel.side_by_side.png" width="100%" alt="psimvla1/psimvla1.vla.a.skymodel.png side-by-side comparison">

**`psimvla2/psimvla2.vla.a.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla2__psimvla2.vla.a.analysis.side_by_side.png" width="100%" alt="psimvla2/psimvla2.vla.a.analysis.png side-by-side comparison">

**`psimvla2/psimvla2.vla.a.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla2__psimvla2.vla.a.image.side_by_side.png" width="100%" alt="psimvla2/psimvla2.vla.a.image.png side-by-side comparison">

**`psimvla2/psimvla2.vla.a.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla2__psimvla2.vla.a.observe.side_by_side.png" width="100%" alt="psimvla2/psimvla2.vla.a.observe.png side-by-side comparison">

**`psimvla2/psimvla2.vla.a.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla2__psimvla2.vla.a.skymodel.side_by_side.png" width="100%" alt="psimvla2/psimvla2.vla.a.skymodel.png side-by-side comparison">

**`psimvla3/psimvla3.vla.a.noisy.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla3__psimvla3.vla.a.noisy.analysis.side_by_side.png" width="100%" alt="psimvla3/psimvla3.vla.a.noisy.analysis.png side-by-side comparison">

**`psimvla3/psimvla3.vla.a.noisy.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla3__psimvla3.vla.a.noisy.image.side_by_side.png" width="100%" alt="psimvla3/psimvla3.vla.a.noisy.image.png side-by-side comparison">

**`psimvla3/psimvla3.vla.a.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla3__psimvla3.vla.a.observe.side_by_side.png" width="100%" alt="psimvla3/psimvla3.vla.a.observe.png side-by-side comparison">

**`psimvla3/psimvla3.vla.a.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla3__psimvla3.vla.a.skymodel.side_by_side.png" width="100%" alt="psimvla3/psimvla3.vla.a.skymodel.png side-by-side comparison">

**`psimvla4/psimvla4.vla.a.noisy.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla4__psimvla4.vla.a.noisy.analysis.side_by_side.png" width="100%" alt="psimvla4/psimvla4.vla.a.noisy.analysis.png side-by-side comparison">

**`psimvla4/psimvla4.vla.a.noisy.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla4__psimvla4.vla.a.noisy.image.side_by_side.png" width="100%" alt="psimvla4/psimvla4.vla.a.noisy.image.png side-by-side comparison">

**`psimvla4/psimvla4.vla.a.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla4__psimvla4.vla.a.observe.side_by_side.png" width="100%" alt="psimvla4/psimvla4.vla.a.observe.png side-by-side comparison">

**`psimvla4/psimvla4.vla.a.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla4__psimvla4.vla.a.skymodel.side_by_side.png" width="100%" alt="psimvla4/psimvla4.vla.a.skymodel.png side-by-side comparison">

**`psimvla4mfs_uvcoverage.png`** — CASA `623x567` px · Native `751x567` px · Combined `1423x663` px

<img src="plots/sim_vla_ppdisk/psimvla4mfs_uvcoverage.side_by_side.png" width="100%" alt="psimvla4mfs_uvcoverage.png side-by-side comparison">

**`psimvla5/psimvla5.vla.a.noisy.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla5__psimvla5.vla.a.noisy.analysis.side_by_side.png" width="100%" alt="psimvla5/psimvla5.vla.a.noisy.analysis.png side-by-side comparison">

**`psimvla5/psimvla5.vla.a.noisy.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla5__psimvla5.vla.a.noisy.image.side_by_side.png" width="100%" alt="psimvla5/psimvla5.vla.a.noisy.image.png side-by-side comparison">

**`psimvla5/psimvla5.vla.a.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla5__psimvla5.vla.a.observe.side_by_side.png" width="100%" alt="psimvla5/psimvla5.vla.a.observe.png side-by-side comparison">

**`psimvla5/psimvla5.vla.a.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla5__psimvla5.vla.a.skymodel.side_by_side.png" width="100%" alt="psimvla5/psimvla5.vla.a.skymodel.png side-by-side comparison">

**`psimvla6/psimvla6.vla.c.noisy.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla6__psimvla6.vla.c.noisy.analysis.side_by_side.png" width="100%" alt="psimvla6/psimvla6.vla.c.noisy.analysis.png side-by-side comparison">

**`psimvla6/psimvla6.vla.c.noisy.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla6__psimvla6.vla.c.noisy.image.side_by_side.png" width="100%" alt="psimvla6/psimvla6.vla.c.noisy.image.png side-by-side comparison">

**`psimvla6/psimvla6.vla.c.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla6__psimvla6.vla.c.observe.side_by_side.png" width="100%" alt="psimvla6/psimvla6.vla.c.observe.png side-by-side comparison">

**`psimvla6/psimvla6.vla.c.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla6__psimvla6.vla.c.skymodel.side_by_side.png" width="100%" alt="psimvla6/psimvla6.vla.c.skymodel.png side-by-side comparison">

**`psimvla7/psimvla7.vla.a.noisy.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla7__psimvla7.vla.a.noisy.analysis.side_by_side.png" width="100%" alt="psimvla7/psimvla7.vla.a.noisy.analysis.png side-by-side comparison">

**`psimvla7/psimvla7.vla.a.noisy.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla7__psimvla7.vla.a.noisy.image.side_by_side.png" width="100%" alt="psimvla7/psimvla7.vla.a.noisy.image.png side-by-side comparison">

**`psimvla7/psimvla7.vla.a.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla7__psimvla7.vla.a.observe.side_by_side.png" width="100%" alt="psimvla7/psimvla7.vla.a.observe.png side-by-side comparison">

**`psimvla7/psimvla7.vla.a.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_vla_ppdisk/psimvla7__psimvla7.vla.a.skymodel.side_by_side.png" width="100%" alt="psimvla7/psimvla7.vla.a.skymodel.png side-by-side comparison">

</details>

## sim_alma_simalma

[CASA Guide (`oldid=41638`)](https://casaguides.nrao.edu/index.php/Simalma) · [Back to summary table](#summary--timing)

- **Raw verdict:** `pass` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `215.94 s` vs Native `40.08 s` (ratio `0.19x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/SimALMA/M51ha.fits.tgz', 'filename': 'M51ha.fits.tgz', 'sha256': '7f7a90d092b6a3ba0eac1c26333dbef5301da2da58dfd291736dbfc43d6a05f6', 'extract': True, 'requires': ['M51ha.fits']}`

### MeasurementSets (5/5 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `m51/m51.aca.cycle12.ms` | 16,200 | 0 | 0 | 32,400 | 0.0 | 7.708e-09 | – | `DATA`=2.929e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `m51/m51.aca.cycle12.noisy.ms` | 16,200 | 0 | – | 32,400 | – | – | – | `rel_rms_diff`=0.002048 | pass |
| `m51/m51.alma.cycle12.3.ms` | 162,540 | 0 | 0 | 325,080 | 0.0 | 1.165e-08 | – | `DATA`=7.706e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `m51/m51.alma.cycle12.3.noisy.ms` | 162,540 | 0 | – | 325,080 | – | – | – | `rel_rms_diff`=3.010e-04 | pass |
| `m51/m51.concat.ms` | 178,740 | 0 | – | 357,480 | – | – | – | `rel_rms_diff`=0.001669 | pass |

### Images (55/55 passed)

<details>
<summary>All 55 image comparisons (55/55 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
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
| `m51/m51.alma.cycle12.3.noisy.image.pbcor` | pass | 0.149310 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.mask` | pass | 0.0 | 0 | true | true | – | true |  |
| `m51/m51.alma.cycle12.3.noisy.model` | pass | 1.201913 | 0 | true | true | – | true |  |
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
| `m51/m51.concat.model` | pass | 1.245662 | 0 | true | true | – | true |  |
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

</details>

### Plot Comparisons (14/14 guide checks passed)

<details>
<summary>Side-by-side plot gallery (14 images)</summary>

**`m51/m51.aca.cycle12.noisy.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.aca.cycle12.noisy.analysis.side_by_side.png" width="100%" alt="m51/m51.aca.cycle12.noisy.analysis.png side-by-side comparison">

**`m51/m51.aca.cycle12.noisy.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.aca.cycle12.noisy.image.side_by_side.png" width="100%" alt="m51/m51.aca.cycle12.noisy.image.png side-by-side comparison">

**`m51/m51.aca.cycle12.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.aca.cycle12.observe.side_by_side.png" width="100%" alt="m51/m51.aca.cycle12.observe.png side-by-side comparison">

**`m51/m51.aca.cycle12.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.aca.cycle12.skymodel.side_by_side.png" width="100%" alt="m51/m51.aca.cycle12.skymodel.png side-by-side comparison">

**`m51/m51.aca.tp.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.aca.tp.observe.side_by_side.png" width="100%" alt="m51/m51.aca.tp.observe.png side-by-side comparison">

**`m51/m51.aca.tp.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.aca.tp.skymodel.side_by_side.png" width="100%" alt="m51/m51.aca.tp.skymodel.png side-by-side comparison">

**`m51/m51.alma.cycle12.3.noisy.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.alma.cycle12.3.noisy.analysis.side_by_side.png" width="100%" alt="m51/m51.alma.cycle12.3.noisy.analysis.png side-by-side comparison">

**`m51/m51.alma.cycle12.3.noisy.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.alma.cycle12.3.noisy.image.side_by_side.png" width="100%" alt="m51/m51.alma.cycle12.3.noisy.image.png side-by-side comparison">

**`m51/m51.alma.cycle12.3.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.alma.cycle12.3.observe.side_by_side.png" width="100%" alt="m51/m51.alma.cycle12.3.observe.png side-by-side comparison">

**`m51/m51.alma.cycle12.3.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.alma.cycle12.3.skymodel.side_by_side.png" width="100%" alt="m51/m51.alma.cycle12.3.skymodel.png side-by-side comparison">

**`m51/m51.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.analysis.side_by_side.png" width="100%" alt="m51/m51.analysis.png side-by-side comparison">

**`m51/m51.combine.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.combine.side_by_side.png" width="100%" alt="m51/m51.combine.png side-by-side comparison">

**`m51/m51.concat.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.concat.analysis.side_by_side.png" width="100%" alt="m51/m51.concat.analysis.png side-by-side comparison">

**`m51/m51.concat.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_alma_simalma/m51__m51.concat.image.side_by_side.png" width="100%" alt="m51/m51.concat.image.png side-by-side comparison">

</details>

## sim_aca

[CASA Guide (`oldid=36834`)](https://casaguides.nrao.edu/index.php/ACA_Simulation) · [ACA feather standalone control (JSON)](guide-controls.json) · [Back to summary table](#summary--timing)

- **Raw verdict:** `failed` | **Native build:** `fa950b4590c87aebc112eeabdcd35b9f7acadbff` | **Exit codes:** CASA `0`, Native `0` | **Elapsed:** CASA `250.60 s` vs Native `38.24 s` (ratio `0.15x`) | **Recorded runs in `guides.json`:** `1`
- **Inputs (1):** `{'kind': 'tar', 'url': 'https://bulk.cv.nrao.edu/almadata/public/casaguides/SimALMA/M51ha.fits.tgz', 'filename': 'M51ha.fits.tgz', 'sha256': '7f7a90d092b6a3ba0eac1c26333dbef5301da2da58dfd291736dbfc43d6a05f6', 'extract': True, 'requires': ['M51ha.fits']}`
- **Comparison task refusals/errors:**
  - `casa/task_gaps/simanalyze`: `CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable)`

### MeasurementSets (6/6 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max `|Δt|` (s) | Max `|ΔUVW|` (m) | Row Order Equal | NRMS / Rel RMS Diff | Passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `m51c/m51c.ALMA_0.5arcsec.ms` | 441,000 | 0 | 0 | 882,000 | 9.537e-07 | 4.359e-08 | – | `DATA`=8.839e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `m51c/m51c.ALMA_0.5arcsec.noisy.ms` | 441,000 | 0 | – | 882,000 | – | – | – | `rel_rms_diff`=0.001070 | pass |
| `m51c/m51c.aca.i.ms` | 2,772 | 0 | 0 | 5,544 | 0.0 | 5.130e-09 | – | `DATA`=2.614e-07, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `m51c/m51c.aca.i.noisy.ms` | 2,772 | 0 | – | 5,544 | – | – | – | `rel_rms_diff`=0.001923 | pass |
| `m51c/m51c.aca.tp.noisy.sd.ms` | 720 | 0 | – | 1,440 | – | – | – | `rel_rms_diff`=0.001979 | pass |
| `m51c/m51c.aca.tp.sd.ms` | 720 | 0 | 0 | 1,440 | 9.537e-07 | 0.0 | – | `DATA`=8.056e-08, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

### Images (34/38 passed)

**Failing / non-matching image products (4/38):**

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | ---: | ---: | --- | --- | --- | --- | --- |
| `m51c/m51c.aca.i.feather.diff` | **FAIL** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.fidelity` | **FAIL** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.image` | **FAIL** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.image.flat` | **FAIL** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |

<details>
<summary>All 38 image comparisons (34/38 passed)</summary>

| Product | Passed | NRMS | Mask Diffs | Shape | Unit | Coord | Finite | Notes |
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
| `m51c/m51c.aca.i.feather.diff` | **FAIL** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.fidelity` | **FAIL** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.image` | **FAIL** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
| `m51c/m51c.aca.i.feather.image.flat` | **FAIL** | – | – | – | – | – | true | CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable) |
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

</details>

### Plot Comparisons (8/8 guide checks passed)

<details>
<summary>Side-by-side plot gallery (8 images)</summary>

**`m51c/m51c.ALMA_0.5arcsec.analysis.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_aca/m51c__m51c.ALMA_0.5arcsec.analysis.side_by_side.png" width="100%" alt="m51c/m51c.ALMA_0.5arcsec.analysis.png side-by-side comparison">

**`m51c/m51c.ALMA_0.5arcsec.image.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_aca/m51c__m51c.ALMA_0.5arcsec.image.side_by_side.png" width="100%" alt="m51c/m51c.ALMA_0.5arcsec.image.png side-by-side comparison">

**`m51c/m51c.ALMA_0.5arcsec.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_aca/m51c__m51c.ALMA_0.5arcsec.observe.side_by_side.png" width="100%" alt="m51c/m51c.ALMA_0.5arcsec.observe.png side-by-side comparison">

**`m51c/m51c.ALMA_0.5arcsec.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_aca/m51c__m51c.ALMA_0.5arcsec.skymodel.side_by_side.png" width="100%" alt="m51c/m51c.ALMA_0.5arcsec.skymodel.png side-by-side comparison">

**`m51c/m51c.aca.i.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_aca/m51c__m51c.aca.i.observe.side_by_side.png" width="100%" alt="m51c/m51c.aca.i.observe.png side-by-side comparison">

**`m51c/m51c.aca.i.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_aca/m51c__m51c.aca.i.skymodel.side_by_side.png" width="100%" alt="m51c/m51c.aca.i.skymodel.png side-by-side comparison">

**`m51c/m51c.aca.tp.observe.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_aca/m51c__m51c.aca.tp.observe.side_by_side.png" width="100%" alt="m51c/m51c.aca.tp.observe.png side-by-side comparison">

**`m51c/m51c.aca.tp.skymodel.png`** — CASA `640x480` px · Native `640x480` px · Combined `1329x576` px

<img src="plots/sim_aca/m51c__m51c.aca.tp.skymodel.side_by_side.png" width="100%" alt="m51c/m51c.aca.tp.skymodel.png side-by-side comparison">

</details>
