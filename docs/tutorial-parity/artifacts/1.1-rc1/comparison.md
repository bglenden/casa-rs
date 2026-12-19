# CASA vs. casa-rs 1.1 RC1 Tutorial Comparison

Truth class: current descriptive
Last reality check: 2026-12-18
Verification: just docs-check

[RC1 Qualification Record](README.md) · [Guides Table](guides.md) · [Measurements JSON](guides.json) · [Guide Controls](guide-controls.json) · [Oracle Archives](oracle-archives.json) · [Imaging](imaging.md) · [Parity Overview](../../1.1-rc1.md)

## Overview & Verdict Key

This report covers **27 executable CASA Guides** on macOS 27.2.1 arm64 with CASA 6.7.6-14. The [candidate](https://github.com/bglenden/casa-rs/commit/8f60772129785081eec1a142be7dca28cba6457f) at `8f60772129` uses the installed `1.1.0rc1` CPython 3.12 wheel. The build column identifies the timed binary for each row. The registry SHA-256 starts with `0e818be52ef6`.

12 native runs use RC1. We ran one guide at a time on the Mac mini. 3 of these comparisons reuse preserved CASA products and original CASA times. We ran both engines for the other 9 guides. The 15 rows marked **RC3** carry forward unaffected paths from the [1.0 RC3 evidence](https://github.com/bglenden/casa-rs/tree/c812e28920db7d2fddb425a9cbdf3826bd5929d3/docs/tutorial-parity/artifacts/rc3). Their script hashes still match. The earlier timings reflect a shared host. The original record names some builds only as `development`. Four paired runs were timed on the first RC1 rehearsal at `7c333f5e85`. The only science change in the new candidate is the multi-beam `imstat` correction. The [IRC+10216 recheck](irc10216.md) updates that measurement on both saved cubes and leaves the original timings and files intact.

> **Speedup (CASA/casa-rs)** divides CASA wall time by casa-rs wall time. Above `1.00x` means casa-rs finished faster. Times include work inside each script, including I/O. They exclude separate cache preparation, comparison and archiving. The total divides the sums for paired rows only. The total combines different builds and host conditions. Each long native run began on an idle Mac. The guide notes record scheduled backups during measurement.

| Verdict | Count | Definition |
| --- | --- | --- |
| `Pass` | 10 | Every checked product meets its comparison criteria. |
| `CASA bug` | 9 | A documented CASA error or crash affects the reference. The appendix shows the measured differences. |
| `Accepted diff` | 7 | Controls or prior review establish that a numerical or algorithmic difference is scientifically acceptable. |
| `Deferred` | 1 | The script reports a deliberately unsupported option and exits cleanly. |
| `Fail` | 0 | An unresolved casa-rs bug blocks qualification. |

Across 26 paired runs, CASA took **78,390.62 s** and casa-rs took **38,286.38 s**. Overall speedup was **2.05x**. The deferred script exited in 1.56 s and has no CASA timing.

The [original rehearsal wheel](imaging.md) passed 14/14 numerical, mask and beam checks and all three MT-MFS primary-beam controls. The [package record](final-package.json) lists all nine artifacts and verification results.

<a id="summary--timing"></a>

## Summary & Timing

| # | Guide | Phase | Native build | Verdict | CASA s | casa-rs s | Speedup (CASA/casa-rs) | MS | CalTables | Images | Plots | Key result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | [`alma_first_look_image_analysis`](#alma_first_look_image_analysis) | 1.0 | RC3 `fa950b4590` | `Pass` | 8.91 | 0.32 | **27.66x** | – | – | 2/2 | – | All images, FITS exports, headers and statistics agree. |
| 2 | [`alma_first_look_imaging`](#alma_first_look_imaging) | 1.0 | RC3 `fa950b4590` | `Pass` | 50.39 | 25.20 | **2.00x** | 1/1 | – | 19/19 | 2/2 | The continuum split and all 19 images pass. |
| 3 | [`alma_first_look_selfcal`](#alma_first_look_selfcal) | 1.0 | RC3 `fa950b4590` | `Pass` | 490.97 | 771.41 | **0.64x** | 4/4 | 4/4 | 30/30 | 4/4 | All four calibration tables and 30 images agree. |
| 4 | [`alma_automasking_twhya`](#alma_automasking_twhya) | 1.0 | RC3 `fa950b4590` | `Pass` | 527.70 | 22.94 | **23.00x** | – | – | 62/62 | – | All 62 image checks pass, including the restart. |
| 5 | [`alma_sunspot_band6_feathering`](#alma_sunspot_band6_feathering) | 1.0 | RC3 `development` | `Accepted diff` | 1,907.06 | 390.76 | **4.88x** | 1/1 | – | 9/20 | 1/1 | Beam width and a long Clark CLEAN account for the differences. Common-input NRMS is `6.62e-5`. |
| 6 | [`alma_m100_data_weights`](#alma_m100_data_weights) | 1.0 | RC3 `62c43514d9` | `Pass` | 5,620.51 | 2,613.57 | **2.15x** | 7/7 | – | – | 25/25 | All seven keyed MS checks and 491,674 overlay points agree. |
| 7 | [`alma_m100_band3_combine`](#alma_m100_band3_combine) | 1.0 | RC3 `development` | `CASA bug` | 1,045.16 | 1,320.38 | **0.79x** | 2/2 | – | 5/33 | – | CASA uses different frames for Briggs weighting in two stages (#712 and #818). |
| 8 | [`alma_m100_band3_singledish`](#alma_m100_band3_singledish) | 1.0 | RC3 `fa950b4590` | `Deferred` | – | 1.56 | – | – | – | – | – | The script reports unsupported ASDM `asis` and `bdfflags` options (#644). |
| 9 | [`alma_first_look_line_imaging`](#alma_first_look_line_imaging) | 1.1 | RC1 `7c333f5e85` | `Pass` | 24.28 | 18.92 | **1.28x** | 1/1 | – | 13/13 | 2/2 | All 13 images and both spectra pass. Flags agree across 34.38 million samples. |
| 10 | [`alma_antennae_band7_imaging`](#alma_antennae_band7_imaging) | 1.1 | RC1 `8f60772129` | `CASA bug` | 668.64 | 467.40 | **1.43x** | 0/2 | 0/2 | 32/61 | 10/10 | The continuum and all ten plots pass. CASA’s weighting and flag interpolation affect the line cubes. |
| 11 | [`alma_iras16293_band9_imaging`](#alma_iras16293_band9_imaging) | 1.1 | RC1 `7c333f5e85` | `CASA bug` | 206.59 | 162.72 | **1.27x** | 0/2 | 3/3 | 27/50 | 8/8 | All three gain tables pass. CASA adds flags on scan 38 and uses two weighting frames for the line cube. |
| 12 | [`alma_3c286_band6_polarization`](#alma_3c286_band6_polarization) | 1.1 | RC1 `8f60772129` | `Pass` | 2,046.20 | 695.41 | **2.94x** | 1/1 | 3/3 | 46/46 | 5/5 | All 46 images pass, including the two previously sensitive Stokes residuals. The 4,374,720 visibility rows agree on every flag. |
| 13 | [`vla_3c391_continuum_mosaic`](#vla_3c391_continuum_mosaic) | 1.0 | RC3 `development` | `Accepted diff` | 1,043.56 | 816.00 | **1.28x** | 2/2 | – | 3/6 | – | A multiscale CLEAN near-tie affects the initial image. The self-calibrated image passes at `9.62e-4`. |
| 14 | [`vla_self_calibration`](#vla_self_calibration) | 1.0 | RC1 `8f60772129` | `Accepted diff` | 1,882.59 | 669.56 | **2.81x** | 2/2 | 8/8 | 34/38 | 24/24 | All 24 plots pass. The phase overlay agrees within `0.0003°`. Only one preliminary and three self-calibrated pixels change spectral-index validity. |
| 15 | [`vla_3c75_polarization`](#vla_3c75_polarization) | 1.0 | RC1† `8f60772129` | `CASA bug` | 21,029.61 | 8,017.54 | **2.62x** | 1/2 | 7/7 | 34/66 | 31/31 | Both residual-ratio plots are back. The corrected beam cutoff restores faint pixels. Polarization angles agree within tolerance on the common science mask. |
| 16 | [`vla_w49a_data_combination`](#vla_w49a_data_combination) | 1.0 | RC3 `development` | `CASA bug` | 558.56 | 416.15 | **1.34x** | 5/5 | – | 20/30 | 13/13 | CASA accumulates compact-array Briggs weights in single precision. |
| 17 | [`vla_g55_flagging`](#vla_g55_flagging) | 1.0 | RC1 `8f60772129` | `Accepted diff` | 794.84 | 770.46 | **1.03x** | 1/2 | 2/2 | – | 10/10 | Time versus elevation now renders. All ten default plots and both flag summaries pass. Row flags agree exactly. |
| 18 | [`vla_g192_bandpass_slope`](#vla_g192_bandpass_slope) | 1.0 | RC3 `development` | `Pass` | 625.24 | 623.70 | **1.00x** | 1/1 | 9/9 | – | 22/22 | The MS, nine calibration tables, statistics and 22 plots pass. |
| 19 | [`vla_3c129_pband_continuum`](#vla_3c129_pband_continuum) | 1.0 | RC1† `8f60772129` | `CASA bug` | 30,305.57 | 14,844.00 | **2.04x** | 1/3 | 2/12 | 6/32 | 22/23 | Flags match before TFCrop. CASA extends flags outside the selected correlations. |
| 20 | [`vla_mg0414_pband_line`](#vla_mg0414_pband_line) | 1.0 | RC1† `8f60772129` | `CASA bug` | 5,211.41 | 4,051.32 | **1.29x** | 1/5 | 10/12 | 15/36 | 14/14 | The full line cube now completes. All 466 refitted beams match, and both spectra have their absorption minimum at channel 277. |
| 21 | [`vla_irc10216_spectral_line`](#vla_irc10216_spectral_line) | 1.1 | RC1 `7c333f5e85` | `Accepted diff` | 553.21 | 158.41 | **3.49x** | 0/4 | 8/10 | 15/45 | 22/22 | All 22 plots pass. The new wheel restores noise flux. Different calibration flags and CLEAN paths explain the other differences. |
| 22 | [`vla_g55_imaging`](#vla_g55_imaging) | 1.1 | RC1 `8f60772129` | `CASA bug` | 2,241.72 | 880.64 | **2.55x** | 0/1 | – | 93/121 | – | The 1,724 wideband mask differences match CASA’s frequency error. Both spectral-index masks follow each engine’s own CLEAN solution. |
| 23 | [`vla_sgra_source_subtraction`](#vla_sgra_source_subtraction) | 1.1 | RC1 `7c333f5e85` | `Accepted diff` | 454.29 | 212.38 | **2.14x** | 6/6 | – | 53/63 | 3/3 | Six MSs match. Both wheels produced identical B and C images on common inputs. Independent CLEAN components differ. |
| 24 | [`sim_alma_ppdisk`](#sim_alma_ppdisk) | 1.0 | RC3 `fa950b4590` | `Accepted diff` | 14.88 | 10.66 | **1.40x** | 1 checked* | – | 11/15 | 4/4 | A 7 ppm peak difference changes a CLEAN choice. The restored image passes at `8.82e-5`. |
| 25 | [`sim_vla_ppdisk`](#sim_vla_ppdisk) | 1.0 | RC3 `fa950b4590` | `Pass` | 612.20 | 248.22 | **2.47x** | 14/14 | – | 134/134 | 29/29 | All 14 MSs, 134 images and 29 plots pass. |
| 26 | [`sim_alma_simalma`](#sim_alma_simalma) | 1.0 | RC3 `fa950b4590` | `Pass` | 215.94 | 40.08 | **5.39x** | 5/5 | – | 55/55 | 14/14 | All five MSs, 55 images and 14 plots pass. |
| 27 | [`sim_aca`](#sim_aca) | 1.0 | RC3 `fa950b4590` | `CASA bug` | 250.60 | 38.24 | **6.55x** | 6/6 | – | 34/38 | 8/8 | CASA crashed at `feather`. The independent control agrees to `1.81e-7`. |
|  | **26 paired runs** |  |  | **0 Fail** | **78,390.62** | **38,286.38** | **2.05x** | **62/79** | **56/72** | **752/1015** | **273/274** | **10 Pass, 9 CASA bug, 7 Accepted diff, 1 Deferred, 0 Fail** |

- † RC1 native time paired with archived CASA time. The [oracle manifests](oracle-archives.json) retain the CASA script hashes. The [measurements](guides.json) give both script hashes where they differ.
- * The ALMA disk simulation records one MS separately with 147,000 rows, `DATA` NRMS `2.31e-7` and exact flags, weights and sigma. As in RC3 the MS total counts only the standard per-MS tables.
- Each fraction shows raw passes over checks. Plot checks require nonblank images from both engines. A dash means no corresponding check or timing.
- Three registry entries have no executable run. `vla_leda44055_hi21cm_line` is pending [#173](https://github.com/bglenden/casa-rs/issues/173). `alma_renormalization` is a pipeline reference [#166](https://github.com/bglenden/casa-rs/issues/166). `sim_corruptions_tool` is reference-only.

## Tutorial Details

The 27 sections follow the table in ALMA, VLA and Simulation order. Expand the gallery for plots and the appendix for individual comparisons.

<a id="alma_first_look_image_analysis"></a>

### 1. `alma_first_look_image_analysis` — Pass

[CASA Guide (`oldid=41803`)](https://casaguides.nrao.edu/index.php/First_Look_at_Image_Analysis) · [Back to summary table](#summary--timing)

- **Verdict** `Pass` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `8.91 s` vs casa-rs `0.32 s` (**Speedup `27.66x`**) | **Recorded runs** `1`
- **Inputs (2)** `twhya_cont.image`, `twhya_n2hp.image`

#### Verdict & Analysis

Passes every image, FITS, header, and statistics check against CASA 6.7.6.14 on `fa950b459` (`twhya_n2hp.mom0` and `mom1` `NRMS=0.0`, `mask_diffs=0`, matching beams).

<details>
<summary>Plot Gallery (0 side-by-side PNGs)</summary>

This run has no paired PNG exports.

</details>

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

- **Verdict** `Pass` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `50.39 s` vs casa-rs `25.20 s` (**Speedup `2.00x`**) | **Recorded runs** `1`
- **Inputs (1)** `twhya_calibrated.ms.tar` (`twhya_calibrated.ms`)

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

#### `listobs` Check (pass)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `5`, `17`, `68335` | `5`, `17`, `68335` |
| `smoothed_listobs` | `1`, `6`, `44772` | `1`, `6`, `44772` |

#### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

- **Verdict** `Pass` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `490.97 s` vs casa-rs `771.41 s` (**Speedup `0.64x`**) | **Recorded runs** `1`
- **Inputs (1)** `twhya_calibrated.ms.tar` (`twhya_calibrated.ms`)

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

#### `listobs` Check (pass)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `5`, `17`, `68335` | `5`, `17`, `68335` |

#### MeasurementSets (4/4 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

- **Verdict** `Pass` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `527.70 s` vs casa-rs `22.94 s` (**Speedup `23.00x`**) | **Recorded runs** `2`
- **Inputs (1)** `twhya_selfcal.ms.contsub.tar` (`twhya_selfcal.ms.contsub`)
- **Run note:** APFS restart control on the rehearsal package.

#### Verdict & Analysis

Passes `listobs`, `manual_automask_restarted`, and all 62 auto-multithresh cube/continuum images (values, beams, masks, and metadata) when executed on APFS (`fa950b459`).

<details>
<summary>Plot Gallery (0 side-by-side PNGs)</summary>

This run has no paired PNG exports.

</details>

<details>
<summary>Full Measurement Appendix (Images 62/62)</summary>

#### `listobs` Check (pass)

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

- **Verdict** `Accepted diff` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `development` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `1,907.06 s` vs casa-rs `390.76 s` (**Speedup `4.88x`**) | **Recorded runs** `1`
- **Inputs (1)** `Sunspot_Band6_CalibratedData.tgz` (`Sunspot_Band6_CalibratedData/uid___A002_Xae00c5_X2a8d.ms.split.cal`, `Sunspot_Band6_CalibratedData/uid___A002_Xae00c5_X2e6b.ms.split.cal`)

#### Verdict & Analysis

Passes the MS (`0` flag diffs, `DATA` `0.0`), feathering mechanics, and `field_vs_time` overlay (`1,788/1,788` records). The 11 raw image diffs split into two isolated, scientifically understood effects (documented in [sunspot-band6-images.md](../../sunspot-band6-images.md), `#2777`): (1) the single-dish Kelvin conversion differs by `0.001363` NRMS solely because the native gridder-derived beam is `26.740592"` vs CASA's beam model `26.722411"` (squaring the beam ratio; assigning CASA's beam reduces the Kelvin NRMS to `6.61e-5`); (2) the 100,000-iteration unmasked Clark CLEAN differs (`0.353` NRMS on `AR12470_B6AllSpw_I.image`, `0.0271` on feathered pbcor). Held on common CASA interferometer input and common beam, the feathered Kelvin product agrees to `7.52e-7` (`3.16e-7` with identical SD input) and standalone SD imaging agrees to `6.62e-5` (`0` mask diffs).

#### Key Divergences & Controls

- **Clark CLEAN & beam width sensitivity:** 9/20 images pass directly; 4 PM03 Kelvin images differ by `0.001363` NRMS from gridder beam `26.740592"` vs CASA `26.722411"` (`6.61e-5` NRMS when beam-aligned), and 7 interferometer/feather images reflect the 100,000-iteration Clark CLEAN sensitivity (`#2777`; `7.52e-7` NRMS on shared CASA interferometer input).

<details>
<summary>Plot Gallery (1 side-by-side PNG)</summary>

**`field_vs_time`**

![field_vs_time](plots/alma_sunspot_band6_feathering/field_vs_time.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/1 · Images 9/20 · FITS 0/1)</summary>

#### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

- **Verdict** `Pass` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `62c43514d` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `5,620.51 s` vs casa-rs `2,613.57 s` (**Speedup `2.15x`**) | **Recorded runs** `1`
- **Inputs (2)** `M100_Band3_12m_CalibratedData.tgz` (`M100_Band3_12m_CalibratedData/M100_Band3_12m_CalibratedData.ms`), `M100_Band3_7m_CalibratedData.tgz` (`M100_Band3_7m_CalibratedData/M100_Band3_7m_CalibratedData.ms`)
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

#### `listobs` Check (pass)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `M100_Band3_12m_CalibratedData.ms` | `47`, `10`, `273441` | `47`, `10`, `273441` |
| `M100_Band3_7m_CalibratedData.ms` | `23`, `36`, `177120` | `23`, `36`, `177120` |
| `M100_Intcombo_0.193.ms` | `70`, `46`, `450561` | `70`, `46`, `450561` |
| `M100_Band3_statwt.ms` | `70`, `46`, `450561` | `70`, `46`, `450561` |

#### MeasurementSets (7/7 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| `M100_12m_CO.ms` | 69,020 | 0 | 0 | 506,882,880 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_7m_CO.ms` | 24,975 | 0 | 0 | 191,008,800 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_combine_CO.ms` | 93,995 | 0 | 0 | 697,891,680 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Band3_12m_CalibratedData.ms` | 273,441 | 0 | 0 | 1,965,799,626 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Band3_7m_CalibratedData.ms` | 177,120 | 0 | 0 | 635,441,084 | 0.0 | 0.0 | true | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |
| `M100_Intcombo_0.193.ms` | 450,561 | 0 | 0 | 2,601,240,710 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=3.745e-08 | pass |
| `M100_Band3_statwt.ms` | 450,561 | 0 | 0 | 2,601,240,710 | 0.0 | 0.0 | false | `DATA`=0.0, `WEIGHT`=0.0, `SIGMA`=0.0 | pass |

#### Plot Overlay Coordinate Checks (`overlay_points`)

| Series | Rows | Native Rows | `x_equal` | Max absolute Δy | `y_nrms` | Status |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| `weights_12m.txt` | 414,120 | 414,120 | `True` | 0.0 | 0.0 | pass |
| `weights_7m.txt` | 77,554 | 77,554 | `True` | 0.0 | 0.0 | pass |

#### Digests & Provenance

`casa_log_sha256=59b5b3593157…` · `native_log_sha256=ebc7f60dbed5…` · `original_comparison_sha256=91f82515be1a…` · `executed_script_sha256=16a53089f148…` · `wheel_sha256=a914a0f9dc9c…` · `candidate_script_sha256=16a53089f148…`

</details>

<a id="alma_m100_band3_combine"></a>

### 7. `alma_m100_band3_combine` — CASA bug

[CASA Guide (`oldid=42118`)](https://casaguides.nrao.edu/index.php/M100_Band3_Combine) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `development` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `1,045.16 s` vs casa-rs `1,320.38 s` (**Speedup `0.79x`**) | **Recorded runs** `1`
- **Inputs (3)** `M100_Band3_12m_CalibratedData.tgz` (`M100_Band3_12m_CalibratedData/M100_Band3_12m_CalibratedData.ms`), `M100_Band3_7m_CalibratedData.tgz` (`M100_Band3_7m_CalibratedData/M100_Band3_7m_CalibratedData.ms`), `M100_Band3_ACA_ReferenceImages_5.1.tgz` (`M100_Band3_ACA_ReferenceImages_5.1/M100_TP_CO_cube.spw3.image.bl`)

#### Verdict & Analysis

Reaches feathering on both engines and passes `listobs`, both MSs (`0` flag diffs), and `imhead` rest-frequency checks. All 28 raw image diffs originate in upstream CASA `BriggsCubeWeightor`, which mixes TOPO and LSRK frequency frames when binning cube density weights on heterogeneous 12 m + 7 m mosaics (`#712`/`#818`), shifting the dirty `.psf` by `0.0512` and `.sumwt` by `0.00665`. An independent 3-channel natural-weighting diagnostic probe (`J2000 12h22m54.9 +15d49m15`, circumventing Briggs density weights) on the `a523333b1` `cp312` wheel (`15.03 s` vs CASA `16.47 s`) matched CASA 6.7.6.14 with `0` PB mask diffs, `.pb` `9.20e-8`, `.weight` `2.01e-7`, `.psf` `3.49e-7`, `.sumwt` `0.0`, and `.residual`/`.image` `1.86e-6` NRMS.

#### Key Divergences & Controls

- **CASA two-frame Briggs weights (`#712`/`#818`):** 28/33 image products differ because CASA's `BriggsCubeWeightor` mixes TOPO and LSRK frequency frames (`0.0512` dirty `.psf` NRMS, `0.00665` `.sumwt`).
- **RC3 natural-weighting control (`a523333b1`):** 3-channel 12 m + 7 m mosaic (`J2000 12h22m54.9 +15d49m15`, `weighting="natural"`) matches CASA 6.7.6.14 (`mask_diff=0`, `.pb` `9.20e-8`, `.weight` `2.01e-7`, `.psf` `3.49e-7`, `.sumwt` `0.0`, `.residual`/`.image` `1.86e-6`).

<details>
<summary>Plot Gallery (0 side-by-side PNGs)</summary>

This run has no paired PNG exports.

</details>

<details>
<summary>Full Measurement Appendix (MS 2/2 · Images 5/33 · FITS 0/5)</summary>

#### `listobs` Check (pass)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `M100_Band3_12m_CalibratedData.ms` | `47`, `10`, `273441` | `47`, `10`, `273441` |
| `M100_Band3_7m_CalibratedData.ms` | `23`, `36`, `177120` | `23`, `36`, `177120` |

#### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

### 8. `alma_m100_band3_singledish` — Deferred

[CASA Guide (`oldid=42088`)](https://casaguides.nrao.edu/index.php/M100_Band3_SingleDish) · [Back to summary table](#summary--timing)

- **Verdict** `Deferred` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA unrun, casa-rs `0` | **Elapsed** CASA `–` vs casa-rs `1.56 s` | **Recorded runs** `1`
- **Inputs (1)** `M100_Band3_TP_UncalibratedData.tgz` (`M100_Band3_TP_UncalibratedData/uid___A002_X85c183_X36f`)

#### Verdict & Analysis

Catches the explicit refusal of uncalibrated ASDM `importasdm` options `asis` and `bdfflags` (outside the supported profile under `#644`) and exits cleanly with status `0` in `1.56 s`. Total-power gridding itself is covered independently via unit/T1 tests and `alma_sunspot_band6_feathering` / `sim_alma_simalma` / `sim_aca`.

#### Key Divergences & Controls

- **Deliberate 1.0 boundary (`#644`):** `importasdm` cleanly refuses `asis` and `bdfflags` (`exit=0`); total-power gridding is verified in `alma_sunspot_band6_feathering`, `sim_alma_simalma`, and `sim_aca`.

<details>
<summary>Plot Gallery (0 side-by-side PNGs)</summary>

This run has no paired PNG exports.

</details>

<details>
<summary>Full Measurement Appendix (details)</summary>

#### Recorded Task Refusals / Errors

- `importasdm`: `ValueError: reason='resolve parameter session: parameter "asis" is not implemented by casa-rs yet (#644); only CASA\'s default \'\' is accepted\nparameter "bdfflags" is not implemented by casa-rs yet (#644); only CASA\'s default False is accepted'`

#### Digests & Provenance

`candidate_script_sha256=c064fb038e6d…`

</details>

<a id="alma_first_look_line_imaging"></a>

### 9. `alma_first_look_line_imaging` — Pass

[CASA Guide (`oldid=41726`)](https://casaguides.nrao.edu/index.php/First_Look_at_Line_Imaging) · [Back to summary table](#summary--timing)

- **Verdict** `Pass` | **Phase** 1.1 | **Native build** `7c333f5e85` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `24.28 s` vs casa-rs `18.92 s` (**Speedup `1.28x`**) | **Recorded runs** `1`
- **Inputs (1)** `twhya_selfcal.ms.tar`
- **Source** Original RC1 paired run at `7c333f5e85`. Time and unmodified comparison retained.

#### Verdict & Analysis

The two continuum-subtracted datasets contain the same 44,772 rows and agree on every flag. The data NRMS is `2.11e-10` on 20,500,608 commonly unflagged samples. The restored line cube agrees to `2.92e-7`. The largest image NRMS is `1.83e-6` in the dirty PSF. Both before-and-after spectra are present.

<details>
<summary>Plot Gallery (2 side-by-side PNGs)</summary>

**`twhya_n2hp_spectrum_after`**

![twhya_n2hp_spectrum_after](plots/alma_first_look_line_imaging/twhya_n2hp_spectrum_after.side_by_side.png)

**`twhya_n2hp_spectrum_before`**

![twhya_n2hp_spectrum_before](plots/alma_first_look_line_imaging/twhya_n2hp_spectrum_before.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/1 · Images 13/13)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 5, 17, 68,335 | 5, 17, 68,335 |

#### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `twhya_selfcal.ms.contsub` | 44,772 | 0 | 0 | 20,500,608 | 0 | 0 | – | `DATA`=2.10701e-10, `WEIGHT`=0, `SIGMA`=0 | pass |

#### Images (13/13 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `twhya_n2hp_dirty.image` | pass | 3.01088e-07 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp_dirty.pb` | pass | 0 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp_dirty.psf` | pass | 1.82522e-06 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp_dirty.residual` | pass | 3.01088e-07 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp_dirty.sumwt` | pass | 8.10702e-08 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp.image` | pass | 2.91653e-07 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp.mask` | pass | 0 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp.model` | pass | 1.35078e-07 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp.pb` | pass | 0 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp.psf` | pass | 1.82522e-06 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp.residual` | pass | 2.97304e-07 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp.sumwt` | pass | 8.10702e-08 | 0 | true | true | – | true | beam passed true |
| `twhya_n2hp.pbcor.image` | pass | 3.87e-07 | 0 | true | true | – | true | beam passed true |

#### Digests & Provenance

`casa_log_sha256=b43e054fea97…` · `native_log_sha256=604bfa580275…` · `original_comparison_sha256=fb576417358e…` · `casa_script_sha256=479183103074…` · `candidate_script_sha256=479183103074…`

</details>

<a id="alma_antennae_band7_imaging"></a>

### 10. `alma_antennae_band7_imaging` — CASA bug

[CASA Guide (`oldid=41615`)](https://casaguides.nrao.edu/index.php?title=AntennaeBand7_Imaging_6.6.6) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.1 | **Native build** `8f60772129` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `668.64 s` vs casa-rs `467.40 s` (**Speedup `1.43x`**) | **Recorded runs** `1`
- **Inputs (1)** `Antennae_Band7_CalibratedData.tgz`
- **Source** RC1 paired with fresh CASA

#### Verdict & Analysis

Before self-calibration, the northern and southern continuum images agree within `1.42e-6` NRMS. The line cubes use Briggs weighting. CASA rotates the baselines while forming the density grid, then looks up weights in a different frame. The resulting PSF differences alter deconvolution and the models used for the two gain tables. The later flag choices change the calibrated data, line moments, FITS exports and moment statistics.

#### Key Divergences & Controls

- Before self-calibration the two line PSFs differ by `0.00520` and `0.00802` NRMS (#712 and #818). At the 581 northern and 1,395 southern mask differences, the retained primary beam is within `0.000421` of the 0.2 cutoff. On southern channel 38 CASA reaches `−9.506 Jy/beam` at a beam response of `0.200366`.
- The [flag and beam readback](antennae-controls.py) matches the recorded `CTTimeInterp1` pattern. CASA alone flags 36 northern rows on scan 17 and 520 southern rows on scan 13, all involving antenna 9. Only the native run flags 11 southern rows on scan 64 involving antenna 6, at the shifted solution boundary. These account for all 185,976 flag differences. The [controls](guide-controls.json) include measurements before and after self-calibration.
- The registry download returned HTTP 404. The [pre-staged archive](README.md#reproducing-antennae-band-7) matches the size and SHA-256 in the candidate’s Rust catalog.
- For a clean cache, use the [verified input URL](README.md#reproducing-antennae-band-7).

<details>
<summary>Plot Gallery (10 side-by-side PNGs)</summary>

**`Antennae_North-AMPvsCH`**

![Antennae_North-AMPvsCH](plots/alma_antennae_band7_imaging/Antennae_North-AMPvsCH.side_by_side.png)

**`Antennae_South-AMPvsCH`**

![Antennae_South-AMPvsCH](plots/alma_antennae_band7_imaging/Antennae_South-AMPvsCH.side_by_side.png)

**`North_CO3_2_vel`**

![North_CO3_2_vel](plots/alma_antennae_band7_imaging/North_CO3_2_vel.side_by_side.png)

**`North_selfchan_data`**

![North_selfchan_data](plots/alma_antennae_band7_imaging/North_selfchan_data.side_by_side.png)

**`North_selfchan_model`**

![North_selfchan_model](plots/alma_antennae_band7_imaging/North_selfchan_model.side_by_side.png)

**`South_CO3_2_vel`**

![South_CO3_2_vel](plots/alma_antennae_band7_imaging/South_CO3_2_vel.side_by_side.png)

**`South_selfchan_data`**

![South_selfchan_data](plots/alma_antennae_band7_imaging/South_selfchan_data.side_by_side.png)

**`South_selfchan_model`**

![South_selfchan_model](plots/alma_antennae_band7_imaging/South_selfchan_model.side_by_side.png)

**`north_pcal1_phase_AntennaDV02@A015,DV04@J505,DV06@T704,DV07@A004,DV08@A072,DV09@A008,DV10@A009,DV11@A016,PM01@T702,PM02@A017,PM03@J504,DV05@A067,DV12@A011,DV01@A137,DV13@A075`**

![north_pcal1_phase_AntennaDV02@A015,DV04@J505,DV06@T704,DV07@A004,DV08@A072,DV09@A008,DV10@A009,DV11@A016,PM01@T702,PM02@A017,PM03@J504,DV05@A067,DV12@A011,DV01@A137,DV13@A075](plots/alma_antennae_band7_imaging/north_pcal1_phase_AntennaDV02@A015,DV04@J505,DV06@T704,DV07@A004,DV08@A072,DV09@A008,DV10@A009,DV11@A016,PM01@T702,PM02@A017,PM03@J504,DV05@A067,DV12@A011,DV01@A137,DV13@A075.side_by_side.png)

**`south_pcal1_phase_AntennaDV02@A015,DV04@J505,DV06@T704,DV07@A004,DV08@A072,DV09@A008,DV10@A009,DV11@A016,PM01@T702,PM02@A017,PM03@J504,DV05@A067,DV12@A011,DV13@A075`**

![south_pcal1_phase_AntennaDV02@A015,DV04@J505,DV06@T704,DV07@A004,DV08@A072,DV09@A008,DV10@A009,DV11@A016,PM01@T702,PM02@A017,PM03@J504,DV05@A067,DV12@A011,DV13@A075](plots/alma_antennae_band7_imaging/south_pcal1_phase_AntennaDV02@A015,DV04@J505,DV06@T704,DV07@A004,DV08@A072,DV09@A008,DV10@A009,DV11@A016,PM01@T702,PM02@A017,PM03@J504,DV05@A067,DV12@A011,DV13@A075.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 0/2 · CalTables 0/2 · Images 32/61 · FITS 2/10)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 23, 17, 75,895 | 23, 17, 75,895 |

#### MeasurementSets (0/2 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `Antennae_North.cal.ms.contsub` | 75,895 | 11,808 | 0 | 22,022,248 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=0.002272, `CORRECTED_DATA`=0.00210765, `WEIGHT`=0, `SIGMA`=0 | **diff** |
| `Antennae_South.cal.ms.contsub` | 119,010 | 174,168 | 0 | 36,246,296 | 0 | 0 | – | `DATA`=5.06941e-11, `MODEL_DATA`=0.0146487, `CORRECTED_DATA`=0.0251391, `WEIGHT`=0, `SIGMA`=0 | **diff** |

#### CalTables (0/2 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `north_self_1.pcal` | 60 | 0 | 45 | 0.00156389 | – | 0.00268767 | **diff** |
| `south_self_1.pcal` | 154 | 0 | 121 | 0.0251486 | – | 0.0296201 | **diff** |

#### FITS Exports (2/10 passed)

| FITS file | Shape | Mask diffs | Unit equal | NRMS | Status |
| --- | --- | --- | --- | --- | --- |
| `Antennae_North.Cont.Clean.image.fits` | 500 × 500 × 1 × 1 | 0 | true | 1.09678e-06 | pass |
| `Antennae_North.CO3_2Line.Clean.pcal1.image.fits` | 500 × 500 × 70 × 1 | 2,546 | true | 0.0126787 | **diff** |
| `Antennae_North.CO3_2Line.Clean.pcal1.image.mom0.fits` | 500 × 500 × 1 × 1 | 35 | true | 0.0039499 | **diff** |
| `Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_coord.fits` | 500 × 500 × 1 × 1 | 97 | true | 0.000769819 | **diff** |
| `Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord.fits` | 500 × 500 × 1 × 1 | 97 | true | 0.0819238 | **diff** |
| `Antennae_South.Cont.Clean.image.fits` | 750 × 750 × 1 × 1 | 0 | true | 1.41195e-06 | pass |
| `Antennae_South.CO3_2Line.Clean.pcal1.image.fits` | 750 × 750 × 70 × 1 | 9,758 | true | 0.0675591 | **diff** |
| `Antennae_South.CO3_2Line.Clean.pcal1.image.mom0.fits` | 750 × 750 × 1 × 1 | 156 | true | 0.0416029 | **diff** |
| `Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_coord.fits` | 750 × 750 × 1 × 1 | 4,208 | true | 0.00652294 | **diff** |
| `Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord.fits` | 750 × 750 × 1 × 1 | 4,208 | true | 0.283797 | **diff** |

#### Statistics and task summaries

| Check | Status | Differences (casa-rs vs CASA) |
| --- | --- | --- |
| `imstat_north_cont` | pass | none |
| `imstat_south_cont` | pass | none |
| `imstat_north_mom0` | **diff** | medabsdevmed.[0].0.6344003989361227 != 0.6331710601225495<br>median.[0].0.01096955081447959 != 0.011512436904013157<br>min.[0].-11.530387878417969 != -11.507380485534668<br>minpos.[0].257 != 258<br>minpos.[1].245 != 246<br>minposf.'12:01:52.895, -18.52.03.570, I, 3.44008e+11Hz' != '12:01:52.885, -18.52.03.440, I, 3.44008e+11Hz'<br>q3.[0].0.6665694117546082 != 0.6656550168991089<br>quartile.[0].1.2686437368392944 != 1.2671830654144287 |
| `imstat_south_mom0` | **diff** | flux.[0].1436.99044181926 != 1409.7568410102404<br>max.[0].45.19981002807617 != 45.44413757324219<br>mean.[0].0.3943015596052081 != 0.386785535601575<br>medabsdevmed.[0].0.7328387191519141 != 0.734835147857666<br>median.[0].0.017760842107236385 != 0.017676355317234993<br>min.[0].-8.781508445739746 != -9.151729583740234<br>minpos.[0].291 != 292<br>minposf.'12:01:54.785, -18.53.02.200, I, 3.44262e+11Hz' != '12:01:54.776, -18.53.02.200, I, 3.44262e+11Hz'<br>q1.[0].-0.6925126910209656 != -0.6979326605796814<br>q3.[0].0.7735533118247986 != 0.7746536731719971<br>quartile.[0].1.4660660028457642 != 1.4725863337516785<br>rms.[0].3.2210480564755906 != 3.2050306280251535<br>sigma.[0].3.196832114557149 != 3.181615384623575<br>sum.[0].68640.80409919383 != 67296.81533931804<br>sumsq.[0].1806126.9636375154 != 1787263.788611534 |

#### Images (32/61 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `Antennae_North.CO3_2Line.Clean.image` | **diff** | 0.0135488 | 581 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.mask` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.model` | **diff** | 0.453979 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pb` | **diff** | 0.000194217 | 581 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.image` | **diff** | 0.0126787 | 2,546 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_coord` | **diff** | 0.000769819 | 97 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord` | **diff** | 0.0819238 | 97 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.image.mom0` | **diff** | 0.0039499 | 35 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.mask` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.model` | **diff** | 0.424759 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.pb` | **diff** | 0.000913232 | 2,546 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.psf` | **diff** | 0.00788397 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.residual` | **diff** | 0.0324396 | 2,546 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.sumwt` | pass | 0.000841448 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.pcal1.weight` | **diff** | 0.00147435 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.psf` | **diff** | 0.00520234 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.residual` | **diff** | 0.0294093 | 581 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.sumwt` | pass | 0.000178796 | 0 | true | true | true | true |  |
| `Antennae_North.CO3_2Line.Clean.weight` | pass | 0.00029484 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Clean.image` | pass | 1.09678e-06 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Clean.mask` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Clean.model` | pass | 2.58607e-07 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Clean.pb` | pass | 9.00331e-08 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Clean.psf` | pass | 2.03256e-07 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Clean.residual` | pass | 1.11634e-06 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Clean.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Clean.weight` | pass | 2.42329e-07 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Dirty.image` | pass | 1.13878e-06 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Dirty.model` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Dirty.pb` | pass | 9.55289e-08 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Dirty.psf` | pass | 1.72679e-07 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Dirty.residual` | pass | 1.13878e-06 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Dirty.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_North.Cont.Dirty.weight` | pass | 1.89034e-07 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.image` | **diff** | 0.674869 | 1,395 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.mask` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.model` | **diff** | 0.785948 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pb` | **diff** | 0.000299323 | 1,395 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.image` | **diff** | 0.0675591 | 9,758 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_coord` | **diff** | 0.00652294 | 4,208 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord` | **diff** | 0.283797 | 4,208 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.image.mom0` | **diff** | 0.0416029 | 156 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.mask` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.model` | **diff** | 0.54533 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.pb` | **diff** | 0.00202807 | 9,758 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.psf` | **diff** | 0.0363433 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.residual` | **diff** | 0.114848 | 9,758 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.sumwt` | **diff** | 0.00418119 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.pcal1.weight` | **diff** | 0.00299952 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.psf` | **diff** | 0.00802426 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.residual` | **diff** | 0.282341 | 1,395 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.sumwt` | pass | 0.000463178 | 0 | true | true | true | true |  |
| `Antennae_South.CO3_2Line.Clean.weight` | pass | 0.00046613 | 0 | true | true | true | true |  |
| `Antennae_South.Cont.Clean.image` | pass | 1.41195e-06 | 0 | true | true | true | true |  |
| `Antennae_South.Cont.Clean.mask` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_South.Cont.Clean.model` | pass | 3.47876e-07 | 0 | true | true | true | true |  |
| `Antennae_South.Cont.Clean.pb` | pass | 8.97848e-08 | 0 | true | true | true | true |  |
| `Antennae_South.Cont.Clean.psf` | pass | 1.7417e-07 | 0 | true | true | true | true |  |
| `Antennae_South.Cont.Clean.residual` | pass | 1.43345e-06 | 0 | true | true | true | true |  |
| `Antennae_South.Cont.Clean.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `Antennae_South.Cont.Clean.weight` | pass | 6.02394e-07 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=057db55cbb53…` · `native_log_sha256=8a323e2a4f90…` · `original_comparison_sha256=78560e6790b6…` · `casa_script_sha256=606a81d4f388…` · `candidate_script_sha256=606a81d4f388…`

</details>

<a id="alma_iras16293_band9_imaging"></a>

### 11. `alma_iras16293_band9_imaging` — CASA bug

[CASA Guide (`oldid=41617`)](https://casaguides.nrao.edu/index.php?title=IRAS16293_Band9_-_Imaging_for_CASA_6.6.6) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.1 | **Native build** `7c333f5e85` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `206.59 s` vs casa-rs `162.72 s` (**Speedup `1.27x`**) | **Recorded runs** `1`
- **Inputs (2)** `IRAS16293_Band9.calibrated.tavg.ms.tgz`, `IRAS16293_Band9_masks.tgz`
- **Source** Original RC1 paired run at `7c333f5e85`. Time and unmodified comparison retained.

#### Verdict & Analysis

The first 24 continuum products agree. The difference starts when CASA applies the amplitude solutions in one call. Reading both flag columns back isolated all 7,830 averaged and 2,211,840 unaveraged differences to extra CASA flags on scan 38. The resulting change in sample selection propagates to the continuum images, line cube, seven FITS exports and two statistics checks. Both H13CN CLEAN masks match.

#### Key Divergences & Controls

- The [field-order control](../../alma-iras16293.md) isolates a cached interpolation result in CASA’s `CTTimeInterp1`. Applying the gains by field reduces the controlled discrepancy to `3.60e-7`. The independent run has 797 continuum mask differences and model NRMS `0.3977`.
- The H13CN cube also uses Briggs weighting. CASA changes UVW frames between density accumulation and sampling. The earlier [two-frame control](../../alma-iras16293.md) reduces restored image NRMS to `1.39e-6`. This run keeps the consistent native frame and shows the independent differences, including 21 negative and 22 positive moment-mask pixels.
- The default run excludes the optional full-window cubes selected by `CASA_RS_TUTORIAL_RUN_FULL_SPWS=1`.

<details>
<summary>Plot Gallery (8 side-by-side PNGs)</summary>

**`Amp_vs_channel.spw0_Spw0`**

![Amp_vs_channel.spw0_Spw0](plots/alma_iras16293_band9_imaging/Amp_vs_channel.spw0_Spw0.side_by_side.png)

**`Cont_pcal1_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137`**

![Cont_pcal1_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137](plots/alma_iras16293_band9_imaging/Cont_pcal1_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137.side_by_side.png)

**`Cont_pcal2_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137`**

![Cont_pcal2_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137](plots/alma_iras16293_band9_imaging/Cont_pcal2_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137.side_by_side.png)

**`IRAS16293_Band9.AVG.ms_tamp_f0_allspw_FieldIRAS16293-2422-a`**

![IRAS16293_Band9.AVG.ms_tamp_f0_allspw_FieldIRAS16293-2422-a](plots/alma_iras16293_band9_imaging/IRAS16293_Band9.AVG.ms_tamp_f0_allspw_FieldIRAS16293-2422-a.side_by_side.png)

**`IRAS16293_Band9.AVG.ms_uvamp_allf_spw0_Spw0`**

![IRAS16293_Band9.AVG.ms_uvamp_allf_spw0_Spw0](plots/alma_iras16293_band9_imaging/IRAS16293_Band9.AVG.ms_uvamp_allf_spw0_Spw0.side_by_side.png)

**`IRAS16293_Band9.AVG.ms_uvamp_f0_spw1_FieldIRAS16293-2422-a`**

![IRAS16293_Band9.AVG.ms_uvamp_f0_spw1_FieldIRAS16293-2422-a](plots/alma_iras16293_band9_imaging/IRAS16293_Band9.AVG.ms_uvamp_f0_spw1_FieldIRAS16293-2422-a.side_by_side.png)

**`IRAS16293_Band9.H13CN_velocity_f0_FieldIRAS16293-2422-a`**

![IRAS16293_Band9.H13CN_velocity_f0_FieldIRAS16293-2422-a](plots/alma_iras16293_band9_imaging/IRAS16293_Band9.H13CN_velocity_f0_FieldIRAS16293-2422-a.side_by_side.png)

**`cont_apcal_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137`**

![cont_apcal_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137](plots/alma_iras16293_band9_imaging/cont_apcal_AntennaDA41@A003,DA43@A075,DA47@A026,DV02@A077,DV03@A137.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 0/2 · CalTables 3/3 · Images 27/50 · FITS 0/7)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 7, 37, 52,996 | 7, 37, 52,996 |

#### MeasurementSets (0/2 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `IRAS16293_Band9.calibrated.tavg.chavg.ms` | 52,996 | 7,830 | 0 | 1,188,684 | 0 | 0 | true | `DATA`=0, `MODEL_DATA`=0.00271018, `CORRECTED_DATA`=1.66368e-05, `WEIGHT`=0, `SIGMA`=0 | **diff** |
| `IRAS16293_Band9.calibrated.tavg.ms.contsub` | 52,996 | 2,211,840 | 0 | 340,258,560 | 0 | 0 | true | `DATA`=5.33803e-11, `CORRECTED_DATA`=2.39217e-05, `WEIGHT`=0, `SIGMA`=0 | **diff** |

#### CalTables (3/3 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `cont_pcal1` | 13,590 | 0 | 9,918 | 8.81638e-07 | – | 9.20623e-07 | pass |
| `cont_pcal2` | 13,590 | 0 | 9,859 | 1.665e-06 | – | 9.68334e-07 | pass |
| `cont_apcal` | 240 | 0 | 183 | 2.29568e-07 | – | 5.41773e-07 | pass |

#### FITS Exports (0/7 passed)

| FITS file | Shape | Mask diffs | Unit equal | NRMS | Status |
| --- | --- | --- | --- | --- | --- |
| `IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor.fits` | 273 × 271 × 1 × 1 | 0 | true | 0.00614622 | **diff** |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.fits` | 273 × 271 × 60 × 1 | 0 | true | 0.0563884 | **diff** |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.mom0.fits` | 273 × 271 × 1 × 1 | 0 | true | 0.032019 | **diff** |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos.weighted_coord.fits` | 273 × 271 × 1 × 1 | 22 | true | 0.0350147 | **diff** |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg.weighted_coord.fits` | 273 × 271 × 1 × 1 | 21 | true | 0.0182688 | **diff** |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos.weighted_dispersion_coord.fits` | 273 × 271 × 1 × 1 | 22 | true | 0.106683 | **diff** |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg.weighted_dispersion_coord.fits` | 273 × 271 × 1 × 1 | 21 | true | 0.14361 | **diff** |

#### Statistics and task summaries

| Check | Status | Differences (casa-rs vs CASA) |
| --- | --- | --- |
| `imstat_cont_subim` | **diff** | flux.[0].20.064058703465218 != 20.095543500542203<br>medabsdevmed.[0].0.015211085206829011 != 0.015161317016463727<br>median.[0].-0.0008794566383585334 != -0.0007690562051720917<br>min.[0].-0.09500665962696075 != -0.09373435378074646<br>q1.[0].-0.015129965730011463 != -0.015007657930254936<br>quartile.[0].0.03073231503367424 != 0.03059725370258093 |
| `imstat_h13cn_mom0` | **diff** | max.[0].6.142933368682861 != 6.132709503173828<br>medabsdevmed.[0].0.3369438983500004 != 0.33644543401896954<br>median.[0].-0.021434221416711807 != -0.02072126977145672<br>min.[0].-4.477441787719727 != -4.51819372177124<br>q3.[0].0.31779423356056213 != 0.31678664684295654<br>quartile.[0].0.6740818321704865 != 0.6731073558330536 |

#### Images (27/50 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `IRAS16293_Band9.H13CN_8_7.image` | **diff** | 0.100087 | 48,528 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.image.pbcor` | **diff** | 0.106237 | 48,528 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor` | **diff** | 0.0563884 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg.weighted_coord` | **diff** | 0.0182688 | 21 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg.weighted_dispersion_coord` | **diff** | 0.14361 | 21 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos.weighted_coord` | **diff** | 0.0350147 | 22 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos.weighted_dispersion_coord` | **diff** | 0.106683 | 22 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.mom0` | **diff** | 0.032019 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.mask` | pass | 0 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.mask.subim` | pass | 0 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.model` | **diff** | 0.354566 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.pb` | **diff** | 0.00460355 | 48,528 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.psf` | **diff** | 0.0373985 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.residual` | **diff** | 0.10231 | 48,528 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.sumwt` | **diff** | 0.00759898 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.H13CN_8_7.weight` | **diff** | 0.00636951 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont.image` | pass | 5.21407e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont.mask` | pass | 0 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont.model` | pass | 4.32582e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont.pb` | pass | 1.14961e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont.psf` | pass | 1.62939e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont.residual` | pass | 1.00586e-06 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont.weight` | pass | 1.68958e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.image` | **diff** | 0.0155146 | 797 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.image.pbcor` | **diff** | 0.0323037 | 797 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor` | **diff** | 0.00614622 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.mask` | pass | 0 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.model` | **diff** | 0.397703 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.pb` | **diff** | 0.00490302 | 797 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.psf` | **diff** | 0.0362603 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.residual` | **diff** | 0.0665882 | 797 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.sumwt` | **diff** | 0.00781256 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_ap.weight` | **diff** | 0.00679344 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p1.image` | pass | 2.48492e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p1.mask` | pass | 0 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p1.model` | pass | 3.63017e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p1.pb` | pass | 8.287e-08 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p1.psf` | pass | 1.63641e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p1.residual` | pass | 6.67218e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p1.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p1.weight` | pass | 1.70889e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p2.image` | pass | 2.70639e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p2.mask` | pass | 0 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p2.model` | pass | 3.67409e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p2.pb` | pass | 8.76003e-08 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p2.psf` | pass | 1.66525e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p2.residual` | pass | 7.23668e-07 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p2.sumwt` | pass | 9.66657e-08 | 0 | true | true | true | true |  |
| `IRAS16293_Band9.calibrated.cont_p2.weight` | pass | 2.17276e-07 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=5842733aea5e…` · `native_log_sha256=0e43aa18505b…` · `original_comparison_sha256=5f8bce3c022e…` · `casa_script_sha256=4c6b34274819…` · `candidate_script_sha256=4c6b34274819…`

</details>

<a id="alma_3c286_band6_polarization"></a>

### 12. `alma_3c286_band6_polarization` — Pass

[CASA Guide (`oldid=41655`)](https://casaguides.nrao.edu/index.php/3C286_Band6Pol_Imaging) · [Back to summary table](#summary--timing)

- **Verdict** `Pass` | **Phase** 1.1 | **Native build** `8f60772129` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `2,046.20 s` vs casa-rs `695.41 s` (**Speedup `2.94x`**) | **Recorded runs** `1`
- **Inputs (1)** `3C286_Band6_CalibratedData.tgz`
- **Source** RC1 paired with fresh CASA

#### Verdict & Analysis

The data, weights and uncertainties agree exactly. Corrected visibility NRMS is `3.81e-6`. All three calibration tables, both FITS exports, five plots and the source fit pass. The final restored image agrees to `4.97e-6` NRMS. The intermediate and final residuals agree to `7.45e-5` and `8.18e-4`, respectively. Both meet the original tolerance.

<details>
<summary>Plot Gallery (5 side-by-side PNGs)</summary>

**`3c286_G1p_phase`**

![3c286_G1p_phase](plots/alma_3c286_band6_polarization/3c286_G1p_phase.side_by_side.png)

**`3c286_G2p_phase`**

![3c286_G2p_phase](plots/alma_3c286_band6_polarization/3c286_G2p_phase.side_by_side.png)

**`3c286_Gap_amp`**

![3c286_Gap_amp](plots/alma_3c286_band6_polarization/3c286_Gap_amp.side_by_side.png)

**`3c286_Gap_phase`**

![3c286_Gap_phase](plots/alma_3c286_band6_polarization/3c286_Gap_phase.side_by_side.png)

**`3c286_amp_uvwave`**

![3c286_amp_uvwave](plots/alma_3c286_band6_polarization/3c286_amp_uvwave.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/1 · CalTables 3/3 · Images 46/46 · FITS 2/2)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 1, 18, 4,374,720 | 1, 18, 4,374,720 |

#### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `3c286_Band6.pol.cal.ms` | 4,374,720 | 0 | 0 | 97,231,680 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=1.87454e-07, `CORRECTED_DATA`=3.8102e-06, `WEIGHT`=0, `SIGMA`=0 | pass |

#### CalTables (3/3 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `3c286_IQUV.G1p` | 2,604 | 0 | 4,494 | 9.10752e-07 | – | 1.13239e-06 | pass |
| `3c286_IQUV.G2p` | 18,600 | 0 | 32,100 | 1.76775e-06 | – | 2.36637e-06 | pass |
| `3c286_IQUV.Gap` | 18,600 | 0 | 32,100 | 3.37707e-06 | – | 3.74859e-06 | pass |

#### FITS Exports (2/2 passed)

| FITS file | Shape | Mask diffs | Unit equal | NRMS | Status |
| --- | --- | --- | --- | --- | --- |
| `3c286_I.fits` | 248 × 248 × 1 × 1 | 0 | true | 1.45374e-06 | pass |
| `3c286_poli.fits` | 248 × 248 × 1 × 1 | 0 | true | 1.92428e-05 | pass |

#### Statistics and task summaries

| Check | Status | Differences (casa-rs vs CASA) |
| --- | --- | --- |
| `imstat`, `imfit` | pass | none |

#### Images (46/46 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `3c286_I.image` | pass | 1.45374e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_dirty250.image` | pass | 4.01626e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_dirty250.image.pbcor` | pass | 5.14727e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_dirty250.model` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_dirty250.pb` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_dirty250.psf` | pass | 4.00346e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_dirty250.residual` | pass | 4.01626e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_dirty250.sumwt` | pass | 3.52646e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_final.image` | pass | 4.97277e-06 | 0 | true | true | true | true | stokes nrms `I`=1.45374e-06, `Q`=0.000393046, `U`=1.83852e-06, `V`=3.02181e-05 |
| `3c286_IQUV_final.image.pbcor` | pass | 7.59352e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_final.mask` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_final.model` | pass | 1.36708e-05 | 0 | true | true | true | true | stokes nrms `I`=3.86751e-07, `Q`=0.00102799, `U`=3.03254e-07, `V`=3.14195e-05 |
| `3c286_IQUV_final.pb` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_final.psf` | pass | 3.98866e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_final.residual` | pass | 0.000817606 | 0 | true | true | true | true | stokes nrms `I`=7.79269e-05, `Q`=0.00204604, `U`=3.46095e-05, `V`=3.38283e-05 |
| `3c286_IQUV_final.sumwt` | pass | 2.64708e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p0.image` | pass | 1.46402e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p0.image.pbcor` | pass | 1.67828e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p0.mask` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_p0.model` | pass | 7.24106e-08 | 0 | true | true | true | true |  |
| `3c286_IQUV_p0.pb` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_p0.psf` | pass | 3.98866e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_p0.residual` | pass | 2.52432e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_p0.sumwt` | pass | 2.64708e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p1.image` | pass | 2.48622e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p1.image.pbcor` | pass | 3.56285e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p1.mask` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_p1.model` | pass | 5.6418e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p1.pb` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_p1.psf` | pass | 3.98866e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_p1.residual` | pass | 7.45269e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_p1.sumwt` | pass | 2.64708e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p2.image` | pass | 6.79918e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p2.image.pbcor` | pass | 9.85003e-06 | 0 | true | true | true | true |  |
| `3c286_IQUV_p2.mask` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_p2.model` | pass | 1.43913e-07 | 0 | true | true | true | true |  |
| `3c286_IQUV_p2.pb` | pass | 0 | 0 | true | true | true | true |  |
| `3c286_IQUV_p2.psf` | pass | 3.98866e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_p2.residual` | pass | 4.22013e-05 | 0 | true | true | true | true |  |
| `3c286_IQUV_p2.sumwt` | pass | 2.64708e-06 | 0 | true | true | true | true |  |
| `3c286_Q.image` | pass | 0.000393046 | 0 | true | true | true | true |  |
| `3c286_U.image` | pass | 1.83852e-06 | 0 | true | true | true | true |  |
| `3c286_V.image` | pass | 3.02181e-05 | 0 | true | true | true | true |  |
| `3c286_pfrac.image` | pass | 4.33139e-06 | 0 | true | true | true | true |  |
| `3c286_pola.image` | pass | 6.75884e-05 | 0 | true | true | true | true |  |
| `3c286_poli.image` | pass | 1.92428e-05 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=e0cb3774015d…` · `native_log_sha256=fc5b22252036…` · `original_comparison_sha256=1a35df160341…` · `casa_script_sha256=3baec142f8b8…` · `candidate_script_sha256=3baec142f8b8…`

</details>

<a id="vla_3c391_continuum_mosaic"></a>

### 13. `vla_3c391_continuum_mosaic` — Accepted diff

[CASA Guide (`oldid=42338`)](https://casaguides.nrao.edu/index.php/VLA_Continuum_Tutorial_3C391-CASA6.7.2) · [3C391 mosaic writeup](../../vla-3c391.md) · [Back to summary table](#summary--timing)

- **Verdict** `Accepted diff` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `development` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `1,043.56 s` vs casa-rs `816.00 s` (**Speedup `1.28x`**) | **Recorded runs** `1`
- **Inputs (2)** `3c391_ctm_mosaic_10s_spw0.ms.tgz` (`3c391_ctm_mosaic_10s_spw0.ms`), `3C391_tutorial_script.tgz` (`tclean-1.mask`)

#### Verdict & Analysis

Passes `listobs`, both MSs (`0` flag diffs), `3c391_ctm_spw0_multiscale.pb` (`2.66e-7` NRMS, `0` mask diffs), `3c391_ctm_spw0_ms_I.image` (`1.26e-6` NRMS), and the final self-calibrated `3c391_ctm_spw0_multiscale_selfcal1.image` (`9.62e-4` NRMS, `0` mask diffs). Only the intermediate pre-selfcal multiscale step differs slightly (`1.07e-3` image, `2.09e-3` pbcor, `2.47e-2` residual, `0` mask diffs) due to discrete multiscale component selection sensitivity; accepted with the final self-calibrated image passing (`vla-3c391.md`).

#### Key Divergences & Controls

- **Discrete multiscale CLEAN component sensitivity (`#176`):** `3c391_ctm_spw0_ms_I.image` (`1.26e-6`), `.pb` (`2.66e-7`), and final self-calibrated `3c391_ctm_spw0_multiscale_selfcal1.image` (`9.62e-4`) pass; initial pre-selfcal multiscale differs slightly (`0.001073` image, `0.002092` pbcor, `0.024740` residual, `0` mask diffs).

<details>
<summary>Plot Gallery (0 side-by-side PNGs)</summary>

This run has no paired PNG exports.

</details>

<details>
<summary>Full Measurement Appendix (MS 2/2 · Images 3/6)</summary>

#### `listobs` Check (pass)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `obs_dict` | `10`, `103`, `845379` | `10`, `103`, `845379` |

#### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

### 14. `vla_self_calibration` — Accepted diff

[CASA Guide (`oldid=42559`)](https://casaguides.nrao.edu/index.php/VLA_Self-calibration_Tutorial) · [Back to summary table](#summary--timing)

- **Verdict** `Accepted diff` | **Phase** 1.0 | **Native build** `8f60772129` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `1,882.59 s` vs casa-rs `669.56 s` (**Speedup `2.81x`**) | **Recorded runs** `1`
- **Inputs (1)** `17B-197.sb34290063.eb34589992.58039.86119096065.tar`
- **Source** RC1 paired with fresh CASA

#### Verdict & Analysis

Both MeasurementSets, all eight calibration tables and the signal-to-noise statistics pass. Both runs have the same overlay times for 174 short-interval and six long-interval samples. The largest gain parameter NRMS is `1.54e-6`. The only four image differences are the paired spectral-index and error masks at the two stages.

#### Key Divergences & Controls

- The [independent mask check](selfcal-controls.py) reproduces each engine’s complete mask from the principal residual peak and the restored image. At the four differing pixels, the intensity lies within `0.000271 µJy/beam` of the cutoff. NRMS on the common support stays below `1.01e-5`, matching the [earlier control](../../vla-self-calibration.md) (#176).
- The native environment initially lacked SciPy. Installing SciPy 1.18.1 allowed the native script to run on the original staged data. The times include the one successful run of each engine.

<details>
<summary>Plot Gallery (24 side-by-side PNGs)</summary>

**`Selfcal_3s_SNR_hist_620`**

![Selfcal_3s_SNR_hist_620](plots/vla_self_calibration/Selfcal_3s_SNR_hist_620.side_by_side.png)

**`Selfcal_snr_comparison_620`**

![Selfcal_snr_comparison_620](plots/vla_self_calibration/Selfcal_snr_comparison_620.side_by_side.png)

**`plotms_3C286_phase_time`**

![plotms_3C286_phase_time](plots/vla_self_calibration/plotms_3C286_phase_time.side_by_side.png)

**`plotms_3C286_phase_time_Baselineea01@W12_with_ea05@E04_1054m`**

![plotms_3C286_phase_time_Baselineea01@W12_with_ea05@E04_1054m](plots/vla_self_calibration/plotms_3C286_phase_time_Baselineea01@W12_with_ea05@E04_1054m.side_by_side.png)

**`plotms_compare_3s_96s_ea01_spw3`**

![plotms_compare_3s_96s_ea01_spw3](plots/vla_self_calibration/plotms_compare_3s_96s_ea01_spw3.side_by_side.png)

**`plotms_moo_model_uvwave`**

![plotms_moo_model_uvwave](plots/vla_self_calibration/plotms_moo_model_uvwave.side_by_side.png)

**`plotms_selfcal_initial_corr`**

![plotms_selfcal_initial_corr](plots/vla_self_calibration/plotms_selfcal_initial_corr.side_by_side.png)

**`plotms_selfcal_initial_corr_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12`**

![plotms_selfcal_initial_corr_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12](plots/vla_self_calibration/plotms_selfcal_initial_corr_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12.side_by_side.png)

**`plotms_selfcal_initial_ea15_scan`**

![plotms_selfcal_initial_ea15_scan](plots/vla_self_calibration/plotms_selfcal_initial_ea15_scan.side_by_side.png)

**`plotms_selfcal_initial_ea15_scan_Spw0,1,2,3,4,5,6,7,8`**

![plotms_selfcal_initial_ea15_scan_Spw0,1,2,3,4,5,6,7,8](plots/vla_self_calibration/plotms_selfcal_initial_ea15_scan_Spw0,1,2,3,4,5,6,7,8.side_by_side.png)

**`plotms_selfcal_initial_spw`**

![plotms_selfcal_initial_spw](plots/vla_self_calibration/plotms_selfcal_initial_spw.side_by_side.png)

**`plotms_selfcal_initial_spw_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12`**

![plotms_selfcal_initial_spw_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12](plots/vla_self_calibration/plotms_selfcal_initial_spw_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24,ea05@E04,ea06@N20,ea07@N16,ea08@W16,ea09@N12.side_by_side.png)

**`plotms_selfcal_solint_12s`**

![plotms_selfcal_solint_12s](plots/vla_self_calibration/plotms_selfcal_solint_12s.side_by_side.png)

**`plotms_selfcal_solint_12s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_12s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_12s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.side_by_side.png)

**`plotms_selfcal_solint_24s`**

![plotms_selfcal_solint_24s](plots/vla_self_calibration/plotms_selfcal_solint_24s.side_by_side.png)

**`plotms_selfcal_solint_24s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_24s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_24s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.side_by_side.png)

**`plotms_selfcal_solint_3s`**

![plotms_selfcal_solint_3s](plots/vla_self_calibration/plotms_selfcal_solint_3s.side_by_side.png)

**`plotms_selfcal_solint_3s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_3s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_3s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.side_by_side.png)

**`plotms_selfcal_solint_48s`**

![plotms_selfcal_solint_48s](plots/vla_self_calibration/plotms_selfcal_solint_48s.side_by_side.png)

**`plotms_selfcal_solint_48s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_48s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_48s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.side_by_side.png)

**`plotms_selfcal_solint_6s`**

![plotms_selfcal_solint_6s](plots/vla_self_calibration/plotms_selfcal_solint_6s.side_by_side.png)

**`plotms_selfcal_solint_6s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_6s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_6s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.side_by_side.png)

**`plotms_selfcal_solint_96s`**

![plotms_selfcal_solint_96s](plots/vla_self_calibration/plotms_selfcal_solint_96s.side_by_side.png)

**`plotms_selfcal_solint_96s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24`**

![plotms_selfcal_solint_96s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24](plots/vla_self_calibration/plotms_selfcal_solint_96s_Antennaea01@W12,ea02@W04,ea03@W28,ea04@E24.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 2/2 · CalTables 8/8 · Images 34/38)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 3, 10, 5,290,272 | 3, 10, 5,290,272 |

#### MeasurementSets (2/2 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `obj.ms` | 3,150,576 | 0 | 0 | 303,618,326 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=4.3594e-07, `CORRECTED_DATA`=1.36157e-06, `WEIGHT`=2.27703e-07, `SIGMA`=0 | pass |
| `obj_selfcal.ms` | 3,150,576 | 0 | 0 | 303,618,326 | 0 | 0 | – | `DATA`=1.36157e-06, `WEIGHT`=2.27703e-07, `SIGMA`=1.2593e-07 | pass |

#### CalTables (8/8 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `selfcal_initial.tb` | 225,504 | 0 | 448,978 | 5.6291e-07 | – | 4.83436e-07 | pass |
| `selfcal_combine_pol_solint_3.tb` | 225,504 | 0 | 224,489 | 8.02389e-07 | – | 8.32613e-07 | pass |
| `selfcal_combine_pol_solint_6.tb` | 112,752 | 0 | 112,491 | 7.94274e-07 | – | 1.55525e-06 | pass |
| `selfcal_combine_pol_solint_12.tb` | 57,024 | 0 | 56,892 | 1.46345e-06 | – | 2.38324e-06 | pass |
| `selfcal_combine_pol_solint_24.tb` | 29,808 | 0 | 29,739 | 1.53998e-06 | – | 2.57631e-06 | pass |
| `selfcal_combine_pol_solint_48.tb` | 15,552 | 0 | 15,516 | 1.17577e-06 | – | 1.82712e-06 | pass |
| `selfcal_combine_pol_solint_96.tb` | 7,776 | 0 | 7,758 | 9.38479e-07 | – | 1.33904e-06 | pass |
| `selfcal_combine_pol_solint_12_minsnr_6.tb` | 57,024 | 0 | 55,805 | 1.49839e-06 | – | 2.3852e-06 | pass |

#### PlotMS overlay samples

| Series | CASA rows | Native rows | Times equal | Maximum phase error (°) | Phase NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- |
| `phase_3s.txt` | 174 | 174 | True | 0.0003 | 1.61086e-06 | pass |
| `phase_96s.txt` | 6 | 6 | True | 3e-05 | 6.48741e-07 | pass |

#### Signal-to-noise statistics

pass

#### Images (34/38 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `obj.dirty.9600pix.image` | pass | 2.04001e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.model` | pass | 0 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.pb` | pass | 0 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.psf` | pass | 1.11985e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.residual` | pass | 2.04001e-07 | 0 | true | true | true | true |  |
| `obj.dirty.9600pix.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.alpha` | **diff** | 7.94137e-06 | 1 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.alpha.error` | **diff** | 8.58013e-06 | 1 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.image.tt0` | pass | 2.85965e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.image.tt1` | pass | 4.85892e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.mask` | pass | 0 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.model.tt0` | pass | 4.95099e-07 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.model.tt1` | pass | 1.73959e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.psf.tt0` | pass | 6.34998e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.psf.tt1` | pass | 5.59649e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.psf.tt2` | pass | 6.13969e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.residual.tt0` | pass | 5.6173e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.residual.tt1` | pass | 5.07587e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.sumwt.tt0` | pass | 9.91329e-06 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.sumwt.tt1` | pass | 1.66106e-05 | 0 | true | true | true | true |  |
| `obj.prelim_clean.3arcmin.sumwt.tt2` | pass | 1.00039e-05 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.alpha` | **diff** | 9.76646e-06 | 3 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.alpha.error` | **diff** | 1.00697e-05 | 3 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.image.tt0` | pass | 2.17636e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.image.tt1` | pass | 6.47683e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.mask` | pass | 0 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.model.tt0` | pass | 4.0842e-07 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.model.tt1` | pass | 2.50062e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.psf.tt0` | pass | 7.50366e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.psf.tt1` | pass | 6.72631e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.psf.tt2` | pass | 7.2023e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.residual.tt0` | pass | 6.86695e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.residual.tt1` | pass | 6.79504e-06 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.sumwt.tt0` | pass | 1.21339e-05 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.sumwt.tt1` | pass | 0.000223045 | 0 | true | true | true | true |  |
| `obj.selfcal1_clean.3arcmin.sumwt.tt2` | pass | 1.2182e-05 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=eb858f582c55…` · `native_log_sha256=3ed51c773b0a…` · `original_comparison_sha256=43cd182f2b41…` · `casa_script_sha256=36e07519341b…` · `candidate_script_sha256=36e07519341b…`

</details>

<a id="vla_3c75_polarization"></a>

### 15. `vla_3c75_polarization` — CASA bug

[CASA Guide (`oldid=42490`)](https://casaguides.nrao.edu/index.php/Polarization_Calibration_based_on_CASA_pipeline_standard_reduction:_The_radio_galaxy_3C75) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.0 | **Native build** `8f60772129` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `21,029.61 s` vs casa-rs `8,017.54 s` (**Speedup `2.62x`**) | **Recorded runs** `1`
- **Inputs (2)** `TDRW0001_calibrated_CASA6.5.4.ms.tgz`, `CASA6.5.4_Polarization_Guide_Files.tgz`
- **Source** RC1 native with preserved RC3 CASA reference and timing

#### Verdict & Analysis

The parent MeasurementSet and seven calibration tables pass. The target has 29,088 flag differences and five different row flags. On the [common-scan control](../../vla-3c75-polarization.md), changing only the saved model reproduced that scan’s flag changes. This explains the sensitivity of the subsequent weights and deconvolution to the initial model. It does not establish the cause of every flag. The eight-channel image difference of `0.03542` NRMS reproduces the known CASA normalization error.

#### Key Divergences & Controls

- In the [one-Jy control](../../vla-3c75-polarization.md#cube-normalization), CASA recovered `0.5767 Jy` and the native calculation recovered `1.000001 Jy`. The two cube PSFs differ by `0.01714` NRMS in this guide.
- The [primary-beam check](pb-controls.py) and [spectral-index calculation](polarization.py) reproduce each run’s masks with zero mismatches and values within `7.34e-8` NRMS. The first self-calibration mask difference fell from 13,809 to 829 pixels (#2814). The corrected cutoff adds 13,451 shared faint pixels. On the old common support, alpha and error NRMS are `0.03220` and `0.03728`. On the expanded support they are `0.03695` and `0.04711`.
- The unmasked angles cross the ±90° boundary in 988 pixels. The formula `atan2(U,Q)/2` agrees to `8.35e-6°` in both engines. Six pixels change sides at the 0.5 mJy/beam intensity cutoff. Each Q and U mask reproduces its own cutoff exactly. Among the 4,563 shared pixels, there are no wraps, angle NRMS is `0.000745` and the median absolute difference is `0.01325°`.
- The 31 plot pairs include both time-averaged RR and RL residual ratios. The optional `widebandpbcor` and `rmfit` sections remain outside the default guide run.
- The Mac was idle at launch. No other tutorial ran concurrently. The comparison uses the archived CASA wall time. Time Machine was active at 15 of 134 one-minute checks during the native run. Treat the time as observed wall time.
- The RC1 script changes plot-file handling. The archived script used the same CASA science calls. The owner approved reuse with separate plot checks. Both engines supplied all 31 required plots. Each pair is nonblank.

<details>
<summary>Plot Gallery (31 side-by-side PNGs)</summary>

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

**`plotms_3c75-uvdist_resid_RL`**

![plotms_3c75-uvdist_resid_RL](plots/vla_3c75_polarization/plotms_3c75-uvdist_resid_RL.side_by_side.png)

**`plotms_3c75-uvdist_resid_RR`**

![plotms_3c75-uvdist_resid_RR](plots/vla_3c75_polarization/plotms_3c75-uvdist_resid_RR.side_by_side.png)

**`plotms_3c75_uvwave`**

![plotms_3c75_uvwave](plots/vla_3c75_polarization/plotms_3c75_uvwave.side_by_side.png)

**`plotms_DfQU_amp_ant1`**

![plotms_DfQU_amp_ant1](plots/vla_3c75_polarization/plotms_DfQU_amp_ant1.side_by_side.png)

**`plotms_DfQU_amp_freq`**

![plotms_DfQU_amp_freq](plots/vla_3c75_polarization/plotms_DfQU_amp_freq.side_by_side.png)

**`plotms_DfQU_amp_freq_Antennaea01@W06`**

![plotms_DfQU_amp_freq_Antennaea01@W06](plots/vla_3c75_polarization/plotms_DfQU_amp_freq_Antennaea01@W06.side_by_side.png)

**`plotms_DfQU_phase_chan`**

![plotms_DfQU_phase_chan](plots/vla_3c75_polarization/plotms_DfQU_phase_chan.side_by_side.png)

**`plotms_DfQU_phase_chan_Antennaea01@W06`**

![plotms_DfQU_phase_chan_Antennaea01@W06](plots/vla_3c75_polarization/plotms_DfQU_phase_chan_Antennaea01@W06.side_by_side.png)

**`plotms_Df_amp_freq`**

![plotms_Df_amp_freq](plots/vla_3c75_polarization/plotms_Df_amp_freq.side_by_side.png)

**`plotms_Df_amp_freq_Antennaea01@W06`**

![plotms_Df_amp_freq_Antennaea01@W06](plots/vla_3c75_polarization/plotms_Df_amp_freq_Antennaea01@W06.side_by_side.png)

**`plotms_Df_phase_chan`**

![plotms_Df_phase_chan](plots/vla_3c75_polarization/plotms_Df_phase_chan.side_by_side.png)

**`plotms_Df_phase_chan_Antennaea01@W06`**

![plotms_Df_phase_chan_Antennaea01@W06](plots/vla_3c75_polarization/plotms_Df_phase_chan_Antennaea01@W06.side_by_side.png)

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

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 4, 23, 5,503,680 | 4, 23, 5,503,680 |

#### MeasurementSets (1/2 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `TDRW0001_calibrated.ms` | 5,503,680 | 0 | 0 | 1,120,435,264 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=2.37394e-12, `CORRECTED_DATA`=5.7106e-07, `WEIGHT`=0, `SIGMA`=0 | pass |
| `3C75.ms` | 4,512,456 | 29,088 | 5 | 924,097,508 | 0 | 0 | – | `DATA`=1.30278e-06, `MODEL_DATA`=0.000304981, `CORRECTED_DATA`=0.000129801, `WEIGHT`=0.00202779, `SIGMA`=4.85875e-07 | **diff** |

#### CalTables (7/7 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `TDRW0001_calibrated.Kcross_mbd` | 27 | 0 | 54 | 6.44814e-08 | – | 0 | pass |
| `TDRW0001_calibrated.Kcross_sbd` | 216 | 0 | 432 | 6.67391e-08 | – | 0 | pass |
| `TDRW0001_calibrated.Df` | 216 | 0 | 24,086 | 4.04968e-06 | – | 7.90162e-08 | pass |
| `TDRW0001_calibrated.DfQU` | 216 | 0 | 24,300 | 3.03891e-06 | – | 1.07634e-07 | pass |
| `TDRW0001_calibrated.Xf` | 216 | 0 | 12,150 | 8.19565e-06 | – | 0 | pass |
| `3C75.ScG0` | 1,944 | 0 | 3,872 | 0.000172667 | – | 0.000711384 | pass |
| `3C75.ScB0` | 216 | 0 | 24,300 | 9.00598e-05 | – | 0.00062242 | pass |

#### Images (34/66 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `3C75_chan8.image` | **diff** | 0.0354181 | 0 | true | true | true | true |  |
| `3C75_chan8.model` | **diff** | 0.237799 | 0 | true | true | true | true |  |
| `3C75_chan8.pb` | pass | 0 | 0 | true | true | true | true |  |
| `3C75_chan8.psf` | **diff** | 0.0171442 | 0 | true | true | true | true |  |
| `3C75_chan8.residual` | **diff** | 0.272841 | 0 | true | true | true | true |  |
| `3C75_chan8.sumwt` | **diff** | 0.0152917 | 0 | true | true | true | true |  |
| `3C75_final.Q.image` | **diff** | 0.000497233 | 6 | true | true | true | true |  |
| `3C75_final.U.image` | **diff** | 0.000747186 | 6 | true | true | true | true |  |
| `3C75_final.pola` | **diff** | 0.1347 | 0 | true | true | true | true |  |
| `3C75_final.poli` | pass | 0.000618624 | 0 | true | true | true | true |  |
| `3C75_final_large.image.tt0` | pass | 0.00030438 | 0 | true | true | true | true |  |
| `3C75_final_large.image.tt1` | **diff** | 0.00266618 | 0 | true | true | true | true |  |
| `3C75_final_large.model.tt0` | **diff** | 0.0231886 | 0 | true | true | true | true |  |
| `3C75_final_large.model.tt1` | **diff** | 0.0693844 | 0 | true | true | true | true |  |
| `3C75_final_large.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt0` | pass | 0.000104827 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt1` | pass | 0.000254757 | 0 | true | true | true | true |  |
| `3C75_final_large.psf.tt2` | pass | 0.00015902 | 0 | true | true | true | true |  |
| `3C75_final_large.residual.tt0` | **diff** | 0.0220108 | 0 | true | true | true | true |  |
| `3C75_final_large.residual.tt1` | **diff** | 0.0228845 | 0 | true | true | true | true |  |
| `3C75_final_large.sumwt.tt0` | pass | 0.000120473 | 0 | true | true | true | true |  |
| `3C75_final_large.sumwt.tt1` | pass | 0.000258258 | 0 | true | true | true | true |  |
| `3C75_final_large.sumwt.tt2` | pass | 0.000112623 | 0 | true | true | true | true |  |
| `3C75_initial.image.tt0` | pass | 0.000189763 | 0 | true | true | true | true |  |
| `3C75_initial.image.tt1` | **diff** | 0.00202236 | 0 | true | true | true | true |  |
| `3C75_initial.model.tt0` | **diff** | 0.00937946 | 0 | true | true | true | true |  |
| `3C75_initial.model.tt1` | **diff** | 0.0402314 | 0 | true | true | true | true |  |
| `3C75_initial.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt0` | pass | 1.80951e-05 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt1` | pass | 1.31625e-05 | 0 | true | true | true | true |  |
| `3C75_initial.psf.tt2` | pass | 1.57709e-05 | 0 | true | true | true | true |  |
| `3C75_initial.residual.tt0` | **diff** | 0.0190988 | 0 | true | true | true | true |  |
| `3C75_initial.residual.tt1` | **diff** | 0.0179665 | 0 | true | true | true | true |  |
| `3C75_initial.sumwt.tt0` | pass | 2.12931e-06 | 0 | true | true | true | true |  |
| `3C75_initial.sumwt.tt1` | pass | 1.34723e-06 | 0 | true | true | true | true |  |
| `3C75_initial.sumwt.tt2` | pass | 2.07326e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.alpha` | **diff** | 0.0191043 | 412 | true | true | true | true |  |
| `3C75_initial_I.alpha.error` | **diff** | 0.0212854 | 412 | true | true | true | true |  |
| `3C75_initial_I.image.tt0` | pass | 0.000211389 | 0 | true | true | true | true |  |
| `3C75_initial_I.image.tt1` | **diff** | 0.00251527 | 0 | true | true | true | true |  |
| `3C75_initial_I.model.tt0` | **diff** | 0.00525169 | 0 | true | true | true | true |  |
| `3C75_initial_I.model.tt1` | **diff** | 0.0265725 | 0 | true | true | true | true |  |
| `3C75_initial_I.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt0` | pass | 3.36745e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt1` | pass | 7.323e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.psf.tt2` | pass | 4.62928e-05 | 0 | true | true | true | true |  |
| `3C75_initial_I.residual.tt0` | **diff** | 0.0219817 | 0 | true | true | true | true |  |
| `3C75_initial_I.residual.tt1` | **diff** | 0.022442 | 0 | true | true | true | true |  |
| `3C75_initial_I.sumwt.tt0` | pass | 4.29208e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.sumwt.tt1` | pass | 4.01637e-06 | 0 | true | true | true | true |  |
| `3C75_initial_I.sumwt.tt2` | pass | 4.11085e-06 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.alpha` | **diff** | 0.03695 | 829 | true | true | true | true |  |
| `3C75_selfcal_1.alpha.error` | **diff** | 0.0471101 | 829 | true | true | true | true |  |
| `3C75_selfcal_1.image.tt0` | pass | 0.000477705 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.image.tt1` | **diff** | 0.00394483 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.model.tt0` | **diff** | 0.0675605 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.model.tt1` | **diff** | 0.0910621 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt0` | pass | 9.11066e-05 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt1` | pass | 0.000249252 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.psf.tt2` | pass | 0.000135143 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.residual.tt0` | **diff** | 0.0359787 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.residual.tt1` | **diff** | 0.0393795 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.sumwt.tt0` | pass | 0.000110966 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.sumwt.tt1` | pass | 0.000236883 | 0 | true | true | true | true |  |
| `3C75_selfcal_1.sumwt.tt2` | pass | 0.000102607 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=03d9d63ccbe1…` · `native_log_sha256=9905678420bc…` · `original_comparison_sha256=993127833d30…` · `casa_script_sha256=c396f8be1cb8…` · `candidate_script_sha256=a9314d4e63b0…`

</details>

<a id="vla_w49a_data_combination"></a>

### 16. `vla_w49a_data_combination` — CASA bug

[CASA Guide (`oldid=42192`)](https://casaguides.nrao.edu/index.php/VLA_Data_Combination) · [W49A combination writeup](../../w49a.md) · [W49A plotms writeup](../../w49a-plotms.md) · [W49A X-band primary beam figure](../../w49a/x-band-primary-beam.png) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `development` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `558.56 s` vs casa-rs `416.15 s` (**Speedup `1.34x`**) | **Recorded runs** `1`
- **Inputs (1)** `VLA-combination-W49A.tar.gz` (`A-W49A.ms`, `B-W49A.ms`, `C-W49A.ms`, …)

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

#### `listobs` Check (pass)

`num_fields_ok=True`, `nscans_ok=True`

#### MeasurementSets (5/5 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

### 17. `vla_g55_flagging` — Accepted diff

[CASA Guide (`oldid=42307`)](https://casaguides.nrao.edu/index.php/VLA_CASA_Flagging) · [Back to summary table](#summary--timing)

- **Verdict** `Accepted diff` | **Phase** 1.0 | **Native build** `8f60772129` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `794.84 s` vs casa-rs `770.46 s` (**Speedup `1.03x`**) | **Recorded runs** `1`
- **Inputs (1)** `SNR_G55_10s.tar.gz`
- **Source** RC1 paired with fresh CASA

#### Verdict & Analysis

The original MeasurementSets match across 699,494,400 samples. After Hanning smoothing, both calibration tables pass. The corrected visibilities differ by `3.29e-6` NRMS. The final 2,452 differing flags reproduce the earlier sensitivity to tiny changes in calibrated input. The earlier 937 row-flag disagreements are gone.

#### Key Divergences & Controls

- The [common-input control](../../1.1-rc1.md) found no flag or row-flag differences when the nine flagging and extension steps used the same calibrated data from either engine. The independent runs again agree on the summary after TFCrop and on the final summary.
- The time and elevation plot (#2808) has the same three tracks in both engines. Both summaries report zero PlotMS errors. The eleventh RC3 comparison slot was an optional `flagcmd` figure. Both scripts defer that plot and the associated application step by default (#2699).

<details>
<summary>Plot Gallery (10 side-by-side PNGs)</summary>

**`Elevation_vs_Time`**

![Elevation_vs_Time](plots/vla_g55_flagging/Elevation_vs_Time.side_by_side.png)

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

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 3, 300, 2,732,400 | 3, 300, 2,732,400 |

#### MeasurementSets (1/2 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `SNR_G55_10s.ms` | 2,732,400 | 0 | 0 | 619,307,006 | 0 | 0 | – | `DATA`=0, `WEIGHT`=0, `SIGMA`=0 | pass |
| `SNR_G55_10s-hanning.ms` | 2,732,400 | 2,452 | 0 | 395,129,232 | 0 | 0 | – | `DATA`=0, `CORRECTED_DATA`=3.28689e-06, `WEIGHT`=0, `SIGMA`=0 | **diff** |

#### CalTables (2/2 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `SNR_G55_10s-hanning.initPh` | 31,648 | 0 | 60,097 | 1.24432e-05 | – | 2.97252e-06 | pass |
| `SNR_G55_10s-hanning.initBP` | 92 | 0 | 11,289 | 2.38404e-06 | – | 2.71306e-06 | pass |

#### `imstat` checks (2/2 passed)

| Check | Status | Details |
| --- | --- | --- |
| `flag_summary_after_tfcrop` | pass | `diffs`=none |
| `flag_summary_final` | pass | `diffs`=none |

#### Digests & Provenance

`casa_log_sha256=80a314bc8ac9…` · `native_log_sha256=fb3cfdd56c6a…` · `original_comparison_sha256=5b43daeb6f53…` · `casa_script_sha256=8e518be99dba…` · `candidate_script_sha256=8e518be99dba…`

</details>

<a id="vla_g192_bandpass_slope"></a>

### 18. `vla_g192_bandpass_slope` — Pass

[CASA Guide (`oldid=42408`)](https://casaguides.nrao.edu/index.php/VLA_CASA_Bandpass_Slope) · [Back to summary table](#summary--timing)

- **Verdict** `Pass` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `development` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `625.24 s` vs casa-rs `623.70 s` (**Speedup `1.00x`**) | **Recorded runs** `1`
- **Inputs (1)** `G192-BP.ms.tar.gz` (`G192-BP.ms`)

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

#### `listobs` Check (pass)

| Key | CASA (`fields`, `scans`, `rows`) | casa-rs (`fields`, `scans`, `rows`) |
| --- | --- | --- |
| `listobs` | `2`, `2`, `1769355` | `2`, `2`, `1769355` |

#### MeasurementSets (1/1 passed)

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

### 19. `vla_3c129_pband_continuum` — CASA bug

[CASA Guide (`oldid=41952`)](https://casaguides.nrao.edu/index.php/VLA_Radio_galaxy_3C_129:_P-band_continuum_tutorial) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.0 | **Native build** `8f60772129` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `30,305.57 s` vs casa-rs `14,844.00 s` (**Speedup `2.04x`**) | **Recorded runs** `1`
- **Inputs (2)** `P_band_3C129.tgz`, `igsg0580.15i`
- **Source** RC1 native with preserved RC3 CASA reference and timing

#### Verdict & Analysis

The two imports agree on all channel flags and on every common unflagged visibility. CASA then flags samples in correlations the guide did not select. This changes the data available for calibration and imaging. The independently restored intensity images differ by `0.07016` NRMS before self-calibration and `0.08057` afterwards, compared with `0.07025` and `0.08130` in RC3. Both restored intensity masks agree. The independent calibration and spectral-index products still differ substantially. These measurements do not establish full numerical agreement.

#### Key Divergences & Controls

- The [saved flag check](3c129-flags.py) matched all 112 online commands byte for byte. Across 4,275,936 keyed rows, timestamps differed by at most one adjacent floating-point value (0.954 microseconds). All 2,189,279,232 flags agree before TFCrop. The next backup differs on 71,284,446 flags, exactly as in RC3. The [readback](guide-controls.json) records all five checkpoints. The first four difference counts match RC3. Before the second `applycal`, 56,525,172 flags differ, four more than in RC3, all four in data description 3. Row flags agree at all five checkpoints.
- In the [earlier controlled comparisons](../../vla-3c129-pband.md), restoring the unselected correlations in CASA or disabling automatic extension eliminated every sampled flag difference. With common inputs, four calibration solves agreed within `8.01e-6`, five smoothing checks agreed exactly and the sampled dirty image and PSF agreed within `6.2e-7`. The independent requantizer tables differ by 54 rows. The largest weight discrepancy in the earlier run was on the calibrator, outside the target imaging windows.
- The [mask check](pb-controls.py) reproduced `.alpha` and `.alpha.error` exactly for both images from each engine using its own residual peak inside the primary beam. Using the global peak instead would change 46,537 pixels in the native self-calibrated mask. The different image intensities and thresholds still leave 1,002,532 initial and 1,106,515 final mask differences between engines.
- The Mac was idle at launch. No other tutorial ran concurrently. The comparison uses the archived CASA wall time. Time Machine was active at 25 of 248 one-minute checks during the native run. Treat the time as observed wall time.
- The RC1 script changes native online flag handling. The archived script used the same CASA science calls. The owner approved reuse with separate plot checks. Both engines supplied all 22 required plots. Each pair is nonblank. The archived CASA run also supplied `3C129_pband_plotants.png`. The native script explicitly defers the optional antenna map (#2699). The raw score retains this unpaired figure.

<details>
<summary>Plot Gallery (22 side-by-side PNGs)</summary>

**`3C129_pband.ms.IGS_TEC_at_site`**

![3C129_pband.ms.IGS_TEC_at_site](plots/vla_3c129_pband_continuum/3C129_pband.ms.IGS_TEC_at_site.side_by_side.png)

**`3C129_pband_3C147_prebp`**

![3C129_pband_3C147_prebp](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp.side_by_side.png)

**`3C129_pband_3C147_prebp_Baselineea01@N12_with_ea02@N16_559m`**

![3C129_pband_3C147_prebp_Baselineea01@N12_with_ea02@N16_559m](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_Baselineea01@N12_with_ea02@N16_559m.side_by_side.png)

**`3C129_pband_3C147_prebp_hanning`**

![3C129_pband_3C147_prebp_hanning](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning.side_by_side.png)

**`3C129_pband_3C147_prebp_hanning_Baselineea01@N12_with_ea02@N16_559m`**

![3C129_pband_3C147_prebp_hanning_Baselineea01@N12_with_ea02@N16_559m](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_Baselineea01@N12_with_ea02@N16_559m.side_by_side.png)

**`3C129_pband_3C147_prebp_hanning_automatic`**

![3C129_pband_3C147_prebp_hanning_automatic](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_automatic.side_by_side.png)

**`3C129_pband_3C147_prebp_hanning_automatic_Baselineea01@N12_with_ea02@N16_559m`**

![3C129_pband_3C147_prebp_hanning_automatic_Baselineea01@N12_with_ea02@N16_559m](plots/vla_3c129_pband_continuum/3C129_pband_3C147_prebp_hanning_automatic_Baselineea01@N12_with_ea02@N16_559m.side_by_side.png)

**`3C129_pband_B1_amp`**

![3C129_pband_B1_amp](plots/vla_3c129_pband_continuum/3C129_pband_B1_amp.side_by_side.png)

**`3C129_pband_B1_amp_Antennaea01@N12`**

![3C129_pband_B1_amp_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_B1_amp_Antennaea01@N12.side_by_side.png)

**`3C129_pband_B1_phase`**

![3C129_pband_B1_phase](plots/vla_3c129_pband_continuum/3C129_pband_B1_phase.side_by_side.png)

**`3C129_pband_B1_phase_Antennaea01@N12`**

![3C129_pband_B1_phase_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_B1_phase_Antennaea01@N12.side_by_side.png)

**`3C129_pband_G1_amp`**

![3C129_pband_G1_amp](plots/vla_3c129_pband_continuum/3C129_pband_G1_amp.side_by_side.png)

**`3C129_pband_G1_amp_Antennaea01@N12`**

![3C129_pband_G1_amp_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_G1_amp_Antennaea01@N12.side_by_side.png)

**`3C129_pband_G1_phase`**

![3C129_pband_G1_phase](plots/vla_3c129_pband_continuum/3C129_pband_G1_phase.side_by_side.png)

**`3C129_pband_G1_phase_Antennaea01@N12`**

![3C129_pband_G1_phase_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_G1_phase_Antennaea01@N12.side_by_side.png)

**`3C129_pband_Gs1_amp`**

![3C129_pband_Gs1_amp](plots/vla_3c129_pband_continuum/3C129_pband_Gs1_amp.side_by_side.png)

**`3C129_pband_Gs1_amp_Antennaea01@N12`**

![3C129_pband_Gs1_amp_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_Gs1_amp_Antennaea01@N12.side_by_side.png)

**`3C129_pband_Gs1_phase`**

![3C129_pband_Gs1_phase](plots/vla_3c129_pband_continuum/3C129_pband_Gs1_phase.side_by_side.png)

**`3C129_pband_Gs1_phase_Antennaea01@N12`**

![3C129_pband_Gs1_phase_Antennaea01@N12](plots/vla_3c129_pband_continuum/3C129_pband_Gs1_phase_Antennaea01@N12.side_by_side.png)

**`3C129_pband_K1_delay`**

![3C129_pband_K1_delay](plots/vla_3c129_pband_continuum/3C129_pband_K1_delay.side_by_side.png)

**`3C147_postbandpass_rflag`**

![3C147_postbandpass_rflag](plots/vla_3c129_pband_continuum/3C147_postbandpass_rflag.side_by_side.png)

**`3C147_postbandpass_rflag_Baselineea01@N12_with_ea02@N16_559m`**

![3C147_postbandpass_rflag_Baselineea01@N12_with_ea02@N16_559m](plots/vla_3c129_pband_continuum/3C147_postbandpass_rflag_Baselineea01@N12_with_ea02@N16_559m.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 1/3 · CalTables 2/12 · Images 6/32)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 2, 5, 5,077,674 | 2, 5, 5,077,674 |

#### MeasurementSets (1/3 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `3C129.ms` | 5,077,674 | 0 | 0 | 2,545,497,600 | 9.53674e-07 | 8.33186e-06 | false | `DATA`=0, `WEIGHT`=0, `SIGMA`=7.23703e-08 | pass |
| `3C129_pband.ms` | 4,275,936 | 67,722,780 | 0 | 814,318,776 | 9.53674e-07 | 8.33186e-06 | false | `DATA`=0, `MODEL_DATA`=1.12245e-19, `CORRECTED_DATA`=0.0341846, `WEIGHT`=42.1042, `SIGMA`=0 | **diff** |
| `3C129_pband_target.ms` | 3,090,528 | 46,129,420 | 125,695 | 535,030,952 | 9.53674e-07 | 8.33186e-06 | false | `DATA`=0.0163521, `MODEL_DATA`=0.068817, `CORRECTED_DATA`=0.0176308, `WEIGHT`=0.0583876, `SIGMA`=0.171027 | **diff** |

#### CalTables (2/12 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `3C129_pband.antpos` | 27 | 0 | 81 | 0 | – | 0 | pass |
| `3C129_pband.tecim` | 19,089 | 0 | 19,089 | 4.96503e-08 | – | 0 | pass |
| `3C129_pband.rq` | – | – | – | – | – | – | **diff** |
| `3C129_pband.G0` | 64,341 | 6,462 | 87,165 | 0.568919 | – | 0.0936774 | **diff** |
| `3C129_pband.K0` | 405 | 18 | 658 | 0.83264 | – | 0 | **diff** |
| `3C129_pband.B0` | 405 | 4,211 | 71,459 | 0.563849 | – | 0.0906835 | **diff** |
| `3C129_pband.K1` | – | – | – | – | – | – | **diff** |
| `3C129_pband.B1` | – | – | – | – | – | – | **diff** |
| `3C129_pband.G1` | – | – | – | – | – | – | **diff** |
| `3C129_pband.Gs1` | – | – | – | – | – | – | **diff** |
| `3C129_pband_target.ScG0` | 324 | 16 | 486 | 0.0130271 | – | 0.0909749 | **diff** |
| `3C129_pband_target.ScB0` | 162 | 663 | 29,271 | 0.0537241 | – | 0.0351261 | **diff** |

#### Images (6/32 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `3C129_clean_sc0.alpha` | **diff** | 0.359287 | 1,106,515 | true | true | true | true |  |
| `3C129_clean_sc0.alpha.error` | **diff** | 0.343937 | 1,106,515 | true | true | true | true |  |
| `3C129_clean_sc0.image.tt0` | **diff** | 0.080568 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.image.tt1` | **diff** | 0.317788 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.mask` | pass | 0 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.model.tt0` | **diff** | 0.0598915 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.model.tt1` | **diff** | 0.284654 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.psf.tt0` | **diff** | 0.0575733 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.psf.tt1` | **diff** | 0.142831 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.psf.tt2` | **diff** | 0.141961 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.residual.tt0` | **diff** | 0.220428 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.residual.tt1` | **diff** | 0.336951 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.sumwt.tt0` | **diff** | 0.00817246 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.sumwt.tt1` | pass | 0.000427826 | 0 | true | true | true | true |  |
| `3C129_clean_sc0.sumwt.tt2` | **diff** | 0.00736251 | 0 | true | true | true | true |  |
| `3C129_initial_clean.alpha` | **diff** | 0.324774 | 1,002,532 | true | true | true | true |  |
| `3C129_initial_clean.alpha.error` | **diff** | 0.312887 | 1,002,532 | true | true | true | true |  |
| `3C129_initial_clean.image.tt0` | **diff** | 0.0701598 | 0 | true | true | true | true |  |
| `3C129_initial_clean.image.tt1` | **diff** | 0.280077 | 0 | true | true | true | true |  |
| `3C129_initial_clean.mask` | pass | 0 | 0 | true | true | true | true |  |
| `3C129_initial_clean.model.tt0` | **diff** | 0.0507014 | 0 | true | true | true | true |  |
| `3C129_initial_clean.model.tt1` | **diff** | 0.280876 | 0 | true | true | true | true |  |
| `3C129_initial_clean.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `3C129_initial_clean.psf.tt0` | **diff** | 0.0511508 | 0 | true | true | true | true |  |
| `3C129_initial_clean.psf.tt1` | **diff** | 0.131313 | 0 | true | true | true | true |  |
| `3C129_initial_clean.psf.tt2` | **diff** | 0.130366 | 0 | true | true | true | true |  |
| `3C129_initial_clean.residual.tt0` | **diff** | 0.184985 | 0 | true | true | true | true |  |
| `3C129_initial_clean.residual.tt1` | **diff** | 0.296454 | 0 | true | true | true | true |  |
| `3C129_initial_clean.sumwt.tt0` | pass | 0.000919569 | 0 | true | true | true | true |  |
| `3C129_initial_clean.sumwt.tt1` | **diff** | 0.0227477 | 0 | true | true | true | true |  |
| `3C129_initial_clean.sumwt.tt2` | **diff** | 0.00720152 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=c828abaff01e…` · `native_log_sha256=0cec72f29f67…` · `original_comparison_sha256=a1f9be7237ab…` · `casa_script_sha256=811f4adc48cd…` · `candidate_script_sha256=452e5769502c…`

</details>

<a id="vla_mg0414_pband_line"></a>

### 20. `vla_mg0414_pband_line` — CASA bug

[CASA Guide (`oldid=42234`)](https://casaguides.nrao.edu/index.php?title=MG0414%2B0534_P-band_Spectral_Line_Tutorial) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.0 | **Native build** `8f60772129` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `5,211.41 s` vs casa-rs `4,051.32 s` (**Speedup `1.29x`**) | **Recorded runs** `1`
- **Inputs (2)** `MG0414_d1_data.ms.tgz`, `igsg2580.16i`
- **Source** RC1 native with preserved RC3 CASA reference and timing

#### Verdict & Analysis

The unrestricted line-cube call completed on the installed RC1 wheel (#2811). The restored image and its primary-beam correction agree to `4.04e-4` NRMS or better. The initial MeasurementSet, ten of twelve calibration tables and all 14 plots pass. CASA’s single-precision Briggs density calculation changes the continuum weights. The resulting model differences propagate through self-calibration and the last flagging pass.

#### Key Divergences & Controls

- The [CASA beam refit](mg-beams.py) on a copy of the native PSF agrees at single precision in every channel of the PSF, restored image and beam-corrected image. At pixel `(131, 130)` spectrum NRMS is `2.48e-5`. The same 17 channels have zero weight. The minimum among the other 449 is at channel 277 in both cubes.
- The [prior weighting and calibration controls](https://github.com/bglenden/casa-rs/blob/c812e28920db7d2fddb425a9cbdf3826bd5929d3/docs/tutorial-parity/artifacts/rc3/mg0414-weighting.md) reproduce the initial `0.36258` sum-of-weights NRMS. The two self-calibration gain differences and 15,260 final flag differences match the earlier run. On identical native inputs the earlier CASA flagging control matched every flag and all eight cube products passed. Here the model and residual differ at `0.00313` and `0.00303` NRMS. The weight sum differs by `0.000147` NRMS and passes the current guide comparator.
- An interrupted download left the first native attempt without `antpos.cal`. Its results and timing are excluded. For the completed run the wheel read 17 local NRAO replies verified against the RC3 hashes. All 81 antenna offsets and flags agree. Interactive viewer and optional antenna plots remain outside this run.
- The Mac was idle at launch. No other tutorial ran concurrently. The comparison uses the archived CASA wall time. Time Machine was active at 6 of 68 one-minute checks during the native run. Treat the time as observed wall time.

<details>
<summary>Plot Gallery (14 side-by-side PNGs)</summary>

**`MG0414_d1_data.ms.IGS_TEC_at_site`**

![MG0414_d1_data.ms.IGS_TEC_at_site](plots/vla_mg0414_pband_line/MG0414_d1_data.ms.IGS_TEC_at_site.side_by_side.png)

**`MG0414_d1_data.ms__.IGS_TEC_at_site`**

![MG0414_d1_data.ms__.IGS_TEC_at_site](plots/vla_mg0414_pband_line/MG0414_d1_data.ms__.IGS_TEC_at_site.side_by_side.png)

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
<summary>Full Measurement Appendix (MS 1/5 · CalTables 10/12 · Images 15/36)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 2, 10, 1,179,738 | 2, 10, 1,179,738 |

#### MeasurementSets (1/5 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `MG0414_d1_data.ms` | 1,179,738 | 0 | 0 | 1,781,452,400 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=1.16803e-11, `CORRECTED_DATA`=0.000215044, `WEIGHT`=0, `SIGMA`=0 | pass |
| `MG0414_d1_calibrated.ms` | 905,179 | 0 | 0 | 812,850,742 | 0 | 0 | – | `DATA`=0.000191907, `MODEL_DATA`=0.0133964, `CORRECTED_DATA`=0.000194185, `WEIGHT`=2.09632e-07, `SIGMA`=0 | **diff** |
| `MG0414_d1_sc1.ms` | 905,179 | 0 | 0 | 812,038,052 | 0 | 0 | – | `DATA`=0.000193674, `MODEL_DATA`=0.0023677, `CORRECTED_DATA`=0.000191399, `WEIGHT`=2.89895e-07, `SIGMA`=1.10677e-07 | **diff** |
| `MG0414_d1_sc2.ms` | 904,274 | 0 | 0 | 811,906,046 | 0 | 0 | – | `DATA`=0.000191261, `MODEL_DATA`=0.00181627, `CORRECTED_DATA`=0.000191804, `WEIGHT`=3.06226e-05, `SIGMA`=1.50773e-07 | **diff** |
| `MG0414_d1_sc3ap.ms` | 904,127 | 15,260 | 0 | 666,711,720 | 0 | 0 | – | `DATA`=7.75133e-05, `WEIGHT`=3.11043e-05, `SIGMA`=1.68089e-05 | **diff** |

#### CalTables (10/12 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `antpos.cal` | 27 | 0 | 81 | 0 | – | 0 | pass |
| `tecim.cal` | 84,267 | 0 | 84,267 | 5.05403e-08 | – | 0 | pass |
| `rq.cal` | 264,924 | 0 | 1,059,668 | 0 | – | 0 | pass |
| `delays.cal` | 27 | 0 | 52 | 9.24494e-05 | – | 0 | pass |
| `bpphase.gcal` | 6,858 | 0 | 12,986 | 1.01132e-05 | – | 2.97501e-06 | pass |
| `bandpass.cal` | 81 | 0 | 70,044 | 0.000165838 | – | 0.00104076 | pass |
| `intphase.gcal` | 6,858 | 0 | 12,986 | 3.00914e-05 | – | 7.46559e-06 | pass |
| `scanphase.gcal` | 81 | 0 | 156 | 2.62632e-05 | – | 3.68072e-06 | pass |
| `amp.gcal` | 81 | 0 | 156 | 1.50295e-05 | – | 1.40788e-06 | pass |
| `sc1.gcal` | 3,537 | 0 | 6,812 | 0.00144674 | – | 0.000512406 | **diff** |
| `sc2.gcal` | 7,047 | 0 | 13,548 | 0.00137884 | – | 2.20244e-05 | **diff** |
| `sc3ap.gcal` | 7,047 | 0 | 13,548 | 3.65423e-05 | – | 1.23867e-05 | pass |

#### Images (15/36 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `MG0414_d1_cont_R03.image` | **diff** | 0.107854 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.mask` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.model` | **diff** | 0.0153579 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.pb` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.psf` | **diff** | 0.116957 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.residual` | **diff** | 0.120322 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_R03.sumwt` | **diff** | 0.362582 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.image` | **diff** | 0.067418 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.mask` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.model` | **diff** | 0.00192557 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.pb` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.psf` | **diff** | 0.116957 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.residual` | **diff** | 0.119645 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc1.R03.sumwt` | **diff** | 0.362582 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.image` | **diff** | 0.0614228 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.mask` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.model` | **diff** | 0.001512 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.pb` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.psf` | **diff** | 0.116969 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.residual` | **diff** | 0.131155 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc2_R03.sumwt` | **diff** | 0.362559 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.image` | **diff** | 0.0517839 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.mask` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.model` | pass | 0.000917208 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.pb` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.psf` | **diff** | 0.0914364 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.residual` | **diff** | 0.108835 | 0 | true | true | true | true |  |
| `MG0414_d1_cont_sc3ap_R03.sumwt` | **diff** | 0.266509 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.image` | pass | 0.00040326 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.image.pbcor` | pass | 0.000403348 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.mask` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.model` | **diff** | 0.00312889 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.pb` | pass | 0 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.psf` | pass | 4.53236e-05 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.residual` | **diff** | 0.00303345 | 0 | true | true | true | true |  |
| `MG0414_d1_line_sc3ap_vel_R03.sumwt` | pass | 0.000146612 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=e94ca47dd852…` · `native_log_sha256=520d67d7fb4d…` · `original_comparison_sha256=c0c1151684a5…` · `casa_script_sha256=6500c3b7c168…` · `candidate_script_sha256=6500c3b7c168…`

</details>

<a id="vla_irc10216_spectral_line"></a>

### 21. `vla_irc10216_spectral_line` — Accepted diff

[CASA Guide (`oldid=42680`)](https://casaguides.nrao.edu/index.php?title=VLA_high_frequency_Spectral_Line_tutorial_-_IRC%2B10216-CASA6.7.2) · [Back to summary table](#summary--timing)

- **Verdict** `Accepted diff` | **Phase** 1.1 | **Native build** `7c333f5e85` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `553.21 s` vs casa-rs `158.41 s` (**Speedup `3.49x`**) | **Recorded runs** `1`
- **Inputs (1)** `TDRW0001_10s.ms.tgz`
- **Source** Original RC1 paired run at `7c333f5e85`. Time and unmodified comparison retained.

#### Verdict & Analysis

Eight of ten calibration tables agree. Small shifts in the times used to select solutions change flags in three scans, which changes the four MeasurementSets, statistical weights and downstream fluxes. Fifteen of 45 images pass directly. The largest remaining differences come from where the iterative deconvolution puts model components. Those differences propagate to the moments and spectral fit. The [installed wheel](irc10216.md#rebuilt-wheel-verification) restored the missing flux on the saved noise cube without changing the RMS used for cleaning.

#### Key Divergences & Controls

- On the same inputs, the paired gain and bandpass fits have identical flags and parameter NRMS at most `2.83e-6`. Both engines apply the same tables with identical flags. Changing sub-integration times by at most 10 µs in CASA alone shifts its bandpass by `0.001711` NRMS. See the [time and flag controls](irc10216.md#key-divergences-and-controls).
- All ten extra PSF and weight differences disappear with CASA’s calibrated data. Twelve automatic and full-cube products match published RC3 exactly on those inputs. Holding each final model fixed brings paired restored images within `6.71e-7` NRMS and residuals within `1.52e-6`. The [original measurements](irc10216.json) retain every independent difference.
- The first attempt lacked VLA gain curves. The successful pair used a private measures copy with the Mac CASA VLA tables and calibrator models. Only that pair contributes timing.

<details>
<summary>Plot Gallery (22 side-by-side PNGs)</summary>

**`ant_locations_linspaced`**

![ant_locations_linspaced](plots/vla_irc10216_spectral_line/ant_locations_linspaced.side_by_side.png)

**`ant_locations_logspaced`**

![ant_locations_logspaced](plots/vla_irc10216_spectral_line/ant_locations_logspaced.side_by_side.png)

**`bp_chan_phase_bl`**

![bp_chan_phase_bl](plots/vla_irc10216_spectral_line/bp_chan_phase_bl.side_by_side.png)

**`bp_chan_phase_refant_CorrRR`**

![bp_chan_phase_refant_CorrRR](plots/vla_irc10216_spectral_line/bp_chan_phase_refant_CorrRR.side_by_side.png)

**`bp_time_phase_bl`**

![bp_time_phase_bl](plots/vla_irc10216_spectral_line/bp_time_phase_bl.side_by_side.png)

**`bp_time_phase_refant_CorrRR`**

![bp_time_phase_refant_CorrRR](plots/vla_irc10216_spectral_line/bp_time_phase_refant_CorrRR.side_by_side.png)

**`cal_bp_chan_amp_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05`**

![cal_bp_chan_amp_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05](plots/vla_irc10216_spectral_line/cal_bp_chan_amp_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05.side_by_side.png)

**`cal_bp_chan_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05`**

![cal_bp_chan_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05](plots/vla_irc10216_spectral_line/cal_bp_chan_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05.side_by_side.png)

**`cal_flux_time_amp_Antennaea01@W06`**

![cal_flux_time_amp_Antennaea01@W06](plots/vla_irc10216_spectral_line/cal_flux_time_amp_Antennaea01@W06.side_by_side.png)

**`cal_gain_time_amp_Antennaea01@W06`**

![cal_gain_time_amp_Antennaea01@W06](plots/vla_irc10216_spectral_line/cal_gain_time_amp_Antennaea01@W06.side_by_side.png)

**`cal_gn_time_amp_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05`**

![cal_gn_time_amp_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05](plots/vla_irc10216_spectral_line/cal_gn_time_amp_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05.side_by_side.png)

**`cal_gn_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05`**

![cal_gn_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05](plots/vla_irc10216_spectral_line/cal_gn_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05.side_by_side.png)

**`cal_ign_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05`**

![cal_ign_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05](plots/vla_irc10216_spectral_line/cal_ign_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05.side_by_side.png)

**`cal_pbp_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05`**

![cal_pbp_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05](plots/vla_irc10216_spectral_line/cal_pbp_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05.side_by_side.png)

**`cal_sgn_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05`**

![cal_sgn_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05](plots/vla_irc10216_spectral_line/cal_sgn_time_phase_Antennaea01@W06,ea02@W04,ea03@W07,ea04@N04,ea05@E05,ea06@N06,ea07@E04,ea08@E01,ea09@N05.side_by_side.png)

**`cal_target_chan_amp`**

![cal_target_chan_amp](plots/vla_irc10216_spectral_line/cal_target_chan_amp.side_by_side.png)

**`cal_target_uvdist_amp`**

![cal_target_uvdist_amp](plots/vla_irc10216_spectral_line/cal_target_uvdist_amp.side_by_side.png)

**`uncal_amp_time`**

![uncal_amp_time](plots/vla_irc10216_spectral_line/uncal_amp_time.side_by_side.png)

**`uncal_amp_time_target`**

![uncal_amp_time_target](plots/vla_irc10216_spectral_line/uncal_amp_time_target.side_by_side.png)

**`uncal_amp_uvdist_target`**

![uncal_amp_uvdist_target](plots/vla_irc10216_spectral_line/uncal_amp_uvdist_target.side_by_side.png)

**`uncal_elevation_time`**

![uncal_elevation_time](plots/vla_irc10216_spectral_line/uncal_elevation_time.side_by_side.png)

**`weather`**

![weather](plots/vla_irc10216_spectral_line/weather.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 0/4 · CalTables 8/10 · Images 15/45)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 4, 47, 472,674 | 4, 47, 472,674 |

#### MeasurementSets (0/4 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `TDRW0001_10s.ms.prior` | 472,674 | 1,123,840 | 650 | 100,947,200 | 0 | 0 | true | `DATA`=1.34495e-07, `MODEL_DATA`=8.27303e-08, `CORRECTED_DATA`=0.00291408, `WEIGHT`=1.45251e-07, `SIGMA`=8.35242e-08 | **diff** |
| `irc10216.ms` | 284,080 | 0 | 0 | 32,953,280 | 0 | 0 | true | `DATA`=0.00399631, `WEIGHT`=1.46332e-07, `SIGMA`=8.40128e-08 | **diff** |
| `irc10216.ms.contsub` | 284,080 | 0 | 0 | 32,953,280 | 0 | 0 | true | `DATA`=0.00399666, `WEIGHT`=0.00697062, `SIGMA`=0.00354503 | **diff** |
| `irc10216.ms.contsub.cvel` | 142,040 | 0 | 0 | 2,840,800 | 0 | 0 | true | `DATA`=0.00227303, `WEIGHT`=0.00364379, `SIGMA`=0.00204186 | **diff** |

#### CalTables (8/10 passed)

| CalTable | Rows | Flag diffs | Common unflagged | `CPARAM` NRMS | `FPARAM` NRMS | `SNR` NRMS | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `cal.ant` | 27 | 0 | 81 | 0 | – | 0 | pass |
| `cal.gc` | 54 | 0 | 432 | 0 | – | 0 | pass |
| `cal.tau` | 54 | 0 | 54 | 0 | – | 0 | pass |
| `cal.dly` | 54 | 0 | 108 | 5.04247e-05 | – | 0 | pass |
| `cal.pbp` | 1,728 | 0 | 2,272 | 5.38906e-07 | – | 1.31392e-06 | pass |
| `cal.bp` | 54 | 0 | 6,656 | 0.0017108 | – | 0.030248 | **diff** |
| `cal.ign` | 26,055 | 0 | 33,314 | 0.000207612 | – | 0.000102676 | pass |
| `cal.sgn` | 1,404 | 0 | 2,700 | 5.25895e-05 | – | 7.08279e-05 | pass |
| `cal.gn` | 1,404 | 0 | 2,636 | 0.00205606 | – | 0.0112492 | **diff** |
| `cal.flx` | 162 | 0 | 324 | 0.000740056 | – | 0 | pass |

#### Statistics and task summaries

| Check | Status | Differences (casa-rs vs CASA) |
| --- | --- | --- |
| `zenith_opacities` | pass | none |
| `fluxscale_results` | **diff** | 0.0.fluxd.[0].0.2958984358997057 != 0.29659064399927715<br>0.0.fluxdErr.[0].0.00525500243898603 != 0.005225281455432369<br>0.covarMat.[0].[1].-0.0030547533656479437 != -0.0010301856559031502<br>0.covarMat.[1].[0].-0.0030547533656479437 != -0.0010301856559031502<br>0.covarMat.[1].[1].640.2299274742456 != 634.057837199398<br>0.spidx.[1].5.08876462088948 != 3.826856800946623<br>0.spidxerr.[1].0.0 != 1.6980462943489712e-05 |
| `statwt_results` | **diff** | mean.3.583265076603469 != 3.5793293202026177<br>variance.1.4537452532028532 != 1.4461405609820834 |
| `noise_stats` | pass on recheck | Original wheel omitted flux. [Installed wheel](imstat-wheel.json) `8f60772129` returned `0.0809387535522` on the saved native cube against CASA `0.0809276110763` on the independent reference cube. RMS unchanged. |
| `imstat_cont` | pass | none |
| `imstat_mom0` | **diff** | flux.[0].78.20822611204522 != 78.10497801653676<br>max.[0].0.38289138674736023 != 0.3834395408630371<br>mean.[0].0.13127814000452578 != 0.13172253754257832<br>medabsdevmed.[0].0.09403213858604431 != 0.09507981059141457<br>median.[0].0.09875884279608727 != 0.09984968230128288<br>minpos.[0].101 != 280<br>minpos.[1].70 != 168<br>minposf.'09:47:58.725, +13.16.08.660, I, 3.63935e+10Hz' != '09:47:53.820, +13.16.47.858, I, 3.63935e+10Hz'<br>npts.[0].14076.0 != 14010.0<br>q1.[0].0.012785823084414005 != 0.013736567460000515<br>q3.[0].0.24016577005386353 != 0.2406640499830246<br>quartile.[0].0.22737994696944952 != 0.22692748252302408<br>rms.[0].0.1755119077742583 != 0.17575201866340728<br>sigma.[0].0.11649654021633639 != 0.11635682851663068<br>sum.[0].1847.8710987037048 != 1845.4327509715222<br>sumsq.[0].433.603153450399 != 432.75169662031993 |
| `specfit_results` | **diff** | gs.amp.[0].[0].[0].[0].[0].0.008302582389591794 != 0.00833444925320772<br>gs.amp.[0].[0].[0].[0].[1].0.0068336812087399935 != 0.0069310831453149955<br>gs.ampErr.[0].[0].[0].[0].[1].0.0004560152354176725 != 0.0004444159054838056<br>gs.center.[0].[0].[0].[0].[0].-18.25727635190864 != -18.138224500474074<br>gs.center.[0].[0].[0].[0].[1].-34.3557075398957 != -34.247976274981355<br>gs.centerErr.[0].[0].[0].[0].[0].0.3667809276495508 != 0.34477650249174074<br>gs.centerErr.[0].[0].[0].[0].[1].0.4888108878260466 != 0.4609922883973169<br>gs.fwhm.[0].[0].[0].[0].[0].10.097331621525818 != 9.827423386896804<br>gs.fwhm.[0].[0].[0].[0].[1].12.459092928638007 != 12.502583892042498<br>gs.fwhmErr.[0].[0].[0].[0].[0].0.8848528385513235 != 0.8326386887522008<br>gs.fwhmErr.[0].[0].[0].[0].[1].1.2474395689528202 != 1.182635280151666<br>gs.integral.[0].[0].[0].[0].[0].0.0892384511489577 != 0.08718640761334369<br>gs.integral.[0].[0].[0].[0].[1].0.09063028597527006 != 0.09224293143547645<br>gs.integralErr.[0].[0].[0].[0].[0].0.009470014592967268 != 0.00899597187012251<br>gs.integralErr.[0].[0].[0].[0].[1].0.01090487795756906 != 0.010541065751946327<br>niter.[0].[0].[0].[0].21 != 17 |

#### Images (15/45 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `IRC+10216_HC3N_autom.image` | **diff** | 0.00645073 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_autom.mask` | **diff** | 0.0677468 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_autom.model` | **diff** | 0.117779 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_autom.pb` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_autom.psf` | **diff** | 0.0010575 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_autom.residual` | **diff** | 0.0221243 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_autom.sumwt` | **diff** | 0.00108486 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_cont.image` | **diff** | 0.00375572 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_cont.mask` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_cont.model` | pass | 0.000351066 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_cont.pb` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_cont.psf` | pass | 5.85489e-06 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_cont.residual` | **diff** | 0.00462884 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_cont.sumwt` | pass | 6.86562e-06 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_dirty.image` | pass | 0.00093479 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_dirty.model` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_dirty.pb` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_dirty.psf` | **diff** | 0.00105743 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_dirty.residual` | pass | 0.00093479 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_dirty.sumwt` | **diff** | 0.00108488 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_full.image` | **diff** | 0.0417256 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_full.integrated` | **diff** | 0.0122476 | 648 | true | true | true | true |  |
| `IRC+10216_HC3N_full.mask` | **diff** | 0.199177 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_full.maximum` | **diff** | 0.011948 | 648 | true | true | true | true |  |
| `IRC+10216_HC3N_full.model` | **diff** | 0.182103 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_full.pb` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_full.psf` | **diff** | 0.00107991 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_full.residual` | **diff** | 0.0992429 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_full.sumwt` | **diff** | 0.00109091 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_full.weighted_coord` | **diff** | 0.0228786 | 648 | true | true | true | true |  |
| `IRC+10216_HC3N_full.weighted_dispersion_coord` | **diff** | 0.0898955 | 648 | true | true | true | true |  |
| `IRC+10216_HC3N_interactive.image` | **diff** | 0.021294 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_interactive.mask` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_interactive.model` | **diff** | 0.0943662 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_interactive.pb` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_interactive.psf` | **diff** | 0.0010575 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_interactive.residual` | **diff** | 0.0639798 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_interactive.sumwt` | **diff** | 0.00108486 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_noise.image` | **diff** | 0.00244107 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_noise.model` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_noise.pb` | pass | 0 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_noise.psf` | **diff** | 0.00105654 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_noise.residual` | **diff** | 0.00244107 | 0 | true | true | true | true |  |
| `IRC+10216_HC3N_noise.sumwt` | **diff** | 0.00108527 | 0 | true | true | true | true |  |
| `IRC+10216_pv.image` | **diff** | 0.0265209 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=cffd4d8449fa…` · `native_log_sha256=e767472460bd…` · `original_comparison_sha256=3d144f426f56…` · `casa_script_sha256=120538218430…` · `candidate_script_sha256=120538218430…`

</details>

<a id="vla_g55_imaging"></a>

### 22. `vla_g55_imaging` — CASA bug

[CASA Guide (`oldid=36701`)](https://casaguides.nrao.edu/index.php?title=VLA_CASA_Imaging-CASA6.5.4) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.1 | **Native build** `8f60772129` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `2,241.72 s` vs casa-rs `880.64 s` (**Speedup `2.55x`**) | **Recorded runs** `1`
- **Inputs (1)** `SNR_G55_10s.calib.tar.gz`
- **Source** RC1 paired with fresh CASA

#### Verdict & Analysis

Both engines agree exactly on the input data, weights and uncertainties for the 1,280,640 rows. No flags differ. The deeper CLEAN runs, outlier fields and W-projection model take different component paths. That changes the saved model visibilities, residuals and brightness-temperature statistics. The dirty, 1,000-iteration and alternative weighting controls agree. Overall 93 of 121 images pass.

#### Key Divergences & Controls

- CASA’s `widebandpbcor` treats four irregularly spaced frequencies as uniformly spaced. It shifts the two inner frequencies by about 45 MHz, moving the beam response across the 0.2 cutoff. Both corrected Taylor images show the documented 1,724 mask differences and NRMS of `0.0341` and `0.0408`.
- The [mask readback](g55-controls.py) uses the Taylor PSF matrix to recover the principal residual. For each engine, pixels above 10% of that peak reproduce both uncorrected spectral-index masks exactly. The two runs differ at 3 pixels without W-projection and 1,750 with it. With W-projection, the respective positive residual peaks are `0.526` and `0.530` mJy/beam. All three W-projection PSFs and sums of weights pass.
- The optional experimental ASP run (#223) remains outside this guide’s default execution.

<details>
<summary>Plot Gallery (0 side-by-side PNGs)</summary>

This run has no paired PNG exports.

</details>

<details>
<summary>Full Measurement Appendix (MS 0/1 · Images 93/121)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 1, 250, 1,280,640 | 1, 250, 1,280,640 |

#### MeasurementSets (0/1 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `SNR_G55_10s.calib.ms` | 1,280,640 | 0 | 0 | 146,124,159 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=0.0121609, `WEIGHT`=0, `SIGMA`=0 | **diff** |

#### Statistics and task summaries

| Check | Status | Differences (casa-rs vs CASA) |
| --- | --- | --- |
| `imstat_tb` | **diff** | flux.[0].133794.11176675055 != 134735.72648611988<br>medabsdevmed.[0].0.009690725710242987 != 0.009714524108858313<br>min.[0].-0.36660557985305786 != -0.36827823519706726<br>q1.[0].-0.00982667040079832 != -0.009846820496022701<br>q3.[0].0.00955531932413578 != 0.009581745602190495<br>quartile.[0].0.0193819897249341 != 0.019428566098213196<br>sum.[0].2090.5329963554773 != 2105.245726345623<br>sumsq.[0].3020.0436366968197 != 3024.3153021231074 |
| `imstat_pbcorr` | pass | none |

#### Images (93/121 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `Outlier1.image` | **diff** | 0.00404235 | 0 | true | true | true | true |  |
| `Outlier1.mask` | pass | 0 | 0 | true | true | true | true |  |
| `Outlier1.model` | pass | 7.67635e-06 | 0 | true | true | true | true |  |
| `Outlier1.pb` | pass | 0 | 0 | true | true | true | true |  |
| `Outlier1.psf` | pass | 5.38806e-05 | 0 | true | true | true | true |  |
| `Outlier1.residual` | **diff** | 0.00651842 | 0 | true | true | true | true |  |
| `Outlier1.sumwt` | pass | 0.000115093 | 0 | true | true | true | true |  |
| `Outlier2.image` | **diff** | 0.002958 | 0 | true | true | true | true |  |
| `Outlier2.mask` | pass | 0 | 0 | true | true | true | true |  |
| `Outlier2.model` | pass | 3.93751e-06 | 0 | true | true | true | true |  |
| `Outlier2.pb` | pass | 0 | 0 | true | true | true | true |  |
| `Outlier2.psf` | pass | 5.42008e-05 | 0 | true | true | true | true |  |
| `Outlier2.residual` | **diff** | 0.00521599 | 0 | true | true | true | true |  |
| `Outlier2.sumwt` | pass | 0.000115093 | 0 | true | true | true | true |  |
| `SNR.MS.MFS-Main.image` | **diff** | 0.00500371 | 0 | true | true | true | true |  |
| `SNR.MS.MFS-Main.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR.MS.MFS-Main.model` | **diff** | 0.00772862 | 0 | true | true | true | true |  |
| `SNR.MS.MFS-Main.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR.MS.MFS-Main.psf` | pass | 5.73292e-05 | 0 | true | true | true | true |  |
| `SNR.MS.MFS-Main.residual` | **diff** | 0.0172607 | 0 | true | true | true | true |  |
| `SNR.MS.MFS-Main.sumwt` | pass | 0.000115093 | 0 | true | true | true | true |  |
| `SNR_G55_10s.MS.pbcorr.image` | pass | 2.6374e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.MultiScale.image` | pass | 2.02093e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.MultiScale.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.MultiScale.model` | pass | 5.33906e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.MultiScale.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.MultiScale.psf` | pass | 2.47359e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.MultiScale.residual` | pass | 3.33217e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.MultiScale.sumwt` | pass | 8.68663e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter10K.image` | **diff** | 0.0046062 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter10K.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter10K.model` | **diff** | 0.150742 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter10K.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter10K.psf` | pass | 2.36214e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter10K.residual` | **diff** | 0.0152519 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter10K.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter1K.image` | pass | 1.64355e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter1K.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter1K.model` | pass | 2.57909e-07 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter1K.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter1K.psf` | pass | 2.36214e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter1K.residual` | pass | 1.94425e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.niter1K.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.nmajor4.image` | **diff** | 0.0046062 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.nmajor4.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.nmajor4.model` | **diff** | 0.150742 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.nmajor4.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.nmajor4.psf` | pass | 2.36214e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.nmajor4.residual` | **diff** | 0.0152519 | 0 | true | true | true | true |  |
| `SNR_G55_10s.Reg.Clean.nmajor4.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.briggs.image` | pass | 0.000118614 | 0 | true | true | true | true |  |
| `SNR_G55_10s.briggs.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.briggs.model` | pass | 1.40524e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.briggs.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.briggs.psf` | pass | 7.22812e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.briggs.residual` | pass | 0.000192511 | 0 | true | true | true | true |  |
| `SNR_G55_10s.briggs.sumwt` | pass | 0.000115829 | 0 | true | true | true | true |  |
| `SNR_G55_10s.dirty.image` | pass | 7.60093e-08 | 0 | true | true | true | true |  |
| `SNR_G55_10s.dirty.model` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.dirty.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.dirty.psf` | pass | 1.1935e-07 | 0 | true | true | true | true |  |
| `SNR_G55_10s.dirty.residual` | pass | 7.60093e-08 | 0 | true | true | true | true |  |
| `SNR_G55_10s.dirty.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.alpha` | **diff** | 2.44362e-05 | 3 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.alpha.error` | **diff** | 3.14289e-05 | 3 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.image.tt0` | pass | 2.32182e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.image.tt1` | pass | 2.94775e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.model.tt0` | pass | 5.58179e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.model.tt1` | pass | 1.63143e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.psf.tt0` | pass | 3.27959e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.psf.tt1` | pass | 3.28932e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.psf.tt2` | pass | 3.29455e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.residual.tt0` | pass | 3.75395e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.residual.tt1` | pass | 3.80162e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.sumwt.tt0` | pass | 4.85559e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.sumwt.tt1` | pass | 3.94707e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.sumwt.tt2` | pass | 4.67352e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.alpha` | **diff** | 0.0121018 | 1,750 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.alpha.error` | **diff** | 0.0159941 | 1,750 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.image.tt0` | **diff** | 0.00740912 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.image.tt0-Tb` | **diff** | 0.00740912 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.image.tt1` | **diff** | 0.0121706 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.model.tt0` | **diff** | 0.0156277 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.model.tt1` | **diff** | 0.0100762 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.pb.tt0` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.pbcor.image.alpha` | **diff** | 0.0215972 | 226 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.pbcor.image.alpha.error` | **diff** | 0.0378421 | 226 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.pbcor.image.tt0` | **diff** | 0.0341383 | 1,724 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.pbcor.image.tt1` | **diff** | 0.0407473 | 1,724 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.psf.tt0` | pass | 6.10618e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.psf.tt1` | pass | 0.000103152 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.psf.tt2` | pass | 7.56041e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.residual.tt0` | **diff** | 0.0206075 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.residual.tt1` | **diff** | 0.0173471 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.sumwt.tt0` | pass | 4.88292e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.sumwt.tt1` | pass | 3.97693e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.ms.MTMFS.wProj.sumwt.tt2` | pass | 4.69393e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.natural.image` | pass | 1.33076e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.natural.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.natural.model` | pass | 2.61739e-07 | 0 | true | true | true | true |  |
| `SNR_G55_10s.natural.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.natural.psf` | pass | 2.514e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.natural.residual` | pass | 1.70455e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.natural.sumwt` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.uniform.image` | pass | 9.65676e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.uniform.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.uniform.model` | pass | 1.08972e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.uniform.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.uniform.psf` | pass | 4.75101e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.uniform.residual` | pass | 0.000153196 | 0 | true | true | true | true |  |
| `SNR_G55_10s.uniform.sumwt` | pass | 1.23454e-06 | 0 | true | true | true | true |  |
| `SNR_G55_10s.wProj.image` | pass | 0.000300643 | 0 | true | true | true | true |  |
| `SNR_G55_10s.wProj.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.wProj.model` | pass | 0.000201942 | 0 | true | true | true | true |  |
| `SNR_G55_10s.wProj.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SNR_G55_10s.wProj.psf` | pass | 9.73357e-05 | 0 | true | true | true | true |  |
| `SNR_G55_10s.wProj.residual` | pass | 0.000772617 | 0 | true | true | true | true |  |
| `SNR_G55_10s.wProj.sumwt` | pass | 8.71102e-05 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=9d2b80705611…` · `native_log_sha256=5a4f3ff7f6f5…` · `original_comparison_sha256=a34d94334158…` · `casa_script_sha256=ce98b28dcf7e…` · `candidate_script_sha256=ce98b28dcf7e…`

</details>

<a id="vla_sgra_source_subtraction"></a>

### 23. `vla_sgra_source_subtraction` — Accepted diff

[CASA Guide (`oldid=42447`)](https://casaguides.nrao.edu/index.php/VLA_Source_Subtraction_Topical_Guide) · [Back to summary table](#summary--timing)

- **Verdict** `Accepted diff` | **Phase** 1.1 | **Native build** `7c333f5e85` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `454.29 s` vs casa-rs `212.38 s` (**Speedup `2.14x`**) | **Recorded runs** `1`
- **Inputs (1)** `VLA-combination-SgrA-files.tar.gz`
- **Source** Original RC1 paired run at `7c333f5e85`. Time and unmodified comparison retained.

#### Verdict & Analysis

All 371,851,520 sample flags agree. For 315,852,252 commonly unflagged samples the largest column NRMS is `5.80e-8` or less. The fit, all plots and 53 of 63 images pass. The ten differences follow the [reviewed Högbom near-ties](../../vla-source-subtraction.md) in initial C, the subtracted C model and B and C after insertion. The restored subtracted C image passes at `2.25e-4`. No pixel masks differ.

#### Key Divergences & Controls

- In this run the B and C inserted images differ by `0.00622` and `0.01717` NRMS, above the registry observations of `0.00533` and `0.00939`. We repeated each 5,000-iteration call on independent copies of the same CASA insertion MS. RC1 and published RC3 returned identical restored, residual, model and PSF arrays and masks. Both took four major cycles. Before CLEAN both wheels agree with CASA to within `9.38e-5` residual NRMS.
- For each inserted configuration we copied each independent final model to fresh prefixes and ran `niter=0` on the shared data. Every input model remained pixel-identical. The [four paired controls](guide-controls.json) give maximum restored NRMS `7.94e-6`, residual NRMS `8.32e-5` and zero mask differences. Holding the component choices fixed removes the excess differences.
- The model choice still affects peak measurements. In C, CASA evaluated its own model at 19.645 mJy/beam peak absolute residual and the native model at 21.010 mJy/beam, up 6.95% compared with 6.2% in the earlier control. Residual RMS fell 0.46%. These effects remain visible in the independent scores.

<details>
<summary>Plot Gallery (3 side-by-side PNGs)</summary>

**`SgrA_A_uvwave`**

![SgrA_A_uvwave](plots/vla_sgra_source_subtraction/SgrA_A_uvwave.side_by_side.png)

**`SgrA_B_uvwave`**

![SgrA_B_uvwave](plots/vla_sgra_source_subtraction/SgrA_B_uvwave.side_by_side.png)

**`SgrA_C_uvwave`**

![SgrA_C_uvwave](plots/vla_sgra_source_subtraction/SgrA_C_uvwave.side_by_side.png)

</details>

<details>
<summary>Full Measurement Appendix (MS 6/6 · Images 53/63)</summary>

#### `listobs` check (pass)

| Key | CASA (fields, scans, rows) | casa-rs (fields, scans, rows) |
| --- | --- | --- |
| `listobs` | 1, 1, 528,000 | 1, 1, 528,000 |

#### MeasurementSets (6/6 passed)

| MeasurementSet | Rows | Flag diffs | Row flag diffs | Common unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row order equal | NRMS / relative RMS diff | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `VLA-SgrA-Sband-Aconfig-sub.ms` | 528,000 | 0 | 0 | 58,319,860 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=3.52038e-08, `CORRECTED_DATA`=5.79229e-08, `WEIGHT`=0 | pass |
| `VLA-SgrA-Sband-Aconfig-addPNT.ms` | 528,000 | 0 | 0 | 58,319,860 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=4.537e-10, `CORRECTED_DATA`=2.86186e-08, `WEIGHT`=0 | pass |
| `VLA-SgrA-Sband-Bconfig-sub.ms` | 498,499 | 0 | 0 | 54,466,530 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=4.4628e-08, `CORRECTED_DATA`=2.11934e-08, `WEIGHT`=0 | pass |
| `VLA-SgrA-Sband-Bconfig-addPNT.ms` | 498,499 | 0 | 0 | 54,466,530 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=1.39522e-10, `CORRECTED_DATA`=2.08054e-08, `WEIGHT`=0 | pass |
| `VLA-SgrA-Sband-Cconfig-sub.ms` | 426,046 | 0 | 0 | 45,139,736 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=3.69109e-08, `CORRECTED_DATA`=6.90995e-09, `WEIGHT`=0 | pass |
| `VLA-SgrA-Sband-Cconfig-addPNT.ms` | 426,046 | 0 | 0 | 45,139,736 | 0 | 0 | – | `DATA`=0, `MODEL_DATA`=4.80266e-11, `CORRECTED_DATA`=7.46981e-09, `WEIGHT`=0 | pass |

#### Statistics and task summaries

| Check | Status | Differences (casa-rs vs CASA) |
| --- | --- | --- |
| `imfit_sgra` | pass | none |

#### Images (53/63 passed)

| Product | Status | NRMS | Mask diffs | Shape | Unit | Coord | Finite | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `GC-addPNT-A.image` | pass | 2.15019e-06 | 0 | true | true | true | true |  |
| `GC-addPNT-A.mask` | pass | 0 | 0 | true | true | true | true |  |
| `GC-addPNT-A.model` | pass | 1.1811e-06 | 0 | true | true | true | true |  |
| `GC-addPNT-A.pb` | pass | 0 | 0 | true | true | true | true |  |
| `GC-addPNT-A.psf` | pass | 3.6283e-06 | 0 | true | true | true | true |  |
| `GC-addPNT-A.residual` | pass | 9.37353e-06 | 0 | true | true | true | true |  |
| `GC-addPNT-A.sumwt` | pass | 1.67127e-06 | 0 | true | true | true | true |  |
| `GC-addPNT-B.image` | **diff** | 0.00622001 | 0 | true | true | true | true |  |
| `GC-addPNT-B.mask` | pass | 0 | 0 | true | true | true | true |  |
| `GC-addPNT-B.model` | **diff** | 0.123616 | 0 | true | true | true | true |  |
| `GC-addPNT-B.pb` | pass | 0 | 0 | true | true | true | true |  |
| `GC-addPNT-B.psf` | pass | 7.91955e-06 | 0 | true | true | true | true |  |
| `GC-addPNT-B.residual` | **diff** | 0.0348117 | 0 | true | true | true | true |  |
| `GC-addPNT-B.sumwt` | pass | 9.44591e-06 | 0 | true | true | true | true |  |
| `GC-addPNT-C.image` | **diff** | 0.017173 | 0 | true | true | true | true |  |
| `GC-addPNT-C.mask` | pass | 0 | 0 | true | true | true | true |  |
| `GC-addPNT-C.model` | **diff** | 0.862266 | 0 | true | true | true | true |  |
| `GC-addPNT-C.pb` | pass | 0 | 0 | true | true | true | true |  |
| `GC-addPNT-C.psf` | pass | 2.7735e-05 | 0 | true | true | true | true |  |
| `GC-addPNT-C.residual` | **diff** | 0.108665 | 0 | true | true | true | true |  |
| `GC-addPNT-C.sumwt` | pass | 9.52011e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly-noPNT.image` | pass | 7.24058e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly-noPNT.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Aonly-noPNT.model` | pass | 1.1491e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly-noPNT.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Aonly-noPNT.psf` | pass | 3.6283e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly-noPNT.residual` | pass | 7.69591e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly-noPNT.sumwt` | pass | 1.67127e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly.image` | pass | 2.45406e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Aonly.model` | pass | 7.99866e-08 | 0 | true | true | true | true |  |
| `SgrA-Aonly.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Aonly.psf` | pass | 3.6283e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly.residual` | pass | 7.70043e-06 | 0 | true | true | true | true |  |
| `SgrA-Aonly.sumwt` | pass | 1.67127e-06 | 0 | true | true | true | true |  |
| `SgrA-Bonly-noPNT.image` | pass | 8.85596e-06 | 0 | true | true | true | true |  |
| `SgrA-Bonly-noPNT.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Bonly-noPNT.model` | pass | 1.62871e-06 | 0 | true | true | true | true |  |
| `SgrA-Bonly-noPNT.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Bonly-noPNT.psf` | pass | 7.91955e-06 | 0 | true | true | true | true |  |
| `SgrA-Bonly-noPNT.residual` | pass | 1.32484e-05 | 0 | true | true | true | true |  |
| `SgrA-Bonly-noPNT.sumwt` | pass | 9.44591e-06 | 0 | true | true | true | true |  |
| `SgrA-Bonly.image` | pass | 5.13727e-06 | 0 | true | true | true | true |  |
| `SgrA-Bonly.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Bonly.model` | pass | 5.05253e-07 | 0 | true | true | true | true |  |
| `SgrA-Bonly.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Bonly.psf` | pass | 7.91955e-06 | 0 | true | true | true | true |  |
| `SgrA-Bonly.residual` | pass | 1.29889e-05 | 0 | true | true | true | true |  |
| `SgrA-Bonly.sumwt` | pass | 9.44591e-06 | 0 | true | true | true | true |  |
| `SgrA-Conly-noPNT.image` | pass | 0.000225064 | 0 | true | true | true | true |  |
| `SgrA-Conly-noPNT.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Conly-noPNT.model` | **diff** | 0.0837703 | 0 | true | true | true | true |  |
| `SgrA-Conly-noPNT.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Conly-noPNT.psf` | pass | 2.7735e-05 | 0 | true | true | true | true |  |
| `SgrA-Conly-noPNT.residual` | pass | 0.000629897 | 0 | true | true | true | true |  |
| `SgrA-Conly-noPNT.sumwt` | pass | 9.52011e-06 | 0 | true | true | true | true |  |
| `SgrA-Conly.image` | **diff** | 0.00631738 | 0 | true | true | true | true |  |
| `SgrA-Conly.mask` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Conly.model` | **diff** | 0.42546 | 0 | true | true | true | true |  |
| `SgrA-Conly.pb` | pass | 0 | 0 | true | true | true | true |  |
| `SgrA-Conly.psf` | pass | 2.7735e-05 | 0 | true | true | true | true |  |
| `SgrA-Conly.residual` | **diff** | 0.0316208 | 0 | true | true | true | true |  |
| `SgrA-Conly.sumwt` | pass | 9.52011e-06 | 0 | true | true | true | true |  |

#### Digests & Provenance

`casa_log_sha256=013657c7ef91…` · `native_log_sha256=d6c590e919d9…` · `original_comparison_sha256=9ebcd35df3ce…` · `casa_script_sha256=664eee740bd2…` · `candidate_script_sha256=664eee740bd2…`

</details>

<a id="sim_alma_ppdisk"></a>

### 24. `sim_alma_ppdisk` — Accepted diff

[CASA Guide (`oldid=41893`)](https://casaguides.nrao.edu/index.php/Protoplanetary_Disk_Simulation_CASA_6.6.6) · [ALMA protoplanetary disk simulation writeup](../../ppdisk-alma.md) · [PPDisk image comparison figure](../../ppdisk-alma/image-comparison.png) · [PPDisk numerical differences figure](../../ppdisk-alma/numerical-differences.png) · [Back to summary table](#summary--timing)

- **Verdict** `Accepted diff` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `14.88 s` vs casa-rs `10.66 s` (**Speedup `1.40x`**) | **Recorded runs** `1`
- **Inputs (2)** `ppdisk672_GHz_50pc.fits`, `alma.out20.cfg`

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
| `time_max_abs_s` | `TIME` and `TIME_CENTROID` both 9.5367431640625e-07 |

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

### 25. `sim_vla_ppdisk` — Pass

[CASA Guide (`oldid=41904`)](https://casaguides.nrao.edu/index.php?title=Protoplanetary_Disk_Simulation_-_VLA-CASA6.7.2) · [Back to summary table](#summary--timing)

- **Verdict** `Pass` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `612.20 s` vs casa-rs `248.22 s` (**Speedup `2.47x`**) | **Recorded runs** `1`
- **Inputs (1)** `ppdisk672_GHz_50pc.fits`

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

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

### 26. `sim_alma_simalma` — Pass

[CASA Guide (`oldid=41638`)](https://casaguides.nrao.edu/index.php/Simalma) · [Back to summary table](#summary--timing)

- **Verdict** `Pass` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `215.94 s` vs casa-rs `40.08 s` (**Speedup `5.39x`**) | **Recorded runs** `1`
- **Inputs (1)** `M51ha.fits.tgz` (`M51ha.fits`)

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

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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

### 27. `sim_aca` — CASA bug

[CASA Guide (`oldid=36834`)](https://casaguides.nrao.edu/index.php/ACA_Simulation) · [ACA feather standalone control (JSON)](guide-controls.json) · [Back to summary table](#summary--timing)

- **Verdict** `CASA bug` | **Phase** 1.0 | **Carried forward from 1.0 RC3** | **Native build** `fa950b459` | **Exit codes** CASA `0`, casa-rs `0` | **Elapsed** CASA `250.60 s` vs casa-rs `38.24 s` (**Speedup `6.55x`**) | **Recorded runs** `1`
- **Inputs (1)** `M51ha.fits.tgz` (`M51ha.fits`)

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

| MeasurementSet | Rows | Flag Diffs | Row Flag Diffs | Common Unflagged | Max absolute Δt (s) | Max absolute ΔUVW (m) | Row Order Equal | NRMS / Rel RMS Diff | Status |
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
