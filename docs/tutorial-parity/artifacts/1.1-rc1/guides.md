# 1.1 RC1 tutorial measurements

Truth class: current descriptive
Last reality check: 2026-12-18
Verification: just docs-check

[Detailed side-by-side report and plot gallery](comparison.md) · [Measurements](guides.json) · [Controls](guide-controls.json)

**27 of 27 executable guides reviewed** with 10 Pass, 9 CASA bug, 7 Accepted diff, 1 Deferred, 0 Fail.

12 native runs use RC1. We ran one guide at a time on the Mac mini. 3 of these comparisons reuse preserved CASA products and original CASA times. We ran both engines for the other 9 guides. The 15 rows marked **RC3** carry forward unaffected paths from the [1.0 RC3 evidence](https://github.com/bglenden/casa-rs/tree/c812e28920db7d2fddb425a9cbdf3826bd5929d3/docs/tutorial-parity/artifacts/rc3). Their script hashes still match. The earlier timings reflect a shared host. The original record names some builds only as `development`. Four paired runs were timed on the first RC1 rehearsal at `7c333f5e85`. The only science change in the new candidate is the multi-beam `imstat` correction. The [IRC+10216 recheck](irc10216.md) updates that measurement on both saved cubes and leaves the original timings and files intact.

**Speedup (CASA/casa-rs)** divides CASA wall time by casa-rs wall time. Above `1.00x` means casa-rs finished faster. Times include work inside each script, including I/O. They exclude separate cache preparation, comparison and archiving. The total divides the sums for paired rows only.

| # | Guide | Phase | Native build | Verdict | CASA s | casa-rs s | Speedup (CASA/casa-rs) | MS | CalTables | Images | Plots | Raw score |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | [`alma_first_look_image_analysis`](comparison.md#alma_first_look_image_analysis) | 1.0 | RC3 `fa950b4590` | `Pass` | 8.91 | 0.32 | **27.66x** | – | – | 2/2 | – | `pass` |
| 2 | [`alma_first_look_imaging`](comparison.md#alma_first_look_imaging) | 1.0 | RC3 `fa950b4590` | `Pass` | 50.39 | 25.20 | **2.00x** | 1/1 | – | 19/19 | 2/2 | `pass` |
| 3 | [`alma_first_look_selfcal`](comparison.md#alma_first_look_selfcal) | 1.0 | RC3 `fa950b4590` | `Pass` | 490.97 | 771.41 | **0.64x** | 4/4 | 4/4 | 30/30 | 4/4 | `pass` |
| 4 | [`alma_automasking_twhya`](comparison.md#alma_automasking_twhya) | 1.0 | RC3 `fa950b4590` | `Pass` | 527.70 | 22.94 | **23.00x** | – | – | 62/62 | – | `pass` |
| 5 | [`alma_sunspot_band6_feathering`](comparison.md#alma_sunspot_band6_feathering) | 1.0 | RC3 `development` | `Accepted diff` | 1,907.06 | 390.76 | **4.88x** | 1/1 | – | 9/20 | 1/1 | `failed` |
| 6 | [`alma_m100_data_weights`](comparison.md#alma_m100_data_weights) | 1.0 | RC3 `62c43514d9` | `Pass` | 5,620.51 | 2,613.57 | **2.15x** | 7/7 | – | – | 25/25 | `pass` |
| 7 | [`alma_m100_band3_combine`](comparison.md#alma_m100_band3_combine) | 1.0 | RC3 `development` | `CASA bug` | 1,045.16 | 1,320.38 | **0.79x** | 2/2 | – | 5/33 | – | `failed` |
| 8 | [`alma_m100_band3_singledish`](comparison.md#alma_m100_band3_singledish) | 1.0 | RC3 `fa950b4590` | `Deferred` | – | 1.56 | – | – | – | – | – | `unsupported` |
| 9 | [`alma_first_look_line_imaging`](comparison.md#alma_first_look_line_imaging) | 1.1 | RC1 `7c333f5e85` | `Pass` | 24.28 | 18.92 | **1.28x** | 1/1 | – | 13/13 | 2/2 | `pass` |
| 10 | [`alma_antennae_band7_imaging`](comparison.md#alma_antennae_band7_imaging) | 1.1 | RC1 `8f60772129` | `CASA bug` | 668.64 | 467.40 | **1.43x** | 0/2 | 0/2 | 32/61 | 10/10 | `failed` |
| 11 | [`alma_iras16293_band9_imaging`](comparison.md#alma_iras16293_band9_imaging) | 1.1 | RC1 `7c333f5e85` | `CASA bug` | 206.59 | 162.72 | **1.27x** | 0/2 | 3/3 | 27/50 | 8/8 | `failed` |
| 12 | [`alma_3c286_band6_polarization`](comparison.md#alma_3c286_band6_polarization) | 1.1 | RC1 `8f60772129` | `Pass` | 2,046.20 | 695.41 | **2.94x** | 1/1 | 3/3 | 46/46 | 5/5 | `pass` |
| 13 | [`vla_3c391_continuum_mosaic`](comparison.md#vla_3c391_continuum_mosaic) | 1.0 | RC3 `development` | `Accepted diff` | 1,043.56 | 816.00 | **1.28x** | 2/2 | – | 3/6 | – | `failed` |
| 14 | [`vla_self_calibration`](comparison.md#vla_self_calibration) | 1.0 | RC1 `8f60772129` | `Accepted diff` | 1,882.59 | 669.56 | **2.81x** | 2/2 | 8/8 | 34/38 | 24/24 | `failed` |
| 15 | [`vla_3c75_polarization`](comparison.md#vla_3c75_polarization) | 1.0 | RC1† `8f60772129` | `CASA bug` | 21,029.61 | 8,017.54 | **2.62x** | 1/2 | 7/7 | 34/66 | 31/31 | `failed` |
| 16 | [`vla_w49a_data_combination`](comparison.md#vla_w49a_data_combination) | 1.0 | RC3 `development` | `CASA bug` | 558.56 | 416.15 | **1.34x** | 5/5 | – | 20/30 | 13/13 | `failed` |
| 17 | [`vla_g55_flagging`](comparison.md#vla_g55_flagging) | 1.0 | RC1 `8f60772129` | `Accepted diff` | 794.84 | 770.46 | **1.03x** | 1/2 | 2/2 | – | 10/10 | `failed` |
| 18 | [`vla_g192_bandpass_slope`](comparison.md#vla_g192_bandpass_slope) | 1.0 | RC3 `development` | `Pass` | 625.24 | 623.70 | **1.00x** | 1/1 | 9/9 | – | 22/22 | `pass` |
| 19 | [`vla_3c129_pband_continuum`](comparison.md#vla_3c129_pband_continuum) | 1.0 | RC1† `8f60772129` | `CASA bug` | 30,305.57 | 14,844.00 | **2.04x** | 1/3 | 2/12 | 6/32 | 22/23 | `failed` |
| 20 | [`vla_mg0414_pband_line`](comparison.md#vla_mg0414_pband_line) | 1.0 | RC1† `8f60772129` | `CASA bug` | 5,211.41 | 4,051.32 | **1.29x** | 1/5 | 10/12 | 15/36 | 14/14 | `failed` |
| 21 | [`vla_irc10216_spectral_line`](comparison.md#vla_irc10216_spectral_line) | 1.1 | RC1 `7c333f5e85` | `Accepted diff` | 553.21 | 158.41 | **3.49x** | 0/4 | 8/10 | 15/45 | 22/22 | `failed` |
| 22 | [`vla_g55_imaging`](comparison.md#vla_g55_imaging) | 1.1 | RC1 `8f60772129` | `CASA bug` | 2,241.72 | 880.64 | **2.55x** | 0/1 | – | 93/121 | – | `failed` |
| 23 | [`vla_sgra_source_subtraction`](comparison.md#vla_sgra_source_subtraction) | 1.1 | RC1 `7c333f5e85` | `Accepted diff` | 454.29 | 212.38 | **2.14x** | 6/6 | – | 53/63 | 3/3 | `failed` |
| 24 | [`sim_alma_ppdisk`](comparison.md#sim_alma_ppdisk) | 1.0 | RC3 `fa950b4590` | `Accepted diff` | 14.88 | 10.66 | **1.40x** | 1 checked* | – | 11/15 | 4/4 | `failed` |
| 25 | [`sim_vla_ppdisk`](comparison.md#sim_vla_ppdisk) | 1.0 | RC3 `fa950b4590` | `Pass` | 612.20 | 248.22 | **2.47x** | 14/14 | – | 134/134 | 29/29 | `pass` |
| 26 | [`sim_alma_simalma`](comparison.md#sim_alma_simalma) | 1.0 | RC3 `fa950b4590` | `Pass` | 215.94 | 40.08 | **5.39x** | 5/5 | – | 55/55 | 14/14 | `pass` |
| 27 | [`sim_aca`](comparison.md#sim_aca) | 1.0 | RC3 `fa950b4590` | `CASA bug` | 250.60 | 38.24 | **6.55x** | 6/6 | – | 34/38 | 8/8 | `failed` |
|  | **26 paired runs** |  |  | **0 Fail** | **78,390.62** | **38,286.38** | **2.05x** | **62/79** | **56/72** | **752/1015** | **273/274** |  |

- † RC1 native time paired with archived CASA time. The [oracle manifests](oracle-archives.json) retain the CASA script hashes. The [measurements](guides.json) give both script hashes where they differ.
- * The ALMA disk simulation records one MS separately with 147,000 rows, `DATA` NRMS `2.31e-7` and exact flags, weights and sigma. As in RC3 the MS total counts only the standard per-MS tables.
- Each fraction shows raw passes over checks. Plot checks require nonblank images from both engines. A dash means no corresponding check or timing.
- Three registry entries have no executable run. `vla_leda44055_hi21cm_line` is pending [#173](https://github.com/bglenden/casa-rs/issues/173). `alma_renormalization` is a pipeline reference [#166](https://github.com/bglenden/casa-rs/issues/166). `sim_corruptions_tool` is reference-only.
