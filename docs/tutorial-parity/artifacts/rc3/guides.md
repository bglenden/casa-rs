# RC3 tutorial measurements

[Detailed side-by-side report & plot gallery](comparison.md) · [Detailed comparisons, source revisions, input names and digests](guides.json) · [Independent controls](guide-controls.json)

The table summarizes all 20 executable 1.0 guides (`CASA 6.7.6.14` reference on `macOS 27.2.1 arm64`). Verdicts distinguish clean passes (`8`), isolated upstream CASA bugs/crashes (`6`), scientifically equivalent or post-fix accepted diffs (`5`), and deliberate 1.1 deferrals (`1`), with **`0` unresolved `casa-rs` failures** after shipping the MT-MFS `.alpha` PB-mask fix in [`843af39bd`](https://github.com/bglenden/casa-rs/commit/843af39bd5a10e5180c5e554d6531fe5df5fd212). `Speedup (CASA/casa-rs)` > `1.00x` means `casa-rs` finished faster; elapsed seconds are shared-host observations, not controlled microbenchmarks.

| Script | Verdict | Native build | CASA s | casa-rs s | Speedup (CASA/casa-rs) | MS | Images | PNG | Raw Score |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| [`alma_first_look_image_analysis`](comparison.md#alma_first_look_image_analysis) | `Pass` | `fa950b459` | 8.91 | 0.32 | **27.66x** | – | 2/2 | – | `pass` |
| [`alma_first_look_imaging`](comparison.md#alma_first_look_imaging) | `Pass` | `fa950b459` | 50.39 | 25.20 | **2.00x** | 1/1 | 19/19 | 2/2 | `pass` |
| [`alma_first_look_selfcal`](comparison.md#alma_first_look_selfcal) | `Pass` | `fa950b459` | 490.97 | 771.41 | **0.64x** | 4/4 | 30/30 | 4/4 | `pass` |
| [`alma_automasking_twhya`](comparison.md#alma_automasking_twhya) | `Pass` | `fa950b459` | 527.70 | 22.94 | **23.00x** | – | 62/62 | – | `pass` |
| [`alma_sunspot_band6_feathering`](comparison.md#alma_sunspot_band6_feathering) | `Accepted diff` | `development` | 1,907.06 | 390.76 | **4.88x** | 1/1 | 9/20 | 1/1 | `failed` |
| [`alma_m100_data_weights`](comparison.md#alma_m100_data_weights) | `Pass` | `62c43514d` | 5,620.51 | 2,613.57 | **2.15x** | 7/7 | – | 25/25 | `pass` |
| [`alma_m100_band3_combine`](comparison.md#alma_m100_band3_combine) | `CASA bug` | `development` | 1,045.16 | 1,320.38 | **0.79x** | 2/2 | 5/33 | – | `failed` |
| [`alma_m100_band3_singledish`](comparison.md#alma_m100_band3_singledish) | `Deferred (1.1)` | `fa950b459` | – | 1.56 | **–** | – | – | – | `unsupported` |
| [`vla_3c391_continuum_mosaic`](comparison.md#vla_3c391_continuum_mosaic) | `Accepted diff` | `development` | 1,043.56 | 816.00 | **1.28x** | 2/2 | 3/6 | – | `failed` |
| [`vla_self_calibration`](comparison.md#vla_self_calibration) | `Accepted diff` | `development` | 2,151.67 | 1,098.38 | **1.96x** | 2/2 | 34/38 | 23/24 | `failed` |
| [`vla_3c75_polarization`](comparison.md#vla_3c75_polarization) | `CASA bug` | `fa950b459` | 21,029.61 | 14,081.83 | **1.49x** | 1/2 | 34/66 | 29/31 | `failed` |
| [`vla_w49a_data_combination`](comparison.md#vla_w49a_data_combination) | `CASA bug` | `development` | 558.56 | 416.15 | **1.34x** | 5/5 | 20/30 | 13/13 | `failed` |
| [`vla_g55_flagging`](comparison.md#vla_g55_flagging) | `Accepted diff` | `development` | 1,115.26 | 1,470.65 | **0.76x** | 1/2 | – | 9/11 | `failed` |
| [`vla_g192_bandpass_slope`](comparison.md#vla_g192_bandpass_slope) | `Pass` | `development` | 625.24 | 623.70 | **1.00x** | 1/1 | – | 22/22 | `pass` |
| [`vla_3c129_pband_continuum`](comparison.md#vla_3c129_pband_continuum) | `CASA bug` | `fa950b459` | 30,305.57 | 27,976.40 | **1.08x** | 1/3 | 5/32 | 22/23 | `failed` |
| [`vla_mg0414_pband_line`](comparison.md#vla_mg0414_pband_line) | `CASA bug` | `700500667` | 5,211.41 | 4,424.75 | **1.18x** | 1/5 | 9/36† | 14/14+1† | `failed` |
| [`sim_alma_ppdisk`](comparison.md#sim_alma_ppdisk) | `Accepted diff` | `fa950b459` | 14.88 | 10.66 | **1.40x** | 1 checked* | 11/15 | 4/4 | `failed` |
| [`sim_vla_ppdisk`](comparison.md#sim_vla_ppdisk) | `Pass` | `fa950b459` | 612.20 | 248.22 | **2.47x** | 14/14 | 134/134 | 29/29 | `pass` |
| [`sim_alma_simalma`](comparison.md#sim_alma_simalma) | `Pass` | `fa950b459` | 215.94 | 40.08 | **5.39x** | 5/5 | 55/55 | 14/14 | `pass` |
| [`sim_aca`](comparison.md#sim_aca) | `CASA bug` | `fa950b459` | 250.60 | 38.24 | **6.55x** | 6/6 | 34/38 | 8/8 | `failed` |
| **Total (19 paired)** | **0 Fail** | | **72,785.19** | **56,389.63** | **1.29x** | **54/62\*** | **466/616†** | **219/225 +1†** | |

See [comparison.md](comparison.md) for full diagnostic writeups, controls (including the M100 natural-weighting PB/weight probe, `3C75_final.pola.masked` wrap isolation, `843af39bd` paired MT-MFS `.alpha` PB-mask oracle, and `a523333b1` MG0414 final cube), all 220 side-by-side PNG figures, and per-product measurement tables.
