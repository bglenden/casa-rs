# What changed since the tutorial review

The [registry reviewed in #2805](https://github.com/bglenden/casa-rs/blob/8ea827a2169d65a156ba36a405cfea1eb8bea658/tools/tutorial-parity/registry.json) listed 369 product names for Phase 1.0. It includes observations from before the fixes. Of those names, **156 now pass every recorded check**, 174 still have at least one failure and 39 have no comparison here.

The [cross-reference](historical-products.json) points into the last recorded run for each guide in [the unmodified scores](guides.json). It keeps all checks for a name, including separate pixel and metadata checks. An old product name alone cannot establish the cause of a failure or authorize an exception. No score was changed.

The final column counts failing names absent from the historical list. An unmeasured product has no recorded pass or failure. Whole-guide failures, including task errors, are shown separately in [the guide results](guides.md).

| Guide | Historical names | Passing | Failing | Unmeasured | Other failures |
| --- | ---: | ---: | ---: | ---: | ---: |
| `alma_first_look_image_analysis` | 0 | 0 | 0 | 0 | 0 |
| `alma_first_look_imaging` | 0 | 0 | 0 | 0 | 0 |
| `alma_first_look_selfcal` | 0 | 0 | 0 | 0 | 0 |
| `alma_automasking_twhya` | 49 | 49 | 0 | 0 | 0 |
| `alma_sunspot_band6_feathering` | 17 | 5 | 12 | 0 | 0 |
| `alma_m100_data_weights` | 27 | 27 | 0 | 0 | 0 |
| `alma_m100_band3_combine` | 39 | 6 | 33 | 0 | 0 |
| `alma_m100_band3_singledish` | 39 | 0 | 0 | 39 | 0 |
| `vla_3c391_continuum_mosaic` | 3 | 0 | 3 | 0 | 0 |
| `vla_self_calibration` | 5 | 0 | 5 | 0 | 0 |
| `vla_3c75_polarization` | 65 | 30 | 35 | 0 | 0 |
| `vla_w49a_data_combination` | 12 | 2 | 10 | 0 | 0 |
| `vla_g55_flagging` | 7 | 4 | 3 | 0 | 0 |
| `vla_g192_bandpass_slope` | 1 | 1 | 0 | 0 | 0 |
| `vla_3c129_pband_continuum` | 47 | 7 | 40 | 0 | 0 |
| `vla_mg0414_pband_line` | 54 | 21 | 33 | 0 | 0 |
| `sim_alma_ppdisk` | 0 | 0 | 0 | 0 | 4 |
| `sim_vla_ppdisk` | 1 | 1 | 0 | 0 | 0 |
| `sim_alma_simalma` | 2 | 2 | 0 | 0 | 0 |
| `sim_aca` | 1 | 1 | 0 | 0 | 4 |
| **Total** | 369 | 156 | 174 | 39 | 8 |

The ALMA disk simulation has four differences in the CLEAN model and derived products. The ACA simulation has four native feather products without a matching CASA output after the CASA exception. The [common-input controls](guide-controls.json) test the latter step independently.

The 1.0 single-dish path stops at ASDM import. The historical list cannot establish parity for the downstream products.
