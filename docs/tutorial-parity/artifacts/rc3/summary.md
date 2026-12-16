# Upstream CASA 6.7.6.14 Release Qualification Summary

First RC3 rehearsal, commit `fa950b4590c87aebc112eeabdcd35b9f7acadbff`. The table gives
the first collected results for 88 of 88 selected suites on
Apple silicon. The initial msmetadata fixture copy failed before test collection. Its first results came after repairing that copy. The totals combine both engines. Timings include competing
I/O. The audit also rechecked case identities, outcomes and skipped tests on the original XML using the RC3 runner. Where a suite has case discrepancies, `original_passed` retains the initial result. These measurements are unsuitable for benchmarking. See
[the detailed report](summary.json) for the per-engine totals, original
filters, file digests and all failure, error and skip IDs.

- Implementation mode: `both`
- Suites run: 176 (passed: 152, failed: 24)
- Test cases: 5692 total, 224 skipped, 481 failures, 0 errors

| Family | Suite | Impl | Exit | Tests | Skipped | Failures | Errors | Time (s) | Filter |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| binding | simanalyze | casa | 0 | 6 | 1 | 0 | 0 | 12.74 | - |
| binding | simanalyze | casa-rs | 0 | 6 | 1 | 0 | 0 | 22.75 | - |
| binding | simobserve | casa | 1 | 93 | 16 | 2 | 0 | 264.20 | - |
| binding | simobserve | casa-rs | 1 | 93 | 16 | 14 | 0 | 190.76 | - |
| binding | componentlist | casa | 0 | 4 | 0 | 0 | 0 | 2.37 | - |
| binding | componentlist | casa-rs | 0 | 4 | 0 | 0 | 0 | 0.06 | - |
| binding | measures | casa | 0 | 3 | 0 | 0 | 0 | 0.21 | - |
| binding | measures | casa-rs | 0 | 3 | 0 | 0 | 0 | 0.56 | - |
| binding | quanta | casa | 0 | 9 | 0 | 0 | 0 | 0.03 | - |
| binding | quanta | casa-rs | 0 | 9 | 0 | 0 | 0 | 0.03 | - |
| binding | simulator | casa | 0 | 2 | 1 | 0 | 0 | 0.30 | - |
| binding | simulator | casa-rs | 0 | 2 | 1 | 0 | 0 | 0.29 | - |
| binding | table | casa | 0 | 13 | 0 | 0 | 0 | 1.26 | - |
| binding | table | casa-rs | 0 | 13 | 0 | 0 | 0 | 1.67 | - |
| calibration | accor | casa | 0 | 18 | 0 | 0 | 0 | 9.52 | - |
| calibration | accor | casa-rs | 1 | 18 | 0 | 7 | 0 | 139.79 | - |
| calibration | appendantab | casa | 0 | 6 | 0 | 0 | 0 | 395.09 | - |
| calibration | appendantab | casa-rs | 0 | 6 | 0 | 0 | 0 | 220.08 | - |
| calibration | applycal | casa | 0 | 32 | 0 | 0 | 0 | 1114.25 | - |
| calibration | applycal | casa-rs | 0 | 32 | 0 | 0 | 0 | 353.47 | - |
| calibration | bandpass | casa | 0 | 6 | 0 | 0 | 0 | 6.75 | - |
| calibration | bandpass | casa-rs | 0 | 6 | 0 | 0 | 0 | 5.39 | - |
| calibration | blcal | casa | 0 | 17 | 0 | 0 | 0 | 84.25 | - |
| calibration | blcal | casa-rs | 0 | 17 | 0 | 0 | 0 | 33.18 | - |
| calibration | calstat | casa | 0 | 7 | 0 | 0 | 0 | 0.53 | - |
| calibration | calstat | casa-rs | 0 | 7 | 0 | 0 | 0 | 0.45 | - |
| calibration | clearcal | casa | 0 | 8 | 0 | 0 | 0 | 45.84 | - |
| calibration | clearcal | casa-rs | 0 | 8 | 0 | 0 | 0 | 21.01 | - |
| calibration | delmod | casa | 0 | 4 | 0 | 0 | 0 | 4.17 | - |
| calibration | delmod | casa-rs | 0 | 4 | 0 | 0 | 0 | 2.49 | - |
| calibration | fluxscale | casa | 0 | 22 | 0 | 0 | 0 | 74.18 | - |
| calibration | fluxscale | casa-rs | 0 | 22 | 0 | 0 | 0 | 178.66 | - |
| calibration | fringefit | casa | 0 | 14 | 0 | 0 | 0 | 215.91 | - |
| calibration | fringefit | casa-rs | 0 | 14 | 0 | 0 | 0 | 23.71 | - |
| calibration | ft | casa | 0 | 24 | 0 | 0 | 0 | 16.59 | - |
| calibration | ft | casa-rs | 0 | 24 | 0 | 0 | 0 | 15.96 | - |
| calibration | gaincal | casa | 0 | 39 | 0 | 0 | 0 | 184.04 | - |
| calibration | gaincal | casa-rs | 1 | 39 | 0 | 2 | 0 | 39.34 | - |
| calibration | gencal | casa | 1 | 28 | 0 | 2 | 0 | 128.71 | - |
| calibration | gencal | casa-rs | 1 | 28 | 0 | 3 | 0 | 113.67 | - |
| calibration | getantposalma | casa | 0 | 3 | 0 | 0 | 0 | 42.84 | - |
| calibration | getantposalma | casa-rs | 0 | 3 | 0 | 0 | 0 | 42.63 | - |
| calibration | getcalmodvla | casa | 0 | 4 | 0 | 0 | 0 | 37.37 | - |
| calibration | getcalmodvla | casa-rs | 0 | 4 | 0 | 0 | 0 | 37.30 | - |
| calibration | getephemtable | casa | 0 | 8 | 0 | 0 | 0 | 86.27 | - |
| calibration | getephemtable | casa-rs | 1 | 8 | 0 | 2 | 0 | 3.10 | - |
| calibration | getjyperkalma | casa | 0 | 9 | 0 | 0 | 0 | 1.82 | - |
| calibration | getjyperkalma | casa-rs | 1 | 9 | 0 | 6 | 0 | 98.03 | - |
| calibration | initweights | casa | 0 | 35 | 0 | 0 | 0 | 33.05 | - |
| calibration | initweights | casa-rs | 0 | 35 | 0 | 0 | 0 | 24.27 | - |
| calibration | listcal | casa | 0 | 14 | 0 | 0 | 0 | 3.63 | - |
| calibration | listcal | casa-rs | 0 | 14 | 0 | 0 | 0 | 0.95 | - |
| calibration | pccor | casa | 0 | 19 | 0 | 0 | 0 | 162.85 | - |
| calibration | pccor | casa-rs | 1 | 19 | 0 | 4 | 0 | 133.39 | - |
| calibration | plotbandpass | casa | 0 | 30 | 0 | 0 | 0 | 432.14 | - |
| calibration | plotbandpass | casa-rs | 0 | 30 | 0 | 0 | 0 | 174.04 | - |
| calibration | plotweather | casa | 0 | 10 | 0 | 0 | 0 | 523.74 | - |
| calibration | plotweather | casa-rs | 0 | 10 | 0 | 0 | 0 | 22.85 | - |
| calibration | polcal | casa | 0 | 29 | 0 | 0 | 0 | 30.04 | - |
| calibration | polcal | casa-rs | 0 | 29 | 0 | 0 | 0 | 24.10 | - |
| calibration | polfromgain | casa | 0 | 1 | 0 | 0 | 0 | 2.04 | - |
| calibration | polfromgain | casa-rs | 0 | 1 | 0 | 0 | 0 | 1.07 | - |
| calibration | predictcomp | casa | 0 | 7 | 1 | 0 | 0 | 1.76 | - |
| calibration | predictcomp | casa-rs | 0 | 7 | 1 | 0 | 0 | 0.17 | - |
| calibration | rerefant | casa | 0 | 7 | 0 | 0 | 0 | 3.89 | - |
| calibration | rerefant | casa-rs | 0 | 7 | 0 | 0 | 0 | 5.89 | - |
| calibration | sdatmcor | casa | 0 | 46 | 3 | 0 | 0 | 137.23 | - |
| calibration | sdatmcor | casa-rs | 0 | 46 | 3 | 0 | 0 | 74.75 | - |
| calibration | sdbaseline | casa | 0 | 172 | 4 | 0 | 0 | 1372.07 | - |
| calibration | sdbaseline | casa-rs | 1 | 172 | 4 | 3 | 0 | 165.80 | - |
| calibration | sdcal | casa | 0 | 66 | 1 | 0 | 0 | 143.20 | - |
| calibration | sdcal | casa-rs | 0 | 66 | 1 | 0 | 0 | 196.57 | - |
| calibration | sdfit | casa | 0 | 43 | 0 | 0 | 0 | 75.86 | - |
| calibration | sdfit | casa-rs | 0 | 43 | 0 | 0 | 0 | 53.87 | - |
| calibration | sdgaincal | casa | 0 | 13 | 0 | 0 | 0 | 201.12 | - |
| calibration | sdgaincal | casa-rs | 0 | 13 | 0 | 0 | 0 | 325.28 | - |
| calibration | sdsmooth | casa | 0 | 36 | 0 | 0 | 0 | 12.55 | - |
| calibration | sdsmooth | casa-rs | 0 | 36 | 0 | 0 | 0 | 8.39 | - |
| calibration | setjy | casa | 0 | 32 | 0 | 0 | 0 | 281.37 | - |
| calibration | setjy | casa-rs | 0 | 32 | 0 | 0 | 0 | 186.19 | - |
| calibration | smoothcal | casa | 0 | 13 | 0 | 0 | 0 | 15.25 | - |
| calibration | smoothcal | casa-rs | 0 | 13 | 0 | 0 | 0 | 15.59 | - |
| calibration | statwt | casa | 0 | 23 | 0 | 0 | 0 | 260.19 | - |
| calibration | statwt | casa-rs | 1 | 23 | 0 | 1 | 0 | 267.60 | - |
| calibration | tsdimaging | casa | 0 | 182 | 26 | 0 | 0 | 275.41 | - |
| calibration | tsdimaging | casa-rs | 1 | 182 | 12 | 163 | 0 | 104.43 | - |
| calibration | uvmodelfit | casa | 0 | 13 | 0 | 0 | 0 | 8.27 | - |
| calibration | uvmodelfit | casa-rs | 0 | 13 | 0 | 0 | 0 | 4.06 | - |
| calibration | wvrgcal | casa | 0 | 21 | 0 | 0 | 0 | 1300.22 | - |
| calibration | wvrgcal | casa-rs | 0 | 21 | 0 | 0 | 0 | 1651.07 | - |
| calibration | calanalysis | casa | 0 | 7 | 0 | 0 | 0 | 2.06 | - |
| calibration | calanalysis | casa-rs | 0 | 7 | 0 | 0 | 0 | 0.45 | - |
| calibration | calibrater | casa | 0 | 24 | 0 | 0 | 0 | 764.83 | - |
| calibration | calibrater | casa-rs | 0 | 24 | 0 | 0 | 0 | 400.27 | - |
| image | deconvolve | casa | 1 | 143 | 4 | 3 | 0 | 764.70 | - |
| image | deconvolve | casa-rs | 1 | 143 | 4 | 136 | 0 | 1312.34 | - |
| image | exportfits | casa | 0 | 1 | 0 | 0 | 0 | 0.05 | - |
| image | exportfits | casa-rs | 0 | 1 | 0 | 0 | 0 | 0.13 | - |
| image | feather | casa | 0 | 9 | 0 | 0 | 0 | 3.84 | - |
| image | feather | casa-rs | 0 | 9 | 0 | 0 | 0 | 5.17 | - |
| image | imhead | casa | 0 | 21 | 0 | 0 | 0 | 7.72 | - |
| image | imhead | casa-rs | 0 | 21 | 0 | 0 | 0 | 8.53 | - |
| image | immath | casa | 0 | 32 | 0 | 0 | 0 | 10.82 | - |
| image | immath | casa-rs | 0 | 32 | 0 | 0 | 0 | 8.49 | - |
| image | immoments | casa | 0 | 15 | 0 | 0 | 0 | 57.77 | - |
| image | immoments | casa-rs | 0 | 15 | 0 | 0 | 0 | 23.16 | - |
| image | impbcor | casa | 0 | 9 | 0 | 0 | 0 | 0.55 | - |
| image | impbcor | casa-rs | 0 | 9 | 0 | 0 | 0 | 0.70 | - |
| image | importfits | casa | 0 | 7 | 0 | 0 | 0 | 0.38 | - |
| image | importfits | casa-rs | 0 | 7 | 0 | 0 | 0 | 0.55 | - |
| image | impv | casa | 0 | 19 | 0 | 0 | 0 | 3.40 | - |
| image | impv | casa-rs | 0 | 19 | 0 | 0 | 0 | 4.64 | - |
| image | imregrid | casa | 0 | 20 | 0 | 0 | 0 | 52.25 | - |
| image | imregrid | casa-rs | 1 | 20 | 0 | 7 | 0 | 65.49 | - |
| image | imstat | casa | 0 | 12 | 0 | 0 | 0 | 22.38 | - |
| image | imstat | casa-rs | 0 | 12 | 0 | 0 | 0 | 77.66 | - |
| image | imsubimage | casa | 0 | 5 | 0 | 0 | 0 | 0.34 | - |
| image | imsubimage | casa-rs | 0 | 5 | 0 | 0 | 0 | 0.70 | - |
| image | imtrans | casa | 0 | 6 | 0 | 0 | 0 | 1.16 | - |
| image | imtrans | casa-rs | 0 | 6 | 0 | 0 | 0 | 1.43 | - |
| image-tool | coordsys | casa | 0 | 74 | 0 | 0 | 0 | 1.49 | - |
| image-tool | coordsys | casa-rs | 0 | 74 | 0 | 0 | 0 | 0.24 | - |
| image-tool | image | casa | 0 | 136 | 0 | 0 | 0 | 16.13 | - |
| image-tool | image | casa-rs | 1 | 136 | 0 | 3 | 0 | 6.67 | - |
| image-tool | image_collapse | casa | 0 | 20 | 0 | 0 | 0 | 0.52 | - |
| image-tool | image_collapse | casa-rs | 0 | 20 | 0 | 0 | 0 | 0.80 | - |
| image-tool | image_deviation | casa | 0 | 8 | 0 | 0 | 0 | 1.49 | - |
| image-tool | image_deviation | casa-rs | 0 | 8 | 0 | 0 | 0 | 0.53 | - |
| image-tool | image_fitprofile | casa | 0 | 23 | 0 | 0 | 0 | 7.80 | - |
| image-tool | image_fitprofile | casa-rs | 0 | 23 | 0 | 0 | 0 | 4.25 | - |
| image-tool | image_pbcor | casa | 0 | 9 | 0 | 0 | 0 | 0.47 | - |
| image-tool | image_pbcor | casa-rs | 0 | 9 | 0 | 0 | 0 | 0.60 | - |
| image-tool | image_pv | casa | 0 | 7 | 0 | 0 | 0 | 1.20 | - |
| image-tool | image_pv | casa-rs | 0 | 7 | 0 | 0 | 0 | 3.58 | - |
| image-tool | image_rebin | casa | 0 | 8 | 0 | 0 | 0 | 0.33 | - |
| image-tool | image_rebin | casa-rs | 0 | 8 | 0 | 0 | 0 | 0.41 | - |
| image-tool | image_regrid | casa | 0 | 11 | 0 | 0 | 0 | 1.44 | - |
| image-tool | image_regrid | casa-rs | 0 | 11 | 0 | 0 | 0 | 1.70 | - |
| image-tool | image_statistics | casa | 0 | 11 | 0 | 0 | 0 | 31.38 | `not test_CAS_11460` |
| image-tool | image_statistics | casa-rs | 0 | 11 | 0 | 0 | 0 | 33.36 | `not test_CAS_11460` |
| image-tool | image_subimage | casa | 0 | 5 | 0 | 0 | 0 | 0.18 | - |
| image-tool | image_subimage | casa-rs | 0 | 5 | 0 | 0 | 0 | 0.23 | - |
| image-tool | image_transpose | casa | 0 | 6 | 0 | 0 | 0 | 0.85 | - |
| image-tool | image_transpose | casa-rs | 0 | 6 | 0 | 0 | 0 | 0.80 | - |
| ms | concat | casa | 0 | 22 | 0 | 0 | 0 | 107.71 | - |
| ms | concat | casa-rs | 1 | 22 | 0 | 20 | 0 | 62.28 | - |
| ms | flagdata | casa | 0 | 255 | 4 | 0 | 0 | 253.49 | - |
| ms | flagdata | casa-rs | 0 | 255 | 4 | 0 | 0 | 365.23 | - |
| ms | flagmanager | casa | 0 | 7 | 0 | 0 | 0 | 3.59 | - |
| ms | flagmanager | casa-rs | 0 | 7 | 0 | 0 | 0 | 4.13 | - |
| ms | hanningsmooth | casa | 0 | 21 | 0 | 0 | 0 | 196.71 | - |
| ms | hanningsmooth | casa-rs | 1 | 21 | 0 | 1 | 0 | 78.84 | - |
| ms | importasdm | casa | 1 | 38 | 0 | 1 | 0 | 570.65 | - |
| ms | importasdm | casa-rs | 1 | 38 | 0 | 36 | 0 | 35.77 | - |
| ms | importasdm_mms | casa | 0 | 13 | 1 | 0 | 0 | 579.23 | - |
| ms | importasdm_mms | casa-rs | 1 | 13 | 1 | 12 | 0 | 1.61 | - |
| ms | importvla | casa | 0 | 6 | 0 | 0 | 0 | 22.12 | - |
| ms | importvla | casa-rs | 1 | 6 | 0 | 2 | 0 | 55.16 | - |
| ms | listobs | casa | 0 | 89 | 0 | 0 | 0 | 34.50 | - |
| ms | listobs | casa-rs | 1 | 89 | 0 | 50 | 0 | 23.32 | - |
| ms | mstransform | casa | 0 | 202 | 25 | 0 | 0 | 553.02 | - |
| ms | mstransform | casa-rs | 0 | 202 | 25 | 0 | 0 | 317.09 | - |
| ms | mstransform_mms | casa | 0 | 47 | 1 | 0 | 0 | 156.48 | - |
| ms | mstransform_mms | casa-rs | 0 | 47 | 1 | 0 | 0 | 109.83 | - |
| ms | split | casa | 0 | 122 | 31 | 0 | 0 | 467.12 | - |
| ms | split | casa-rs | 0 | 122 | 31 | 0 | 0 | 423.65 | - |
| ms | agentflagger | casa | 0 | 27 | 0 | 0 | 0 | 8.96 | `test_tsys or test_bpass` |
| ms | agentflagger | casa-rs | 0 | 27 | 0 | 0 | 0 | 11.72 | `test_tsys or test_bpass` |
| ms | ms | casa | 0 | 53 | 0 | 0 | 0 | 36.61 | - |
| ms | ms | casa-rs | 1 | 53 | 0 | 1 | 0 | 91.13 | - |
| ms | ms_createmultims | casa | 0 | 1 | 0 | 0 | 0 | 32.09 | - |
| ms | ms_createmultims | casa-rs | 0 | 1 | 0 | 0 | 0 | 5.64 | - |
| ms | ms_statwt | casa | 0 | 19 | 0 | 0 | 0 | 203.67 | - |
| ms | ms_statwt | casa-rs | 0 | 19 | 0 | 0 | 0 | 286.89 | - |
| ms | msmetadata | casa | 0 | 85 | 0 | 0 | 0 | 195.28 | - |
| ms | msmetadata | casa-rs | 0 | 85 | 0 | 0 | 0 | 273.00 | - |

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_beam_id_default

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_beam_id_exact

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_beam_id_exprlist

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_beam_id_gt

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_beam_id_list

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_beam_id_lt

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_beam_id_range

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_pol_id_default

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_pol_id_exact

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_pol_id_exprlist

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_pol_id_gt

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_pol_id_list

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_pol_id_lt

- tsdimaging (casa-rs) Different skip status for test_task_tsdimaging.sdimaging_test_selection::test_pol_id_range
