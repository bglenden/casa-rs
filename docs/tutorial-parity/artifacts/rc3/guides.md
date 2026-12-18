# RC3 tutorial measurements

[Detailed side-by-side report & plot gallery](comparison.md) · [Detailed comparisons, source revisions, input names and digests](guides.json) · [Independent controls](guide-controls.json)

The table shows the latest observation of each of the 20 executable 1.0 guides. Earlier observations appear in the JSON, including interrupted runs. Product counts give passes over checks. A dash means no result in that column. The verdict also depends on tasks, tables, masks, plots, statistics and other checks. The CASA reference is 6.7.6.14.

Each line identifies its own build. Some development runs preceded the installed builds. Wheel labels are the first nine characters of the source commit or, for the M100 data weights development wheel, the source tree. A later check of a single product does not supersede a complete run. Times are elapsed seconds on a shared Apple silicon host, including input and output. These timings cannot establish a speedup.

| Script | Native build | CASA s | Native s | MS | Images | PNG | Result |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `alma_first_look_image_analysis` | fa950b459 | 8.91 | 0.32 | – | 2/2 | – | pass |
| `alma_first_look_imaging` | fa950b459 | 50.39 | 25.20 | 1/1 | 19/19 | 2/2 | pass |
| `alma_first_look_selfcal` | fa950b459 | 490.97 | 771.41 | 4/4 | 30/30 | 4/4 | pass |
| `alma_automasking_twhya` | fa950b459 | 527.70 | 22.94 | – | 62/62 | – | pass |
| `alma_sunspot_band6_feathering` | development | 1,907.06 | 390.76 | 1/1 | 9/20 | 1/1 | failed |
| `alma_m100_data_weights` | 62c43514d | 5,620.51 | 2,613.57 | 7/7 | – | 25/25 | pass |
| `alma_m100_band3_combine` | development | 1,045.16 | 1,320.38 | 2/2 | 5/33 | – | failed |
| `alma_m100_band3_singledish` | fa950b459 | – | 1.56 | – | – | – | unsupported |
| `vla_3c391_continuum_mosaic` | development | 1,043.56 | 816.00 | 2/2 | 3/6 | – | failed |
| `vla_self_calibration` | development | 2,151.67 | 1,098.38 | 2/2 | 34/38 | 23/24 | failed |
| `vla_3c75_polarization` | fa950b459 | 21,029.61 | 14,081.83 | 1/2 | 34/66 | 29/31 | failed |
| `vla_w49a_data_combination` | development | 558.56 | 416.15 | 5/5 | 20/30 | 13/13 | failed |
| `vla_g55_flagging` | development | 1,115.26 | 1,470.65 | 1/2 | – | 9/11 | failed |
| `vla_g192_bandpass_slope` | development | 625.24 | 623.70 | 1/1 | – | 22/22 | pass |
| `vla_3c129_pband_continuum` | fa950b459 | 30,305.57 | 27,976.40 | 1/3 | 5/32 | 22/23 | failed |
| `vla_mg0414_pband_line` | 700500667 | 5,211.41 | 4,424.75 | 1/5 | 9/36 | 14/14 | failed |
| `sim_alma_ppdisk` | fa950b459 | 14.88 | 10.66 | – | 11/15 | 4/4 | failed |
| `sim_vla_ppdisk` | fa950b459 | 612.20 | 248.22 | 14/14 | 134/134 | 29/29 | pass |
| `sim_alma_simalma` | fa950b459 | 215.94 | 40.08 | 5/5 | 55/55 | 14/14 | pass |
| `sim_aca` | fa950b459 | 250.60 | 38.24 | 6/6 | 34/38 | 8/8 | failed |

A pass requires both engines and the product comparison to succeed. The M100 single-dish script catches the refusal of two ASDM options and exits normally. It is recorded as unsupported. The ACA run has four missing CASA references due to an exception in `simanalyze`. Its standalone control does not turn that run into a pass.

The candidate script digest identifies the public script to replay. Development runs can predate changes to that script. The original report and engine log digests identify the observations. Where the source offers a directory of CASA tables, the registry identifies it by URL. A listed digest applies only to the corresponding registry input.
