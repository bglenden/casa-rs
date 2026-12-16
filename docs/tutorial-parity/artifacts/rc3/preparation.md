# Earlier 1.0 RC3 preparation snapshot

This page records the state before the backport merged. See the [qualification record](README.md) for later evidence.

**Candidate unqualified.** [#2803](https://github.com/bglenden/casa-rs/pull/2803)
proposes [d3f1627af](https://github.com/bglenden/casa-rs/commit/d3f1627af72cf546688fcb19809d85a49d4ec0c9)
for `release/1.0`. [#2804](https://github.com/bglenden/casa-rs/pull/2804)
carries the shared changes for main. Both merge previews matched their
branch trees at the time of this check. The release branch still points
to RC2. Neither the new package nor a tag has been published.

The [machine-readable inventory](preparation.json) records the 20 scripts,
inputs and expected checksums, registry and comparator revisions, earlier
observations and Actions artifacts. The 20 scripts import 37 distinct
public tasks and four tools. All 163 per-guide imports are in the registry.
The disk example's two bundled files match their declared SHA-256 digests.
The checkout has 494 Markdown cells. The upstream set at #2802 had 493.
The self-calibration script adds an explanation of the phase overlay.

## Earlier guide results

Seven passed, eight failed, four await paired results, and one requires
unsupported raw import options. The first wheel used `fa950b459`.
Development runs predate the current package. Timings include setup and
I/O and some runs shared a host. None of the results below qualifies a
new build by itself. No exception is granted by this report.

| Guide | Earlier run | Outcome | Observation |
| --- | --- | --- | --- |
| [`alma_first_look_image_analysis`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/alma_first_look_image_analysis.py) | First RC3 wheel | pass | First Look image analysis products agreed. |
| [`alma_first_look_imaging`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/alma_first_look_imaging.py) | First RC3 wheel | pass | First Look imaging products agreed. |
| [`alma_first_look_selfcal`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/alma_first_look_selfcal.py) | First RC3 wheel | pass | First Look self-calibration products agreed. |
| [`alma_automasking_twhya`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/alma_automasking_twhya.py) | First RC3 wheel | pass | 62/62 images on APFS, including mask restart. The earlier HFSX restart failed. |
| [`alma_sunspot_band6_feathering`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/alma_sunspot_band6_feathering.py) | Development | failed | Identical single-dish masks. Independent long CLEAN image error 0.353 and final Kelvin error 0.0271. |
| [`alma_m100_data_weights`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/alma_m100_data_weights.py) | CASA control | pending | All three initial concat calls failed on the space in the volume path. A rerun with a space-free path was started. Check all seven MSes. |
| [`alma_m100_band3_combine`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/alma_m100_band3_combine.py) | Development | failed | The dirty PSF differed by 0.0512 and sum of weights by 0.00665. Both engines reached feathering. |
| [`alma_m100_band3_singledish`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/alma_m100_band3_singledish.py) | First RC3 wheel | unsupported | The raw TP archive needs importasdm(asis, bdfflags). The script caught the refusal. No calibrated input was substituted. |
| [`vla_3c391_continuum_mosaic`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/vla_3c391_continuum_mosaic.py) | Development | failed | Flags matched. Initial multiscale restored image error 0.00107, PB-corrected 0.00209 and residual 0.02474. Self-calibrated images passed. |
| [`vla_self_calibration`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/vla_self_calibration.py) | Development | failed | Both MSes and eight calibration tables passed. Four alpha or alpha.error images have one or three mask differences. |
| [`vla_3c75_polarization`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/vla_3c75_polarization.py) | First RC3 wheel | pending | Check the restarted native run against the separate CASA output, including both MSes, calibration and images. |
| [`vla_w49a_data_combination`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/vla_w49a_data_combination.py) | Development | failed | All five MSes and 13 plots passed. The largest restored image error was 0.0284. |
| [`vla_g55_flagging`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/vla_g55_flagging.py) | Development | failed | 2,452 of 699,494,400 flags differ after calibration. Replaying nine steps on identical calibrated inputs gave exact flags. |
| [`vla_g192_bandpass_slope`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/vla_g192_bandpass_slope.py) | Development | pass | The 1,769,355-row MS, nine calibration tables and 22 plots passed. |
| [`vla_3c129_pband_continuum`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/vla_3c129_pband_continuum.py) | First RC3 wheel | pending | All 112 online commands match byte for byte. Full calibration, flagging and imaging results remain unconfirmed. |
| [`vla_mg0414_pband_line`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/vla_mg0414_pband_line.py) | Inputs | pending | The original MS and IONEX input were staged. No result from a complete RC3 pair. |
| [`sim_alma_ppdisk`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/sim_alma_ppdisk.py) | First RC3 wheel | failed | 11/15 images passed. Restored image error 0.0000882. Model, residual, difference and fidelity failed. |
| [`sim_vla_ppdisk`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/sim_vla_ppdisk.py) | First RC3 wheel | pass | 14/14 MSes, 134/134 images and 29/29 plots. |
| [`sim_alma_simalma`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/sim_alma_simalma.py) | First RC3 wheel | pass | 5/5 MSes, 55/55 images and 14/14 plots. Two TP images failed on the earlier development build. |
| [`sim_aca`](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/tutorials/sim_aca.py) | First RC3 wheel | failed | 34/38 paired images. The CASA feather exception left four native products without a reference. |

## Rehearsals

| Run | Commit | Workflow | Result |
| --- | --- | --- | --- |
| [49766315937](https://github.com/bglenden/casa-rs/actions/runs/49766315937) | `fa950b459` | Python Release | success |
| [49777566765](https://github.com/bglenden/casa-rs/actions/runs/49777566765) | `7e1515e2d` | CI | failure |
| [49802759638](https://github.com/bglenden/casa-rs/actions/runs/49802759638) | `1fa8d7755` | Python Release | success |
| [49811362241](https://github.com/bglenden/casa-rs/actions/runs/49811362241) | `0c4a73b07` | Python Release | failure |

The failed CI run had two elevation failures in each Rust job and one
Python elevation snapshot failure. The aggregate check failed as a
consequence. Focused tests passed after the plotting fix. There is no
coverage result for the updated branch. The last packaging run built
Linux wheels and the source archive. The Apple silicon job never
acquired a runner. All three publish jobs were skipped.

## Checks still needed

1. Build all six wheels, the source distribution and the FFTW assets on
   the updated commit. Check installed scientific results, first launch,
   package contents, platform compatibility and rollback. Run the combined
   release CI with coverage.
2. Finish the [guide comparisons](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/docs/tutorial-parity/rc3.md).
   Retain the original logs, timings, reports, controls and failed
   comparisons. Check real `setjy` calls on the new wheel, including the
   full-model change. Collect the full vendored upstream suite reports,
   plus tclean and PlotMS. Establish whether each outstanding result is
   a regression, existing limitation, environment error or CASA defect.
3. Resolve failures or record explicit owner decisions on the named
   results. Verify the integrated tree and obtain owner approval of the
   exact commit before creating a tag.

See the [release procedure](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/docs/release-process.md) and
[tester instructions](https://github.com/bglenden/casa-rs/blob/d3f1627af72cf546688fcb19809d85a49d4ec0c9/CHANGELOG.md#trying-rc3).
