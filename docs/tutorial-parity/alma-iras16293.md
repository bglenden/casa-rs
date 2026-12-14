# ALMA IRAS16293 Band 9 imaging

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

[Guide revision 41617](https://casaguides.nrao.edu/index.php?oldid=41617) ·
[Data and masks](https://bulk.cv.nrao.edu/almadata/public/casaguides/IRAS16293_Band9_6.6.6/) ·
[Issue 162](https://github.com/bglenden/casa-rs/issues/162)

## Scope and checks

Compare CASA 6.7.6.14 and native CPU tasks on independent copies of
`IRAS16293_Band9.calibrated.tavg.ms`. The calibrated archive has SHA-256
`70e1864ae4422e987075f212d4211e1b8356f271a77e7c2eae7e880e4342ec3d`.
Use the supplied masks in place of interactive drawing. Check identities,
flags and pixel masks separately from the relative L2 error of valid
samples (target 0.001). This is a partial report pending the line products
and visual comparison.

## Input and continuum

The input has 52,996 rows, four observations, seven fields and four spectral
windows. Both listobs records have 2,132 flattened keys. The 229 differing
integration times and the calibration control below are described in
[CASA defects](<../CASA (C++) bugs.md>). For the two amplitude versus
UV distance plots, export text with avgchannel 3840, retaining field and
window IDs. Window 1 and all windows give 27,634 and 103,880 points.
Metadata and distances agree after sorting. Amplitude errors are
1.632e-6 and 1.622e-6 respectively.

For figure 4, plot DATA amplitude against channel for field 3 with
avgtime 1e8 and avgscan enabled. Pool the windows and keep observation,
window, baseline and polarization in the point key. Before the fix the
native export merged observations and returned only 2,296,320 points.
The shared time planner now produces the same 7,376,640 points as CASA.
All 15 exported fields match after ordering by key and channel, including
the scan label for baselines that first appear later in a buffer.

Save Original, apply the guide's line flags, then split channels 20–3819
of each window at width 200. All 407,009,280 input flags, row flags and
2,013,848 output data and flag samples agree. So do baseline, field,
time, data description, weight, sigma and spectral coordinates.

Use the supplied continuum mask, then the previous mask for subsequent
rounds. Use mosaic, phase center 3, 720 square pixels at 0.028 arcsec,
Briggs robust 0.5 and Högbom with 1,000 iterations allowed per round.
The two phase solves use T, DV14 and solint inf. The amplitude and phase
solve combines scans and fields with the second phase table applied.

| Round | Threshold (mJy) | Iterations | Maximum image product error |
| --- | ---: | ---: | ---: |
| Initial | 75 | 716 | 1.006e-6 |
| Phase 1 | 50 | 1,000 | 6.68e-7 |
| Phase 2 | 40 | 1,000 | 7.24e-7 |
| Amplitude and phase, split CASA application | 40 | 1,000 | 9.74e-7 |

Each run used four major cycles. Pixel masks agree for all eight products
in each of the first three rounds and all nine in the controlled final
round. The three gain tables contain 13,590, 13,590 and 240 rows with
matching IDs and flags. Maximum time differences are 3.82, 4.77 and
96.33 microseconds. Gain errors are 8.82e-7, 1.67e-6 and 2.36e-7.
SNR errors are 9.21e-7, 9.69e-7 and 4.10e-7.

Two differences are important for interpreting the comparison.

- Before the writer fix, MODEL_DATA errors after the first three images are 0.13680, 0.08157
  and 0.08170. After phase 2 CASA writes zero for 5,418 of 1,329,294
  unflagged samples, exactly those with a flagged opposite hand.
  The other 1,323,876 samples agree to 5.62e-7. MosaicFT and GridFT
  both call FTMachine::getInterpolateArrays and setSpectralFlag. Apply
  the existing continuum Stokes I flag rule to primary-beam prediction
  too. The final controlled replay agrees across all 2,013,848 model
  cells to 5.95e-7, including exact zeros for all 5,418 affected cells.
  The regression mosaic_model_suppresses_all_correlations_of_a_partly_flagged_channel
  failed before the change and passes with it. The writer reads the
  existing prediction flag slice and retains no additional storage.
- A single CASA applycal call introduces 7,830 extra flags on scan 38.
  The original final image has 797 mask differences, with errors of
  0.01692 restored, 0.04361 PB-corrected, 0.3977 model and 0.07289
  residual. Restoring Original and splitting only the CASA application
  by field removes every extra flag. After immath with box
  `221,160,493,430` and exportfits, the controlled and native 273 by 271
  crops agree to 3.60e-7 with identical finite support. Both differ from
  the archived guide FITS by 0.05576. The archived image is a separate
  comparison from the same-input live runs.

## Spectral line preparation

Restore Original on independent copies of the unaveraged input. Use
uvcontsub with the guide's continuum channels
`0:20~1700;2500~3820,1:20~400;500~1100;1900~3000;3450~3800,2:20~1700;2200~3100,3:800~1600;2900~3300`.
Comparing all 52,996 output rows in order gives identical times, fields,
baselines, data descriptions, weights, flags and row flags. Of 407,009,280
complex samples, 1,261 differ, with relative L2 error 4.88e-11 overall.

Apply the second phase and amplitude tables with the same field split
for CASA as above. All flags match and CORRECTED_DATA agrees to 1.402e-6.

## H13CN cube investigation

Use the supplied H13CN mask, 60 LSRK channels from −10 km/s in steps
of 0.5 km/s, 690.55207 GHz, phase center 3, mosaic with mosweight,
briggsbwtaper robust 0.5, common beam and 220 mJy stopping threshold.
Both runs took five major cycles. CASA used 3,773 iterations and native
used 3,778. The CLEAN mask matches exactly. The following comparison
**fails** the image gate.

| Product | Relative L2 | Validity differences |
| --- | ---: | ---: |
| PSF | 0.005828 | 0 |
| Sum of weights | 0.001934 | 0 |
| Weight | 0.000277 | 0 |
| Primary beam | 0.000173 | 2,110 |
| Restored | 0.02024 | 2,110 |
| PB-corrected | 0.02092 | 2,110 |
| Residual | 0.02081 | 2,110 |
| Model | 0.29107 | 0 |
| Cropped FITS cube | 0.01733 | 0 |
| Moment 0 | 0.00978 | 0 |
| Positive velocity / dispersion | 0.02165 / 0.06232 | 19 each |
| Negative velocity / dispersion | 0.01417 / 0.07530 | 23 each |

On the same CASA crop and mask, native immoments and exportfits agree
on all five maps to 2.33e-6 or better with identical finite support.
Use channels 10–44 and the guide's positive and negative inclusion
ranges. The CASA mask expression parser requires a path without a hyphen
or explicit quoting.

On the same CASA MS the native dirty PSF changes by only 3.17e-16
relative to the original native PSF. Switching both tasks to natural
weighting gives exact weight sums and PSF error 1.06e-7. At field 3's
own center the PSF error is 0.002636 with briggsbwtaper and 0.002638
with plain Briggs. The bandwidth taper and off-axis rotation alone
therefore cannot explain the discrepancy.
