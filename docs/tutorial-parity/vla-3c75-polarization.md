# 3C75 polarization calibration

Truth class: current descriptive
Last reality check: 2026-12-16
Verification: just docs-check

The CASA 6.7.2 guide provides a calibrated Stokes I measurement set as a
starting point for polarization calibration. CASA 6.7.6.14 and native
Python ran the guide's numerical calibration from independent copies of
that set. The native provider was revision `e83622248`, which adds an
X-band primary-beam rule and uses the same S-band calibration code as the
tested base. [Guide revision 42490](https://casaguides.nrao.edu/index.php?oldid=42490) ·
[Issue #170](https://github.com/bglenden/casa-rs/issues/170)

The source archive is
`TDRW0001_calibrated_CASA6.5.4.ms.tgz`, with SHA-256
`57bfd5d976a0c8feeaf7cc55ca05d5cb2aa450fe5bc87a87635472ad3d6cb740`.
The guide renames `TDRW0001_calibrated_CASA6.5.4.ms` to
`TDRW0001_calibrated.ms` after extraction. The large archive and output sets
are external to the default gates.
[NRAO calibrated archive](https://casa.nrao.edu/Data/VLA/Polarization/TDRW0001_calibrated_CASA6.5.4.ms.tgz)

## Calibration and target split

Both engines applied the guide's manual, `tfcrop`, and `rflag` selections,
set the calibrator models with `setjy`, solved the multi-band and single-band
cross-hand delays with `gaincal`, and ran `polcal` for `Df`, `Df+QU`, and
`Xf`. Both then ran the published `applycal` and split the calibrated
`3C75` target into `3C75.ms`. The guide assigns `Df+QU` to the target
calibration and keeps `Df` as a comparison.

The solution records have unique antenna, field, spectral-window, scan,
and observation keys before including time. Rows were paired by those keys.
All solution flags match for the five tables. Normalized RMS uses the finite
entries unflagged in both engines. The leakage table timestamps differ by
up to 39.4 ms for `Df` and 52.5 ms for `Df+QU`. Maximum time differences in
the delay and `Xf` tables are below 3 µs.

| Product | Rows | Compared values | Normalized RMS |
| --- | ---: | ---: | ---: |
| Multi-band cross-hand delay | 27 | 54 | 6.45e-8 |
| Single-band cross-hand delay | 216 | 432 | 6.67e-8 |
| `Df` | 216 | 24,086 | 4.17e-6 |
| `Df+QU` | 216 | 24,300 | 2.78e-6 |
| `Xf` | 216 | 12,150 | 7.39e-6 |

The calibrated target has 4,512,456 rows in identical order, with identical
time, antenna, field, data-description, scan, and observation columns.
All 1,155,188,736 channel flags and 4,512,456 row flags match. Every
row-flagged row has all of its channel flags set. The 969,677,804 unflagged
complex visibility samples differ by `1.07e-6` normalized RMS and at most
`6.68e-5 Jy`. All 18,049,824 values in each of WEIGHT and SIGMA are identical
at the split output.

## Target weights and visibility amplitudes

Both engines ran the guide's post-split
`statwt(vis='3C75.ms', datacolumn='data', minsamp=8)` on copies of their
calibrated targets. The same 1,155,188,736 channel flags and 4,512,456 row
flags still match. Across 18,049,824 values per column, WEIGHT normalized
RMS is `8.21e-7` and SIGMA normalized RMS is `1.32e-7`.

The next figure uses the guide's RR amplitude against UV distance in
wavelengths, with 30-second averaging and separate spectral windows. Both
replays exported the full request with their own automatic axis limits.
CASA's vertical scale reaches 4 Jy, while the native scale reaches about
3.7 Jy. The side-by-side panels show the distribution and the strongest
short-baseline outliers.
[Guide Figure 11](https://casaguides.nrao.edu/index.php?title=File:Plotms_3c75-uvwave-CASA6.4.1.png)

![Guide, CASA, and native 3C75 target amplitudes versus UV distance](artifacts/3c75-post-statwt-uvwave.png)

## Full guide replay

The paired [guide replay](https://casaguides.nrao.edu/index.php?oldid=42490)
used the pre-calibrated archive and the supplied masks. CASA took 21,030 s
and the first 1.0 RC3 rehearsal wheel took 14,082 s on the same Apple
silicon Mac. Other jobs ran concurrently. Both scripts completed, but the
product comparison failed. All seven calibration tables and the parent
MeasurementSet passed. The replay produced 29 of 31 native figures. The
missing RR and RL plots use `data/model_vector` against UV distance with
`avgtime='30'`. The corrected plotting path matched the 2.9.1 PlotMS
text export on weighted 20 s and 30 s fixtures. The original guide
comparison still records the two missing files.

The target had identical flags at the first `statwt` backup. After initial
CLEAN and residual flagging the pre-`applycal` backups differed on 29,268
samples, equally across all four correlations. The second `statwt` backups
and the final MS differed on 29,104 of 1,155,188,736 samples. Five final
row flags differ. On common unflagged samples, DATA, MODEL_DATA and
CORRECTED_DATA normalized RMS errors are 0.00000114, 0.000323 and 0.000130.
WEIGHT differs by 0.00203. These results are independent of the earlier
run that skipped automatic flagging.

### Residual flags and plots on a common scan

Scan 8, spectral window 0, contains 62,829 rows and 16,084,224 flag
values. The two pre-`applycal` backups differ at 412 of those values.
Starting from identical `statwt_1` flags, CASA and casa-rs agreed after
each of the two `tfcrop`, two `rflag` and one `extend` calls on the same
residuals. CASA reproduced its own backup exactly. Replacing only its
two saved Taylor model images with the native ones and predicting again
in CASA reproduced the native backup exactly, including all 412 changes.
The two models give a normalized RMS difference of 0.000279 in predicted
visibilities. Predicting the same native model in each engine gives
0.000000159. This isolates model sensitivity on this scan. It does not
establish the cause of every difference in the full observation.

With the time-averaging fix, the installed native wheel rendered both
missing plots on this selection. Comparing the text exports for each
model separately gave 529,551 RR and 523,269 RL records. All point
identifiers and UV distances matched. Both exports had nonfinite ratios
at the same 44,675 RR and 38,393 RL positions. Across the four paired
exports the largest normalized RMS difference in finite amplitudes was
below 0.00000046. These checks supplement the original 29 of 31 figures.

## Cube normalization

The full eight-channel cube differs by 0.01529 in sum of weights, 0.01714
in PSF and 0.03542 in restored image. To isolate the cause, run only scan 8
from the CASA target on both engines with the guide's `width=64`,
`imsize=800`, 3.4 arcsec cells, `IQUV`, no CLEAN and no restoration.

| Weighting | Sum of weights | PSF | Dirty residual |
| --- | ---: | ---: | ---: |
| Per-channel Briggs | 0.015316 | 0.016305 | 0.015773 |
| Natural | 0 | 0.000000119 | 0.000000085 |

Values are normalized RMS relative to CASA. On the first four integrations
(11,232 rows) the Briggs weight difference persists for Stokes I alone.
Nearest interpolation or disabling per-channel density reduces it below
0.0000001. An independent calculation using the captured CASA
`IMAGING_WEIGHT` table recovers each CASA denominator from the nearest
channel's weight. Rejecting a linear sample when either contributing
channel is flagged recovers each native denominator. Both predictions
are within 0.0000002 relative error in all eight channels.

Scaling the native dirty image by the native-to-CASA sum-of-weights ratio
reduces the residual difference to 0.000000260 on four integrations and
0.00000353 on scan 8. This diagnostic isolates the
[CASA normalization defect](<../CASA (C++) bugs.md#per-channel-briggs-cube-psf-counts-samples-rejected-from-the-residual-2769>).
It does not establish the cause of every later CLEAN, polarization or
flagging difference. No scale correction is applied to released products.
