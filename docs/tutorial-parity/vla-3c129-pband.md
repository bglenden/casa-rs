# 3C129 P-band continuum

Truth class: current descriptive
Last reality check: 2026-12-16
Verification: just docs-check

The [guide](https://github.com/bglenden/casa-rs/blob/41f192c3dc29d22bcc3c9de1e39331ca4738a004/tutorials/vla_3c129_pband_continuum.py) uses the VLA P-band
data for 3C129 and calibrator 3C147. Both CASA 6.7.6.14 and the native
1.0 RC3 rehearsal completed the numerical sequence. The full run preceded
the gain, timestamp and smoothing corrections below. Its restored Taylor-zero images
differed by **0.07025** before self-calibration and **0.08130** afterwards
in normalized RMS relative to CASA. Both image masks matched. These are
open product differences for [#171](https://github.com/bglenden/casa-rs/issues/171).
The controls below do not establish full guide parity.

## First flag difference

All 3,420,748,800 imported sample flags agree. DATA matches exactly
on the 2,545,497,600 common unflagged samples. The
Hanning-smoothed data have 4,275,936 rows and 2,189,279,232 flags.
Matching by row keys, the two engines agree before TFCrop. They differ
on 71,284,446 flags at the backup before the separate extension step.

Replay all 707 integrations of baselines 18–22, 1–3, 7–25, 4–5 and
8–8 in window 11. Start with the first flag backup. Run the guide's
cross-hand TFCrop pass, then its parallel-hand pass and finally `extend`.
This reproduces each engine's saved flags on the selected rows.

| Differing flags | Cross-hand pass | Parallel-hand pass | Separate extension |
| --- | ---: | ---: | ---: |
| Independent guide calls | 99,260 | 264,516 | 265,968 |
| Restore CASA's unselected planes after each TFCrop pass | 0 | 0 | 0 |
| Disable automatic extension on both engines | 0 | 0 | 0 |

This reproduces [CASA's extension outside an explicit selection](<../CASA (C++) bugs.md#tfcrop-post-extension-can-flag-channels-outside-an-explicit-selection>).
The native path respects the correlation selection. The guide retains
both automatic and explicit extension.

## Calibration on common data

Use the 337,932 rows of scan 3 in windows 2, 5, 9, 11, 14 and 15.
Use the CASA flags saved before the first `applycal` for G0 and before
the second for K1, B1 and G1. Restore the input weights from SIGMA,
supply the same model and prior tables to each solve and compare by
window, time (0.0001 s tolerance) and antenna. Compare complex gains
or real delays on the common unflagged cells.

| Solve | Rows per engine | Flag differences | Largest per-window normalized RMS |
| --- | ---: | ---: | ---: |
| G0 phase | 24,111 | 0 | 0.00000172 |
| K1 delay | 135 | 0 | 0.00000607 |
| B1 bandpass | 108 | 0 | 0.00000801 |
| G1 complex gain | 16,011 | 0 | 0.00000564 |

Two native defects were visible even with those common inputs.

* At 23:02:27 UTC in window 14, all 22,292 usable cross-baseline
  samples in each parallel hand are zero. CASA omits the interval.
  The previous native G1 table had 27 extra antenna rows, including
  50 unflagged zero gains. Rejecting the unidentifiable solve gives
  3,996 rows in both tables. See the [exact-fit distinction](<../CASA (C++) bugs.md#viscalsolver2-fails-a-solve-whose-chi-square-is-exactly-zero>).
* The K1 timestamps differed by 0.978803 s in window 9 and 0.004647 s
  in window 5. B1 differed by 0.004648 s in window 5. Some averaged
  baselines have a zero median channel weight for every input row and
  a positive sum of usable spectral weights. CASA's `AveragingTvi2`
  then retains the first TIME as the centroid. `SolveDataBuffer`
  includes that centroid with its spectral weight. The native path
  formerly dropped these baselines from the timestamp calculation.

## Median smoothing on common gains

On identical G1 input in window 15, `smoothcal(smoothtype='median',
smoothtime=3600)` initially differed from CASA by up to 0.003122
normalized RMS. CASA's `CTGlobals.cc` calls `median(p(mask), false)`.
In casacore's `MaskArrMath.h` the threshold for averaging the two
middle values is **100 elements in the full series**, before applying
time and flag masks. In longer series `MaskArrMath.tcc` takes the lower
middle value. With two valid samples of 1 and 2 in a 149-row series,
the result is 1. The previous native implementation returned 1.5.

After matching this convention, nine controlled combinations of series
length, valid sample count and window width agree. Repeating the
smoothing with both engines on each of five G1 inputs from the flag
and prior substitutions gives identical flags and zero normalized RMS
on the common unflagged gains. This isolates smoothing from differences
already present in its inputs.

## A large weight difference on the calibrator

For antenna 25's XX autocorrelation at MS time 4931794827 s, window 15,
both reductions leave 76 channels usable. The calibrated weight is
7,576.25 in CASA and 951,327.13 in the native run. This is on 3C147,
outside the windows selected for imaging 3C129. It dominates the
relative weight error on the full smoothed measurement set.

1. Give both engines the same short selection from scan 3. Run the
   guide's last `applycal` using each set of prior and solved tables.
   Both engines produce the small weight with CASA's K1, B1 and Gs1
   and the large weight with the native solutions. In all four
   combinations of priors and solutions, the flags agree exactly,
   the weight error is below 0.000000067 and the corrected visibility
   error is below 0.00000077.
2. Hold the raw data, model, priors and solver fixed in CASA. Solve
   K1, B1 and G1, smooth G1, then apply the new solutions. Changing
   only the input flags from the second `applycal` backup moves the
   weight from 7,576.49 to 951,018.31. Using the native requantizer
   table as well gives the same large weight. This reproduces the
   amplification in CASA without changing its calibration arithmetic.

## Separating weights from imaging

On the first 30 target integrations in windows 3 and 6, start from the
pre-`statwt` flags and the same DATA column without a corrected column.
`statwt(datacolumn='data', timebin=30)` agrees exactly on all 90,720
weights and sigmas, row flags and channel flags. Truncating the second
time bin changes the estimate, so preserve complete bins for this test.

Use 9,072 target rows from four integrations (zero-based 19, 124, 274,
450), windows 3–8 and channels 61–66. Use the saved flags before
self-calibration, DATA and inverse squared SIGMA. Keep the 5 arcsec
cell, 128 W planes, two Taylor terms and Briggs robustness 0. Use a
1024 by 1024 dirty image with no model write or restoration. The
smaller field and channel subset limit this test to the imaging operator.

| Native input compared with CASA | PSF tt0 | Dirty residual tt0 |
| --- | ---: | ---: |
| Identical CASA inputs | 0.000000541 | 0.000000619 |
| Substitute native flags alone | 0.05258 | 0.23249 |
| Substitute native weights alone | 0.02560 | 0.05690 |
| Substitute native flags and weights | 0.08470 | 0.34896 |
| All independently processed inputs | 0.08470 | 0.17077 |

All three sums of weights match exactly on identical inputs. The flags
and weights suffice to reproduce the sampled PSF difference. Corrected
visibilities also matter for the residual. These substitutions interact,
so the individual errors cannot be added or used to predict the long
CLEAN result.
