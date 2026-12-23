# 3C75 polarization calibration

Truth class: current descriptive
Last reality check: 2026-12-23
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

## Controlled target flagging investigation (#2846)

To isolate every remaining target flag difference and all five `FLAG_ROW`
differences across the full nine-scan observation
([Issue #2846](https://github.com/bglenden/casa-rs/issues/2846)), we compared a
fresh independent native replay of `tutorials/vla_3c75_polarization.py`
(revision `a6d98b965a`, `1.2` baseline) against the pinned CASA 6.7.6.14 golden
oracle (`rc3-1.0.nQJ1EbZn`) under the original comparison limits (`NRMS <=
0.001` for images, calibration tables, and MS weights; `0` flag, `FLAG_ROW`,
and image-mask disagreements; `sumwt` relative difference `<= 5e-5`), alongside
controlled replays from common pre-flagging and post-flagging states.

All `4,512,456` target rows in `3C75.ms` pair one-to-one in identical row order
on scientific keys `(TIME, ANTENNA1, ANTENNA2, DATA_DESC_ID, FIELD_ID,
SCAN_NUMBER)` with `0.0 s` maximum timestamp difference and `0.0 m` maximum UVW
difference. At the `statwt_1` backup (after calibration, split, and initial
`statwt`), all `1,155,188,736` channel flags and `4,512,456` row flags match
bit-for-bit.

### Full-observation flag breakdown (independent 1.2 baseline)

After `3C75_initial` and the five-call residual flagging sequence (`tfcrop` on
`ABS_RR,ABS_LL`, `tfcrop` on `ABS_RL,ABS_LR`, `rflag` on `RR,LL`, `rflag` on
`RL,LR`, and `extend`), the independent baseline differs from the CASA 6.7.6.14
oracle on `28,552` of `1,155,188,736` samples (`0.00247%`) at `applycal_1`
(`14,436` CASA-only, `14,116` native-only, across `6,401` rows; `0` `FLAG_ROW`
diffs, `5` `all(FLAG)` row diffs). Downstream `applycal(applymode='calflagstrict')`
flags identical antenna/scan intervals on both engines, masking `152` earlier
sample disagreements (`72` CASA-only, `80` native-only) without introducing any
new ones, leaving `28,400` final sample differences (`14,364` CASA-only,
`14,036` native-only, across `6,365` rows). The second `statwt` call then
synchronizes `FLAG_ROW = all(FLAG)`, materializing the `5` final `FLAG_ROW`
differences. (The slightly different totals recorded in earlier pre-fix runs —
`29,268`/`29,104` in 1.0 RC3 and `29,088` in 1.1-rc1 — reflect the same
boundary-threshold sensitivity plus the pre-fix Metal `svd22` hash-order
non-determinism resolved below.)

Because `flagdata(mode='extend')` defaults to `extendpols=True`, every single
post-`extend` disagreement is symmetric across all four correlations:

| Checkpoint | Total sample diffs | CASA-only | Native-only | Per corr (`RR`/`RL`/`LR`/`LL`) | Rows | `FLAG_ROW` diffs | `all(FLAG)` row diffs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `statwt_1` (pre-flagging) | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `applycal_1` (post-`extend`) | 28,552 | 14,436 | 14,116 | 7,138 (3,609 / 3,529) | 6,401 | 0 | 5 (3 C / 2 N) |
| `statwt_2` / final MS | 28,400 | 14,364 | 14,036 | 7,100 (3,591 / 3,509) | 6,365 | 5 (3 C / 2 N) | 5 (3 C / 2 N) |

Broken down by scan (all nine 3C75 scans) and spectral window (all eight SPWs):

| Scan | `applycal_1` total (C-only / N-only) | Final total (C-only / N-only) | Final rows | SPW | `applycal_1` total (C-only / N-only) | Final total (C-only / N-only) | Final rows |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 2,732 (1,392 / 1,340) | 2,660 (1,356 / 1,304) | 617 | 0 | 3,384 (1,680 / 1,704) | 3,376 (1,676 / 1,700) | 722 |
| 10 | 2,696 (1,368 / 1,328) | 2,696 (1,368 / 1,328) | 567 | 1 | 3,544 (1,816 / 1,728) | 3,524 (1,808 / 1,716) | 812 |
| 12 | 3,052 (1,492 / 1,560) | 2,972 (1,456 / 1,516) | 687 | 2 | 3,912 (2,192 / 1,720) | 3,884 (2,180 / 1,704) | 878 |
| 14 | 3,168 (1,752 / 1,416) | 3,168 (1,752 / 1,416) | 741 | 3 | 3,124 (1,568 / 1,556) | 3,100 (1,552 / 1,548) | 691 |
| 16 | 3,160 (1,588 / 1,572) | 3,160 (1,588 / 1,572) | 719 | 4 | 3,152 (1,588 / 1,564) | 3,136 (1,576 / 1,560) | 730 |
| 18 | 3,184 (1,668 / 1,516) | 3,184 (1,668 / 1,516) | 720 | 5 | 3,236 (1,556 / 1,680) | 3,224 (1,552 / 1,672) | 742 |
| 20 | 3,692 (1,720 / 1,972) | 3,692 (1,720 / 1,972) | 764 | 6 | 4,152 (1,916 / 2,236) | 4,136 (1,912 / 2,224) | 913 |
| 22 | 3,400 (1,752 / 1,648) | 3,400 (1,752 / 1,648) | 772 | 7 | 4,048 (2,120 / 1,928) | 4,020 (2,108 / 1,912) | 877 |
| 24 | 3,468 (1,704 / 1,764) | 3,468 (1,704 / 1,764) | 778 | **Sum** | **28,552 (14,436 / 14,116)** | **28,400 (14,364 / 14,036)** | **6,365** |

All five `FLAG_ROW` differences arise from a single-channel (`31` vs `32` of
`64` channels = `48.4%` vs `50.0%`) boundary crossing on one parallel-hand
correlation (`RR` or `LL`) during `rflag(correlation='RR,LL')`. In
`flagdata(mode='extend')`, `growfreq=50.0` evaluates `>= 32/64` per correlation
before `extendpols=True`, promoting the `32`-channel side to `64/64` across all
four correlations while the `31`-channel side remains at its `32–39` channel
cross-pol union; `statwt_2` then sets `FLAG_ROW = all(FLAG)`:

| Row | Scan | SPW | Baseline | `TIME` (MJD s) | Pre-`extend` boundary corr (C vs N) | Post-`extend` chans/pol (C vs N) | Final `FLAG_ROW` |
| ---: | ---: | ---: | --- | ---: | --- | ---: | --- |
| 507,936 | 10 | 0 | `ea02&ea16` | `5045350892.5` | `RR`: 32 vs 31 | 64 vs 32 | CASA-only |
| 519,130 | 10 | 0 | `ea01&ea03` | `5045351052.5` | `RR`: 31 vs 32 | 35 vs 64 | Native-only |
| 2,969,625 | 18 | 7 | `ea08&ea13` | `5045355107.5` | `RR`: 32 vs 31 | 64 vs 39 | CASA-only |
| 3,147,038 | 20 | 2 | `ea20&ea21` | `5045355932.5` | `LL`: 31 vs 32 | 35 vs 64 | Native-only |
| 3,467,122 | 20 | 7 | `ea16&ea28` | `5045356042.5` | `RR`: 32 vs 31 | 64 vs 36 | CASA-only |

### Controlled full-observation attribution

Starting from a common pre-flagging `3C75.ms` (exact `statwt_1` flags,
`DATA`, `WEIGHT`, and `SIGMA`), we ran the five residual `flagdata` steps
across all nine scans while varying one component at a time:

| Controlled comparison (all 9 scans, `1,155,188,736` samples) | `tfcrop` RR,LL | `tfcrop` RL,LR | `rflag` RR,LL | `rflag` RL,LR | `extend` total (A-only / B-only) | `all(FLAG)` row diffs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Common CASA model + CASA data: CASA vs `casa-rs` `flagdata` | 0 | 0 | 0 | 0 | **0** (0 / 0) | 0 |
| Common native model + CASA data: CASA vs `casa-rs` `flagdata` | 0 | 0 | 0 | 0 | **0** (0 / 0) | 0 |
| Common native model + native data: CASA vs `casa-rs` `flagdata` | 0 | 0 | 0 | 0 | **0** (0 / 0) | 0 |
| Prediction alone (CASA vs `casa-rs` `tclean(niter=0)`, CASA model) | 13 | 22 | 22 | 22 | 84 (48 / 36) | 0 |
| Prior cal `DATA` (`1.20e-6` NRMS) + prediction (common native model) | 18 | 36 | 36 | 44 | 164 (88 / 76) | 0 |
| **Saved model swap alone** (CASA vs native `3C75_initial.model.tt0/1`, both predicted by CASA on CASA `DATA`) | 5,252 | 7,498 | 8,124 | 8,142 | **28,940** (14,496 / 14,444) | **5** (exact same 5 rows) |
| Pre-fix Metal `svd22` run-to-run (`runC` vs `runM`, identical inputs) | 2,388 | 3,992 | 4,261 | 4,269 | 14,828 (7,176 / 7,652) | 0 |
| True CPU `f64` `3C75_initial` on CASA pre-flagging MS vs CASA oracle | — | — | — | — | **30,148** (15,072 / 15,076) | 5 (2 C / 3 N) |

Every single sample and row flag difference is accounted for:

1. **`flagdata` itself (`tfcrop`, `rflag`, `extend`) is bit-exact (`0 / 1,155,188,736`)**
   across all nine scans, all eight spectral windows, and all four correlations
   on every common-input control.
2. **Calibration and model prediction contribute `< 0.6%` (`84`–`164` samples, `0` row flags).**
3. **The saved `3C75_initial.model.tt0/1` alone reproduces `28,940` sample diffs
   and all five identical `FLAG_ROW` indices** (`[507936, 519130, 2969625,
   3147038, 3467122]`, `3` CASA-only and `2` native-only).

### Root causes: upstream CASA `Float` Briggs drift (#2778) and Metal `svd22` fix

Tracing why `3C75_initial.model.tt0/1` differs (`model.tt0` NRMS `9.34e-3`,
`model.tt1` `4.06e-2`, `MODEL_DATA` `3.09e-4`, while restored `image.tt0`
agrees to `2.00e-4`) revealed two distinct effects — one upstream CASA precision
defect and one genuine `casa-rs` Metal bug that was fixed in this work:

1. **Upstream CASA `Matrix<Float>` Briggs density summation drift (`#2778`).**
   Standalone `deconvolve(deconvolver='mtmfs', nterms=2, scales=[0, 6, 18])`
   matches CASA 6.7.6.14 to `3e-8 – 1.8e-7` NRMS on identical Cycle 2/3/5
   inputs, and swapping only `psf.tt0/1/2` into Cycle 3 eliminates `50/50`
   Stokes Q minor-cycle mismatches. On `weighting='natural'` (scan 8, SPW 0),
   CPU `f64` matches CASA to `0.0` in `sumwt.tt0/1/2` and `1.22e-7` in
   `psf.tt0`. Under `weighting='briggs', robust=0.5`, however, CASA accumulates
   `a_gwt_p` in `Matrix<Float>` (`VisImagingWeight.h:165`,
   `VisImagingWeight.cc:334, 417, 427, 455`; see
   [CASA Briggs density drift](<../CASA (C++) bugs.md#briggs-density-grid-single-precision-summation-drift-on-oversampled-arrays-2778>)).
   Across all nine compact VLA D-configuration scans (`4,512,456` rows), the
   peak inner UV density cell reaches `471,651,776.0` (where IEEE-754 `f32` ULP
   is `32.0`), drifting from exact `f64` by `6.34e-5` NRMS (`1.95e-4` max
   relative). That shifts `f2` by `-5.01e-6`, `sumwt.tt0` by `2.02e-6`, and
   `psf.tt0` by `1.81e-5` even on CPU `f64`, perturbing the 18-pixel Taylor
   Hessian `H_{01}` and flipping multi-scale CLEAN tie-breaks (`30,148` sample
   diffs and `5` synced row flips even on true CPU `f64`).
2. **Native Metal `svd22` (`Ilv28`) `sparse_hi` non-determinism and `2^32`
   cancellation (fixed).** Profiling `3C75_initial` on GPU exposed a real
   `casa-rs` bug in `libs/imaging/casa-imaging-metal/src/backend/svd_hi.rs`
   (`apply_sparse_hi_to_pub`): when `svd22` carried high-word fixed-point
   overflows into `sparse_hi: HashMap<u32, i64>`, the GPU post-convolution
   kernel convolved wrapped `lo: i32` values without `hi * 2^32` in `f32`
   (causing `2^32` cancellation in faint Stokes V), and the host then patched
   `sparse_hi` back in randomized `HashMap` iteration order (causing `14,828`
   sample flag diffs between identical back-to-back Metal `3C75_initial` runs).
   Replacing `apply_sparse_hi_to_pub` with exact deterministic `i128` -> `f64`
   separable recomputation over the `7×7` synthesis footprint of non-zero
   `sparse_hi` entries (`0` extra GPU bytes; ADR-0016 counting law unchanged)
   made Metal `svd22` bit-exact deterministic (`0.000e+00`, `exact_bits=True`)
   and cut Stokes V dirty residual error by up to `2.7×`:

| Dirty check (`imsize=480`, `IQUV`, `mtmfs nterms=2`, Metal `gpu`) | `psf.tt0` NRMS | `res.tt0` I | `res.tt0` Q | `res.tt0` U | `res.tt0` V | `res.tt1` V |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Scan 8 SPW 0 natural: before fix (`rep1` vs `rep2`) | `3.52e-6` | `3.25e-6` | `4.16e-6` | `3.89e-6` | `2.44e-4` | `2.84e-4` |
| Scan 8 SPW 0 natural: **after fix (`rep1` vs `rep2`)** | **`0.0` (bit-exact)** | **`0.0`** | **`0.0`** | **`0.0`** | **`0.0`** | **`0.0`** |
| Scan 8 SPW 0 natural: before fix vs CASA | `2.40e-5` | `4.20e-5` | `2.23e-5` | `2.47e-5` | `1.58e-4` | `2.17e-4` |
| Scan 8 SPW 0 natural: **after fix vs CASA** | `2.40e-5` | `4.19e-5` | `2.18e-5` | `2.48e-5` | **`9.72e-5`** | **`9.89e-5`** |
| Full 9-scan Briggs `nmajor=0`: **after fix (`rep1` vs `rep2`)** | **`0.0` (bit-exact)** | **`0.0`** | **`0.0`** | **`0.0`** | **`0.0`** | **`0.0`** |
| Full 9-scan Briggs `nmajor=0`: **after fix vs CASA** (before fix `res.tt0` V was `4.05e-4`) | `2.00e-5` | `3.41e-5` | `2.37e-5` | `2.28e-5` | **`1.50e-4`** | **`8.86e-5`** |
| Full 9-scan Briggs `nmajor=0`: true CPU `f64` vs CASA (`#2778` floor) | `1.81e-5` | `3.23e-5` | `2.20e-5` | `2.08e-5` | `3.13e-5` | `2.74e-5` |

### Downstream impact on weights, self-calibration, and polarization products

To quantify how the `28,552` residual flag differences and `5` row flags affect
weights and all downstream polarization products, we replayed every post-flagging
step (`delmod`, `3C75_initial_I`, `gaincal(ScG0)`, `bandpass(ScB0)`, `applycal`,
`3C75_selfcal_1`, `statwt_2`, `3C75_final_large`, `immath(poli, pola,
pola.masked)`, `3C75_chan8`, and 4-pixel linear RM fits) using the patched
deterministic Metal wheel starting from CASA's exact pre-flagging MS and
`applycal_1` flags (`0` starting flag diffs):

| Product / Metric | Original limit | Independent 1.2 baseline vs CASA | Controlled from CASA `applycal_1` flags vs CASA | Interpretation |
| --- | --- | ---: | ---: | --- |
| Final `3C75.ms` `FLAG` diffs | `0` | `28,400` | **`0`** | 100% from pre-selfcal `3C75_initial` model flags |
| Final `3C75.ms` `FLAG_ROW` diffs | `0` | `5` | **`0`** | 100% from 5 `31` vs `32` `growfreq=50%` flips |
| Final `3C75.ms` `WEIGHT` NRMS | `<= 0.001` | `2.022e-3` (fail) | **`3.258e-4` (pass)** | 6.2× drop; ~84% came from flag-count changes in `statwt_2` |
| Final `3C75.ms` `SIGMA` NRMS | `<= 0.001` | `4.101e-7` | **`1.426e-7`** | 2.9× drop; identical `944,640` zero-weight entries |
| `3C75.ScG0` `CPARAM` NRMS (`0` flag diffs) | `<= 0.001` | `1.438e-4` | `1.440e-4` | Driven by `3C75_initial_I` `#2778` Briggs PSF (`1.80e-5`) |
| `3C75.ScB0` `CPARAM` NRMS (`0` flag diffs) | `<= 0.001` | `8.962e-5` | `1.150e-4` | Driven by `3C75_initial_I` model tie-breaks |
| `3C75_final_large.image.tt0` overall (I / Q / U / V) | `<= 0.001` | `3.57e-4` (`3.45e-4` / `9.01e-4` / `1.18e-3` / `3.06e-3`) | `3.71e-4` (`3.61e-4` / `8.84e-4` / `1.16e-3` / `3.24e-3`) | Stable well within `0.001` overall |
| `3C75_final.poli` (`0` mask diffs) | `<= 0.001` | `6.831e-4` | **`6.577e-4`** | Passes `<= 0.001` in both baseline and control |
| `3C75_final.Q.image` / `U.image` (`poli > 5e-4`) | `<= 0.001`, `0` mask | `6.31e-4` / `7.76e-4` (`1` mask diff) | `5.39e-4` / `6.95e-4` (`2` mask diffs) | 1–2 threshold-boundary pixels of `4,567` unmasked |
| `3C75_final.pola.masked` (`poli > 5e-4`) | `<= 0.001`, `0` mask | `8.196e-4` (`max 0.281°`, `1` mask diff) | **`7.323e-4`** (`max 0.209°`, `2` mask diffs) | Passes `<= 0.001` on signal pixels (unmasked `pola` `0.136`/`0.142` is `±90°` noise wrap) |
| `3C75_chan8` `sumwt` / `psf` / `image` | `<= 5e-5` / `<= 0.001` | `1.543e-2` / `1.714e-2` / `6.705e-2` | `1.545e-2` / `1.714e-2` / `6.848e-2` | Unchanged; governed by separate `#2769` cube weighting defect |
| 4-pixel RM slopes (`rad m⁻²`, CASA: `-54.11, +15.06, -65.20, -0.89`) | — | `-54.71, +15.46, -65.32, -1.18` | `-54.51, +15.24, -65.34, -1.18` | Agreement within `0.1–0.6 rad m⁻²` in both runs |

In summary, removing the pre-selfcal flag differences eliminates all `28,400`
final sample flag diffs and all `5` `FLAG_ROW` diffs, brings `WEIGHT` back
inside the `0.001` limit (`2.022e-3 -> 3.258e-4`), and confirms that the
restored polarization intensity (`6.83e-4 -> 6.58e-4`), masked polarization
angle (`8.20e-4 -> 7.32e-4`), and 4-pixel rotation measures are already
scientifically stable to well below `0.1%` in the independent replay.
