# 3C75 polarization calibration

Truth class: current descriptive
Last reality check: 2026-12-05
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

## Guide scope still open

The originating Stokes I pipeline is represented by the calibrated archive.
The second native calibration pass ran the numerical calls with the plotting
steps omitted. A separate native pass rendered the first four inspection
plots. The other guide plots, target self-calibration and its subsequent
reweighting, and interactive full-Stokes MT-MFS imaging remain open.
The interactive steps require inspection and selection of masks and a
stopping point.
[Guide revision 42490](https://casaguides.nrao.edu/index.php?oldid=42490)
