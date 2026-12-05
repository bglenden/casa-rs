# VLA self-calibration

Truth class: current descriptive
Last reality check: 2026-12-05
Verification: just docs-check

The replay used revision 42559 of the VLA Self-calibration Tutorial and the
published `VLASelf-calibrationTutorial.tar` package, including `prelim.mask`
and `selfcal.mask`. CASA 6.7.6.14 and native Python `e83622248` worked on
separate copies of the same inputs.
[Guide revision](https://casaguides.nrao.edu/index.php?oldid=42559) ·
[Archive](https://casa.nrao.edu/Data/EVLA/17B-197/VLASelf-calibrationTutorial.tar) ·
[Issue #176](https://github.com/bglenden/casa-rs/issues/176)

| Input | SHA-256 |
| --- | --- |
| `VLASelf-calibrationTutorial.tar` | `ab79834bb24c39874b445e2ebef2fe6761d35cff697cae3e3b2d901c119e36bb` |
| Published Python commands | `be8b5cb1817e2e09c33e7276be88d9e93af99ce6694b88e293c4f4b2f4eafe21` |

## Visibilities and gain solutions

The first `split` selects corrected data for field 1 and RR/LL. Its output
has 3,150,576 rows on both engines. Every checked time, antenna, field,
data-description, scan, UVW, weight and sigma value matched exactly. The
403,273,728 complex `DATA` values, 403,273,728 channel flags and all row
flags matched exactly.

The subsequent `gaincal`, `applycal` and standard-gridder `tclean` calls
replayed the phase calibration intervals, three second-round options and
final amplitude calibration. For options 2 and 3 the archived script uses
a preliminary model from `DATA` with the packaged `prelim.mask`. The
pinned wiki instead builds that model interactively from `CORRECTED_DATA`.
All 12 gain tables matched in row counts,
with 917,514 rows and 1,143,018 identical solution flag values in total.
Rows were aligned by field, spectral window, antennas, scan, observation
and time order. The largest time displacement was 11 ULP, or 10.49 μs.
Over unflagged solutions the worst normalized RMS difference was
`2.02e-6` for complex gains and `2.62e-6` for signal-to-noise ratios.

The original guide and replay plots show the 3-second solution histogram
and the distributions of the 6-, 12-, 24- and 48-second intervals. Each
replay panel uses the solution table emitted by its own engine.
[Guide Figures 10 and 12](https://casaguides.nrao.edu/index.php?oldid=42559)

![Figure 10 from the original guide beside the CASA and native 3-second signal-to-noise histograms](artifacts/vla-selfcal-snr-3s.png)

![Figure 12 from the original guide beside the CASA and native solution signal-to-noise distributions](artifacts/vla-selfcal-snr-distribution.png)

## Standard-gridder image products

The comparison uses an independent CASA reader on both engines' image
tables. It checks shape, coordinate metadata, restoring beam, pixel mask
and numeric values for both restored Taylor terms, the first Taylor term
of the residual, PSF, sum of weights and model, and the spectral index.
A pass requires exact masks and normalized RMS at most `1e-3` on common
valid pixels, with agreement in the metadata checks.

| Imaging step | Products that pass | Largest normalized RMS difference |
| --- | ---: | ---: |
| Preliminary clean | 7/7 | `9.91e-6` |
| First phase calibration | 7/7 | `1.25e-5` |
| Preliminary clean for second-round option 1 | 7/7 | `1.25e-5` |
| Second-round option 1 | 7/7 | `1.14e-5` |
| Preliminary clean for second-round option 2 | 7/7 | `1.25e-5` |
| Second-round option 2 | 3/7 | `5.08e-3` |
| Second-round option 3 | 7/7 | `1.08e-5` |
| Final amplitude calibration | 7/7 | `8.73e-6` |

Second-round option 2 passed the restored Taylor 0 image, PSF and
sum-of-weights checks. Its restored Taylor 1 image, Taylor 0 residual
and Taylor 0 model reached `1.34e-3`, `1.92e-3` and `1.99e-3`,
respectively. Its spectral index reached `5.08e-3` and one pixel mask
disagreed. Coordinate metadata matched for all 56 products. Both engines
recorded matching beam parameters for 32 products and omitted the beam for
the other 24. The option 2 image differences remain open.

A second option 2 comparison ran the first-round and option 2 `applycal`
calls in sequence on a fresh copy of `obj.ms`, using gain tables generated
by the CASA replay. Both engines then read that single
`CORRECTED_DATA` column and the archived `selfcal.mask`, with the same
900-square two-term MT-MFS request. All seven products passed at
`niter=0`, `1`, `20`, `100`, `250` and `350`, with exact masks and a largest
normalized RMS difference of `1.33e-5`. The same four products failed
at the `500` and `1000` iteration requests. At `niter=500`, the restored
Taylor 1 image, Taylor 0 residual, Taylor 0 model and spectral index
reached `3.07e-3`, `4.39e-3`, `1.98e-3` and `8.82e-3` respectively.
The spectral-index masks differed at one pixel in each of those two runs.

The full summaries at 350 and 500 iterations ended on the iteration
limit and recorded four major cycles in both engines. The major-cycle
boundaries were `0, 35, 178, 350` and `0, 35, 178, 500`, respectively.
Both engines used 231 mask pixels in each minor cycle. They entered the
third minor cycle with peak residuals within `1.1e-10` Jy/beam, and the
350-iteration images still agreed. At 500 iterations the third cycle's
model flux was `0.02042944` Jy in CASA and `0.02044112` Jy in casa-rs.
The 350- and 500-iteration products come from independent runs. The first
differing component or operation remains unverified.

## Remaining guide coverage

CASA completed the guide's 9,600-square widefield diagnostic with 18
W-projection planes. The corresponding native run reached product
admission, which needed 24.41 GB with 19.49 GB available under its policy
on the 24 GiB Mac mini. That diagnostic, figures beyond the panels above
and the stateful PlotMS overlay remain open. The averaged model-amplitude
projection has a separate paired PlotMS change with byte-identical CASA
and native TXT exports on two selections of the replayed `obj.ms`.
[PlotMS overlay context](https://github.com/bglenden/casa-rs/issues/1032) ·
[Averaged model projection](https://github.com/bglenden/casa-rs/pull/2626)
