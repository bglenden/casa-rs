# VLA self-calibration

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

The original replay used revision 42559 of the VLA Self-calibration Tutorial
and the published `VLASelf-calibrationTutorial.tar` package, including
`prelim.mask` and `selfcal.mask`. CASA 6.7.6.14 and native Python
`e83622248` worked on separate copies of the same inputs.
[Guide revision](https://casaguides.nrao.edu/index.php?oldid=42559) ·
[Archive](https://casa.nrao.edu/Data/EVLA/17B-197/VLASelf-calibrationTutorial.tar) ·
[Issue #176](https://github.com/bglenden/casa-rs/issues/176)

| Input | SHA-256 |
| --- | --- |
| `VLASelf-calibrationTutorial.tar` | `ab79834bb24c39874b445e2ebef2fe6761d35cff697cae3e3b2d901c119e36bb` |
| Published Python commands | `be8b5cb1817e2e09c33e7276be88d9e93af99ce6694b88e293c4f4b2f4eafe21` |

## Visibilities and gain solutions

The archived `listobs` reports match the guide's 5,290,272 records and ten
scans, including the observed time ranges, field IDs, row counts, spectral
windows, integration intervals and scan intents. Both place the target
MOO_1506+5136 in scans 3, 5 and 7, with 1,050,192 records per scan.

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

Both replays give the same fraction at or below SNR 6 for each shown
solution interval.

| Interval (s) | CASA median SNR | Native median SNR | At or below SNR 6 |
| --- | ---: | ---: | ---: |
| 3 | 5.69115 | 5.69115 | 60.069% |
| 6 | 7.91518 | 7.91518 | 11.280% |
| 12 | 11.05279 | 11.05281 | 1.859% |
| 24 | 15.15688 | 15.15691 | 1.137% |
| 48 | 20.15440 | 20.15440 | 0.514% |

The visual review places the guide figures beside the CASA and native
panels. Figure 1 uses each engine's `plotms` export of 3C286 on baseline
ea04–ea05 with RR and LL and channel averaging across each spectral
window. All 1,778 samples align, with a maximum phase difference of
0.0001°. Figures 6 through 9 and 11 use the saved calibration tables and
preserve the original antenna pages, spectral windows 9 through 15 for
ea15, and the 3- through 96-second solution intervals. For Figure 11, the
guide commands select ea01, scan 7 and spectral window 3. Both replays
contain 174 unflagged 3-second samples and six 96-second samples. Across
the gain-phase panels, the largest paired phase displacement is 0.00728°
and the largest time displacement is 10.49 μs. [Visual review (PDF)](artifacts/vla-selfcal-guide-review.pdf)

Figure 5 uses `ft` to predict each saved preliminary two-term model into
separate copies of the original split. The native export uses `f7b7c98799`
with the averaged model projection change. Both engines export `UVwave`
and model amplitude with the guide's 64-channel and 300-second averages
for each baseline, scan and spectral window across the full selection.
All 67,080 plotted coordinates align. Model amplitude agrees at `1.14e-6`
normalized RMS, with a maximum absolute difference of `1.0e-7` Jy.
[Averaged model projection](https://github.com/bglenden/casa-rs/pull/2626)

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

Figures 4 and 13 in the visual review use the archived Stokes I Taylor 0
images and a shared linear brightness scale. Each image comparison
includes a native-minus-CASA panel in nJy/beam. The source-free region in
Figure 4B uses a 414 by 160 pixel box reconstructed from the guide
screenshot. The CASA and native peaks agree at 6.7071 mJy/beam before
and 9.0509 mJy/beam after the first phase calibration. Their RMS values
in the same region agree at 17.916 and 8.413 μJy/beam respectively.

Second-round option 2 passed the restored Taylor 0 image, PSF and
sum-of-weights checks. Its restored Taylor 1 image, Taylor 0 residual
and Taylor 0 model reached `1.34e-3`, `1.92e-3` and `1.99e-3`,
respectively. Its spectral index reached `5.08e-3` and one pixel mask
disagreed. Coordinate metadata matched for all 56 products. Both engines
recorded matching beam parameters for 32 products and omitted the beam for
the other 24. The owner accepted the four recorded option 2 differences for R1.1 (#176).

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
At 500 iterations, the largest absolute spectral-index difference on the
common valid pixels was 0.322.

The full summaries at 350 and 500 iterations ended on the iteration
limit and recorded four major cycles in both engines. The major-cycle
boundaries were `0, 35, 178, 350` and `0, 35, 178, 500`, respectively.
Both engines used 231 mask pixels in each minor cycle. They entered the
third minor cycle with peak residuals within `1.1e-10` Jy/beam, and the
350-iteration images still agreed. At 500 iterations the third cycle's
model flux was `0.02042944` Jy in CASA and `0.02044112` Jy in casa-rs.

### Identical-input test of the third minor cycle

A new replay stopped at iteration 178 in each engine and saved the
three Taylor PSFs, two Taylor residuals and 231-pixel clean mask. Each
checkpoint had major-cycle boundaries `0, 35, 178`. Both minor solvers
ran the remaining 322 iterations on each set of shared arrays. The model
update agreed within `1.10e-6` normalized RMS on the CASA checkpoint and
within `1.02e-6` on the native checkpoint. The comparison used the same
loop gain and cycle threshold in both solvers.

The native component trace selected the same positions for the first
240 iterations on the two checkpoints. At minor iteration 241, CASA's
residual arrays led the native solver to pixel `(802, 521)`, while the
native residual arrays led it to `(801, 522)`, using zero-based pixel
coordinates. The selection scores differ by about four parts per million
at that step. Changing just the residual arrays reproduced the changed
choice and all 70 changed positions. Changing just the PSFs preserved
all 322 positions. At entry, the residual pairs differ by at most
`7.48e-6` normalized RMS, with a largest absolute Taylor 0 difference of
`2.25e-9` Jy/beam.

The standalone CASA minor solver refreshes the whole image-plane residual
by convolving the model update with all three PSF terms. The native minor
solver returns its local patch residual to the major-cycle driver.
Applying the whole-plane convolution to the native components from the
CASA checkpoint reproduced both CASA residual terms within `3.61e-7`
normalized RMS. The guide's `tclean` outputs follow the visibility-domain
major-cycle refresh. [CASA 6.7.6.14 implementation](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/code/synthesis/MeasurementEquations/MultiTermMatrixCleaner.cc?at=refs%2Ftags%2F6.7.6.14)

Both engines then regenerated the iteration-178 residual from the same
two saved CASA model terms and the same corrected visibilities. The
new residuals differ by at most `7.40e-6` normalized RMS. Passing each
residual through the native minor solver with the same CASA PSFs and
saved mask produced the same 322 positions in both traces.

The native public `tclean` also resumed directly from the CASA checkpoint
with its saved model and mask, `calcpsf=False`, `calcres=False` and 322
more iterations. All seven restored and diagnostic products agreed with
CASA's archived 500-iteration result, with exact masks and a largest
normalized RMS difference of `1.22e-5`. The four differences from the
two independent 500-iteration replays remain visible above. In the
independent option 2 control on the same `CORRECTED_DATA`, the
spectral-index mask disagreement is at zero-based pixel `(795, 505)`.
The restored Taylor 0 intensity there is 30.3603 μJy/beam in CASA and
30.2304 μJy/beam in casa-rs. These values fall on opposite sides of the
respective 30.3462 and 30.3466 μJy/beam cutoffs. Applying each measured
cutoff to its own image reproduces both saved masks exactly.
The largest common-valid difference, 0.322, is at `(798, 531)`.
For the 148 common-valid pixels with CASA Taylor 0 intensity at least
1 mJy/beam, the largest absolute spectral-index difference is 0.00695.
[Independent and shared-checkpoint images](artifacts/vla-imaging-follow-up.pdf)

The exception is limited to the documented independent option 2 CLEAN
runs and the single spectral-index mask pixel. The guide result remains
52 of 56 products within the original limits. Keep the seven-product
shared-checkpoint check and all other guide tolerances unchanged.

## 9,600-square widefield diagnostic

CASA completed the guide's `niter=0` widefield run with 18 W-projection
planes. The original native product plan requested 24,396,013,150 bytes,
with 19,029,457,843 bytes available to the job on the 24 GiB Mac mini.
Real FFTs lowered the product estimate to 22,184,777,402 bytes, still
above that replay's 19,804,777,451-byte allowance. [#796](https://github.com/bglenden/casa-rs/issues/796)

After publication began accounting for the selected normal-state field
in each active window, native `tclean` completed the original command with
restoration enabled. It took 102.05 seconds on the Mac mini and macOS
reported an 11,313,799,760-byte peak physical footprint. All six products
passed the comparison against the archived CASA output with identical
masks. The restored image and residual differed by `2.04e-7` normalized
RMS and the PSF by `1.12e-7`. The model, primary beam and sum of weights
matched exactly. The restored image's coordinates, Jy/beam units and
fitted beam also passed the checks.

Using the same MeasurementSet, DATA column, 9,600-square grid,
0.2 arcsecond cells, `pblimit=-0.1` and 18 W-projection planes, the
earlier native diagnostic used `restoration=False`. Its mask comparisons cover
each full product. Numerical checks use common valid pixels, including
all 92,160,000 dirty image, PSF and residual pixels and the 12,024,717
valid primary-beam pixels. The CASA restored dirty image and its residual
have identical pixels and masks. The `Jy/beam` label and
restoring beam belong to the restored image. The native residual is
unitless and the diagnostic run does not produce a restored image.

| Native product | CASA reference | Normalized RMS | Mask disagreements |
| --- | --- | ---: | ---: |
| PSF | PSF | `1.12e-7` | 0 |
| Residual | Residual | `2.04e-7` | 0 |
| Residual | Restored dirty image | `2.04e-7` | 0 |
| Primary beam | Primary beam | 0 | 0 |
| Sum of weights | Sum of weights | 0 | 0 |

The maximum residual difference is `1.40e-9` in the stored pixel values.
Both PSF beams have the same 1.447557 by 1.245104 arcsecond axes.
Their position angles differ by `3.34e-6` degrees.
The guide review includes both original widefield screenshots beside the
paired replay panels and their differences. Figure 2A marks the four
outlying sources and displays 8 × 8 pixel averages. Figure 2B uses the
original pixel sampling and a sky extent estimated from the screenshot
ticks. [Guide visual review (PDF)](artifacts/vla-selfcal-guide-review.pdf)

## Guide coverage

| Guide coverage | Status |
| --- | --- |
| Figures 1 and 4–13 | Paired visual evidence and numeric comparisons. Figure 11 uses a static overlay rendered from the two saved gain tables. The accepted PlotMS scope covers static figures. |
| Figures 2A and 2B | Original screenshots and paired dirty-residual panels in the visual review. The subsequent full-size native restored image also passed the CASA comparison. |
| Figures 3A–3D | Interactive mask and residual screenshots. The archive contains the resulting mask used by the headless clean. |

[PlotMS overlay context](https://github.com/bglenden/casa-rs/issues/1032)
