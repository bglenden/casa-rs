# VLA Sgr A source subtraction

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

[Guide revision 42447](https://casaguides.nrao.edu/index.php?oldid=42447) ·
[Source archive](https://casa.nrao.edu/Data/EVLA/SgrA/VLA-combination-SgrA-files.tar.gz) ·
[Issue 178](https://github.com/bglenden/casa-rs/issues/178)

The owner accepted the initial C and inserted B and C CLEAN differences
for R1.1, including the 6.2% inserted C residual peak difference. The
guide settings, native double precision and original numerical checks
remain unchanged.

The guide's consolidated commands use the A, B and C configuration
MeasurementSets separately. This replay uses the archived CASA 6.7.6.14
component tables and images as controls. The source archive SHA-256 is
`cba1b12fe3be37280c8c690c37864ccba607d7184e4cca665ed7ae499ef6bb66`.
The commands SHA-256 is
`f15f000616194149163e9c1c4e8db0becd72c791dcec8f3b0726a5f31a72b97d`.
Large inputs and image tables stay outside routine tests.

## Prediction before imaging

Use independent copies of each original MS. The guide calls
`imfit(imagename="SgrA-Aonly.image", box="630,620,650,660")`.
On the archived CASA image, CASA and native Python fitted
0.718865034871 and 0.718865034866 Jy respectively. The guide instead
specifies literal point fluxes for subtraction. Use its J2000
17:45:40.039, −29°00′28.05″ point at the flux below. Run
`ft(complist=..., usescratch=True)` then `uvsub`. Copy this result,
predict a 1 Jy point at the same position and run `uvsub(reverse=True)`.

CASA's table tool compared all rows in blocks of 2,048. The stored DATA
and FLAG columns matched exactly after subtraction. The other columns
below give normalized RMS relative to CASA.

| Array | Jy removed | Complex values per column | Model | Subtracted | 1 Jy model | Restored visibilities |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 0.713 | 67,584,000 | 3.52e-8 | 5.26e-8 | 5.58e-10 | 2.88e-8 |
| B | 0.691 | 63,807,872 | 3.57e-8 | 1.12e-8 | 1.71e-10 | 1.17e-8 |
| C | 1.314 | 54,533,888 | 3.64e-8 | 3.60e-9 | 5.69e-11 | 4.02e-9 |

## Imaging checks

Use `tclean(field="J1745-2900", specmode="mfs", cell="0.1arcsec",
imsize=[1280,1280], weighting="briggs", robust=0)` with 1,000 iterations
initially. After subtraction request 500 iterations for A and B, 200 for
C. After insertion use 5,000 iterations and a 5 mJy threshold. The guide
calls Figure 4 combined, but the script passes each MS separately.

| Configuration and stage | Image | Residual | Model | PSF | Sum of weights |
| --- | ---: | ---: | ---: | ---: | ---: |
| A initial | 2.46e-06 | 7.71e-06 | 1.19e-07 | 3.69e-06 | 1.67e-06 |
| A subtracted | 7.25e-06 | 7.7e-06 | 1.15e-06 | 3.69e-06 | 1.67e-06 |
| A inserted | 2.15e-06 | 9.39e-06 | 1.18e-06 | 3.69e-06 | 1.67e-06 |
| B initial | 5.13e-06 | 1.3e-05 | 4.78e-07 | 7.92e-06 | 9.45e-06 |
| B subtracted | 8.85e-06 | 1.32e-05 | 1.63e-06 | 7.92e-06 | 9.45e-06 |
| B inserted | 0.00548 | 0.0337 | 0.0931 | 7.92e-06 | 9.45e-06 |
| C initial | 0.00632 | 0.0316 | 0.425 | 2.77e-05 | 9.52e-06 |
| C subtracted | 6.05e-05 | 0.000101 | 2.43e-05 | 2.77e-05 | 9.52e-06 |
| C inserted | 0.0116 | 0.0893 | 0.941 | 2.77e-05 | 9.52e-06 |

All 54 masks matched and all nine primary beams matched exactly.
All three subtracted images now pass, including the C model that
previously failed. Initial C and the B and C insertion images still
exceed the 0.001 normalized RMS gate. The corresponding residuals and
models also fail. The B insertion check repeated on the exact CASA
MS reached 5,000 iterations, four major cycles and stop code 1.
Against CASA, image, residual and model normalized RMS were 0.00560,
0.03418 and 0.09385. The PSF and sum of weights were unchanged from the
independent native run. Prediction rounding alone cannot account for
this failure.

### First different Högbom components

Run each pair on a common MS with the settings above, CPU serial, storing
a fresh model for each iteration limit. Use the original C input and copies
of CASA's B and C insertion inputs. Before cleaning, the normalized RMS
differences in the residuals are 8.72e-5, 9.99e-6 and 9.37e-5 respectively.
In all three cases the two models have identical nonzero support at the
lower limit below. Subtracting each lower-limit model from its next
model gives a single new pixel per engine. Coordinates are zero-based
`(x, y)`. Both use the [inclusive Högbom loop](<../CASA (C++) bugs.md#casa-hogbom-niter-off-by-one-bug>).
A run that exhausts its iteration budget can commit one extra component.

| Input | Requested niter | CASA pixel | Native pixel | Model normalized RMS before → after |
| --- | --- | --- | --- | --- |
| C initial | 116 → 117 | (523, 593) | (524, 593) | 1.55e-5 → 0.0334 |
| B inserted | 399 → 400 | (780, 629) | (834, 499) | 2.03e-7 → 0.00411 |
| C inserted | 31 → 32 | (596, 638) | (597, 637) | 1.90e-5 → 0.103 |

Replay the minor cycle on saved residuals and PSFs after 38, 360 and
zero iterations respectively. Use gain 0.1 and the centred, clipped PSF
subtraction from casacore's `scimath_f/hclean.f`. At each step choose the
first maximum absolute residual in x-fastest order. On the CASA arrays
use single precision, and on native arrays use double precision. The
first different choices are steps 80, 41 and 33 of those cycles. They
reproduce all six pixels above.

For initial C the two CASA candidates tie at 0.13226688 Jy/beam. For B
they differ by 9.1e-8 Jy/beam. Substituting just the native residual
reproduces each change. For inserted C the CASA candidates are 0.23739773
and 0.23739770 Jy/beam. Substituting the PSF alone or changing arithmetic
precision alone reverses the choice. Swapping only the residual preserves
all 67 positions of the first cycle.

At `niter=401` each B run picks the other's preceding pixel. The model
difference returns to 1.51e-5 and the residual to 3.64e-5. The first
different choice therefore does not explain the full 5,000-iteration
difference on its own. The long runs remain outside the guide gate.

### Shared-array controls

Copy each checkpoint's PSF, residual, model, mask, primary beam and
sum weights to two new prefixes. Call each provider's public
`deconvolve` on one copy with Högbom, gain 0.1 and restoration off.
Use a 5 mJy threshold for inserted sources and zero for initial C.
The values below compare the two providers after the call on identical
input arrays. The two columns per product distinguish which engine
generated the starting arrays.

| Case | Checkpoint | Requested iterations | Model, CASA seed | Model, native seed | Residual, CASA seed | Residual, native seed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| C initial | 38 | 79 | 4.58e-8 | 4.17e-8 | 2.48e-7 | 2.47e-7 |
| B inserted | 360 | 4,640 | 0.09456 | 0.09386 | 0.03181 | 0.03148 |
| C inserted | 0 | 32 | 0.10292 | 0.10292 | 0.00113 | 0.00113 |

For B, independently replay all 4,641 updates from each checkpoint.
A single-precision loop that rounds the product and subtraction together
reproduces every stored CASA model pixel on both seeds. Rounding the
product separately yields a 0.02799 normalized RMS model difference
on the native seed. A double-precision loop reproduces both native
models within 3.15e-9 with identical nonzero support. On the CASA seed
the two arithmetic paths alone account for the observed 0.09456 model
difference. These controls isolate sensitivity to arithmetic inside
the minor cycle. They do not establish equivalence of the long runs.

### Holding the final model fixed

Copy only the completed model image to a fresh prefix for each engine
and repeat the same imaging request with `niter=0`. For each pair use
the original C MS or the same CASA insertion MS. Verify both models
remain pixel-identical to the supplied image. Repeat with each engine's
independent final model. Compare residual and restored arrays to CASA
for that model, then compare the two models' residual statistics on the
CASA engine alone. Residual RMS and absolute peaks are in Jy/beam.

| Case | Model source | Residual normalized RMS | Image normalized RMS | CASA residual RMS | CASA absolute peak |
| --- | --- | ---: | ---: | ---: | ---: |
| C initial | CASA | 1.093e-4 | 2.599e-5 | 0.0219201 | 0.0403122 |
| C initial | Native | 1.088e-4 | 2.586e-5 | 0.0219113 | 0.0385846 |
| B inserted | CASA | 1.386e-5 | 2.715e-6 | 0.00341831 | 0.00731052 |
| B inserted | Native | 1.386e-5 | 2.713e-6 | 0.00341767 | 0.00739314 |
| C inserted | CASA | 8.321e-5 | 8.120e-6 | 0.00861023 | 0.0196450 |
| C inserted | Native | 8.336e-5 | 8.077e-6 | 0.00860285 | 0.0208641 |

All six fixed-model comparisons pass. The independently selected
components still matter. On inserted C the native model changes the
CASA residual RMS by less than 0.1% but increases the absolute peak by
6.2%. Keep the three independent failures visible.

### Locating the inserted C peak difference

Repeat the guide with its default native backend and save the full
cycle summary. The model, residual, image, PSF and sum of weights
reproduce the original arrays exactly. CASA ends the first minor
cycle at 67 iterations and native at 68. Both finish their second
at 1,360 and stop at the 5,000 iteration limit.

Replay the final model change as a linear convolution. Subtract the
1,360-iteration model from the final model, convolve this difference
with the checkpoint PSF on a zero-padded 2560-square grid, crop from
(640, 640) to the 1280-square field and subtract from the checkpoint
residual. This recovers the logged minor peaks to 0.00001 mJy/beam.
Compare with the residual recomputed from visibilities in the last
major cycle. Values below are in mJy/beam on each engine's own input.

| Location | CASA minor | Native minor | CASA major | Native major |
| --- | ---: | ---: | ---: | ---: |
| Maximum absolute value | 13.9811 | 14.1658 | 19.6450 | 20.8654 |
| CASA final peak (1246, 1061) | 8.1527 | 7.5818 | 19.6450 | 19.7047 |
| Native final peak (698, 104) | 9.8183 | 11.8705 | 19.1934 | 20.8654 |
| Restored source peak (643, 635) | 12.5527 | 13.1431 | 9.9154 | 10.8129 |

The 6.2% comparison involves two different off-source peaks. At
(698, 104) the native residual starts the last cycle 0.547 mJy/beam
higher. The different component updates increase the gap to 2.052.
Regridding adds 9.375 for CASA and 8.995 for native, reducing the gap
there to 1.672. Both minor cycles underestimate the final residual
away from the centre. The RMS correction over the field is 5.046
and 5.048 mJy/beam respectively, versus 1.983 and 1.991 over the
central 160-square region.

On the fixed-model CASA controls, the restored source peak stays at
(643, 635) and changes from 1.11157 to 1.10857 Jy/beam (−0.27%).
The largest restored difference is +10.61 mJy/beam at (563, 633),
about 3.04% of CASA's local brightness. Forcing serial CPU execution
on either insertion MS yields a 21.6524 mJy/beam residual peak at
(692, 102), 10.2% above CASA. The default and serial native PSFs
differ by only 2.21e-6 normalized RMS. The choice of input MS cannot
explain the increased peak.

### Changing arithmetic on identical checkpoints

Copy the PSF, residual, model, mask, PB and sum of weights at iteration
1,360 into fresh prefixes. On each checkpoint run both public
`deconvolve` implementations with Högbom gain 0.1, threshold 5 mJy,
`niter=3640` and no restoration. Independently reproduce all four
resulting models pixel for pixel using 3,641 updates, fused multiply
and subtraction, and single precision for CASA or double for native.
The [inclusive loop](<../CASA (C++) bugs.md#casa-hogbom-niter-off-by-one-bug>)
explains the extra update. Feed each model back through CASA on
the same insertion MS with zero further iterations.

| Checkpoint | Arithmetic | First different update within cycle | CASA residual peak (mJy/beam) | Pixel (x, y) | Source brightness at (643, 635) (Jy/beam) |
| --- | --- | ---: | ---: | --- | ---: |
| CASA | Single | 349 | 19.6450 | (1246, 1061) | 1.11157 |
| CASA | Double | 349 | 20.0517 | (693, 102) | 1.10764 |
| Native | Single | 179 | 19.8506 | (1248, 1061) | 1.10408 |
| Native | Double | 179 | 20.7004 | (698, 103) | 1.10866 |

Changing only arithmetic moves the peak between the same two regions
on both checkpoints. It raises the peak by 2.1% on the CASA checkpoint
and 4.3% on the native checkpoint. With the native checkpoint fixed,
3,429 of the 3,641 component positions differ. The CASA single-precision
replay reproduces its original final model. Restarting from the saved
native checkpoint changes the model by 0.1113 normalized RMS relative
to uninterrupted execution and yields a peak 0.164 mJy/beam below
the original model evaluated by CASA. The saved native checkpoint
already differs slightly in peak residual from the continuing run
(44.415567 versus 44.415564 mJy/beam). These controls demonstrate
sensitivity to both arithmetic and checkpoint state. They do not
fully reproduce the uninterrupted native trajectory.

### Replaying the uninterrupted native residual

Instrument Högbom initialization in a diagnostic build and save the
double-precision PSF and residual at entry to each cycle. The traced
5,000-iteration run reproduces every original PSF, model, residual and
image pixel. Use the third pair of arrays and the model from the
separate 1,360-iteration run. Repeat the 3,641 double-precision updates
and compare with the uninterrupted final model.

| Replacement before the loop | Model normalized RMS | Pixels with different component support |
| --- | ---: | ---: |
| Neither live array | 1.42e-8 | 0 |
| Round both live arrays to single precision | 2.00e-8 | 0 |
| PSF from the separate run | 1.75e-8 | 0 |
| Residual from the separate run | 0.11131 | 375 |
| Both arrays from the separate run | 0.11131 | 375 |

The separate run's residual differs by 1.74e-6 normalized RMS at
entry. The first different choice is update 2,363. At (1176, 0) and
(1177, 0) the live replay gives −16.562724 and −16.562595 mJy/beam.
The separate replay gives −16.562619 and −16.562712 mJy/beam.
The larger magnitude changes sides. Swapping only the residual
reproduces the difference. The separate run also differs in 128,166
PSF pixels after rounding the live PSF to its output precision.
It is a fresh imaging run and cannot serve as an exact snapshot of
the continuing solver.

Evaluate the replayed models on the same CASA insertion MS. With
double-precision updates CASA measures 20.864066 mJy/beam at (698, 104),
within 0.000008 mJy/beam of its result on the original native model.
With fused single-precision updates from the same live arrays CASA
measures 19.876378 mJy/beam at (1247, 1061). Along this controlled
path the final cycle arithmetic accounts for 0.988 of the original
1.219 mJy/beam gap (81%). The earlier state accounts for the remaining
0.231 mJy/beam. This partition depends on the chosen checkpoint.
Single precision moves the restored brightness at (643, 635) from
1.10857 to 1.10365 Jy/beam, farther from CASA's 1.11157 Jy/beam.
Matching the residual peak alone would be a poor reason to reduce
precision. The independent image, model and residual failures remain.

### More frequent major cycles

On the same CASA insertion MS, repeat the serial CPU comparison
changing only `cycleniter` to 500. Keep 5,000 total iterations and the
5 mJy threshold. Both runs now report 12 major cycles and stop on the
iteration limit. The peak residuals are 12.0343 and 12.0550 mJy/beam
(0.17% apart), while the RMS values are 8.7375 and 8.7096 mJy/beam.
At (643, 635) restored brightness is 1.10168 and 1.10121 Jy/beam.
The restored, residual and model normalized RMS differences fall from
0.01622, 0.10936 and 0.94945 to 0.00772, 0.03828 and 0.88281.

This control shows that the peak discrepancy is sensitive to the
duration of the minor cycle. Different near-tie component choices
propagate through a long sequence of approximate PSF subtractions
before the next visibility update. More frequent updates bring the
peak values closer but still leave different peak locations and
fail the array tolerance. Keep the original guide settings and results.

## Figure inventory

The [12-page visual review](artifacts/sgra-guide-review.pdf) pairs
all ten guide panels with both replays and labels the three failures.
The same guide Figure 4 appears beside each separate insertion run.

Figure 1 uses the original replay's `listobs` inputs and
`plotms(xaxis="Uwave", yaxis="Vwave")` exports. Figures 2–4 show the
current native replay with common CASA and native display limits.
The right panel is the signed difference in Jy/beam.

| Original guide | CASA | casa-rs |
| --- | --- | --- |
| [1a](https://casaguides.nrao.edu/images/7/71/UvAconfig_CASA6.7.2.png) | ![CASA A coverage](sgra/A-casa.png) | ![Native A coverage](sgra/A-native.png) |
| [1b](https://casaguides.nrao.edu/images/c/ca/UvBconfig_CASA6.7.2.png) | ![CASA B coverage](sgra/B-casa.png) | ![Native B coverage](sgra/B-native.png) |
| [1c](https://casaguides.nrao.edu/images/5/5a/UvCconfig_CASA6.7.2.png) | ![CASA C coverage](sgra/C-casa.png) | ![Native C coverage](sgra/C-native.png) |

### Initial images

[Figure 2a](https://casaguides.nrao.edu/images/f/f0/SgrA_AonlyCASA6.4.png)

![A Initial images](sgra/SgrA-Aonly.png)

[Figure 2b](https://casaguides.nrao.edu/images/4/4f/SgrA_BonlyCASA6.4.png)

![B Initial images](sgra/SgrA-Bonly.png)

[Figure 2c](https://casaguides.nrao.edu/images/6/66/SgrA_ConlyCASA6.4.png)

![C Initial images](sgra/SgrA-Conly.png)

### Subtraction

[Figure 3a](https://casaguides.nrao.edu/images/c/c2/SgrA_Aconfig_noPNTCASA6.4.png)

![A Subtraction](sgra/SgrA-Aonly-noPNT.png)

[Figure 3b](https://casaguides.nrao.edu/images/2/2e/SgrA_Bconfig_noPNTCASA6.4.png)

![B Subtraction](sgra/SgrA-Bonly-noPNT.png)

[Figure 3c](https://casaguides.nrao.edu/images/7/7e/SgrA_Cconfig_noPNTCASA6.4.png)

![C Subtraction](sgra/SgrA-Conly-noPNT.png)

### Insertion

[Figure 4](https://casaguides.nrao.edu/images/5/54/GC-addPNT_CASA6.4.png)

![A Insertion](sgra/GC-addPNT-A.png)

![B Insertion](sgra/GC-addPNT-B.png)

![C Insertion](sgra/GC-addPNT-C.png)
