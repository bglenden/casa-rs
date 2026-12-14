# ALMA 3C286 Band 6 polarization imaging

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

[Guide revision 41655](https://casaguides.nrao.edu/index.php?oldid=41655) ·
[Calibrated data](https://bulk.cv.nrao.edu/almadata/public/casaguides/3C286_Band6Pol_6.6.6/3C286_Band6_CalibratedData.tgz) ·
[Issue 164](https://github.com/bglenden/casa-rs/issues/164)

Start at the guide's calibrated-data entry point. The archive contains
`3c286_Band6.pol.cal.ms` and has SHA-256
`e35244fdf15c24e810aa90c5cfaa172326ae4cee620969d19db66dcbb5aae243`.
Use the same MS for the read-only comparisons. Run CASA 6.7.6.14 and
native Python on CPU with separate new output prefixes.

## Before self-calibration

Set `cell=['0.1arcsec']`, `imsize=[250,250]`, `deconvolver='clarkstokes'`,
`stokes='IQUV'`, `weighting='briggs'`, `robust=0.5`, `pbcor=True`,
`cycleniter=10` and `interactive=False`. First run `niter=0`. Read each
plane with CASA's image tool, comparing the full arrays in double precision.

| Dirty product | Maximum normalized RMS across Stokes |
| --- | ---: |
| Restored and residual | 4.02e-5 |
| PB-corrected | 5.15e-5 |
| PSF | 4.01e-5 |
| Primary beam | 0 |
| Sum of weights | 3.53e-6 |

All 24 plane shapes and masks match. The largest absolute difference
among the reference pixels, reference values and increments is 1.06e-22.
The CASA I peak is 0.37450147 Jy/beam at zero-based pixel (125, 125).
Q peaks one pixel north. The first negative I pixels along the central
row occur at offsets +4 and −5 cells from the peak.

## First CLEAN control

The guide requests 500 iterations and stops interactively around 90.
Use the dirty controls above with `niter=90` and the same
`mask='circle[[125pix,125pix],3pix]'` in all four planes. This
approximates the instruction to exclude the negative ring. The guide
does not supply the per-cycle hand edits. Both providers complete five
major cycles. CASA reports 101 iterations and native reports 99.

| Product | I normalized RMS | Q | U | V |
| --- | ---: | ---: | ---: | ---: |
| Restored | 0.02047 | 0.04188 | 0.02078 | 3.32e-5 |
| PB-corrected | 0.03151 | 0.06496 | 0.03234 | 3.35e-5 |
| Residual | 0.86981 | 0.50570 | 0.72210 | 3.32e-5 |
| Model | 0.50285 | 0.21635 | 0.44099 | both zero |

All 32 plane shapes and validity masks agree. The CLEAN masks and PB
are identical. PSF and weight errors remain below 4.01e-5. Each
provider's `imstat` counts 2,601 pixels in Stokes I box `45,45,95,95`.
CASA measures 144.934 µJy/beam RMS there and 0.373871 Jy/beam peak
over the full plane. Native measures 122.416 µJy/beam and 0.374208
Jy/beam. Even the current CASA replay differs from the interactive
guide (1,051.827 µJy/beam and 0.297570 Jy/beam). The same-request
comparison fails before self-calibration.

### Isolating the first difference

For each provider and count, copy the same CASA dirty `.residual`,
`.psf`, `.pb` and `.sumwt` directories to a fresh prefix. Run
`deconvolve` with that prefix, `deconvolver='clarkstokes'`, the circle
above, `restoration=False` and `niter` set to 1, 2, 3, 4, 5 or 10.
At one iteration all four model planes agree within 8.86e-8 normalized
RMS. The [residual shift](../CASA%20%28C%2B%2B%29%20bugs.md#clark-residual-position-on-3c286-164)
changes the second component amplitude in every plane. At iteration four
CASA moves one pixel north in I. Native stays at the center until iteration
eight, as does independent direct subtraction. At ten iterations the I
model difference reaches 0.88009 normalized RMS on identical inputs.
This experiment isolates a cause of divergence. It does not bound all
differences in the multi-cycle run.

As a control, repeat the full imaging request with `imsize=[248,248]`
and center the circle at (124, 124). Both providers now report 99
iterations in five major cycles. All 32 plane masks match and the
largest normalized RMS is 3.99e-5 (PSF). The maxima over IQUV are
3.27e-5 restored, 3.32e-5 PB-corrected, 3.55e-5 residual and 5.61e-7
model. The Stokes I peaks match at 0.37420371 Jy/beam. The two-pixel
change tests convolution centering only. The guide specifies 250 pixels.

On 2026-12-14 the owner approved continuing self-calibration on the
248-square grid for both providers. Use the same 0.1 arcsec cells and
the same sky center. Keep the original 250-square comparison above as
the regression for the CASA Clark CLEAN defect.

## First phase solution

Use separate fresh MS copies. Restart each provider on its own 248-pixel
CLEAN prefix with the same cell, polarization, weighting and deconvolver.
Set `niter=0`, `calcpsf=False`, `calcres=False`, `restoration=False` and
`savemodel='modelcolumn'`. Run the guide's phase-only solve on each copy.

```python
gaincal(vis=vis, caltable="3c286_IQUV.G1p", solint="300s",
        refantmode="strict", refant="DV23", minblperant=4,
        calmode="p", minsnr=4)
```

The two 2,604-row tables have identical antenna, field, spectral window
and flag arrays. Times differ by at most 6.68 µs. On 4,494 jointly
unflagged samples the complex gain normalized RMS is 9.11e-7 and
the SNR normalized RMS is 1.14e-6. This checks the solution before
application and reimaging.

Export gain phase against time with `coloraxis='spw'` and
`expformat='txt'`. Retain antenna IDs in a single export instead of
paging six antennas at a time. All 4,494 abscissae and point metadata
match in order. Phase normalized RMS is 3.17e-6.

## Applying the phase solutions

Apply the first table with `applycal` and reimage with the approved
248-square settings, `niter=1000`, `cycleniter=10`,
`savemodel='modelcolumn'` and the first mask from each provider.
Both report 37 major cycles and 1,009 iterations. All 32 validity
masks match, as do the CLEAN mask and PB arrays. The largest normalized
RMS over IQUV is 4.41e-5 restored, 6.87e-5 PB-corrected, 5.88e-4
residual, 1.70e-4 model, 4.21e-5 PSF and 3.48e-6 sum of weights.
Both Stokes I images peak at 0.35384148 Jy/beam. The same off-source
box gives 245.84992 µJy/beam in CASA and 245.85009 in casa-rs.

Repeat the phase-only solve with `solint='30s'` and a new G2p table.
The 18,600 rows agree on antennas, fields, spectral windows and flags.
The maximum time offset is 7.63 µs. Across 32,100 unflagged samples
the normalized RMS is 1.74e-6 for gains and 2.50e-6 for SNR.

Use G2p alone for the second application. Replay two interactive
cycles with `nmajor=2` and the previous imaging settings. Both runs
report three major cycles including the initial residual and 40
iterations. All 32 validity masks match. The largest normalized RMS
is 6.88e-5 restored, 7.81e-5 PB-corrected, 8.79e-5 residual,
1.08e-5 model, 4.21e-5 PSF and 3.48e-6 sum of weights. The CLEAN
mask and primary beam match exactly.

Use the [CASA prediction recovery](../CASA%20%28C%2B%2B%29%20bugs.md#noninteractive-tclean-stops-at-nmajor-without-saving-the-model-164)
before solving for amplitude and phase. With G2p as the prior and
`calmode='ap'`, retain the 30 s interval, strict DV23 reference,
four baselines per antenna and minimum SNR 4. The Gap tables agree on
all 18,600 rows' antenna, field and SPW IDs and all flags. Times
differ by at most 8.59 µs. Across 32,100 unflagged samples the gain
and SNR normalized RMS differences are 3.31e-6 and 3.76e-6.

## Visibility amplitude control

For Figure 1, plot observed amplitude against UV distance in wavelengths
with `correlation='XX, YY'`, `avgchannel='1000'`, `avgtime='1e8'` and
`coloraxis='baseline'`. Match by channel, scan, field, antenna pair,
SPW, correlation and observation. All 49,608 keys are unique and
identical. UV distance, time and frequency agree exactly at export
precision. Amplitude normalized RMS is 2.76e-7 or less with maximum
absolute error 1e-6 Jy.

## Final self-calibration and the Stokes Q residual

Apply G2p and Gap in that order to each provider's MS. Keep the
248-square grid, central circle and previous CLEAN settings. For the
guide's additional interactive box use zero-based x = 141–153 and
y = 107–119 inclusive in all planes. This encloses the secondary
peak near (147, 113) after subtracting the central model. Each mask
contains 198 pixels per plane. Set `savemodel='none'`. Both runs
report 1,002 iterations and 28 major cycles including the initial
residual. All 32 validity masks agree.

| Stokes | Model | Residual | Restored | PB-corrected |
| --- | ---: | ---: | ---: | ---: |
| I | 3.49e-7 | 6.12e-5 | 5.07e-7 | 7.48e-7 |
| Q | 8.39e-4 | **0.001768** | 3.44e-4 | 4.81e-4 |
| U | 3.71e-7 | 1.23e-5 | 5.54e-7 | 8.06e-7 |
| V | 3.12e-6 | 9.08e-6 | 8.46e-6 | 8.64e-6 |

These are normalized RMS differences. The maximum PSF and sum of
weights differences are 4.06e-6 and 1.10e-6. Both PB and CLEAN mask
agree exactly. Q exceeds the 0.001 limit. Its CASA residual RMS is
24.318 µJy/beam and the RMS difference is 0.0430 µJy/beam. U has a
comparable 31.116 µJy/beam residual but only 0.000382 µJy/beam RMS
difference. Normalization alone cannot explain the disparity.

### Replaying component selection

Count cycles from the first minor cycle. For a checkpoint after cycle
8, 12, 14 or 26, repeat the run with that `nmajor` cap. In CASA the same
arrays can be saved after each `runMajorCycle` by indexing the output
with `majorCnt`. Use fresh copies of the PSF, PB, sum of weights and
residual, keep only Q in the residual and start from a zero model.
Run both public `deconvolve` tasks with the same mask, `clarkstokes`,
gain 0.1, restoration disabled and the cycle threshold below. Subtract
the model for one fewer iteration to identify the chosen component.

| Cycle | Iterations compared | Threshold (µJy) | CASA checkpoint, both solvers | Native checkpoint, both solvers |
| --- | --- | ---: | --- | --- |
| 9 | 9 → 10 | 27.0522 | (121, 124), +4.66828 µJy | (126, 123), +4.66795 µJy |
| 13 | 3 → 4 | 18.3924 | (123, 126), +2.64861 µJy | (124, 121), −2.64931 µJy |
| 15 | 9 → 10 | 17.0591 | (123, 126), +2.19722 µJy | (124, 121), −2.20395 µJy |
| 27 | 9 → 10 | 9.53952 | (123, 125), +1.52665 µJy | (141, 107), −1.49349 µJy |

A separate replay on the masked pixels uses the centered 25 × 25
PSF patch, recomputing with the full PSF after steps 1 and 4 as in
the CASA log. At step 10 of cycle 9, the two absolute peaks at
(121, 124) and (126, 123) are 46.68284 and 46.67895 µJy/beam on the
CASA input. On the native input they are 46.67865 and 46.67954.
Swapping just the PSFs preserves both decisions. This is the first
split in the reconstructed sequence, at Q component 61. The first
51 choices were reconstructed from the cycle 8 residual plus the PSF
convolved with the cycle 8 model. Both reconstructed models agree
with their saved checkpoints within 0.00066 µJy per pixel.

For all eight checkpoint inputs the two public solvers' ten-step model
increments differ by less than 1e-6 µJy per pixel. The cycle 13
decisions reverse order at the next step. At cycle 15 the first nine
steps agree on position, then step 10 chooses different signs.
Before cycle 27 the largest Q model difference is 0.122 µJy.
In the last ten steps, eight selected locations coincide. CASA
updates (151, 107) and (153, 109) in the extra box while native
updates (123, 122) and (126, 122) in the central circle. Adding
each replayed increment to its checkpoint reproduces its original
final Q model to within 1e-6 µJy per pixel.

The independent final Q models occupy the same 36 pixels. The four
largest changes in native minus CASA are −1.495, +1.529, −1.511 and
+1.493 µJy at (123, 122), (126, 122), (151, 107) and (153, 109).
The integrated Q model changes by only +0.063 µJy.

As a sensitivity test, start at the native cycle 8 checkpoint and
replay the remaining 190 Q components. Between cycles update the
residual by subtracting the full PSF response to the new components.
This approximation predicts the final native model within 0.000028 µJy
per pixel. Forcing the CASA choice at cycle 9 step 10 alone leaves a
1.52 µJy maximum difference from the CASA model. Forcing the choices
at both cycle 9 step 10 and cycle 13 step 4 reduces that maximum to
0.119 µJy. The same reduction occurs when forcing only cycle 15 step 10.
These are diagnostic substitutions. Neither production solver forces
a component choice.

For an independent measurement, copy CASA's final model to a new
prefix and run native imaging with `niter=0` on the native calibrated
MS. The Q residual error falls to 0.000128 normalized RMS, or
0.00311 µJy/beam. The change induced by swapping the model correlates
at 0.9974 with the original Q residual difference. U is already within
tolerance on either model. Its largest independent model change is
0.0149 µJy, about a hundredth of Q's. Each polarization selects its
own peaks in `clarkstokes`.

### Separating calibration from imaging

Compare the 4,374,720 rows of the two MS copies after applying G2p
and Gap. DATA, UVW, FLAG and FLAG_ROW match exactly. Row WEIGHT
differs by 6.30e-7 normalized RMS and jointly unflagged CORRECTED_DATA
by 3.73e-6. Run the complete final native CPU imaging request again
on the CASA-calibrated MS, with a fresh image prefix and the identical
mask. The result takes the same 1,002 iterations and 28 major cycles.

| Input to native imaging | Q model | Q residual | Q restored | Q PB-corrected |
| --- | ---: | ---: | ---: | ---: |
| Independently calibrated | 0.000839 | 0.001768 | 0.000344 | 0.000481 |
| CASA-calibrated | 2.01e-6 | 8.80e-6 | 2.56e-6 | 3.26e-6 |

All errors use the original CASA images as reference. The common-input
comparison passes for all four products on every polarization. It
isolates the effect of feeding the imager slightly different calibrated
data. The independent Q residual remains outside the original limit.

Repeat the native eight-cycle checkpoint on two fresh clones of the
native MS. Copy only the indicated column from the CASA MS. Apply
the nine- versus ten-step test above to the resulting Q residuals.

| CASA columns substituted | Cycle 9 step 10 | Component (µJy) |
| --- | --- | ---: |
| None | (126, 123) | 4.66795 |
| WEIGHT alone | (126, 123) | 4.66796 |
| CORRECTED_DATA alone | (121, 124) | 4.66831 |
| Full CASA MS | (121, 124) | 4.66830 |

The first observed reversal follows the corrected visibilities.
This test does not identify which earlier calibration operation
introduced the perturbation or establish a defect in either solver.

### Accepted scope and derived products

On 2026-12-14 the owner accepted just the final independent Q
residual difference above for this replay. Continue reporting its
measured value and require the shared-input comparison to pass the
original 0.001 normalized RMS limit. No other tolerance changes.

The [20-page review](artifacts/3c286-guide-review.pdf) pairs the
guide with CASA 6.7.6.14 and native CPU. The current oracle supersedes
the ticket's older 6.7.5-9 reference. Figures 1–4 occupy pages 1–10.
Figure 2 is an interactive screenshot, represented by the reconstructed
mask. Pages 11–14 show Figures 5–7 and the extra amplitude-solve phase
plot for the first six antennas. All antennas enter the numerical
checks. For G2p phase and Gap phase and amplitude, each export has
32,100 points. Normalized RMS differences are 4.86e-6, 3.56e-5 and
4.10e-6. Only the time columns differ among the point keys, by one
printed millisecond on 54 G2p points. The underlying time difference
is at most 7.63 µs.

Pages 15–17 cover Figures 8–10. Page 18 separates the guide's CARTA
vector overlay into its scalar maps and shows the fractional image.
Pages 19–20 compare the guide's displayed measurements to the replays.
Guide values, especially Q, differ from both replays. The guide's
interactive masks and original stopping choices are unavailable. Its
historical IRAM and CARMA measurements are external references.

Extract each Stokes plane with `immath(expr='IM0', stokes=...)`. From
Q and U use `mode='poli'` with zero sigma and `mode='pola'` with
`polithresh='0.2mJy/beam'`. On I, Q and U use
`sqrt((IM1^2+IM2^2)/IM0[IM0>5e-3]^2)` and clear the unit with
`imhead`. Compare all valid pixels. The four Stokes planes match the
restored errors above. Polarized intensity, angle and fraction have
61,504, 199 and 149 valid pixels respectively with identical masks
and normalized RMS differences of 1.70e-5, 6.23e-5 and 2.71e-6.

Run `imstat` in the original off-source box and over each whole plane.
Use `imfit` on the polarized intensity image and on each Stokes image
in box `110,110,145,145`. The fitted Q and U fluxes give 16.05643%
linear polarization in both replays and position angles of 42.96684°
and 42.96691°. One repeat of extraction, derived images, statistics
and fits on fresh output prefixes took 0.739 s in CASA and 0.159 s
in casa-rs. These timings exclude self-calibration and imaging.
