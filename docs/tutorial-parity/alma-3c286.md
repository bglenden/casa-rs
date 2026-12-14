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
