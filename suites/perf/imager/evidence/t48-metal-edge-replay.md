# T48 heterogeneous mosaic on Metal

Truth class: historical evidence
Last reality check: 2026-12-05
Verification: CASA 6.7.6.14 and native CPU/Metal on one regenerated fixture

The [T48 fixture request](../fixtures/t48-mixed-alma-aca-request.json)
regenerated 31,500 MAIN rows with five 12 m and five 7 m dishes,
seven pointings, four linear correlations and 16 channels, for
2,016,000 correlation-channel values. Generation used
`synthetic-ms --json-run` at `f7b7c9879` with a scratch output path
and overwrite disabled. The simulator warned that its component
prediction uses the named telescope's beam for mixed dishes. The
three imaging tasks each read this same fixture.

The [T48 imaging workload](../workloads/t48-heterogeneous-mosaic-mfs.json)
uses a 512-square, one-arcsecond, natural-weighted MFS dirty mosaic in
Stokes I. The paired task runs used fields 0–6, field 0 for the phase
centre, all 16 channels, `usepointing=True`, `pblimit=0.2`, and
primary-beam correction. Both native runs used the same optimized
Python extension at `f7b7c9879` with an EVLA X-band beam patch outside
this ALMA/ACA path. Its SHA-256 was
`cc265e707eeee8b80657565204c3842522509f604eb56358ceef23ba4e225d3d`.

| Provider | Observed task time (s) | Process peak memory footprint (bytes) |
| --- | ---: | ---: |
| CASA | 23.584 | 246,547,512 |
| Native CPU | 4.991 | 125,289,288 |
| Native Metal | 3.348 | 149,144,392 |

These measurements are one sample each, with uncontrolled filesystem
cache and background activity. The native CPU and Metal runs each
matched all eight CASA product shapes and pixel validity masks. The
direction coordinates matched at three sampled pixels on each 512-square
product. Both `.sumwt` values matched exactly. The largest pixel
normalized RMS occurred in `.image.pbcor`, at `1.340e-6` for CPU
and `1.351e-6` for Metal. Valid values were finite on both sides.

## Restoring-beam metadata

The three products with a fitted beam on both sides, `.image`, `.image.pbcor`,
and `.psf`, retain an axis and angle discrepancy. CASA measured
`7.718821 × 0.889205 arcsec` at `27.795010°`. Native CPU and Metal
both measured about `8.768705 × 4.395669 arcsec` at `2.906085°`.
This exceeds the T48 beam acceptance tolerance. The observed
`.residual` was unitless and carried no fitted beam on either side.
The pinned workload expects a CASA residual in `Jy/beam` with a beam,
so that metadata check also remains open for this replay.

To isolate gridding from beam fitting, CASA's `synthesisutils.fitPsfBeam`
refit disposable copies of all three PSFs at the same 0.35 cutoff.
Each refit left the PSF pixels exact and returned the CASA beam to
within 0.000004 arcsec per axis. The native `fit_restoring_beam` read
the same three float32 arrays and returned the native result within
0.000010 arcsec per axis. The discrepancy follows the fitter on identical
inputs. The replay leaves the T48 restoring-beam criterion open.
[Issue #795](https://github.com/bglenden/casa-rs/issues/795).

## Metadata after the beam-fit correction

The follow-up replay recovered CASA's fitted beam for `.image`,
`.image.pbcor` and `.psf` on CPU and Metal. Inspecting the saved CASA,
CPU and Metal products confirmed that `.psf` has an empty brightness
unit and a fitted beam, while `.residual` has an empty brightness unit
and no fitted beam. The dirty workload checks those exact expectations
and retains the scientific beam comparisons for the three fitted products.
[Beam-fit correction](https://github.com/bglenden/casa-rs/pull/2657)
