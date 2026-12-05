# TW Hya primary beam and product validity

Truth class: current descriptive
Last reality check: 2026-12-04
Verification: just docs-check

Both engines now generate the primary beam and apply the same validity
mask to the standard-gridder TW Hya cube. This verifies the product-mask
follow-up from the original automasking run. [#217](https://github.com/bglenden/casa-rs/issues/217) ·
[Original run, PR #213](https://github.com/bglenden/casa-rs/pull/213)

## Same-input run

The [TW Hya archive](https://bulk.cv.nrao.edu/almadata/public/casaguides/FirstLook_TWHya_Band7_6.6.6/twhya_selfcal.ms.contsub.tar)
matches the earlier run's SHA-256
`9cd1b5f9a3bc80a5758e945d1c398e79a64fec9e2d40cad4336edbe7ea787de6`.
The same extracted `twhya_selfcal.ms.contsub` was read by CASA 6.7.6.14
and the optimized native Python build used for PR #2612. The latter's
production change adds the EVLA X-band beam selection. [Native source](https://github.com/bglenden/casa-rs/commit/e83622248)

Both runs used the public Python `tclean` task and the original
[guide replay parameters](https://github.com/bglenden/casa-rs/blob/6cc25ccd104d4ce6cece2b1df9c775e6f2b3a08e/scripts/run-wave6-issue167-automasking.sh#L116).
The common request selects field `5`, spectral window `0`, and DATA. It
uses a 250 × 250 standard-gridder Hogbom cube of 15 LSRK channels, 0.1 arcsec
cells, phase centre `5`, start `0.0km/s`, width `0.5km/s`, and rest frequency
`372.67249GHz`. Weighting is `briggsbwtaper` with robust 0.5 and per-channel
density. Restoration uses a common beam and the task default `pblimit=0.2`.

The dirty cube uses `niter=0`. The auto-multithresh request uses `niter=100000`,
an `87mJy` threshold, noise/sidelobe/low-noise thresholds `4.25`, `2.0`, and
`1.5`, minimum beam fraction `0.3`, negative threshold `15.0`, and
`fastnoise=False`.

## Source and comparison

For this gridder, CASA's `SynthesisImagerVi2::makePB` selects its default
telescope response and makes the primary-beam image. `SIImageStore::makePBImage`
applies the strict `pb > |pblimit|` cutoff. `divideResidualByWeight` copies
the beam's default mask to the residual at a positive `pblimit`, and `restore`
copies the residual mask to the restored image. [CASA primary-beam source](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/code/synthesis/ImagerObjects/SynthesisImagerVi2.cc?at=9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2#3556) ·
[CASA image-store source](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/code/synthesis/ImagerObjects/SIImageStore.cc?at=9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2#1525)

Native products use the analytic beam's support at the same cutoff. The
paired comparison reads each product's CASA table pixel mask and compares
every pixel. [Native beam support](https://github.com/bglenden/casa-rs/blob/f7b7c987991ecb083b15de9273d87d00da25e5e4/libs/imaging/casa-imaging-products/src/analytic_beam/mod.rs) ·
[Comparison code](https://github.com/bglenden/casa-rs/blob/f7b7c987991ecb083b15de9273d87d00da25e5e4/tools/casa-compat/tclean_compare.py)

| Run | Product | CASA valid | casa-rs valid | Validity differences |
| --- | --- | ---: | ---: | ---: |
| Dirty | `.pb` | 643,935 | 643,935 | 0 |
| Dirty | `.image` | 643,935 | 643,935 | 0 |
| Dirty | `.residual` | 643,935 | 643,935 | 0 |
| Auto-multithresh | `.pb` | 643,935 | 643,935 | 0 |
| Auto-multithresh | `.image` | 643,935 | 643,935 | 0 |
| Auto-multithresh | `.residual` | 643,935 | 643,935 | 0 |
| Auto-multithresh | `.mask` | 937,500 | 937,500 | 0 |

Both primary beams have zero normalized RMS difference within their
valid pixels and pass the coordinate metadata comparison. The auto-clean
`.mask` contains 1,574 positive CASA pixels and 1,569 positive native pixels,
with 15 CLEAN-pixel differences. The dirty image and residual already have
normalized RMS differences of 0.01602. After CLEAN the differences are
0.01621 for the image and 0.01628 for the residual.

The plots show the eighth cube channel (index 7). Dark pixels in the
validity plots indicate valid samples. The differences are casa-rs minus
CASA. Blank primary-beam corners are outside the valid region.

![TW Hya primary-beam and product validity comparisons](twhya/product-validity.png)
