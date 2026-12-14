# B9 Q-band Clark cube

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

[Issue 827](https://github.com/bglenden/casa-rs/issues/827) ·
[Channel selection and comparison](../t55_c_array_block.py)

The staged `spectral-full-20260924-source.ms.tar` has SHA-256
`c91a7cc89869935b197ca7aad0fcebda8168c61bad4d453b2536af3221436c42`.
Its 4,094,064 MAIN rows have two correlations and 512 channels.
Select field 0, DATA, SPW 0 channels 192–320. Form 128 Stokes I planes
starting at 44.384 GHz with a 2 MHz increment in LSRK. Linear
interpolation uses the additional input channel at the upper edge.

Use the standard gridder, natural weighting, per-channel weight density,
1024 × 1024 pixels at 0.06 arcsec and the circular mask of radius
27.5 arcsec centered on pixel (512, 512). Set the Clark gain to 0.1,
the threshold to 0.5 mJy, the total iteration limit to 2,560,000 and
the per-cycle limit to 1,000. Restore without PB correction or model
column writes. Supply the CASA mask plane to the native run. Set the
native major-cycle limit to the measured CASA count of 14.

The Apple M2 Mac mini had 24 GB unified memory and an external SSD.
The native Metal run used four workers, f32 grids and release CLI SHA-256
`939353a8e33018fd141893ab775038b76c13cdaa264bd9fc9f0bcc61ac0e2ce1`.
Other jobs shared the machine. These elapsed times do not measure an
isolated speedup.

| Engine | Major cycles | Reported iterations | Process wall (s) | Wall per major (s) | Sampled peak RSS (bytes) |
| --- | ---: | ---: | ---: | ---: | ---: |
| CASA 6.7.6.14, serial | 14 | 742378 | 7630.57 | 545.04 | 7831027712 |
| Metal, four workers | 14 | 742406 | 3827.62 | 273.40 | 8405303296 |

The process guard followed each initial process group and observed
descendants with a 16 GiB cap. The per-major elapsed ratio was 1.99.
CASA measured 7623.58 s inside `tclean` through publication. Native
gridded 524,040,192 samples and reached the global threshold. Its
actual component count equaled the reported count. Both runs used
the same staged input on the external SSD with uncontrolled OS cache.

## Comparison

The [paired receipt](artifacts/issue827-b9.json) records the exact
requests, guard results and frozen tolerance checks. Every product
has complete coverage, identical validity masks and identical finite
locations. CASA's seven reference directories and the reference
receipt were read back from the NAS under
`issue-827-b9-reference-20261214`. All tree SHA-256 values matched
after excluding `table.lock`.

| Product | Normalized RMS vs CASA | 0.001 gate |
| --- | ---: | --- |
| Restored image | 0.00033319 | pass |
| Mask | 0 | pass |
| Model | 0.01895588 | fail |
| Primary beam | 0 | pass |
| PSF | 0.00000311 | pass |
| Residual | 0.01696744 | fail |
| Sum of weights | 0 | pass |

A separate CASA image-tool pass summed squared pixel differences in
double precision per channel and reproduced the image, residual and
model ratios. Zero-based output channel 97 contributes the most error
to each. Its model has 5,659 nonzero pixels in CASA and 5,654 in the
native run. Its largest absolute difference is 0.00531704 Jy. Channels
97, 33, 88, 34 and 127 account for 73.12% of total squared model error.
The five largest residual contributors (97, 88, 95, 108, 106) account
for only 22.68% of squared residual error. The matching masks and
restored image do not qualify the model or residual. The first
divergent CLEAN component remains to be isolated.

Repeat the same input selection with `start='44578000000Hz'`,
`nchan=1` and `niter=0`. The standalone CASA PSF matches cube plane
97 exactly. Native CPU PSF and dirty residual differ from standalone
CASA by 6.66e-8 and 6.98e-8 normalized RMS. Both residuals peak at
(479, 529) with 0.78711271 Jy/beam.
