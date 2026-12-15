# B9 Q-band Clark cube

Truth class: current descriptive
Last reality check: 2026-12-15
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

## Single-channel CLEAN control

With the same one-plane request, supply the saved mask, enable
restoration and allow 20,000 iterations. CASA, Metal and CPU all
stop after 6,354 components and ten major cycles. Compare each native
plane with the standalone CASA output.

| Backend | PSF | Model | Residual | Restored |
| --- | ---: | ---: | ---: | ---: |
| Metal | 3.01e-6 | 9.10e-8 | 3.36e-6 | 2.77e-7 |
| CPU | 6.66e-8 | 0.003182 | 0.018481 | 0.000361 |

CASA alone changes the model by 0.18857 normalized RMS between the
standalone run and the corresponding cube plane. Its residual changes
by 0.04236 and its restored image by 0.000955. The two CASA PSFs
match exactly. The standalone Metal pass cannot clear the full-cube
failure. Separately, run the public Clark deconvolver on fresh copies
of the same CASA dirty PSF, residual, PB and sum weights with no user
mask. At 1, 30 and 100 iterations, native CPU and CASA agree within
8.36e-8 on the model and 2.83e-7 on the residual. At 100 iterations
both models have 62 nonzero pixels.

For native checkpoint comparisons, cap the standalone request at
`nmajor=1,2,3,5,8,9` in separate fresh runs. CPU and Metal report
29, 497, 1,497, 3,497, 6,303 and 6,354 components respectively.
Both final capped models have 5,639 nonzero pixels. Their normalized
RMS difference is 8.14e-8. The uncapped Metal run above used the
same number of components but touched 5,632 pixels. It is therefore
unsafe to infer that Metal consistently matches the standalone
reference more closely from a single successful run.

## Fixed-model control around channel 97

Repeat the comparison on a seven-plane window, using the same
4,094,064-row MS, SPW selection, grid, normalization, visibility column
and 2 MHz spacing. The native spectral window has `MEAS_FREQ_REF=1`
(LSRK). Input channel 289 is at 44,578,000,000 Hz. This is exactly full
output channel 97 and corresponds to plane 3 below.

1. Use CASA `imsubimage(chans="94~100", dropdeg=False)` on each of the
   two retained full-cube models. Verify all seven extracted planes
   against the original pixels before use.
2. Start a fresh `tclean` with each seed on CASA 6.7.6.14, native CPU
   and native Metal. Change the original CASA request to
   `start="44572000000Hz"`, `nchan=7`, `startmodel=<seed>`, `niter=0`,
   `mask=""`, `restoration=False`, `restart=False`, `calcres=True` and
   `calcpsf=True`. Keep `parallel=False` and request `backend="cpu"`
   or `backend="gpu"` on the native side. This diagnostic does one
   major cycle and no new CLEAN iterations.
3. Compare the returned central model and PSF with the corresponding
   original plane. Compare each residual both with the retained
   full-cube residual of the seed's producer and with the independent
   CASA replay of that seed. Use all pixels in float64 and count mask
   differences separately.

| Seed | Replay | Residual NRMS vs seed producer | Residual NRMS vs CASA replay |
| --- | --- | ---: | ---: |
| CASA | CASA | 0 | 0 |
| CASA | CPU | 3.245e-6 | 3.245e-6 |
| CASA | Metal | 3.827e-6 | 3.827e-6 |
| Metal W4 | CASA | 4.089e-6 | 0 |
| Metal W4 | CPU | 3.999e-6 | 2.834e-6 |
| Metal W4 | Metal | 3.269e-6 | 3.946e-6 |

The central output model was unchanged in all six runs. The PSF
matched the full CASA plane exactly on CASA and within 3.093e-6 on
both native backends. The CASA peak residuals on the CASA and Metal
models were 0.499772 and 0.499802 mJy/beam, respectively. Both were
below the 0.5 mJy/beam threshold.

For channel 97, let `D` be the original Metal residual minus the
original CASA residual. Insert the Metal replay of the CASA model
between those two terms. The change of operator at fixed model is
3.827e-6 relative to the CASA residual norm. The change of model on
Metal is 0.043148548, against 0.043148615 for `D`. The cosine between
the model term and `D` is 0.999999996. CASA's own replay of the Metal
model also recovers the original Metal residual to 4.103e-6 on that
same denominator. The corresponding fixed-model operator term is below
4.52e-6 on channels 95, 98 and 99, where the original differences are
0.03959, 0.02822 and 0.02943.

The model choice accounts for the large residual difference on these
planes. This control does not identify the first differing component
or establish equivalence of the full-cube models. The original model
and residual failures remain open. A follow-up comparison must retain
the cube-wide cycle thresholds and per-plane iteration limits. The
one-plane control changes the threshold calculation and interpolation
path.
