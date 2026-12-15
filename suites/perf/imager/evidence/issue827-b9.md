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
restored image do not qualify the model or residual. The cycle
replay below locates a divergent component on plane 97.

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
planes. The one-plane control changes the threshold calculation and
interpolation path. The original full-cube model and residual failures
remain visible.

## First differing component on input channel 289

Output plane 97 is input channel 289. Replay the first two cycles on
the same MS, with the parameters of the [saved CASA request](artifacts/issue827-b9.json).
Use a fresh prefix at each step, `start='44578000000Hz'`, `nchan=1`,
`niter=20000`, `cycleniter=1000`, `nmajor=1`, `restoration=False` and
the single saved CASA mask. Set `minpsffraction=0` and
`maxpsffraction=1e-8` so the recorded cube thresholds determine each
stop. Use `threshold='0.10517919063568115Jy'` for the first call.
Supply the resulting model as `startmodel` for the second and set
`threshold='0.013653187081217766Jy'`. The first cycle took 28 iterations
on all three engines and placed flux at the same nine locations. CPU
residual normalized RMS against CASA was 1.65e-7. The second CASA cycle
reproduced the cube's nine Clark refresh checkpoints, including 454
iterations and total model flux 2.28352 Jy. CPU and Metal both took 451
iterations and reached 2.27898 Jy. Late restarts did not reproduce the
entire trajectory.

Run the [identical-input control](../t55_clark_near_tie.py) with the
CASA prefix from the first call and both Python APIs available.

```sh
"$CASA_RS_CASA_PYTHON" suites/perf/imager/t55_clark_near_tie.py \
    --seed replay97/casa-01 --out target/b9-clark-tie
```

The control uses private copies of the residual, PSF, PB, summed weights
and mask. Each solver starts with a zero incremental model. The two
models agree to 5.14e-8 relative L2 after 83 components and have identical
support. At component 84 CASA puts 0.004706718 Jy at (422, 490) and
casa-rs puts 0.004706717 Jy at (421, 489). Their corresponding full-cube
models retain those choices.

An independent double-precision PSF subtraction at the 60-component
refresh, followed by 23 updates with the observed 34-pixel patch, finds
peaks of 0.047067165799 and 0.047067165330 Jy/beam. The gap is
4.69e-10 Jy/beam. One binary32 step in the *input* residual at (421, 489)
is 7.45e-9 Jy/beam. Increase that input by one step in CASA or decrease
it by one step in casa-rs. Each solver then reproduces the other solver's
unperturbed support and iteration count through the end of the second
cycle. Both model differences fall below 8.71e-8 relative L2.
This demonstrates sensitivity to the choice between adjacent peaks.
It does not identify a unique source of rounding or establish the same
mechanism on the other seven planes. No solver setting was changed.

## Deep CLEAN assessment

[Measured results and hashes](artifacts/issue827-b9-tie.json) bind the
[existing science gate](../t55_c_array_clean_gate.py) to the original
128 planes. Use `--comparison records/comparison-native-w4/result.json
--first-channel 192 --output science-v3.json` in the run directory.
The unreviewed assessment exits 1. It has 120 passes, eight planes
requiring review and no failed hard checks. The largest restored-image
normalized RMS is 0.000939. Worst signed flux error is 0.062%, worst
positive centroid shift 0.0452 pixels, and maximum native residual RMS
1.00319 times CASA. The model and residual raw comparisons still fail.

The table uses CASA residual RMS inside the 27.5 arcsec CLEAN aperture
as the unit for residual differences. The last column compares the
restored image minus its residual on both sides. The existing review
limits are 0.5 for the largest absolute excursion, 0.05 for RMS and
0.001 for the restored component.

| Input channel | Most negative | Most positive | RMS | Restored component relative RMS |
|---:|---:|---:|---:|---:|
| 200 | −0.390 | 0.504 | 0.0297 | 0.000759 |
| 213 | −0.399 | 0.529 | 0.0301 | 0.000801 |
| 251 | −0.391 | 0.591 | 0.0312 | 0.000840 |
| 280 | −0.519 | 0.634 | 0.0398 | 0.001022 |
| 287 | −0.525 | 0.628 | 0.0391 | 0.001102 |
| 289 | −0.559 | 1.034 | 0.0425 | 0.001179 |
| 298 | −0.521 | 0.559 | 0.0326 | 0.000932 |
| 300 | −0.645 | 0.675 | 0.0378 | 0.001098 |

The [review panels](../t55_c_array_review_panels.py) show localized
differences at several interior positions, with no comparable structure
following the aperture boundary. The largest absolute restored-image
difference in the eight 81-pixel cutouts was 63.8 µJy/beam. For each
plane subtract the CASA residual from the native residual, divide by the
CASA RMS and count only pixels in the same aperture. All eight flagged
extrema were positive, as were 83 of all 128 extrema. Across all planes
6,343 pixels exceeded +0.25 and 6,282 fell below −0.25. The mean signed
offset was 0.00000240, with every plane's absolute mean below 0.000290.
The positive tail warrants reporting even though the mean offset is small.

## R1.1 decision

On 2026-12-15 the owner accepted the eight channels in the table for
this B9 run. The raw model and residual comparisons and all eight
review flags remain visible. The approval leaves the limits for other
runs unchanged.

For channel 289 the identical-input experiment isolates a choice between
nearly equal Clark components. Earlier deep CLEAN comparisons have shown
similar sensitivity. The other seven planes have the same bounded
observables, but the first different component was isolated only on 289.

The measured run used four workers and single-precision Metal grids.
On the CPU, Clark stores active residuals and ranks peaks in double
precision. Its FFT refresh also uses single-precision arrays. A flip
from changing one input value by one binary32 step does not identify
Metal as the cause. The numerical paths are unchanged.

Use [the owner review](artifacts/issue827-b9-review.json) with
`--finalize-report science-v3.json --review-manifest issue827-b9-review.json`
and a separate output file. Finalization checked the assessment digest,
comparison identities and exact triggers. It reported 120 `passed` and
eight `accepted_reviewed` without reopening the images.
