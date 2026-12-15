# L1 C-array cube at 14 major passes

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 827](https://github.com/bglenden/casa-rs/issues/827) ·
[Issue 2789](https://github.com/bglenden/casa-rs/issues/2789) ·
[Launch, timing and frozen comparison](artifacts/issue827-l1-full.json) ·
[Channel results](artifacts/issue827-l1-science.json) ·
[Fixed models and continuation](artifacts/issue827-l1-controls.json)

**The owner accepted this run for R1.1 with [documented exceptions](#r11-decision).**
The full run completed and failed the original scientific checks. The restored
image passed on every channel. The model and residual exceeded the raw
0.001 normalized RMS tolerance. The separate per-channel assessment found
one peak residual above the convergence limit and ten numerical alerts.
An independent control reproduced the high peak and cleared it with one
additional CLEAN component on both implementations. The timed result
retains all original failures.

## R1.1 decision

On 2026-12-15 the repository owner accepted the following exceptions for
this 14-pass measurement and approved closing #827 and #2789.

- The model and residual exceeded the full-cube normalized RMS limit.
  Every restored plane passed. The [fixed-model replays](#fixed-model-diagnosis)
  traced the residual differences in both tested windows to the saved models.
- Channels 56, 218, 245, 267, 272, 280, 289, 298, 300 and 322 triggered
  [numerical review](#per-channel-checks). The ten alerts remain visible.
- Channel 420 exceeded the peak residual limit by 5.36 µJy/beam at the
  pass cap. In the [separate continuation](#convergence-on-channel-420),
  both implementations selected the same single component and reached
  threshold. The timed run excludes this extra work.

This decision applies only to the [recorded comparison](artifacts/issue827-l1-full.json)
with SHA-256 `947a442b0dc3787d319080282d0d68ef97b84eac6a385d440a8c094ec82f7608`
and the [saved channel assessment](artifacts/issue827-l1-science.json)
with SHA-256 `3f5fe03c60df5e80c199a02ba588da1452b6e314c5e9680b3ae3599586033329`.
The controller verdict remains `scientifically-failed`. The channel
assessment retains 501 passes, ten review alerts and one hard failure.
The shared thresholds and stopping rules remain unchanged.

## Matched timing

| Implementation | Wall s | Major passes | Wall s per pass | CLEAN iterations | Stop |
|---|---:|---:|---:|---:|---|
| Frozen CASA 6.7.6.14 | 21,622.748 | 14 | 1,544.482 | 2,164,584 | Threshold |
| casa-rs, Metal f32 | 7,711.072 | 14 | 550.791 | 2,164,632 | Major pass cap |

The elapsed ratio is 2.804× for this single matched run, including output
publication on each side. It measures time at equal pass counts. The
two models reached different stopping states. The first minor cycle
used 14,695 iterations on both sides. The second ended at cumulative
counts of 135,849 and 135,852 respectively. The first different CLEAN
component in this full run has not been isolated.

Use the September 24 MeasurementSet, 4,094,064 rows, 512 channels at
2 MHz starting at 44 GHz LSRK, field 0, 1024² pixels of 0.06 arcsec,
natural weighting, standard gridding, Stokes I and the original user
mask. Clark CLEAN used a 0.5 mJy threshold, gain 0.1, 1,000 iterations
per minor cycle per plane and `--nmajor 13` plus initial gridding. Each
native major pass reported 2,096,160,768 samples.

The Apple M2 has 24 GB of memory and an external SSD. The native
[measured build](issue2789-metal-fold.md#conditions-and-reproduction)
used `ff28bb01e` with the Metal changes from `7ec524b51` and `a33c7378e`,
FFTW NEON (80 codelets), automatic memory and four workers. No convolution
cache was used. File cache state was uncontrolled. The
[three-plane turnaround](artifacts/issue2789-science.json) passed on the
same executable. Its binding and the input, mask and seven reference
hashes were checked. The full arguments and comparison contract digest
match the [earlier forecast stop](artifacts/issue827-l1-diagnostic.json).

The [guarded runner](../run_frozen_imager.py) held the exclusive lock.
The first major pass took 332.46 s. Subsequent passes took 533.58–542.38 s.
User time was 13,064.39 s and the process used 47.31 trillion CPU cycles.
The maximum sampled RSS was 10.26 GB against a 19 GiB ceiling. Reservations
peaked at 11,678,438,597 bytes under a capacity of 11,683,098,624 bytes.
Free space stayed above 31.55 GiB (25 GiB floor). Peak swap growth was
0.306 GiB (3 GiB ceiling). Total guarded time, including comparison, was
7,925.05 s against the 30,500 s limit.

## Frozen checks

All seven products matched their expected shapes and inventory. The
comparator visited all 3,221,225,984 elements and found identical valid
masks, finite positions, direction and spectral coordinates. The
restored beam differed slightly and passed both beam comparisons.

| Quantity | Error | Result at 0.001 |
|---|---:|---|
| Restored image | 0.000265858 | Pass |
| Model | 0.012133269 | Fail |
| Residual | 0.014275865 | Fail |
| PSF | 0.000003159 | Pass |
| Mask, primary beam, sum of weights | 0 each | Three passes |
| Beam kernel normalized RMS | 0.000000166 | Pass |
| Relative beam area | 0.000000207 | Pass |

## Per-channel checks

Run [the existing C-array assessment](../t55_c_array_clean_gate.py) with
CASA Python, `--comparison verdict.json --first-channel 0 --output science-v3.json`.
The unmodified assessment exits 1. Its digest and the hashes of the
comparison, measured products and policy are in the
[science record](artifacts/issue827-l1-science.json).

Of 512 channels, 501 passed, ten require review and channel 420 failed
the peak residual limit. The worst restored-image normalized RMS was
0.00090035, the largest relative signed flux difference was 0.1204% and
the largest positive centroid shift was 0.0669 pixels. Maximum native
residual RMS was 1.00520 times CASA. No mask, PSF, primary beam, beam
metric or weight failed on any plane.

The table gives the largest absolute residual difference and the RMS
difference inside the 27.5 arcsec CLEAN aperture in units of the CASA
residual RMS. The component column compares restored images after
subtracting their own residuals. The review limits are 0.5, 0.05 and
0.001 respectively. The last row failed a separate convergence check.

| Channel | Maximum | RMS | Restored component relative RMS | Restored image relative RMS |
|---:|---:|---:|---:|---:|
| 56 | 0.501 | 0.0277 | 0.000613 | 0.000550 |
| 218 | 0.619 | 0.0283 | 0.000728 | 0.000545 |
| 245 | 0.330 | 0.0281 | 0.001011 | 0.000765 |
| 267 | 0.584 | 0.0312 | 0.000742 | 0.000576 |
| 272 | 0.514 | 0.0300 | 0.000719 | 0.000536 |
| 280 | 0.646 | 0.0394 | 0.000997 | 0.000799 |
| 289 | 0.679 | 0.0417 | 0.001168 | 0.000900 |
| 298 | 0.559 | 0.0326 | 0.000932 | 0.000684 |
| 300 | 0.662 | 0.0384 | 0.001097 | 0.000801 |
| 322 | 0.519 | 0.0318 | 0.000847 | 0.000662 |
| 420 | 0.291 | 0.0260 | 0.000622 | 0.000479 |

The [first five panels](artifacts/issue827-l1-alerts-1.png) and
[last five panels](artifacts/issue827-l1-alerts-2.png) show the signed
casa-rs minus CASA difference and 81-pixel cutouts for the ten alerts.
The largest excursions lie inside the mask. The largest restored-image
difference in these cutouts was 61.7 µJy/beam. Across all 512 channels,
260 maximum absolute residual differences were positive. There were
12,217 pixels above +0.25 and 10,599 below −0.25 in CASA residual RMS
units. The mean of the 512 signed plane means was +0.00000265.

## Fixed-model diagnosis

Using the [B9 method](issue827-b9.md#fixed-model-control-around-channel-97),
extract channels 286–292 and 417–423 from both saved models with CASA
`imsubimage`, keeping degenerate axes. Check every pixel and mask against
the corresponding full product. Use the original input with SPWs
`0:286~293` and `0:417~424`, seven output planes starting at 44.572 and
44.834 GHz respectively. Keep the interpolation channel. For each model,
let serial CASA `tclean` recompute the PSF and residual with `startmodel`,
`niter=0`, `mask=""`, `restart=False` and `restoration=False`. Verify
unchanged model pixels, identical masks and finite values.

On all 14 replayed planes the PSFs matched the original CASA planes.
CASA reproduced its own residuals within 8.1e-9 normalized RMS. Given
the native model, CASA reproduced the corresponding native residuals
within 5.02e-6 on the original CASA residual scale. Subtracting the two
CASA replays accounts for the original residual difference to the same
precision on these planes.

| Channel | Original residual difference | Difference from changing the model in CASA | Remaining difference |
|---:|---:|---:|---:|
| 289 | 0.04241357 | 0.04241358 | 0.00000377 |
| 420 | 0.02601051 | 0.02601054 | 0.00000400 |

Channel 289 gave the largest squared-error contribution to both raw
failures. A [near tie in B9](issue827-b9.md#first-differing-component-on-input-channel-289)
was demonstrated on that same input channel. This run establishes the
effect of the changed model on the two windows. It does not establish
which CLEAN decision first differed in L1.

## Convergence on channel 420

The [controller](../../../../libs/imaging/casa-imaging-deconvolution/src/controller.rs)
allows 1% above the 0.5 mJy threshold. The full CASA log ends at threshold
with a maximum of 0.504415 mJy. At the matched pass cap the native peak
was 0.510356 mJy at zero-based pixel (710, 375) on channel 420, exceeding
the 0.505 mJy limit by 5.36 µJy. CASA measured 0.510354 mJy on that same
model. With its own full model CASA measured 0.499680 mJy on channel 420.

For a separate continuation, use the 417–423 window and the saved native
model. Restore the original user mask, restoration and threshold. The
zero-iteration native control reproduces all seven model and residual
planes exactly. Then allow one more minor cycle and residual refresh
with `nmajor=1`, `niter=140000` and `cycleniter=1000` from the same seed
in both programs.

Both added a single 51.03555 µJy component at (710, 375) and stopped
at threshold. The other six models remained unchanged. The seven output
models matched exactly across programs. Both channel 420 residuals peaked
at 0.499235 mJy at (461, 600). The largest residual and image differences
between implementations across the seven planes were 5.02e-6 and
3.51e-7 normalized RMS respectively. This control does not qualify the
original timed result or establish an uncapped full-cube runtime.
