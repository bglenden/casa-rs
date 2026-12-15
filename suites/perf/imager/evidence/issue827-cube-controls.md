# Matched Wave3 and C-array controls

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 827](https://github.com/bglenden/casa-rs/issues/827) ·
[Requests, phase timings and original comparison results](artifacts/issue827-cube-controls.json) ·
[B8 reference](issue827-wave3-b8.md) · [B9 diagnosis](issue827-b9.md)

The 64-channel B8 result passed all nine checks on the current binary.
A second, 512-channel Wave3 input has a different frequency frame.
The B8 MeasurementSet cannot reproduce the full L4 reference.
The short C-array control passes but samples only three output planes.

## Measurement

Use the release `casars-imager` from `ff28bb01e` with FFTW and NEON
(80 `n1fv_` symbols) on an Apple M2 with 24 GB and an external SSD.
The [runner](../run_frozen_imager.py) recorded Metal f32, four workers and
automatic memory. The standard gridder uses no AW cache. The artifact
records the inputs, command arguments, comparator hashes and measured
execution for each run. Major cycles include initial gridding. A cap of
`--nmajor 3` permits four of these passes.

| Selection | CASA 6.7.6.14 s | Native s | Native user s | Cycles (billions) | Majors | Minor iterations | CASA / native per major |
|---|---:|---:|---:|---:|---:|---:|---:|
| Wave3 B8 | 1078.00 | 151.08 | 179.09 | 521.32 | 4 | 10,000 | 7.14× |
| Wave3 eight-channel probe | 127.62 | 31.61 | 37.93 | 128.26 | 3 | 2,000 | 4.04× |
| C-array three-plane probe | 65.33 | 10.34 | 19.49 | 67.30 | 3 | 552 | 6.32× |

Each line uses one reference and one measured native run. The CASA
times are from the B8 receipt or from the timed task call for the short
controls. Native timings exclude the separate product comparisons.
The ratios describe these runs. They cannot establish a change between
builds or predict the timing of the full workloads.

## Wave3

Select SPW 0 channels 0–63 with DATA and uniform weighting, 4096² at
0.8 arcsec, Clark, a 5 mJy threshold and a 10,000-iteration minor limit.
The initial probe used `pblimit=-0.2` against the B8 reference made with
`+0.2`. Both normalize at 0.2, but the negative value suppresses the PB
validity mask. This changed 9,466,619 validity bits each in the image and
residual. Setting the same positive value as B8 gave exact masks and a
maximum normalized RMS of 3.94 × 10⁻⁶ on the PSF. The fitted beam kernel
error was 7.44 × 10⁻⁸. The separate eight-channel control uses a negative
limit on both sides and 1,000 iterations per minor cycle. Its largest
normalized RMS was 3.18 × 10⁻⁶.

### L4 input provenance

The full 512-channel replay from the B8 input stopped at 13 major
cycles compared with CASA's 15. The PSF differed by 0.0721 normalized
RMS and the restored image by 0.0326. Keep this failed comparison in
the artifact under `l4-matched`. Exclude it from speed ratios.

The earlier MeasurementSet labels frequencies as TOPO. Its converted
centre is 1,755,333,422.89 Hz. The October simulation uses LSRK with a
centre of 1,755,500,000 Hz. The [historical simulation writer](https://github.com/bglenden/casa-rs/blob/af10699a5e07ce86a34da729002ed94b5c320980/crates/casa-ms/src/simulation.rs#L1894)
sets that reference explicitly. Recover `wave3-regenerated-ms-20261013.tar`
for L4. The 59 files excluding locks have tree SHA-256
`a6154c99da2374d6b81e901b4f4800d1bfa9d13ca8a820842fac14ba052a2689`.
A bounded six-pass run on this input stopped after 151 seconds when the
forecast exceeded its 1,800-second ceiling. No scientific comparison
completed on the recovered input. A new short run and a full matched
measurement remain pending.

## C-array

Use the T55 September 24 input from the B9 run. The full CASA log
[records](https://github.com/bglenden/casa-rs/issues/827#issuecomment-7569785055)
14 major cycles, 2,164,584 iterations and 21,622.75 seconds. The small
control selects channels 0–3 for three output planes at 44.000, 44.002
and 44.004 GHz. It uses the full 1024² grid, 0.06 arcsec pixels,
natural weighting and a 0.5 mJy CLEAN threshold. All nine checks passed.
The largest normalized RMS was 2.66 × 10⁻⁶ on the PSF.

The independent one-plane probe at input channel 289 retained the
known deep CLEAN sensitivity. At ten major cycles the model, residual
and restored image differed by 0.00318, 0.01848 and 0.000361 normalized
RMS respectively. The [component replay](issue827-b9.md#first-differing-component-on-input-channel-289)
explains the split in the B9 experiment. The short three-plane result
does not supersede either failure.
