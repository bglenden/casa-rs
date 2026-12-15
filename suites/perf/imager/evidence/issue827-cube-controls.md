# Matched Wave3 and C-array controls

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 827](https://github.com/bglenden/casa-rs/issues/827) ·
[Requests, phase timings and original comparison results](artifacts/issue827-cube-controls.json) ·
[B8 reference](issue827-wave3-b8.md) · [B9 diagnosis](issue827-b9.md)

The 64-channel B8 result passed all nine checks on the current binary.
A second, 512-channel Wave3 input has a different frequency frame.
The B8 MeasurementSet cannot reproduce the full L4 reference. The
recovered October LSRK input passes all nine checks at 512 channels.
The three-plane C-array control passes. The [full C-array comparison](issue827-l1.md)
completed 14 passes. Its restored image passed on every plane. The raw
model and residual checks failed, and channel 420 missed convergence.
The [R1.1 decision](issue827-l1.md#r11-decision) records the accepted
exceptions for this measurement.

## Measurement

For the controls below use the release `casars-imager` from `ff28bb01e` with FFTW and NEON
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
forecast exceeded its 1,800-second ceiling. That attempt ended before
the science comparison.

### L4 on the October LSRK input

The [timings, checks and receipt hashes](artifacts/issue827-l4-october.json)
cover the approved short and final runs on 2026-12-15. Use the same
4,212,000-row input, 4096² standard uniform grid, Stokes I MFS and Clark
settings as above. The executable and input hashes match between runs.
Use the saved argument lists with the recovered MS in place of `input.ms`.
The short run selected channels 0–7. The full run selected 0–511 and
used `--nmajor 14` for 15 passes including initial gridding. Its CASA
products and time come from the frozen October 13 reference. CASA was
not retimed.

| Channels | Majors | Iterations | CASA s | Native s | Native user s | CPU cycles (billions) | CASA s/pass | Native s/pass | Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0–7 | 3 | 2,000 | 122.443 | 30.794 | 36.79 | 123.49 | 40.814 | 10.265 | 3.98× |
| 0–511 | 15 | 10,000 | 7,944.667 | 3,232.906 | 3,169.16 | 10,366.34 | 529.644 | 215.527 | 2.46× |

The full run used four Metal workers, f32 grids, automatic memory
and an uncontrolled filesystem cache. The guard sampled a peak RSS of
3,382,935,552 bytes. Its elapsed time including comparison was 3,284.644 s.
The short control passed all nine checks before the full launch.

All seven full products passed the original tests. Coverage, finite
topology, masks and direction coordinates agree. The largest normalized
RMS was 4.05e-6 on the PSF, with 6.17e-7 on the restored image and
2.74e-6 on the residual. The fitted beam values differ slightly. Kernel
normalized RMS was 1.00e-7 and relative area error 1.13e-7, each below
0.001. This is a single matched comparison to a frozen reference.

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

### L1 forecast stop and bounded controls

[R1.1 issue 2789](https://github.com/bglenden/casa-rs/issues/2789) tracks
the equal-pass qualification. The [follow-up measurements](issue2789-metal-fold.md)
isolate the gridding cost. See the [completed run](issue827-l1.md)
for the corrected build, comparisons and convergence controls.

The [launch and measurements](artifacts/issue827-l1-diagnostic.json)
record an incomplete native run. The 512-channel attempt on the same
input targeted 14 major cycles (`--nmajor 13`). After 6,987.45 seconds,
its forecast reached 30,507.44 seconds against a limit of 30,500.
The first major cycle was still running. Three completed waves spent
2,134.2, 2,134.8 and 2,132.9 seconds accumulating, together 92% of the
elapsed time. Sampled peak RSS was 11.67 GB against a 19 GiB ceiling.
Free disk space and swap growth stayed within the launch limits. There
is no matched per-pass time or product comparison from that attempt.

The same Metal binary ran seven initial gridding controls using the first
96 times (33,696 rows), `--niter 0 --nmajor 0 --metal-stage-timing`, 0.06
arcsec pixels and the same start and channel increment. For N output
planes, select `0:0~N` to cover the extra interpolation channel. The
first four runs retained the CLEAN mask. The last three omitted it at
every size. All seven completed within 300 seconds each. The largest
physical footprint was 10.95 GB. Reservations peaked at 13.38 GB against
a capacity of 13.46 GB. The file cache was uncontrolled.

| Image | Planes per wave | Applies per owner | Derived fold traffic, GB | Sum of GPU times, s | Accumulation, s |
|---|---:|---:|---:|---:|---:|
| 1024² | 16 | 4 | 9.6 | 0.278 | 0.1 |
| 1024² | 32 | 6 | 28.8 | 0.806 | 0.4 |
| 1024² | 64 | 12 | 115.2 | 2.963 | 1.5 |
| 1024² | 124 + 4 | 24 | 460.8 | 12.063 | 5.5 |
| 256² | 64 | 12 | 7.55 | 0.512 | 0.2 |
| 512² | 64 | 12 | 30.20 | 0.963 | 0.5 |
| 1024² | 64 | 12 | 115.2 | 2.733 | 1.5 |

The [wave executor](../../../../libs/imaging/casa-imaging-runtime/src/pass/wave/mod.rs)
sends data and PSF contributions separately. On `ff28bb01e` each Metal
[apply](../../../../libs/imaging/casa-imaging-metal/src/backend/mod.rs)
finishes by [folding](../../../../libs/imaging/casa-imaging-metal/src/kernels.metal)
rounding errors across the owner's grid. Each complex cell has two
components with three f32 values each. Reading and rewriting all three
costs 48 logical bytes per cell. With both grids, the count in these
runs is `48 × 2 × padded_width² × planes × applies_per_owner`. The
padded widths were 320, 640 and 1250. Planes are partitioned across
owners, so multiplying by the owner count again would overstate traffic.

The last three runs each processed 4,313,088 data and PSF samples.
GPU time rose with grid size at fixed sample count. Across the first
four runs, doubling channel count from 64 to 128 doubled the number of
applies as well. The GPU timers include both spreading and folding and
can overlap across owners. The traffic calculation describes logical
accesses. Physical memory bandwidth was not measured. The follow-up
separates kernel timings and keeps the fold frequency and compensated
accumulation unchanged.

## Reference archive

The NAS directory `issue-827-references-20261215` contains the eight
new CASA reference sets and a byte-identical copy of the
[archive receipt](artifacts/issue827-archive.json). The archived
products total 1,984,936,858 bytes in 943 files. Each CASA image
includes its internal mask and image history where present.
MeasurementSets, run logs, lock files, native images and cache
directories are excluded. The existing full October reference remains
in its original location.

| Reference | Image tables | Purpose |
|---|---:|---|
| [Nine fields](issue827-nine-fields.md), cold and warm dirty | 36 | Two independent cache states |
| Nine fields, cold and warm CLEAN | 38 | Two independent cache states |
| [VLASS 16 SPWs](issue827-vlass.md), cold dirty | 18 | Cold cache control for #625 |
| L1 three planes | 7 | Bounded check of the C-array setup |
| Wave3 eight channels, TOPO | 7 | Diagnostic only, excluded from L4 |
| L4 eight channels, LSRK | 7 | Turnaround for the 512-channel run |

All 113 tables matched their original product inventories before
transfer. After publication, read-back verified each tree's file count,
byte count and SHA-256 with
[`tree_identity`](../perf_harness/tree_identity.py), excluding
`table.lock`. The receipt SHA-256 is
`e21dd31b2920391123c32b3a79b1521057bd6c30c8d8be02989676773c2bd684`.
