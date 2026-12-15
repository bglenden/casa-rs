# Imaging from MSv2 and MSv4 on the Apple M2

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 1517](https://github.com/bglenden/casa-rs/issues/1517) ·
[Commands, trials, counters and comparisons](artifacts/issue1517-stores.json)

For the VLA selection of 24 channels, the MSv4 store with 24-channel
chunks ran within the observed variation of MSv2 on both workloads.
The original 512-channel layout still took 39% longer for continuum
and 7% longer for the cube. The new survey skips unnecessary weight
reads on dense grids. It leaves the default file layout, number of
decode workers and caching policy unchanged.

## Reproduce the measurement

Use the 24 GB Apple M2 Mac mini with an external SSD, the release CLI
at `ff28bb01e` and NEON FFTW (80 `n1fv_` symbols). The linked record
contains the exact binary and workload hashes and the CLI arguments
with relative input names. Set `CASA_RS_IMAGER_RUN_SUMMARY=1` and
run each command with a new output prefix under `/usr/bin/time -lp`.
Use automatic memory admission. Read the same staged inputs directly,
without copying a store in the timed interval. There is no AW cache.
The OS file cache was uncontrolled.

Each pair used one warm-up per arm, four A controls, then ABBA, BAAB
and ABBA. The medians use six measured processes on each side. Wall
time includes CLI startup, imaging and writing the products. It excludes
preparing inputs and comparing images. An independent pair has its
own A control. Each record includes the actual worker count, grid
precision, major passes including the initial pass, minor iterations,
wall and user times, cycles, instructions, peak RSS, physical footprint
and largest reservation. All measured footprints fit those reservations.
For B10 CPU with four workers the maximum RSS was 295 MiB, footprint
277 MiB and largest reservation 284 MiB. The footprint is the macOS
[resource check](../../../../TESTING.md#imaging-tiers-and-evidence).

## VLA format pairs

Use [continuum](../workloads/issue607-standard-mfs-representative.json)
and [cube](../workloads/issue607-standard-cube-clean-representative.json)
on `wave1-vla-single-small.ms`, field 0, SPW 0, channels 0–23, Stokes I,
512² pixels. Each case completes two major passes. The first uses 25
Högbom iterations with Metal f32 and four workers. The second uses 48
iterations across 24 planes with CPU f64 and one worker.

The supplied table has `MEAS_FREQ_REF=5` (TOPO) but no reference column
in the two frequency descriptors. On a copy, set `MEASINFO.VarRefCol` to
`MEAS_FREQ_REF` for both `CHAN_FREQ` and `REF_FREQUENCY` in
`SPECTRAL_WINDOW`. Keep all values and the original MS intact. Compare
both the corrected copy and every converted store to the original.
Create each store outside the timed interval.

```sh
ms_trial_convert to-msv4 vla-topo.ms vlatopo10x24.msv4 \
    --workers 4 --chunk-times 10 --chunk-channels 24 --codec blosc \
    --accept sigma,rowflags,flagcategories,tables,columns
```

Repeat with 32, 64 and without `--chunk-channels` for the original full
width. The converter used Blosc LZ4. Each conversion carried 130,923
samples through five batches in a single partition. See the record for
the declared metadata losses, row flag folding and conversion times.
Conversion itself took 20.56 s at width 24 and 4.38 s at full width.

| Workload | Chunk channels | MSv2 wall (s) | MSv4 wall (s) | MSv4 peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Continuum | 24 | 0.830 | 0.816 | 249 |
| Continuum | 32 | 0.837 | 0.819 | 253 |
| Continuum | 64 | 0.836 | 0.848 | 257 |
| Continuum | 512 | 0.880 | 1.221 | 404 |
| Cube | 24 | 4.745 | 4.719 | 317 |
| Cube | 32 | 4.939 | 5.049 | 318 |
| Cube | 64 | 5.125 | 5.033 | 321 |
| Cube | 512 | 4.721 | 5.066 | 369 |

At 24 channels the block mean differences were −3.5%, −1.3%, +0.6%
for continuum and −2.5%, −0.4%, +2.5% for the cube. All three full-width
blocks were slower on both workloads. These measurements only support
the narrower layout for the measured selection. They leave the original
full-width [#1016](https://github.com/bglenden/casa-rs/issues/1016)
performance gap open.

### What changed in the reader

In a separate `sample` trace on the release baseline `896d98d2f`,
147 of 148 survey samples on the 32-channel cube were in
`Msv4Cursor::decode_batch`, including 104 in Blosc and 20 in slice
copying. A survey must distinguish acquired rows from stored padding
even when all weights inside the user's selection are NaN.

The [shared survey](../../../../libs/imaging/casa-imaging/src/compile/survey/padding.rs)
probes one natural channel block when only weights are required.
A finite weight in any correlation of each sample proves that every
row is occupied. It can then read just the coordinates. If a single
sample is ambiguous, the full weight survey restarts, including
channels outside the selection. UVW and flag surveys keep their
original reads. The probe drops its traversal before the next read
and reuses the admitted batch buffers and decode lanes. It retains
zero additional bytes per sample, time or channel. The existing
reservation covers both traversals separately. The
[regressions](../../../../libs/imaging/casa-imaging/src/compile/survey/tests.rs)
exercise dense grids, padding, a finite zero weight only in the last
channel and the bounded batch plan.

With identical 32-channel chunks, median preparation fell from 106 to
34 ms for continuum and 229 to 50 ms for the cube. These are stage
medians from two campaigns. The end-to-end comparison above uses MSv2
controls within each pair. A single 512-channel physical chunk offers
no smaller block for the probe. Reading 24 channels still entails
decoding the wide slabs and copying the selection during the imaging
passes. The major passes alone measured 0.538 vs 0.756 s for continuum
and 2.846 vs 3.043 s for the cube.

## CPU and Metal pairs

The [ALMA continuum](../workloads/b10-mosaic-mfs-alma-1024-clean.json)
and [ALMA cube](../workloads/b11-mosaic-cube-alma-1024-clean.json)
use `wave1-alma-mosaic-small.ms`, all seven fields, SPW 0, 16 output
channels combined or imaged separately and 1024² pixels. B10 completes
11 major passes and 500 iterations. B11 completes two passes and 800
iterations. CPU uses f64 grids and Metal uses f32. Each cell gives
A then B. Times and CPU cycles are medians, RSS is the highest measured
value for the arm.

| Case | A / B | Wall (s) | User (s) | CPU cycles (billions) | Peak RSS (MiB) |
| --- | --- | ---: | ---: | ---: | ---: |
| VLA cube | CPU 1 / CPU 4 | 4.897 / 3.903 | 4.38 / 4.52 | 15.35 / 15.99 | 324 / 350 |
| VLA cube | CPU 4 / Metal 4 | 4.181 / 3.789 | 4.73 / 3.61 | 16.00 / 12.48 | 350 / 682 |
| B10 | CPU 1 / CPU 4 | 27.791 / 12.316 | 28.78 / 31.26 | 100.06 / 105.83 | 232 / 295 |
| B10 | CPU 4 / Metal 4 | 11.413 / 11.261 | 30.81 / 10.77 | 101.96 / 29.52 | 293 / 344 |
| B11 | CPU 1 / CPU 4 | 13.733 / 7.493 | 12.16 / 14.50 | 44.55 / 50.61 | 789 / 808 |
| B11 | CPU 4 / Metal 4 | 7.792 / 10.895 | 14.55 / 11.89 | 51.18 / 39.91 | 807 / 1654 |

On the VLA cube Metal saved about 9% wall time. On B10 its advantage
was small. On B11 the extra time was concentrated in the major cycles
(4.459 to 6.234 s) and writing products (2.218 to 3.488 s). All three
blocks showed the slowdown. [#802](https://github.com/bglenden/casa-rs/issues/802)
owns the automatic backend and worker choice.

## Independent products

The four CASA 6.7.6.14 references used the workload requests and the
same inputs. Single CASA times inside the benchmark were 3.076 s for
VLA continuum, 7.381 s for VLA cube, 46.807 s for B10 and 40.645 s for
B11. These are reference timings with a different startup boundary.

All 27 full-array comparisons passed the workload contracts. All 209
product pairs matched in topology, validity masks and finite locations.

| Comparison | Pairs | Products | Largest normalized RMS |
| --- | ---: | ---: | ---: |
| Native against CASA | 11 | 89 | 1.72e-6, VLA continuum PSF |
| Four workers against one, CPU or Metal | 6 | 50 | 1.21e-6, VLA cube PSF |
| Corrected MSv2 and four MSv4 stores against original | 10 | 70 | 1.38e-11, cube residual |

All VLA continuum format comparisons had zero pixel difference. The
cube comparisons met the same science gate with a small nonzero residual
difference. The record retains these measurements per product.

## R1.1 decision

On 2026-12-15 the owner accepted the opt-in 10-time × 24-channel
layout for these selections. It meets the MSv2 timing target within
the observed variation. Conversion cost is separate. Keep the default
layout and concurrency unchanged. The full-width continuum and cube
slowdowns remain tracked in [#2790](https://github.com/bglenden/casa-rs/issues/2790).
