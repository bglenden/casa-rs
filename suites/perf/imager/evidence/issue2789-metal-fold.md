# Metal gridding on the September C-array cube

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 2789](https://github.com/bglenden/casa-rs/issues/2789) ·
[Original L1 stop](issue827-cube-controls.md#l1-forecast-stop-and-bounded-controls) ·
[Timing records](artifacts/issue2789-probes.json) ·
[Science records](artifacts/issue2789-science.json)

The old Metal backend visited the entire padded grid after every batch
to combine the high part of each sum with its two rounding corrections.
At 128 channels that step accounted for 9.33 of 10.10 summed GPU seconds.
Restricting it to the region that could receive a contribution reduced it
to 0.059 seconds. These timings use smaller selections. The subsequent
[512-channel comparison](issue827-l1.md) completed all 14 passes and
failed the raw model and residual checks. The owner accepted the
[specific exceptions for R1.1](issue827-l1.md#r11-decision).

## Work and memory

[Record preparation](../../../../libs/imaging/casa-imaging-metal/src/records.rs)
clips the convolution support to the tile and merges its bounds across
samples and ring slots. After the last spread, the
[backend](../../../../libs/imaging/casa-imaging-metal/src/backend/compensation.rs)
issues the [fold kernel](../../../../libs/imaging/casa-imaging-metal/src/kernels.metal)
over that rectangle for every local plane, polarization and active term.
A batch with no valid taps needs no fold. The operation still runs once
per nonempty apply, with the same compensated arithmetic and queue ordering.

Three complex f32 arrays occupy 24 bytes per allocated cell. One fold
reads and rewrites 48 logical bytes per visited cell. Sum the following
over all owners and applies, including data and PSF separately.

- Previously, visits per apply were padded area × local planes × polarizations × allocated terms.
- Now they are rectangle area × local planes × polarizations × active terms.
  The worst case still covers the whole allocation. The rectangle can
  include untouched pixels between samples.

No per-sample or per-cell storage was added. Each bound uses 16 stack
bytes. Inline constants grow from 8 to 32 bytes per fold command. Each
backend adds 32 bytes of counters on this host. Grid reservations, ring
depth, worker admission and precision policy are unchanged. Logical bytes
describe the kernel's accesses. Physical bandwidth was not measured.

## Conditions and reproduction

Apple M2, 24 GB, external SSD, release `casars-imager`, FFTW NEON
(80 `n1fv_` symbols), automatic memory, Metal f32. File cache uncontrolled.
No convolution cache. The measured source was `ff28bb01e` (pinned), plus
the instrumentation in `7ec524b51` (timed), then the bounded fold in
`a33c7378e` (bounded). The timing records include the two patch hashes,
all three executable hashes and the original launch digest.

Use the [frozen arguments](artifacts/issue827-l1-diagnostic.json) for the
September 24 input. Keep field 0, natural weighting, Stokes I, standard
gridding, 0.06 arcsec cells and a linear LSRK grid starting at 44 GHz
with 2 MHz increments. For the short probes set `--timerange '<2014/01/01/06:53:58.770'`
(96 times, 33,696 rows), `--niter 0 --nmajor 0 --metal-stage-timing`,
`--nchan N --spw 0:0~N` for the extra interpolation channel, and the
listed `--imsize`. Retain the mask for the channel sweep and remove it
throughout the width sweep. Limit each process to 300 s. Each initial
pass processed 2 × 33,696 × N samples. Use `--parallel` for W4 and omit
it for W1.

Each row below compares timed → bounded with four workers. The first
four rows use the mask. The last three vary image width with a constant
4,313,088 samples. The padded widths are 320, 640 and 1250.

| Width | Channels | Applies per owner | Logical GB | GPU spread s | GPU fold s |
|---:|---:|---:|---:|---:|---:|
| 1024 | 16 | 4 | 9.60 → 0.070 | 0.192 → 0.119 | 0.188 → 0.004 |
| 1024 | 32 | 6 | 28.8 → 0.187 | 0.159 → 0.195 | 0.570 → 0.006 |
| 1024 | 64 | 12 | 115.2 → 0.597 | 0.385 → 0.378 | 2.186 → 0.015 |
| 1024 | 128 | 24 | 460.8 → 2.351 | 0.774 → 0.723 | 9.327 → 0.059 |
| 256 | 64 | 12 | 7.55 → 0.053 | 0.338 → 0.337 | 0.136 → 0.013 |
| 512 | 64 | 12 | 30.20 → 0.173 | 0.317 → 0.358 | 0.645 → 0.013 |
| 1024 | 64 | 12 | 115.2 → 0.597 | 0.416 → 0.341 | 2.568 → 0.023 |

GPU timings sum Metal command durations across owners and can overlap.
At 128 channels the summed host wait fell from 14.34 to 2.14 s.
Copies into shared memory, a subset of host preparation, took 0.021
and 0.009 s. These timers overlap with execution. The automatic planner
split 128 channels into 107 + 21 and 101 + 27 respectively. Both runs
made 24 applies per owner. These single runs identify the scaling cost.
Use the repeated fixed-shape comparisons below for elapsed time.

## Paired process timings

The masked 64-channel selection used one wave in both builds. At each
worker count the order was ABBA, BAAB, ABBA with A pinned and B bounded,
one imager at a time. Medians use six processes per build from
`/usr/bin/time -lp` and the stage summaries. RSS is the sampled peak.
W4 used three grid owners and a producer.

| Workers | Build | Wall s (range) | User s | Billion cycles | Peak GB | Major s | Accumulation s |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | A | 13.245 (13.13–13.78) | 8.465 | 37.745 | 5.670 | 6.608 | 4.2 |
| 1 | B | 10.845 (10.81–11.01) | 7.270 | 31.059 | 5.742 | 4.265 | 0.2 |
| 4 | A | 10.315 (9.94–11.15) | 8.940 | 37.180 | 5.551 | 4.313 | 1.5 |
| 4 | B | 9.290 (9.16–9.75) | 8.435 | 34.353 | 5.551 | 3.510 | 0.3 |

Median elapsed time fell 18.1% at W1 and 9.9% at W4. Adjacent A runs
in BAAB differed by 0.54 and 0.55 s respectively. The first A/B pair
at each worker count and B across W1/W4 had zero normalized RMS, mask
mismatches and finite-position mismatches on all six products (image,
residual, model, PSF, PB and sumwt).

## Larger controls and full-run preflight

With all 4,094,064 rows and the same 64 channels, the initial pass
completed in 28.89 s. The three owners each made 1,428 applies. The
device visited 1,885,144,150 cells in folds and spent 2.26 summed seconds
folding and 40.71 spreading. A second process with the original iteration
budget and `--nmajor 1` took 28.62 and 23.09 s for its two major passes.
It performed 1,792 minor iterations. The processes took 34.89 and 62.72 s
overall, under limits of 240 and 270 s. Prediction, placement,
accumulation and transform times are in `full_row_diagnostics`.

The same bounded-fold binary also completed the masked three-channel
turnaround on the full row selection in 10.835 s, three major passes
and 552 minor iterations. All nine checks against the original CASA
products passed. Worst normalized RMS was 2.66e-6. Masks, topology and
direction coordinates agreed. Both beam errors were below 1.1e-7.

Preflight verified the executable, input, mask, all seven frozen product
trees and the turnaround binding. The original full launch targets
14 passes including initial gridding with a 30,500 s hard limit, 19 GiB
RSS, 25 GiB free disk floor and 3 GiB swap growth limit. CASA used
2,164,584 iterations and 21,622.75 s. The small controls cannot measure
the cost of that CLEAN history, the full wave plan or product comparison.
The [guarded run](issue827-l1.md#matched-timing) measured the per-pass
ratio separately.

## Regression checks

The Apple silicon run passed four Metal unit and 27 API tests with two
ignored qualification cases. Three allocation checks interfered when
run concurrently in one test process. All passed with
`--test-threads=1` isolating the process-wide counters. Coverage includes
the #991 precision and chunk tests, clipped bounds, and exactly 49
folded cells for the repeated 7 × 7 PSF footprint. All 44 runtime pass
laws, four Metal application comparisons and 295 CLI T1 tests passed.
The Metal crate passed Clippy with warnings denied. The Rust commands
used the release profile on the M2.

```sh
cargo test --release -p casa-imaging-metal --lib --test api -- --test-threads=1
cargo test --release -p casa-imaging-runtime --test api pass_laws
cargo test --release -p casa-imaging --test api continuum_application::metal:: -- --test-threads=1
cargo test --release -p casars-cli --no-default-features --features imaging --test t1 -- --test-threads=3
cargo clippy --release -p casa-imaging-metal --all-targets --no-deps -- -D warnings
```

The frozen IF-8 fixtures cover 37 Metal rows (320 product entries) and
three CPU f64 controls. All CPU controls passed, worst normalized RMS
0.000332. Of the Metal rows, 33 passed the raw comparison with worst
normalized RMS 2.38e-5 and worst sumwt error 1.95e-7. Four raw exceptions
remain visible in the science records.

- Both MAW MT-MFS cases have weak `.weight.tt1` normalized RMS 0.00155.
  Both pass the [existing weak moment rule](issue653-metal.md#frozen-if-8-comparisons).
  Relative to TT0, L2 error is 2.39e-9 and peak error 2.77e-8.
- `point-cube-briggs-global` has seven agreeing products. Both binaries
  omit the [CASA density intermediate](<../../../../docs/CASA (C++) bugs.md>)
  `.gridwt`. Its missing entry is still counted.
- On symmetric `point-mtmfs` both Metal builds produce identical TT0 and
  TT1 models. At zero-based array index (47, 50), Metal puts a TT1
  component of −0.002656352 and CASA puts zero. At (53, 50) CASA puts
  −0.002656345 and Metal puts zero. The science record lists x, y, CASA,
  pinned and bounded values in that order. The TT1 residual difference
  is 0.03063 and 20 alpha mask pixels differ. The restored TT0 and TT1
  errors are 0.0000321 and 0.000224. The pinned CPU run also chose the
  other side of the tie. Under the [existing decision](https://github.com/bglenden/casa-rs/issues/654#issuecomment-6086084022)
  the symmetric fixture is diagnostic. All three replacement fixtures
  (`twopoints-mtmfs`, `twopoints-mtmfs-multiscale`, `ep-multiscale`)
  passed with worst normalized RMS 5.37e-6.
