# IRC+10216 prior calibration and transform

Truth class: historical evidence
Last reality check: 2026-12-05
Verification: same-input CASA 6.7.6.14 and native replay, with independent CASA table readback

This rerun uses the public `TDRW0001_10s.ms.tgz` data from the Wave 4
workflow. The SHA-256 is
`96292e62103b51a456e9a6620ffab54ca00785448935122eaf714aa5b21308cb`.
The two published manual flag selections precede the replay. Both
providers use the same CASA-generated antenna position, gain efficiency
and opacity tables so the `applycal` comparison isolates application of
the priors. [Public archive](https://casa.nrao.edu/Data/EVLA/IRC10216/TDRW0001_10s.ms.tgz) · [Historical setup](https://github.com/bglenden/casa-rs/blob/f08071fbb/scripts/run-vla-irc10216-issue121.sh).

The selected field is `1`. Apply uses `applymode="calonly"`,
`calwt=False` and `interp=["","nearest","nearest"]`. Transform
materializes `datacolumn="corrected"` as `DATA`, with
`spw="0:7~58"` and `reindex=False`. Each timed Python trial starts
from a separate clone of the prepared MS. Task imports, clone creation
and output comparisons are outside the task timers.
[Historical Wave 4 replay](https://github.com/bglenden/casa-rs/blob/f08071fbb/scripts/run-vla-irc10216-issue123.sh).

## Task timings and scientific agreement

The machine was a Mac mini with an Apple M2. The native optimized
Python extension was based on `f7b7c9879` with an EVLA X-band imaging
beam patch that was outside the calibration and transform paths. The
extension SHA-256 was
`cc265e707eeee8b80657565204c3842522509f604eb56358ceef23ba4e225d3d`.
CASA and native tasks ran in CASA, native, native, CASA order. Filesystem
cache state and background activity were uncontrolled.

| Task | CASA seconds | Native seconds | Selected rows | Compared complex values | Normalized RMS |
| --- | ---: | ---: | ---: | ---: | ---: |
| Prior apply | 10.392, 11.112 | 7.000, 5.612 | 336,984 | 86,267,904 | 1.4730e-7 |
| Selected transform | 1.264, 1.339 | 1.424, 1.252 | 168,492 | 35,046,336 | 1.4787e-7 |

Numbers within a table cell are in that provider's run order. Both
trials agreed on flags, timestamps, UVW and antenna ordering exactly.
The selected data in this case was unflagged. The apply comparison's
maximum complex absolute error was `2.0945e-7`. The transform
comparison's was `1.8849e-7`.

A separate native apply profile recorded 4.756 s in the apply plan
inside an 8.649 s path call. The plan spent 0.906 s fetching rows,
3.309 s in row computation and 0.461 s writing them back. Calibration
table load took 0.015 s. Row computation included 0.084 s setup,
0.379 s lookup, 0.622 s coordinate-dependent grid computation, and
2.056 s in fast gain application. The profile was separate from the
timed comparison. The earlier CASA source shows the corresponding
`Calibrater::correct2` and `VisEquation::correct2` paths using a
`VisBuffer2` for correction. The buffer writes corrected data back
through the iterator. The source marks weights for writeback only
when `calwt=True`. The native profile's largest measured plan term
was row computation. [CASA Calibrater](https://github.com/radio-astro/casa/blob/master/code/synthesis/MeasurementComponents/Calibrater.cc#L1086) · [CASA VisEquation](https://github.com/radio-astro/casa/blob/master/code/synthesis/MeasurementEquations/VisEquation.cc#L233).

## Transform read batches and write costs

The two optimized CLI builds were pinned main `f7b7c9879` and the
bounded-read patch `d6aa01b8e`. Both carried identical scratch
timing counters around the array-block fetch and the row transform
and output staging. The counters only accumulate time. The SHA-256
identities were
`dae0715ec417270041aac8b507eb7138324812fca876ded1a8bc81ccb4d24c40`
for main and
`f0dfd6f82c1f4605fc8dbca19001550b9574d0910eccb1116c8d3a363f70dbfb`
for bounded reads. The runs used the first native trial's calibrated
MS, the same selection and fresh output paths. [Bounded-read patch](https://github.com/bglenden/casa-rs/pull/2652).

| CLI build | Wall seconds | Peak RSS bytes |
| --- | ---: | ---: |
| Pinned main | 2.24, 1.23 | 680,607,744 and 678,625,280 |
| Bounded reads | 1.81, 1.19 | 142,082,048 and 144,818,176 |

The sequence was main, bounded, bounded, main. The timing ranges
overlap. Peak RSS dropped by about 79% in both bounded samples.
The independent CASA readback found exact native DATA and metadata
in all four timed outputs and both profiled outputs. Compared with
the CASA task's output, the same 35,046,336 visibilities reproduced
the `1.4787e-7` normalized RMS. The 20 checked MAIN metadata and
flag columns and eight spectral-window values matched CASA exactly.
The MAIN checks include row keys, timestamps, UVW, weights and sigmas.

One additional debug run per build gave the following stage times.
The writer's telemetry is contained within the stage timers.

| Phase | Pinned main (s) | Bounded reads (s) |
| --- | ---: | ---: |
| Select rows | 0.048 | 0.048 |
| Sort selected rows | 0.037 | 0.037 |
| Load scalar column overrides | 0.113 | 0.113 |
| Read visibility and other MAIN arrays | 0.190 | 0.166 |
| Transform and stage MAIN arrays | 0.670 | 0.634 |
| Save and finalize MAIN | 0.133 | 0.125 |
| Update spectral window | 0.005 | 0.005 |
| Writer assembly, all columns | 0.029 | 0.027 |
| Writer writes, all columns | 0.392 | 0.375 |
| Writer writes, DATA only | 0.371 | 0.354 |

Each build staged 280,949,760 DATA bytes according to the writer.
The historical CASA `MSTransformManager` writes selected planes
and slices through the output array columns. The native transform
materializes selected arrays in batches, visits each output row and
stages changed columns before finalization. The observed profile
concentrates the remaining native cost in the transform/stage loop
and its DATA writes. These replicated task times do not establish
a persistent speed difference relative to CASA.
[CASA MSTransformManager](https://github.com/radio-astro/casa/blob/master/code/mstransform/MSTransform/MSTransformManager.cc#L7785).

## Continuum residual check

CASA `uvcontsub` used its `casacore` fit method with
`fitspec="0:0~7;44~51"`, `fitorder=0` and `datacolumn="data"`
on the CASA transform. The bounded native CLI used
`mstransform --douvcontsub --fitspw '0:0~7;44~51' --fitorder 0`
with `datacolumn=data`, `reindex=false` and field `1` on the
native transform. Both published separate output MSs. CASA readback
found the same metadata and flags exact, and normalized RMS
`1.5246e-7` over all 35,046,336 selected complex values. The
worst absolute complex error was `2.1335e-7`. These direct fits
were single trials through different task surfaces.

## Native-endian DATA row writes

The streamed tiled writer now passes native-endian complex rows directly
to the tile writer. Rows in the opposite byte order still use component
encoding. The two Apple M2 release builds used main `10c5a7804` and that
commit plus the writer change. Their SHA-256 hashes were
`be9a2f59c224dffa4dfbd5af2a3e3acfbd0d23aebc47d75d7f233c6c8218560d`
and `857bfc353cd426d4bcf0213d8f8c583eded6951ad6ab5b3d99ab68f3e4d6b73c`.

In eight alternating native CLI runs, the first sample per build took
2.51 and 1.23 s. The remaining three samples per build took 0.87–0.88 s
on main and 0.84–0.85 s with the change. The DATA assembly counter went
from 10.1–10.8 ms to zero across those warm samples. The writer still
staged 280,949,760 DATA bytes, with 134.3–143.3 ms of DATA write time on
main and 134.6–138.5 ms with the change.

A second run alternated CASA 6.7.6.14 and both native executables on
the same calibrated input and fresh output paths. It measured the CASA
task call and the native transform's internal reporting interval. Native
CLI wall time includes about 15 ms of additional process and task
overhead. Filesystem cache state and background activity were uncontrolled.

| Provider | Task seconds in provider order | Median seconds |
| --- | ---: | ---: |
| CASA | 0.876, 0.830, 0.837, 0.843 | 0.840 |
| Native main | 0.865, 0.890, 0.886, 0.873 | 0.880 |
| Native-endian writer | 0.861, 0.867, 0.863, 0.860 | 0.862 |

The candidate was 22 ms slower than CASA by the median task time.
In a separate debug-log run the candidate took 45 ms selecting rows,
35 ms sorting, 128 ms loading scalar overrides, 579 ms reading,
transforming and staging channels, and 50 ms finalizing MAIN.
Earlier counters above separate visibility reads and row staging.
The remaining candidate cost is concentrated in channel processing
and output staging.

On the shared calibrated input, independent CASA table readback found
exact DATA, flags and checked metadata in the two native outputs and
the CASA transform across all 168,492 rows and 35,046,336 complex values.
With the same order-zero continuum fit, both native residuals matched
exactly. Compared with CASA, normalized RMS was `2.75e-8` and the peak
complex absolute error was `3.33e-8`, with exact checked metadata.

## Scalar batches

The transform now stages the streamed scalar columns for one row batch
before reading the next batch. This reuses decoded sibling columns from
IncrementalStMan. Batch sizing targets 32 MiB for fixed-size decoded
values and row bookkeeping, within the admitted row count.

On four alternating Mac mini samples per native build, the IRC+10216
median peak RSS dropped from 144.8 to 138.7 MB. The scalar-loading stage's
median dropped from 119.5 to 112.5 ms. A separate `split` comparison on
the public 193,050-row CAS-7841 MeasurementSet gave median scalar-stage
times of 137.0 and 128.5 ms and median peak RSS of 152.0 and 151.5 MB.
Its task medians were 1.736 and 1.764 s, with overlapping ranges.
Independent CASA readback found all 24 CAS-7841 MAIN columns and all 22
IRC+10216 MAIN columns identical between the two native builds.

The following IRC+10216 trials used the same calibrated input, one warmup
per provider, fresh output paths, and no native debug logging. The native
builds were main `a892f0054` and main plus scalar batching. The measured
task interval excludes Python imports on the CASA side and CLI startup
on the native side. The median CLI wall time with scalar batching was
0.849 s.

| Provider | Task seconds in provider order | Median seconds |
| --- | ---: | ---: |
| CASA 6.7.6.14 | 0.827, 0.833, 0.830, 0.828, 0.827, 1.143 | 0.829 |
| Native main | 0.834, 0.854, 0.826, 0.832, 0.829, 0.845 | 0.833 |
| Native scalar batching | 0.818, 0.818, 0.817, 1.091, 0.856, 0.850 | 0.834 |

The quiet task medians were within 5 ms. The separate instrumented set
with debug logging gave medians of 1.096 s in CASA, 1.089 s on native
main and 1.040 s with scalar batching. Filesystem cache state and
background work were uncontrolled in both sets. At this sample size the
relative timing depends on the run. [Scalar read follow-up](https://github.com/bglenden/casa-rs/issues/846)

The apply and transform performance follow-ups are
[#154](https://github.com/bglenden/casa-rs/issues/154) and
[#155](https://github.com/bglenden/casa-rs/issues/155).
