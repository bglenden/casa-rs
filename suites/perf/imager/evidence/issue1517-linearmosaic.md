# Standalone linear mosaics on Apple M2

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 1517](https://github.com/bglenden/casa-rs/issues/1517) ·
[Measurements and per-image verdicts](artifacts/issue1517-linearmosaic.json) ·
[CASA investigation](<../../../../docs/CASA (C++) bugs.md#linear-mosaicking-loses-coverage-on-the-same-sky-grid>)

## Reproduce the comparison

Use the CASA 6.7.6.14 interpreter with the release build of `casars` on
its import path and the two pointings under `unittest/linearmosaic`.

```sh
"$CASA_RS_CASA_PYTHON" tools/casa-compat/linearmosaic_oracle.py \
    --casatestdata "$CASA_RS_TESTDATA_ROOT" --out target/linearmosaic-comparison
```

The [comparison](../../../../tools/casa-compat/linearmosaic_oracle.py)
runs the five unmodified upstream test methods on both engines, retaining
their products. It checks all three planes of the signal, weight and
Sault images against an independent double-precision weighted sum.
It checks masks, units and coverage separately. A raw CASA difference
is recorded even when the direct comparison passes.

Both engines pass the five test methods. The native products have exact
nonzero support and a worst normalized RMS of 5.836e-8 against the direct
sums. All 15 raw comparisons differ in values, masks or units. CASA loses
3,294 covered pixels in each fresh mosaic. In the incremental run the
stored weights agree exactly, but the inherited input mask hides 156,155
pixels of positive weight. Changing just the output longitude by one turn
in the CASA regridding control recovers all valid input samples. Forcing
interpolation loses samples again. The original comparisons remain visible.

## Timing

On the 24 GB M2, run each suite in a fresh process with local inputs,
first one warm-up per engine, then ABBA, BAAB and ABBA. A is native.
The first three time columns are medians over six runs of the sum of
the five test bodies. Peak RSS and cycles from macOS `time -l` include
interpreter startup and fixture handling. The array comparison is separate.

| Engine | Wall s | User s | System s | Peak RSS MiB | Cycles (billions) |
|---|---:|---:|---:|---:|---:|
| Native | 1.231 | 2.135 | 0.267 | 245.3 | 19.96 |
| CASA 6.7.6.14 | 4.773 | 3.363 | 0.420 | 385.8 | 25.81 |

The native suite took 26% of CASA's wall time. The API tests alone do
not check the coverage loss outside their sampled pixels.

## R1.1 decision

On 2026-12-15 the owner accepted retaining all valid coverage on
equivalent sky grids, recomputing the accumulated mask and retaining
the signal unit. The independent coadd and the controlled longitude
shift above distinguish these CASA defects from numerical roundoff.
The original CASA comparisons remain available.
