# Synthesis tools and joint SDINT on Apple M2

The [seven-tool example](../../../../frontends/casars-python/examples/synthesis_cycle.py)
took a median 0.669 s with casa-rs and 0.423 s with CASA when it cleaned,
predicted visibilities and regridded. Stopping on the initial image took
about 0.35 s in either implementation. The three-channel joint SDINT cube
took 4.53 s with casa-rs and 8.74 s with CASA.

These measurements complement the [first implementation wave](https://github.com/bglenden/casa-rs/pull/2731),
[MS timing follow-up](https://github.com/bglenden/casa-rs/issues/2761) and
[paired coverage and limits](../../../../resources/casa-compat/upstream-plot-imaging-tests/README.md#r11-synthesis-coverage)
for [#2699](https://github.com/bglenden/casa-rs/issues/2699).

## Results

The [individual calls](artifacts/issue2699-synthesis.json) include build
and input hashes, user and system CPU time, cycles, instructions and stop
conditions. The paired columns below give CASA first, then casa-rs. The
baseline was the release extension used for #2782 at `bc0a5c08c` (two
calls per engine). The candidate includes the shared density exchange
and lock-free reservation counter at `1d5c22b55` (six calls per engine).
The earlier build already supported these examples. Neither example
uses partitioned density images.

| Case | Baseline wall (s) | Candidate wall (s) | Candidate user (s) | Candidate system (s) | Candidate cycles (billions) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Three CLEAN iterations | 0.438 / 0.677 | 0.423 / 0.669 | 0.128 / 0.100 | 0.124 / 0.225 | 0.837 / 1.056 |
| Initial threshold stop | 0.363 / 0.370 | 0.358 / 0.350 | 0.091 / 0.055 | 0.100 / 0.133 | 0.634 / 0.614 |
| Joint cube | 8.895 / 4.482 | 8.742 / 4.526 | 6.588 / 4.084 | 1.456 / 0.210 | 26.166 / 14.446 |

All columns are medians. The short CLEAN case was 58% slower than CASA.
The gap appears when the example also performs the minor cycle, writes
predictions and runs another major cycle. The paired measurement cannot
attribute it to one of those operations. The first native call took
2.552 s, with 0.392 s of process CPU. The other five took 0.532–0.744 s.
All six are included. For the joint cube the first native call in each
process took 5.72–5.77 s and the second 3.27–3.34 s. Instructions also
fell from about 97 billion to 47 billion. Report both when estimating a
single invocation. These short samples do not establish small changes
in speed between builds.

## Reproduction

Use the release Python extension and CASA 6.7.6.14 in the same arm64
Python 3.12.4 process on macOS 27.2.1. The host was a 24 GB Apple M2
with the data on an external SSD. Stage `unittest/vishead/ngc5921.ms`
and the four `unittest/sdintimaging/papersky_standard.*` inputs named in
the record under `CASA_RS_TESTDATA_ROOT`. Use the normal thread and
memory defaults. Run the [driver](../../../../tools/casa-compat/benchmark_synthesis.py)
in a fresh process for each trial.

```sh
for trial in 1 2 3
do
    "$CASA_RS_CASA_PYTHON" tools/casa-compat/benchmark_synthesis.py \
        "target/synthesis-$trial"
done
```

Each process ran CLEAN, the threshold stop and the joint cube in that
order. Each case ran CASA, casa-rs, casa-rs, CASA with no warm-up. Times
exclude imports, hashing and the independent checks. The duration of the
example includes its own MS copy and tool teardown. The SDINT timer
covers the task on a separate staged MS per call. The driver checks
the input hashes again after each trial. File caches were uncontrolled.

The tool example selects field 0 and channels 3–6, makes a 32×32 Stokes I
continuum image with natural weighting and uses thresholds of 0 and 1 Jy.
The paired assertions compare iteration records, reopened products, masks
and nonzero selected predictions when CLEAN runs. The CASA arm opens the
store by name to avoid its borrowed-handle teardown bug. The native arm
also exercises the store handle. The SDINT test images three 800×800
planes with seven scales. Both engines reported 150 iterations, two major
cycles and stop code zero. The joint checks cover seven summary fields,
coordinates, channel beams, masks and five arrays at 0.001 normalized RMS.
All pairs passed the same assertions as the corresponding Python tests.
