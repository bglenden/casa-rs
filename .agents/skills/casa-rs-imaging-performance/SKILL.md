---
name: casa-rs-imaging-performance
description: Diagnose and improve native CASA imaging performance, resource use and scientific parity.
---

# casa-rs imaging performance

## Find the cost

Start with the failing workload and its acceptance metric. Check the
[imaging tiers](../../../TESTING.md#imaging-tiers-and-evidence) and the
[benchmark runners](../../../suites/perf/imager/README.md). Reuse a frozen
CASA reference only after matching its input, selection, imaging parameters
and product identities. Distinguish a resource probe from a science comparison.

Follow the executing path to its hot loop. Count work per sample, cell,
block and pass. Check allocations, copies, indexing, decoding, repeated
geometry and I/O. Bind facts at their valid scope and reuse shared
numerical primitives on array views.

Use the [foundation results](https://github.com/bglenden/casa-rs/issues/648)
and [baseline notes](https://github.com/bglenden/casa-rs/issues/659) before
repeating a retired experiment. Escalate from an existing focused check
to a mode-faithful run as needed. Hold significant field and pointing
coverage for mosaics, widefield geometry for W/AW, and spectral behavior
for cubes. Small diagnostic cases help localize a cost.

## Compare equivalent work

For native A/B comparisons, prebuild casa-rs release binaries with matched
compiler settings. For CASA reference timing, use only the official prebuilt
pinned CASA release, not a local source build; follow the
[reference binary policy](../../../TESTING.md#casa-reference-binaries-for-performance-measurements).
Local CASA builds can supply diagnostic comparisons, not reference timings. Set
`IMAGER_BENCH_PREBUILT=1` to keep Cargo checks outside timed runs.
Record revisions, diagnostic patches, the linked FFTW library and its
SIMD codelets. Check the actual backend, precision, workers and memory
policy in each summary.
For Metal, confirm device execution on Apple silicon. A missing-device
skip can pass the test suite. Check the public workload as well as the
kernel tests because a gridder can still refuse the requested backend.

Match selected samples, major cycles, cache state and publication boundaries.
Use `--nmajor` for matched-pass timing when needed and report the uncapped
stopping behavior separately. Use the alternating comparison runner on a
quiet host for baseline and candidate builds. Measure A/A noise and use
at least three measured ABBA/BAAB blocks. Report paired wall time, peak
RSS, user CPU time and cycles. Identify unavailable counters. Include one
worker alongside four-worker results. A missing science verdict leaves
a performance claim inconclusive. The product comparator needs CASA
Python even when reusing frozen products.

Before launching a performance run projected over 30 minutes, follow
[the long-run protocol](../../../TESTING.md#long-performance-runs) for the
turnaround check, exclusive host, launch receipt, resource ceilings and
progress forecast. Reserve runs over 90 minutes for final evidence.

## Preserve the result

Use [TESTING.md](../../../TESTING.md) for the acceptance tiers and evidence
requirements. Investigate the first divergent operator or product in both
implementations. For CLEAN, compare the dirty residual, PSF and weights
before tracing the first different component. Regrid an identical model
to separate component selection from prediction and gridding. Verify a
saved checkpoint against the live state before claiming an exact replay.
Keep independent measurements visible alongside diagnostic controls.
Compare required products, masks, finite locations, WCS, beams and
normalization against CASA. Use common image scales and show structured
differences as well as scalar errors. Keep the agreed tolerances and record
any approved exceptions with their measured bounds.

Measure retained allocation and peak footprint against the phase's
`peak_reserved_bytes`. On macOS, footprint can trail a free by about a
second. Check live ownership at phase boundaries before attributing an
overrun. Preserve counting laws for worker memory, cube spill and decoded
batches. Use an identified evidence-only build for forced budget cases.

Report the measured boundary, before and after, scientific check and
remaining limit. Use the complete workload for an end-to-end claim and
CASA's own products and timing for representative acceptance.
