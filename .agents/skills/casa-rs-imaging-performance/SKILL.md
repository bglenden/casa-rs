---
name: casa-rs-imaging-performance
description: Diagnose and improve native CASA imaging performance, resource use and scientific parity.
---

# casa-rs imaging performance

## Find the cost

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

Compare builds with the same FFTW and compiler settings. The FFTW version
alone gives no SIMD assurance. Check the resolved library from the build
script and the relevant codelets. Record the chosen backend and grid
precision from the run summary. Match work and timed boundaries, including
major-cycle counts, cache state and publication. To assess serial cost,
use one worker and report CPU time beside elapsed time. When noise obscures
a result, alternate parent and candidate on a quiet host with cooldowns.

## Preserve the result

Use [TESTING.md](../../../TESTING.md) for the acceptance tiers and evidence
requirements. Investigate the first divergent operator or product in both
implementations. Compare required products, masks, WCS, beams and
normalization against CASA. Use common image scales and show structured
differences as well as scalar errors. Leave respected rounding differences
within the approved tolerances.

Measure retained allocation and peak footprint against the phase's
`peak_reserved_bytes`. On macOS, footprint can trail a free by about a
second. Check live ownership at phase boundaries before attributing an
overrun. Preserve counting laws for worker memory, cube spill and decoded
batches. Use an identified evidence-only build for forced budget cases.

Report the measured boundary, before and after, scientific check and
remaining limit. Use the complete workload for an end-to-end claim and
CASA's own products and timing for representative acceptance.
