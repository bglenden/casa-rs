# Full-band 63-field VLASS run

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 827](https://github.com/bglenden/casa-rs/issues/827) ·
[Earlier one-worker result](https://github.com/bglenden/casa-rs/issues/625) ·
[Requests, identities, counters and comparisons](artifacts/issue827-vlass.json) ·
[Nine-field controls](issue827-nine-fields.md)

Both one and four CPU workers reproduced the frozen `casa-g` CLEAN run
within the original tolerances. The CASA log and both native summaries
give seven major cycles and cumulative iteration counts of 10, 21, 32,
43, 111 and 390. Each native run passed 97 checks on 19 products.
The cold dirty run that built the cache passed 89 checks on 18 products.

## Same work and cache state

Use the 117-file VLASS split recorded in [the four-window study](issue1517-vlass.md).
The input hash in each launch excludes 20 mutable table locks. Both
identities are in the artifact. Select fields 1107–1127, 1512–1532 and
1542–1562 with phase centre 1525, SPWs 2–17 and channels 0–63. Form
4096² pixels at 0.6 arcsec. Use two Taylor terms, 32 W planes, pointing
correction, conjugate beams, AW projection and Briggs robust 1.
Use the supplied mask with scales 0, 5 and 12, cycle factor 3, nsigma 5
and at most 2,000 iterations for CLEAN.

Verify the [dirty](../workloads/vlass-fragment-all-fields-dirty-4096-full-16-spw-casa.json)
and [CLEAN](../workloads/vlass-fragment-all-fields-clean-4096-full-16-spw-casa.json)
workload hashes, CASA 6.7.5.9 requests and all requested product identities
against the recovered reference records. CASA used its default precision
and serial task configuration. Use the [guarded runner](../run_frozen_imager.py)
with the release CLI at `ff28bb01e` on an Apple M2 with 24 GB and an
external SSD, FFTW with NEON (80 `n1fv_` symbols), CPU f64 and automatic
memory. Start the dirty job with a missing cache. Set `reuse-only` for both
CLEAN runs. The native cache retained the same digest for all 14,338 files
and 6,523,577,159 bytes following each CLEAN run.

| Mode | Cache | Workers | Wall s | User s | System s | Cycles (billions) | Peak RSS MiB | Seconds per major | Frozen CASA s | CASA / native |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Dirty | Cold | 4 | 138.16 | 333.08 | 22.13 | 1140.6 | 8827 | 138.16 | 2366.19 | 17.13× |
| CLEAN | Warm | 1 | 705.04 | 699.26 | 24.51 | 2448.7 | 10839 | 100.72 | 9073.69 | 12.87× |
| CLEAN | Warm | 4 | 373.58 | 808.31 | 32.64 | 2719.3 | 10263 | 53.37 | 9073.69 | 24.29× |

Each native wall time covers one CLI invocation. The separate comparison
step is excluded. The ratios use historical CASA task times and include
host and storage differences. The one- and four-worker measurements are
single runs against the frozen reference. These timings do not establish
a controlled build-to-build speedup.

## Product comparisons

The largest normalized RMS came from `.residual.tt1` in both cases,
5.59 × 10⁻⁵ dirty and 9.59 × 10⁻⁵ CLEAN. All finite locations matched.
The two CLEAN runs each had seven mask differences on `.alpha` and
seven on `.alpha.error`, 4.18 × 10⁻⁷ of the field for each product
against the existing limit of 10⁻⁵. All other masks matched.

The fitted beam parameters differ on `.image.tt0`, `.image.tt1`,
`.psf.tt0`, `.alpha` and `.alpha.error`. All other metadata fields
matched. Under the version 2 contract, the `.image.tt0` beam kernel
error was 1.49 × 10⁻⁷ and relative beam area error was 1.61 × 10⁻⁷.
Both limits are 0.001. The artifact retains the original metadata
flags alongside the scientific verdicts.
