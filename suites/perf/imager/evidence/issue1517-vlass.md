# VLASS dirty and CLEAN imaging on Apple M2

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 1517](https://github.com/bglenden/casa-rs/issues/1517) ·
[Commands, checks, hashes and timings](artifacts/issue1517-vlass.json) ·
[Historical timings](https://github.com/bglenden/casa-rs/issues/785#issuecomment-6281109988)

Both four-worker CPU runs exceeded the [10× target](https://github.com/bglenden/casa-rs/issues/449#issuecomment-6281547274)
against the frozen CASA times. The CLEAN comparison passed. The dirty
comparison still has three spatial warnings and five fitted-beam metadata
mismatches under its original rules.

## Same input and cache states

Use the 117-file VLASS fragment, 2,707,239,817 bytes. Its archive SHA-256
is `b80d5e87487ab8ab01faa064c4cd48db6d93446fd0add208c051dd574e0d353a`.
The [dirty](../workloads/vlass-fragment-all-fields-dirty-4096-four-spw-casa.json)
and [CLEAN](../workloads/vlass-fragment-all-fields-clean-4096-four-spw-casa.json)
manifests specify the CASA runs. Select 63 fields and SPWs 2,7,12,17
with 64 channels each. Use 4096² pixels at 0.6 arcsec, 32 W planes,
AW projection with pointing and conjugate beams, two Taylor terms and
Briggs robust 1.0. Disable mosaic weighting. Use the supplied source
mask for CLEAN, with scales 0,5,12, nsigma 5 and a 2,000-iteration cap.

Run the commands in the artifact with the release CLI, FFTW with NEON,
`CASA_RS_IMAGER_RUN_SUMMARY=1` and `/usr/bin/time -lp`. Omit `--parallel`
for the one-worker control. Each cold run uses its own empty convolution
function cache. Warm runs use a populated cache with `reuse-only`.
The native runs used an Apple M2 Mac mini with 24 GB and an external SSD.
The CASA 6.7.5.9 times used for the ratios are historical measurements,
so the ratios include host and storage differences.

| Workload | CF cache | CPU workers | Wall s | User s | System s | Cycles (billions) | Peak RSS MiB | Frozen CASA s | Ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| B2 dirty | Cold | 1 | 100.374 | 78.48 | 10.84 | 298.2 | 4626 | 541.352 | 5.39× |
| B2 dirty | Cold | 4 | 52.716 | 94.15 | 11.96 | 341.0 | 6141 | 541.352 | 10.27× |
| B3 CLEAN | Warm | 1 | 343.129 | 331.80 | 17.85 | 1188.1 | 7196 | 3470.197 | 10.11× |
| B3 CLEAN | Warm | 4 | 194.026 | 377.50 | 20.66 | 1292.5 | 7214 | 3470.197 | 17.89× |

The additional B2 warm controls took 46.115 s with one worker and
33.555 s with four. Cold and warm outputs agreed exactly at each
worker count. Explicit [Metal AW](issue653-metal.md) took 111.374 s
with the warm cache. Automatic selection stays on CPU.

## POINTING setup

Sampling the original build showed repeated calls from `PointingCache::hold`
into the selected POINTING catalog. The table has 3,335,002 rows for 26
antennas with interval −1. The selected time span covers 425 seconds
and contains 105,911 POINTING rows. Each field used to visit the table
separately. The [shared cache](../../../../libs/imaging/casa-imaging/src/imaging/observation_source/pointing.rs)
can now read one time span for partitions in the same MSv2 store when
their time origins, scales and ordered baselines agree. If a wider
request fails, it resumes the individual reads. Endpoint neighbours
and physical-row interval derivation remain unchanged.

The retained cost is one optional pair of f64 endpoints per store.
The existing byte allowance still bounds all cached series combined.
The change adds no second row index, field-sized bitmap or worker.

For an isolated comparison, run binaries from `75839c837` (A) and
`896d98d2f` (B) against the same warm cache with four CPU workers,
two initial A controls then ABBA, BAAB and ABBA. All 14 process runs
matched the control arrays and masks exactly. Medians exclude the first
two controls.

| Build | Wall s | Setup s | User s | System s | Cycles (billions) | Peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|
| A | 117.864 | 87.41 | 93.04 | 39.19 | 444.49 | 6135 |
| B | 32.654 | 2.19 | 38.17 | 8.79 | 154.13 | 6139 |

All 18 products including their fitted beams also matched before and
after in separate one- and four-worker full-array comparisons.

## Frozen science comparisons

B3 used 193 minor iterations and 12 major cycles. All 97 checks passed
on 19 products. The largest normalized RMS was 0.000160 on `.model.tt1`.
The validity masks of `.alpha` and `.alpha.error` differed at 35 pixels
each, 2.09e-6 of the field within the 1e-5 allowance. One versus four
workers agreed to 7.44e-12 with identical masks.

B2 used one major cycle. Both worker counts retained the original
`out_of_tolerance` result. The worst of 18 normalized RMS values was
5.33e-5, with exact masks and finite locations. In the 64² source box
the peak was identical at 0.263729036 Jy/beam at (606, 2156). Integrated
flux differed by 1.84e-6 relative and the centroid by 5.03e-6 pixels.
The earlier peak-normalized measurements are reproducible. For example,
the dirty image RMS difference divided by the CASA peak is 1.59917e-7.
Dividing by the CASA RMS gives 3.82527e-5.

The B2 rules require the spatial classifier to return `good`. The fraction
of difference power at wavelengths over eight beams triggered these
three warnings. The hashes in the artifact show B2 and B3 have identical
pixels and masks on each side for all three arrays. B3 measures the
coherent error relative to the reference RMS, with a 0.0001 limit here.

| Product | Large-scale power fraction | B3 coherent error |
|---|---:|---:|
| `.psf.tt1` | 0.3864 | 1.521e-5 |
| `.psf.tt2` | 0.4197 | 1.525e-5 |
| `.weight.tt1` | 0.9987 | 2.238e-6 |

Five B2 comparisons were incomplete because of fitted beams on
`.alpha`, `.alpha.error`, `.image.tt0`, `.image.tt1` and `.psf.tt0`.
The common major axis differed by 4.77e-7 arcsec and the position angle
by 2.29e-5 degrees. B3 reports the same beam pair with kernel normalized
RMS 2.01e-7 and relative area error 1.62e-7. Neither B3 measurement
changes the B2 verdict.

## R1.1 decision

On 2026-12-15 the owner accepted only the three spatial warnings and
five beam comparisons above for the frozen B2 run. The identical B3
arrays and independent beam checks bound the effects. The original
verdicts and the comparison thresholds remain unchanged.
