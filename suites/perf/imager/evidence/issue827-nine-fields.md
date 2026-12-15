# VLASS nine-field cache controls

Truth class: current descriptive
Last reality check: 2026-12-15
Verification: just docs-check

[Issue 827](https://github.com/bglenden/casa-rs/issues/827) ·
[Requests, cache and product digests, counter readings and checks](artifacts/issue827-nine-fields.json) ·
[Four-SPW, 63-field results](issue1517-vlass.md)

Each dirty run passed 89 checks across 18 products. Each CLEAN run
passed 97 checks across 19. Both engines formed one dirty image and
stopped after 11 major cycles and 30 iterations on CLEAN. All eight
native comparisons with CASA preserved masks and finite locations.
The largest normalized RMS was 7.97 × 10⁻⁷ on `.psf.tt2`. The CASA
cold and warm images agreed exactly in both modes.

## Setup

Use the [dirty](../workloads/vlass-fragment-nine-fields-dirty-512-four-spw-diagnostic.json)
and [CLEAN](../workloads/vlass-fragment-nine-fields-clean-512-four-spw.json)
requests on the 117-file VLASS split. Select fields 1516–1524 with phase
centre 1520, SPWs 2, 7, 12 and 17, and 64 channels in each. Use 512²
pixels at 0.6 arcsec, Stokes I, 32 W planes, AW projection with pointing
correction and conjugate beams, Briggs robust 1 and two Taylor terms.
CLEAN uses a box covering the image. The artifact gives the complete
CASA parameters and native CLI arguments for each run.

Use serial CASA 6.7.6.14 at its default precision and the release
`casars-imager` at `ff28bb01e`, CPU f64, automatic memory, FFTW with NEON
(80 `n1fv_` symbols). The host was an Apple M2 with 24 GB and an external
SSD. Set `CASA_RS_IMAGER_RUN_SUMMARY=1`. Read process time and resource
counters with `/usr/bin/time -lp`, including interpreter startup. Compare
the products separately with the manifest's full-array contract.

Start each mode and worker count with a separate absent cache. Use
`generate-missing` on the first native run, then `reuse-only` on the same
cache with a new image prefix. CASA reuses its own cache directory.
Cache contents differed between implementations. After generation,
CASA stored 129,917,024 bytes and casa-rs 111,540,157. On each side the
file count, size and SHA-256 stayed fixed across the warm run.

## Single runs matched by cache state

| Mode | Engine | Workers | Cold wall s | Warm wall s | Cold user s | Warm user s | Cold cycles (billions) | Warm cycles (billions) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Dirty | CASA | 1 | 441.37 | 20.45 | 539.77 | 18.63 | 1795.0 | 69.1 |
| Dirty | CPU | 1 | 52.44 | 10.21 | 44.52 | 4.22 | 179.1 | 34.1 |
| Dirty | CPU | 4 | 24.03 | 9.68 | 57.80 | 4.47 | 210.5 | 34.9 |
| CLEAN | CASA | 1 | 499.11 | 81.59 | 595.77 | 78.23 | 1994.2 | 277.3 |
| CLEAN | CPU | 1 | 58.20 | 16.22 | 50.72 | 10.78 | 200.9 | 57.4 |
| CLEAN | CPU | 4 | 26.95 | 12.92 | 64.85 | 11.52 | 234.5 | 58.8 |

Cache generation dominates the cold CASA timings. For the warm native
dirty run, preparation alone took 7.32 of 9.68 seconds at four workers.
A first warm launch was rejected when a process census outlived its
children. The [guard correction](https://github.com/bglenden/casa-rs/commit/3dbaaaf8e)
confirms any surviving descendants. Only the fresh successful run is
included here. The imager binary and scientific tolerances stayed fixed.

## Warm worker-count control

Repeat each native mode with one, four, four and one worker in that order,
changing only the worker option and output prefix. Confirm the cache
digest before and after each process. Compare the SHA-256 of every
tiled array and mask file with the corresponding warm result above.
All 25 files for each dirty run and all 26 for each CLEAN run matched
across worker counts. The artifact records the digest of the sorted
mapping from relative filename to SHA-256, encoded as compact JSON.

| Mode | Workers | Wall s in run order | User s in run order | Cycles (billions) in run order |
|---|---:|---:|---:|---:|
| Dirty | 1 | 11.79, 10.21 | 4.19, 4.19 | 34.34, 34.15 |
| Dirty | 4 | 9.79, 9.78 | 4.47, 4.47 | 34.85, 34.82 |
| CLEAN | 1 | 16.21, 16.25 | 10.77, 10.80 | 57.34, 57.47 |
| CLEAN | 4 | 12.91, 12.92 | 11.50, 11.51 | 58.89, 58.85 |

The CLEAN median fell from 16.23 to 12.92 seconds. The dirty runs
saved less time, with greater variability at one worker.
