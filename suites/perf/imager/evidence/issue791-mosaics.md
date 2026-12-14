# Seven-field mosaic references

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

[Issue 791](https://github.com/bglenden/casa-rs/issues/791) concerns
which directions the benchmarks image. The Wave 1 ALMA MeasurementSet
has seven distinct FIELD phase directions but just one timestamp among
301 POINTING rows. All 38 mosaic manifests specify the choice explicitly.
The Wave 1 derivatives use `usepointing=false`, including B10, B11, T53
and Wave 4. The mixed-array T48 fixture requests POINTING.
`test_mosaic_workloads_record_their_pointing_basis` checks all manifests
and requires FIELD for T53 and Wave 4.

The [ALMA T1 fixture](../../../../frontends/casars-cli/tests/t1_cases/mosaic.rs)
places three fields along right ascension, 80 cells apart. It checks
the summed beam response and exercises both explicit POINTING and a
fallback to FIELD. The [EVLA fixture](../../../../frontends/casars-cli/tests/t1_cases/mosaic_evla.rs)
uses three directions 75 cells apart. Neither relies on the Wave 1 table.

[The previous comparison](https://github.com/bglenden/casa-rs/pull/2677)
covered two representative T53 and four small Wave 4 cases. The largest
normalized RMS across 47 product pairs was 6.3461e-7. All masks and
nonfinite classifications matched.

## Bounded Wave 4 cubes

Before imaging, read `FIELD::PHASE_DIR[:,0,:7]` and require seven unique
directions. Use the same `wave1-alma-mosaic-large.ms` for both the
[medium](../workloads/wave4-mosaic-cube-alma-medium-dirty-bounded.json)
and [large](../workloads/wave4-mosaic-cube-alma-large-dirty-bounded.json)
requests. Run CASA 6.7.6.14 and the release CLI on one CPU worker each,
with FIELD directions, phase centre 0 and no minor iterations. The runs
overlapped on the same host, so their times cannot establish speedups.

Read each channel of every product with the CASA image tool. Accumulate
squared differences and squared CASA values in double precision over the
entire cube, including masked pixels. Take the square root of their ratio.
Check shapes, masks, NaNs and each sign of infinity separately.

| Product | 2048² × 8 | 4096² × 32 | Large mask disagreements |
| --- | ---: | ---: | ---: |
| Image | 1.15e-6 | 6.56e-5 | 32 |
| PB-corrected image | 1.17e-6 | 2.88e-4 | 32 |
| Residual | 1.15e-6 | 6.56e-5 | 32 |
| Model | 0 | 0 | 0 |
| PSF | 6.70e-8 | 8.25e-8 | 0 |
| Primary beam | 7.76e-8 | 3.20e-4 | 32 |
| Weight | 8.67e-7 | 5.59e-7 | 0 |
| Sum of weights | 0 | 0 | 0 |

Both native runs reported f64. All arrays meet the 0.001 limit and the
sums of weights match exactly. Shapes, coordinates, units and nonfinite
classes match. Restoring beams differ by at most 2.99e-8 arcsec on
either axis and 7.63e-6 degrees in angle. CASA's empty-model warning
is expected with zero iterations. The [receipt](artifacts/issue791-mosaics.json)
includes the requests, executable and CASA product hashes, and full
comparison results.

The medium masks agree exactly. In the large cube, inspect the four
mask differences channel by channel. Each is confined to zero-based
pixel (1735, 1634) in all 32 planes. Reconstruct the uncut beam from
the square root of the pixel weight divided by the channel maximum.
CASA gives 0.19999994994 and casa-rs 0.20000012072 in every channel.
The 0.2 cutoff excludes that location in CASA and includes it in
casa-rs. On the common valid support the largest normalized RMS for
these four products is 1.90e-6. The strict mask comparison fails.

The owner accepted this R1.1 exception for #791 only at that coordinate
in those 32 planes and four products. Both reconstructed beams must be
within 2e-7 of 0.2. Keep the original array limits and require exact
masks everywhere else.
