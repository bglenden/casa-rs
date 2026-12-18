# Imaging comparisons

Truth class: current descriptive
Last reality check: 2026-12-18
Verification: just docs-check

The Apple M2 Mac mini ran the installed CPython 3.12 arm64 wheel at `7c333f5e85` with the full CASA measures data in `~/.casa/data`. CASA 6.7.6-14 read the products. See the [package record](final-package.json) for extension digests, raw errors, mask counts and timing. Timings here include concurrent qualification work.

## T1.5 point-source comparisons

Each row uses a private copy of the IF-8 `refim_point.ms` fixture and the saved CASA request and reference products. CPU uses double precision and Metal uses single precision for gridding. The paired harness checks pixel NRMS ≤ 0.001, sum-of-weights error ≤ 0.00005, relative beam-axis error ≤ 0.001 and zero mask differences. All 14 passed these checks. The two global-density inventory differences arise because CASA left a temporary `.gridwt` directory ([#980](https://github.com/bglenden/casa-rs/issues/980)).

| Row | Engine | Max NRMS | Sum of weights | Beam | Mask differences | Raw inventory |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `point-cube-briggs` | CPU f64 | 2.5183e-06 | 0 | 1.6755e-07 | 0 | Pass |
| `point-cube-briggs-global` | CPU f64 | 2.5524e-06 | 1.1874e-07 | 2.3341e-07 | 0 | CASA retained `.gridwt` |
| `point-cube-briggs-offset-dirty` | CPU f64 | 8.2699e-08 | 6.0158e-08 | 1.1416e-07 | 0 | Pass |
| `point-cube-briggs-offset` | CPU f64 | 2.814e-06 | 6.0158e-08 | 1.1416e-07 | 0 | Pass |
| `point-mfs-dirty` | CPU f64 | 7.6876e-08 | 0 | 7.9004e-08 | 0 | Pass |
| `point-cubedata` | CPU f64 | 7.6171e-07 | 0 | 1.225e-07 | 0 | Pass |
| `point-mfs-clark-briggs` | CPU f64 | 2.2962e-06 | 0 | 0 | 0 | Pass |
| `point-cube-briggs` | Metal f32 | 4.0709e-06 | 0 | 2.6016e-07 | 0 | Pass |
| `point-cube-briggs-global` | Metal f32 | 3.9099e-06 | 1.1874e-07 | 2.3341e-07 | 0 | CASA retained `.gridwt` |
| `point-cube-briggs-offset-dirty` | Metal f32 | 3.0155e-06 | 6.0158e-08 | 1.1447e-07 | 0 | Pass |
| `point-cube-briggs-offset` | Metal f32 | 3.923e-06 | 6.0158e-08 | 1.1447e-07 | 0 | Pass |
| `point-mfs-dirty` | Metal f32 | 2.6245e-06 | 0 | 0 | 0 | Pass |
| `point-cubedata` | Metal f32 | 2.5257e-06 | 0 | 1.3277e-07 | 0 | Pass |
| `point-mfs-clark-briggs` | Metal f32 | 3.5258e-06 | 0 | 0 | 0 | Pass |

## MT-MFS primary-beam mask

The [RC3 report](https://github.com/bglenden/casa-rs/blob/c812e28920db7d2fddb425a9cbdf3826bd5929d3/docs/tutorial-parity/artifacts/rc3/imaging.md) records 534 distinguishing pixels. The precise neighbor offset and source spectra were unavailable. The owner approved replacing that one field with three independent fields. The [reproducible controls](alpha-control.py) below use the same outlier, central and neighbor fluxes, with explicit choices for the missing inputs. Each independently compares RC1 with CASA and with the published RC3 wheel.

Each field has a 10 Jy outlier 1,400 arcsec off axis, a 2.5 Jy central source and a 0.5 Jy neighbor. We synthesized two parallel hands on `refim_point.ms` with a flat-sky Fourier phase and fluxes defined at the mean channel frequency. The spectral indices in the table follow that source order. Each run used a 384 × 384 field, 8 arcsec cells, natural weighting, two Taylor terms, `pblimit=0.2`, a 40-pixel circular user mask around the center, five iterations and gain 0.1.

| Neighbor (arcsec) | Spectral indices | CASA global / PB peak (Jy/beam) | Distinguishing pixels retained | Mask differences | `.alpha` NRMS | `.alpha.error` NRMS |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 80, 0 | 0, 0, 0 | 9.999889 / 1.508182 | 508/508 | 0 | 1.774e-07 | 1.916e-07 |
| 80, 0 | -0.35, -0.7, 0.5 | 10.093975 / 1.541562 | 515/515 | 0 | 1.969e-07 | 2.245e-07 |
| 192, 96 | -0.35, -0.7, 0.5 | 10.093216 / 1.515527 | 472/472 | 0 | 1.861e-07 | 2.114e-07 |

The previous bug excluded pixels whose intensity was above one tenth of the PB-masked residual peak and at most one tenth of the global peak. All such pixels remained valid in both alpha products across 582 distinct coordinates. RC1 and RC3 returned identical masks and zero NRMS on the six compared products in each control. To repeat the paired check, run `alpha-control.py` in an empty, space-free APFS directory using CASA Python with the installed wheel’s `casars` package and distribution metadata on `PYTHONPATH`. Pass a local copy of `refim_point.ms` as its only argument.

## Upstream tclean checks

The [individual cases](tclean.json) use the NOW inventory and the dedicated PSF cutoff matrix with the CPU backend and double precision. The same two cases differed in RC3.

| Group | Passed | Remaining difference |
| --- | ---: | --- |
| Restoring beam | 7/7 | None |
| PSF cutoff | 10/11 | `mtmfs_065` only. The nearly zero flat-spectrum `im.model.tt1` has NRMS 0.99999958. |
| Mask handling | 18/18 | None |
| Iteration control | 32/33 | `test_iterbot.test_iterbot_cube_nsigma.1` only. The residual has NRMS 0.044475. |

## Upstream deconvolution checks

The [case-by-case results](deconvolve.json) compare the two installed wheels against the same fixtures and CASA interpreter on this Mac. We exposed each wheel’s package and metadata through a separate directory on `PYTHONPATH` and ran `run_upstream_release_suites.py --suite deconvolve`. All 143 RC1 outcomes match the new run of the published RC3 wheel.

| Implementation | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| CASA 6.7.6-14 | 136 | 3 | 4 |
| casa-rs 1.0.0rc3 | 109 | 30 | 4 |
| casa-rs 1.1.0rc1 | 109 | 30 | 4 |

CASA also fails three of the 30 failing cases. The remaining 27 are pre-existing differences from CASA. This regression check leaves them visible.
