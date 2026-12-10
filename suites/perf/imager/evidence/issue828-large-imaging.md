# Large-image CASA timing controls

Truth class: current descriptive
Last reality check: 2026-12-09
Verification: just docs-check

Single-sample controls on an Apple M2 compared the native Python `tclean` with
CASA 6.7.6.14 on matching inputs. Background load was uncontrolled. The wall
times are measured in seconds around the task call.
The [comparison record](artifacts/issue828-large-imaging.json) has the
requests, stop codes, per-product results and peak resident sets where recorded.
[Performance survey](https://github.com/bglenden/casa-rs/issues/449#issuecomment-6228364613) ·
[Issue 828](https://github.com/bglenden/casa-rs/issues/828)

| Mode | Grid | Major cycles / iterations | CASA | CPU serial | CPU parallel | Metal | Worst normalized RMS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Full Stokes IQUV | 1024² | 10 / 25 | 15.08 | 4.50 | 4.55 | 6.34 | 2.30 × 10⁻⁴ |
| Primary-beam correction | 1024² | 10 / 25 | 7.13 | 1.70 | 1.79 | 1.90 | 2.30 × 10⁻⁴ |
| Flat-sky mosaic | 768² | 1 / 0 | 87.29 | 50.30 | 64.40 | 26.93 | 1.75 × 10⁻⁵ |
| Active auto-multithresh | 1024² | 10 / 25 | 59.93 | 3.48 | 7.93 | 3.41 | 2.30 × 10⁻⁴ |

The three standard-gridder rows use the public ALMA polarization-calibration
fixture shaped for the representative CASA full-Stokes oracle at
CASAtestdata revision `5e48637233019176f328ab4552e96395ab967581`.
The flat-sky row uses fields `0,3~40` and all four spectral windows of the
flagged calibrated Sunspot Band 6 interferometer data. Every compared product
had an exact validity mask and passed the coordinate, unit and numerical
checks. The flat-sky comparison covers `.image`, `.residual`, `.psf`,
`.sumwt` and `.pb`. The PB-correction row also compares `.image.pbcor`.
[Full-Stokes oracle recipe](../../../../tools/science/issue607_full_stokes_oracle.py) ·
[Sunspot calibration input](https://bulk.cv.nrao.edu/almadata/public/casaguides/Sunspot_Band6_6.6.6/)

## Automatic-mask preparation

Using the native CLI stage summary, both automatic and fixed-mask runs
completed 10 major cycles, including the initial image formation, and 25
iterations. The fixed-mask control starts with the automatic CPU run's final
mask. The timed preparation phase includes mask formation, PSF measurements
and residual statistics. Its time covers the entire phase.

| Backend | Worker count | Auto-mask preparation total | Fixed-mask preparation total |
| --- | ---: | ---: | ---: |
| CPU f64 | 1 | 1.035 s | 0.278 s |
| CPU f64 | 4 | 1.050 s | 0.254 s |
| Metal f32 | 1 | 0.924 s | 0.207 s |

The stage records include the final convergence check and carry one
preparation sample per boundary. The automatic run used
`sidelobethreshold=0.5`, `noisethreshold=1`, `lownoisethreshold=0.5` and
`minbeamfrac=0`. The default thresholds yielded an empty mask and no clean
iterations on this fixture.

## Briggs cube and outlier controls

An eight-channel 768² ALMA clean cube with Briggs robust 0.5 and
`perchanweightdensity=True` differed before deconvolution. At zero iterations,
the CPU PSF and residual had normalized RMS differences of 1.343 and 0.755.
A shared-density Briggs control reduced the PSF difference to 4.15 × 10⁻³.
The natural-weighted control passed at 3.11 × 10⁻⁴ or better. These runs localize
the largest cube discrepancy to the weighting-dependent paths.

A separate 1024² two-domain Wave 1 synthetic VLA run reached two major cycles
and 50 aggregate iterations on each provider. The restored, residual, model,
PSF and sum-weight products passed in both domains for every tested backend.
The outlier mask had four CASA-only support pixels immediately beside its
horizontal circle boundary, yielding a normalized RMS difference of
4.10 × 10⁻³ on that mask. The outlier and Briggs cube remain open.

## Rested auto-multithresh

An Apple M2 ran each provider after 180 seconds of rest using the public
Python task. Timing starts after import and ends when the task returns.
These are single measurements with recorded background load.
The [rested comparison record](artifacts/issue828-rested-imaging.json)
contains the exact settings, fixture identities and per-product comparisons.

The synthetic `refim_point.ms` case uses 1024² pixels, 8″ cells, standard
natural-weighted Högbom and the mask thresholds above. All four runs
finished three major passes and 25 iterations. Both CPU settings matched
all seven CASA 6.7.6.14 products at worst NRMS `9.39e-7`. Metal's largest
difference was `3.49e-6` on the PSF. The CLEAN mask selected 1,739 pixels
and all product validity masks matched.

| Provider | Task wall time (s) | Minor-cycle preparation (s) |
| --- | ---: | --- |
| CASA 6.7.6.14 | 9.143 | — |
| Serial CPU/f64 | 3.657 | 0.039, 0.041, 0.042 |
| Four-worker CPU/f64 | 1.379 | 0.039, 0.041, 0.042 |
| Metal/f32 | 1.927 | 0.038, 0.041, 0.042 |

Native preparation samples include mask formation, PSF measurements and
residual statistics. A matching CLI replay confirmed the backend and
worker count for each request.

## Rested full Stokes IQUV

The same protocol used the checksum-verified ALMA polarization fixture
from the earlier full-Stokes run. Its input is the
[public CASA test dataset at 5e486372](https://open-bitbucket.nrao.edu/rest/api/1.0/projects/CASA/repos/casatestdata/browse/measurementset/alma/polcal_LINEAR_BASIS.ms?at=5e48637233019176f328ab4552e96395ab967581),
shaped by the full-Stokes oracle recipe above. The standard-gridder 1024² natural
Högbom case completed ten major passes and 25 minor iterations in each
provider. CASA took 12.894 s, serial CPU took 4.565 s, four-worker CPU
took 3.117 s, and Metal took 5.781 s. All seven products matched the
CASA validity masks and metadata. The highest NRMS was `2.299e-4` on
the Metal PSF.

## Rested primary-beam correction

The Stokes I run used the same public ALMA fixture with `pbcor=True`,
ten major passes and 25 minor iterations. CASA took 6.135 s, serial CPU
took 1.367 s, four-worker CPU took 1.311 s, and Metal took 1.693 s.
All seven compared products passed with exact validity masks and
metadata. The corrected image reached `9.86e-6` NRMS on CPU and
`9.76e-6` on Metal. The largest discrepancy across all products was
`2.299e-4` on the Metal PSF.

## Rested outlier fields

The synthetic Wave1 VLA small MS provided field 0 and 24 channels. Both
domains used 1024² pixels, 0.7″ cells, standard natural-weighted Högbom and
separate user masks. The outlier used a 275-pixel circle and the main
field used a box. The run used the casacore-compatible boundary fix in
[PR #2687](https://github.com/bglenden/casa-rs/pull/2687).

CASA 6.7.6.14 took 5.914 s, serial CPU/f64 took 4.813 s, four-worker CPU/f64
took 2.118 s and Metal/f32 took 2.679 s. Each completed two major passes
and 50 aggregate iterations across the domains. All 42 comparisons passed
with exact product validity masks and metadata. The CLEAN masks were
pixel-exact, with 225,625 main-field pixels and 237,529 outlier pixels.
Worst NRMS was `2.144e-7` on both CPU runs and `2.402e-6` on Metal.

## Rested flat-sky mosaic

The 768² Sunspot Band 6 dirty mosaic used the same input and request as
the earlier flat-sky row. Every provider completed one major pass and zero
minor iterations. CASA 6.7.6.14 took 75.174 s, serial CPU/f64 took
33.553 s, four-worker CPU/f64 took 14.832 s and Metal/f32 took 14.585 s.
All 21 product comparisons passed with exact validity masks and metadata.
The PSF had the largest NRMS at `1.754e-5`. The additional weight-image
comparison had a maximum NRMS of `2.718e-7`. Both engines' empty models
were exact across the three backend comparisons.

## Rested per-channel Briggs cube

The `nearest-briggs` case from #2620 uses the public synthetic
`refim_point.ms` fixture, five LSRK channels, nearest interpolation and
`perchanweightdensity=True`. The timed row increases the grid from
100² to 768² and keeps the remaining science controls unchanged.

CASA 6.7.6.14 took 3.706 s, serial CPU/f64 took 3.715 s, four-worker CPU/f64
took 3.391 s and Metal/f32 took 2.314 s. Each completed zero minor
iterations. The CASA cube log records Major Cycle 1 twice around the
single-subcube setup. Native logs record one measured major-cycle phase.

All 18 comparisons passed with exact validity masks and metadata. The
largest NRMS was `1.240e-7` on CPU and `1.533e-6` on Metal. Both
`.sumwt` and `.model` matched exactly. The earlier ALMA fixture's
Briggs-cube discrepancy remains in the first comparison record.
