# Metal qualification on Apple M2

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

[Issue 653](https://github.com/bglenden/casa-rs/issues/653) ·
[Imaging verification](../../../../TESTING.md#imaging-tiers-and-evidence)

## Focused checks

Run the release tests below with `--nocapture --test-threads=1` on the
24 GB Apple M2. The counts exclude the ignored R2 throughput measurement.
No test reported a missing device.

| Package | Target and filters | Passed |
| --- | --- | ---: |
| casa-imaging-metal | api | 24 |
| casa-imaging-runtime | api, pass_laws::metal:: and pass_laws::residency:: | 14 |
| casa-imaging | api, continuum_application::metal:: | 4 |
| casars-cli | t1, metal:: with only the imaging feature | 9 |

The kernel comparisons include sectioned W-plane edges, dense complex
taps and the different mosaic dish supports. The time-varying POINTING
mosaic weight image differed from CPU f64 by 9.98e-8 relative L2 and
3.58e-7 relative to peak.

## AW-projection control

Use the archived IF-8 `refim_mawproject.ms` kernel fixtures
`mawproject-aproject-dirty` and `mawproject-aproject-hogbom`, with each
fixture's frozen CASA convolution functions imported read-only. Use all
fields, SPW 1, Stokes I, 512² at 10 arcsec, natural weighting, phase centre
`J2000 19:59:28.500 +40.44.01.50`, 32 W planes, A-term and wideband
conjugate beams enabled, PS-term disabled, flat-noise normalization and
PB limit 0.2. Use one worker and zero or 30 Högbom iterations. The release
CLI SHA-256 was `07c568d3c7fcfd40555c30f4c16a561ce8201535e20cbb42674a4a0e917bcbbf`.

| Case | CPU grid | Products | Worst normalized RMS vs CASA | Wall seconds |
| --- | --- | ---: | ---: | ---: |
| Dirty | f64 | 7 | 1.59e-7 | 0.87 |
| Dirty | f32 | 7 | 1.89e-7 | 0.89 |
| Högbom | f64 | 8 | 9.32e-7 | 1.21 |
| Högbom | f32 | 8 | 9.67e-7 | 0.70 |

All masks and finite locations agreed. Sum weights agreed exactly.
Times include process startup and publication, with other work on the
same SSD and uncontrolled filesystem cache. The public GPU requests
both returned `KernelSetOnMetal` before imaging. The kernel tests cannot
establish AW image accuracy or speed on Metal. The per-mode support
checks and the bound on resident AW kernel copies identified in #653
still need verification before enabling that route.

## Shared-grid measurement and pilot replay

Run the ignored `r2_measurement` test in the release Metal API binary.
For 400,000 samples on a 1250-square grid with two Mueller planes, dense
9-square taps took 0.135 s on one shared Metal grid, 0.169 s on four
Metal region tiles and 0.764 s on four CPU tiles. At 33-square taps the
same measurements were 0.539, 0.504 and 8.733 s respectively. The faster
Metal layout depends on the support size in this trial.

For the IF-4 pilot, use the frozen CASA 6.7.6.14 reference, DATA, Stokes
I, SPWs 0,10,21,31, 6 GHz reference frequency, J2000 12h +30°, 4096²
at 0.05 arcsec, standard gridding, uniform weights and Clark CLEAN.
Request 10,000 iterations, 1,000 per cycle, gain 0.1 and threshold
5 mJy. Use release CLI SHA-256
`939353a8e33018fd141893ab775038b76c13cdaa264bd9fc9f0bcc61ac0e2ce1`.
Two overlapping launches shared output names, so discard those runs.
Run the CPU and Metal controls sequentially with separate fresh prefixes.

| Backend | Workers | Wall seconds | Peak footprint (bytes) | Worst normalized RMS vs CASA |
| --- | ---: | ---: | ---: | ---: |
| CPU f64 | 4 | 28.17 | 2001799376 | 7.76e-7 (residual) |
| Metal f32 | 4 | 39.09 | 2848164624 | 3.25e-6 (PSF) |

Both engines match all seven product shapes, mask bits and finite
locations. The user mask, PB and sum weights match exactly. The restored
image differs by 3.34e-7 on CPU and 4.75e-7 on Metal. These elapsed
times include publication, with concurrent calibration, compilation
and uncontrolled cache state. This control establishes standard-grid
agreement. AW qualification remains outstanding.

Both replay summaries report 13,899,600 gridded samples, 668 actual
components and three major cycles, matching CASA's iteration and cycle
counts. The frozen reference records 52.82 s on its original host.

CASA's image tool reported identical brightness units on each pair.
Across reference pixels, reference values and increments the maximum
absolute difference was 5.30e-23. Both restored beams match the CASA
major axis exactly. The minor axis differs by 1.50e-8 arcsec or less
and the position angle by at most 7.44e-5 degrees.
