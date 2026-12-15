# Metal qualification on Apple M2

Truth class: current descriptive
Last reality check: 2026-12-15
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

## AW-projection control before enabling Metal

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
both returned `KernelSetOnMetal` before imaging. The [single-domain AW run](#explicit-single-domain-aw-projection)
below repeats the comparison with the route enabled.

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
agreement.

Both replay summaries report 13,899,600 gridded samples, 668 actual
components and three major cycles, matching CASA's iteration and cycle
counts. The frozen reference records 52.82 s on its original host.

CASA's image tool reported identical brightness units on each pair.
Across reference pixels, reference values and increments the maximum
absolute difference was 5.30e-23. Both restored beams match the CASA
major axis exactly. The minor axis differs by 1.50e-8 arcsec or less
and the position angle by at most 7.44e-5 degrees.

## Explicit single-domain W projection

Select `backend=gpu` and `gridprecision=f32`. Automatic routing keeps W
on CPU pending performance qualification. Multi-domain W and f64 Metal grids
remain unsupported. The same operator supplies W cells to
gridding, prediction and residual gridding. Device kernel storage stays
within the operator's existing kernel charge, independent of sample
count. The new T0 comparison checks this bound after all three operations
on interior and sectioned edge samples.

On the M2 the release Metal API suite passed 25 tests with the throughput
measurement ignored. The imaging availability filter passed 15. The CLI
T1 filters `metal::`, `diagnostics::auto_grids` and `w_projection::`
passed 36 tests together, including AW controls. No device skip occurred.

Replay the frozen IF-8 kernel catalog's non-AW W-projection cases with
prefixes `wterm`, `squint` and `withline`. Run each on CPU and GPU at
f32 and check the actual backend in the run summary. Compare science
products against the corresponding frozen CASA images, excluding the
JSON run summary. All 11 cases per engine completed, including cube
and Högbom runs. Each engine matched all 69 shapes, masks, finite
locations and brightness units. Worst normalized RMS was 2.86e-6 on
Metal and 3.34e-6 on CPU. Reference pixels, values and increments
differed by at most 1.70e-21 in native units. Beam axes differed by
at most 1.15e-5 arcsec and position angles by 3.82e-5 degrees.

The [B6 dirty Taylor run](issue827-b6.md) also reported Metal f32.
All 15 shapes, masks and finite locations matched CASA. Worst normalized
RMS was 2.11e-6 on PSF term 1. Process wall was 43.38 s and peak RSS
was 4,184,932,352 bytes during concurrent testing. This single run
establishes correctness only.

## Explicit single-domain AW projection

Use `backend=gpu` on a Metal 3 unified-memory device. The GPU uses f32
grids. Automatic selection still runs W, AW and AWP2 on the CPU. The
AWP2 request test checks explicit f32 on GPU and its refusal on CPU
and automatic routes. The test suite retains the f64 Metal refusal.

### Cell selection and memory

CASA 6.7.6.14 `AWVisResampler::DataToGrid` and `GridToData` can select
different cells for the same sample. The former uses the rotated W and
can select the conjugate frequency. The latter uses the original W and
native frequency. `AWProjectFT` uses weight cells for the PSF. AWPLPG
selects a signed parallactic-angle row and uses zero W for the PSF.
The CPU and GPU now use the operator's transform-specific selection.
Prediction and gridding can have different fine offsets, supports,
normalizations and conjugations even in a fused residual dispatch.

The operator counts each physical cell once across all pairs of group
indices. Count the imaging and weight taps in every reachable group,
including rotated groups, independently of host cache eviction. Per
shared device store the bound in bytes is the sum of those tap bytes,
16 times the number of fine-offset pairs across all Mueller planes,
272 per cell for device and host tables and 1,024 fixed bytes. AWP2
counts its zero-W weight cells once per angle and frequency. A sample
record grew from 56 to 64 bytes. Six slots of at most 32,768 samples
add 1,572,864 bytes per backend. The number of keys encountered or
samples processed does not enlarge the reservation.

The release Metal API tests use a fresh native four-group AW catalog
with 16 gridding and prediction pairs and a squinted AWP2 set with two
angles and two W planes. They compare data, PSF, sensitivity, prediction,
and residuals with and without samples, including edge placements,
against CPU within 1e-4 of peak and check the sum weights.

| Operator | Distinct cells | Bytes held | Bound in bytes |
| --- | ---: | ---: | ---: |
| AW | 8 | 145182 | 147200 |
| AWP2 | 6 | 15368663 | 15370624 |

On the M2 the release Metal API checks passed 27 cases, with the
separately measured throughput case ignored. The runtime Metal and
residency filters passed 14 and the application availability and Metal
continuum filters passed 19. The CLI T1 filters `metal::`,
`aw_projection::`, `awp2::`, `w_projection::` and
`diagnostics::auto_grids` passed 41 cases both before and after the explicit
f32 request change at `69744de7d`. The final M2 build and Clippy passed. Use the release profile, `--nocapture --test-threads=1`,
and only the imaging feature for the CLI.

### Frozen IF-8 comparisons

Use the earlier AW control geometry and all 11 `mawproject-` rows in
the IF-8 kernel catalog. Single-window cases select SPW 1. Two-term
MT-MFS uses SPWs 0, 1 and 2 with a 1.2 GHz reference. The field 0
control also runs at its own phase centre. Set `parallel=false`,
`gridprecision=f32`, `stage_timing=true` and
`CASA_RS_IMAGER_RUN_SUMMARY=1`. Run `casars-imager --json-run` with
each catalog request. The release binary SHA-256 was
`ac1922014699362f410b9d3a7e860078488c0649747f5e113be724db3264c5f5`.
Each summary reported Metal, f32 and one worker. Compare all image
tables to the frozen CASA tables. Exclude the JSON summary from the
image inventory.

Read-only imports use each reference's CASA convolution cache. Fresh
native generation uses the supplied VLA surface, a 2048-square grid
and oversampling 20, with a separate empty cache for each case. Times
are sums of the reported phase durations through publication, including
preparation. OS cache state and concurrent work were uncontrolled.

| Case | Cache | Images | Worst NRMS excluding weak weight | Phase sum (s) |
| --- | --- | ---: | ---: | ---: |
| Dirty, field 0 | Imported | 7 | 2.00e-7 | 0.52 |
| Dirty, field 0 at its own centre | Imported | 7 | 2.37e-7 | 0.50 |
| Dirty, field 1 | Imported | 7 | 2.44e-7 | 0.48 |
| Dirty, all fields | Imported | 7 | 2.11e-7 | 0.82 |
| Högbom, 30 iterations | Imported | 8 | 1.06e-6 | 0.65 |
| MT-MFS dirty | Imported | 18 | 2.15e-7 | 1.40 |
| MT-MFS, 30 iterations | Imported | 19 | 1.03e-5 | 2.32 |
| Dirty, all fields | Fresh | 7 | 2.00e-7 | 10.76 |
| Högbom, 30 iterations | Fresh | 8 | 1.61e-6 | 11.03 |
| MT-MFS dirty | Fresh | 18 | 5.08e-6 | 32.00 |
| MT-MFS, 30 iterations | Fresh | 19 | 1.71e-5 | 32.67 |

All 125 shapes, masks, finite locations and brightness units matched.
WCS reference values, pixels and increments agreed to relative 1e-12
and absolute 1e-15. Across 13 beams the maximum axis and angle
differences were 3.052e-5 arcsec and 7.63e-6 degrees. The peak-relative
sum-weight error was at most 1.70e-7 against a 5e-5 limit.

Of the 125 images, 121 met 0.001 NRMS directly. For `.weight.tt1`,
dirty and CLEAN NRMS were 0.001548514 and 0.001548506 on imported
cells and 0.001943339 and 0.001943316 on fresh cells. CPU controls
on imported cells gave 0.002331805 for f32 and 0.001618682 for f64.
Apply the existing [weak Taylor weight rule](../perf_harness/taylor_weight_gate.py)
only to this moment using [the paired measurement](../../../../tools/casa-compat/check_tclean_taylor_weights.py).
The four GPU cases had reference L2 and peak ratios of 1.543e-6 and
2.281e-6, both below 0.001. Matrix-relative L2 error was at most
2.999e-9 and peak error at most 2.782e-8, both below 1e-6. The raw
measurements remain part of the result.

### Copied CASA AWP2 cases

Generate the [case matrix](../../../../resources/casa-compat/upstream-plot-imaging-tests/README.md#generate-the-tclean-case-inventory)
from the unmodified CASA 6.7.6.14 `test_task_tclean.py`. Use
`tools/casa-compat/tclean_case_matrix.py` with these selectors and
separate working copies for model-writing cases.

```sh
--backend gpu --precision f32 \
  --case-prefix test_wproject.test_wterm_awp2. \
  --case-prefix test_wproject.test_wterm_squint_awp2. \
  --case-prefix test_widefield.test_widefield_awp2_
```

Initially, explicit f32 failed validation on all five before a kernel
ran. Omitting the precision gave five passes. After the request fix
at `69744de7d`, replay the same staged calls with explicit f32 against
the retained CASA replies and images using the matrix driver's
`compare_step` and `compare_products`. The Python extension SHA-256 was
`45da8d966207b98739e6b86670a65abcc976bcc5eab4302e07e475e509c1b9b2`.
All five calls and 53 product comparisons passed, including iteration
counts, cycle controls, topology and metadata. No case was skipped.

| Case | Image products | Worst NRMS | Product |
| --- | ---: | ---: | --- |
| W term | 9 | 1.16e-6 | residual |
| W term with squint | 9 | 8.11e-7 | residual |
| Wide-field MFS | 8 | 1.03e-5 | residual |
| Wide-field cube | 8 | 9.21e-5 | residual |
| Wide-field MT-MFS | 19 | 3.75e-6 | image.tt1 |

The 512-square IF-8 and copied CASA checks establish small-image
accuracy. Measure the large VLASS cases separately before drawing
conclusions on extended f32 accumulation or automatic selection.

## AW accumulation at VLASS grid sizes

Run on an Apple M2 with 24 GB using the release build and the NEON
FFTW libraries. The ordinary API run passed 27 tests with Metal present.
Run the large qualification separately from the ignored R2 measurement.

```sh
cargo test --release --locked -p casa-imaging-metal --test api -- \
    aw_wide_grids_match_f64 --ignored --nocapture --test-threads=1
```

The test generates native EVLA cells for two parallel hands, 2.8 and
3.2 GHz, 0.6 arcsec sampling, the extreme W plane of the corresponding
field of view, oversampling 20 and a 2048-square working transform.
It grids 65,536 placements in 16 blocks for each mode. Both W signs
and both frequencies hit the same central region with different
subpixel offsets. Each pointing gradient is distinct. This stresses
accumulation even when weight pre-summing cannot group the samples.

| Grid | Region and basis | Maximum half support | Worst relative L2 | Largest error / peak | Kernel bytes held / bound |
| --- | --- | ---: | ---: | ---: | ---: |
| 4096² | Full, constant | 44 | 2.735e-8 | 4.801e-8 | 93,534,999 / 93,593,984 |
| 12,150² | Central 256², two-term Taylor | 50 | 3.314e-8 | 6.515e-8 | 180,408,471 / 180,467,456 |

The bounds include the host tables and device copies. Each mode uses
a separate accumulator. For each complex cell the device holds 8 bytes
plus two 8-byte corrections under #991. The CPU control uses 16 bytes.
Both runs compared every data, PSF and weight plane independently with
CPU f64, with a 1e-4 ceiling on both metrics and a separate sum-weight
check. The central tile contains every footprint. It exercises real
12,150² kernel widths without allocating a full image at that size.
It gives no evidence for full-image memory admission or CLEAN timing.

### Full 4096² dirty application

On the same M2 the [B2 selection](../workloads/vlass-fragment-all-fields-dirty-4096-four-spw-casa.json)
used 63 fields, four windows, 32 W planes, two Taylor terms and the
same verified warm native EVLA cache in both processes. Use the compiled
CLI at `896d98d2f` with NEON FFTW (80 codelets), four workers, automatic
memory admission and one major cycle. The table records one run per
engine from process launch through publication of 18 products. RSS and
reservation are in decimal GB. The cycle counts are host CPU cycles.

| Requested and observed | Wall s | User s | System s | Cycles × 10⁹ | Peak RSS | Peak reserved | Major s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CPU f64 | 33.55 | 38.42 | 9.05 | 155.23 | 6.44 | 9.05 | 11.44 |
| Metal f32 | 111.37 | 21.91 | 9.50 | 102.12 | 8.57 | 11.58 | 89.82 |

Both setups took 2.20 s. The CPU admitted all 1,373 MB of cells. The
Metal plan admitted 804 MB. No isolated cache or arithmetic speed ratio
can be inferred from these two runs. Automatic AW selection remains on CPU.
The explicit Metal path uses the same
[compensated f32 grids](https://github.com/bglenden/casa-rs/issues/991#issuecomment-6549314878)
as the other gridders.

CASA's image tool read every pixel of both outputs. The maximum relative
L2 difference was 7.68e-7 on residual.tt1. Shapes, units, masks, finite
locations and coordinate grids agreed. Five tables carry the fitted
beam. The major axes differ by 2.39e-7 arcsec and the position angles by
7.63e-6 degrees. The minor axes match. This is a CPU versus Metal check.
The separate frozen CASA comparison for #1517 retains its raw beam and
spatial-structure findings.
