# Wave3 B8 64-channel reference

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

The B8 control selects channels 0–63 from the staged synthetic Wave3 VLA
MeasurementSet. Its MAIN table has 4,212,000 rows, two correlations
and 512 native channels, giving 539,136,000 selected correlation samples
before flags and grid placement. The same stored input was read directly
on an Apple M2 with external SSD storage.
[Wave3 staging recipe](../stage_wave3_aw_dataset.py) ·
[Benchmark taxonomy at 5303792c1](https://github.com/bglenden/casa-rs/blob/5303792c1/docs/imaging-architecture/imaging-mode-taxonomy-20261016.md) ·
[Issue 827](https://github.com/bglenden/casa-rs/issues/827)

Use Stokes I, the standard gridder, 4096² pixels at 0.8″, field and phase
centre 0, `spw="0:0~63"`, the input DATA column, uniform weighting and
Clark deconvolution. Set `niter=10000`, `cycleniter=10000`, a 5 mJy
threshold, gain 0.1, and `savemodel="none"`. CASA 6.7.6.14 used a
15-major-cycle ceiling. It stopped after four major cycles and 10,000
iterations, so the native runs used `nmajor=4`. Major cycles include the
initial image formation.

| Engine | Grid precision | Major cycles | Iterations | Wall (s) | Wall / major (s) |
| --- | --- | ---: | ---: | ---: | ---: |
| CASA 6.7.6.14 | CASA default | 4 | 10,000 | 1078.00 | 269.50 |
| Native CPU, one worker | f64 | 4 | 10,000 | 308.07 | 77.02 |
| Native Metal, balanced policy | f32 | 4 | 10,000 | 299.04 | 74.76 |

Both native runs matched all seven CASA products and their validity masks.
The largest normalized RMS differences were 3.00 × 10⁻⁷ on CPU (residual)
and 4.35 × 10⁻⁶ on Metal (PSF). Mask pixels, sum weights and primary beams
matched exactly on the jointly valid pixels. The [paired receipt](artifacts/issue827-wave3-b8.json)
records the requests, peak RSS, per-product comparisons and CASA reference
checksums. Each checksum covers ordered relative file names, lengths and
bytes, excluding table lock files.

The timings are individual calls with uncontrolled background load.
The Metal run requested `parallel=True` and recorded the balanced policy,
with the worker count unmeasured. Filesystem cache state was uncontrolled.
The standard gridder builds its spheroidal kernels directly.
The native extension was built at main
`f7b7c987991ecb083b15de9273d87d00da25e5e4` with a local EVLA X-band primary
beam change. Its SHA-256 is
`cc265e707eeee8b80657565204c3842522509f604eb56358ceef23ba4e225d3d`.
The NAS archive `issue-827-wave3-b8-reference-20261209` contains all
seven CASA products and an identical copy of the paired receipt.
A read-back on 2026-12-14 matched every reference SHA-256. To reproduce
the digests, visit files in sorted relative path order, omit
`table.lock`, and feed each UTF-8 relative path, one zero byte, the
unsigned eight-byte big-endian file length and the file contents into
SHA-256. These results apply only to the 64-channel selection.
