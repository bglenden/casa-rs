# VLASS B6 W-projection reference

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

[Issue 827](https://github.com/bglenden/casa-rs/issues/827) ·
[Paired receipt](artifacts/issue827-b6.json) ·
[B8 reference](issue827-wave3-b8.md)

Use the pinned, pointing-corrected VLASS bright-source split. The staged
tree matched all 117 files and 2,707,239,817 bytes before imaging.
CASA selected 655,200 rows for field 1525, SPWs 2–17, channels 0–63,
target intent and UV distance below 12 km. Use DATA, Stokes I, phase
centre 1525, 4096² pixels at 0.6 arcsec, Briggs robust 1, 32 W planes
and two Taylor terms. This is a dirty run with no minor iterations.

| Engine | Grid precision | Workers | Wall seconds | Peak RSS bytes |
| --- | --- | ---: | ---: | ---: |
| CASA 6.7.6.14 | default | 1 | 66.08 | 4,120,838,144 |
| Native CPU | f64 | 1 | 38.88 | 4,974,100,480 |

Time one public `tclean` call per engine in separate fresh processes,
CASA first. Both used new output directories on the same external SSD.
The filesystem cache was uncontrolled and the Wave 4 comparison read
other images concurrently. These individual measurements cannot isolate
kernel generation cost.

CASA's image tool read every pixel of all 15 product pairs. Shapes,
masks, finite locations, coordinates and units matched. Normalized RMS
on common valid pixels reached at most 4.11e-7 (PSF Taylor 1). The
maximum beam difference was 2.39e-7 arcsec on the minor axis. The
receipt includes the effective task requests, native extension hash,
per-product comparisons and reference tree hashes. Recompute each tree
with [tree_identity](../perf_harness/tree_identity.py), excluding
`table.lock`.

The NAS directory `issue-827-b6-reference-20261214` holds the 15 CASA
tables, without volatile locks, and the receipt. Read-back matched all
15 reference hashes and the receipt bytes.
