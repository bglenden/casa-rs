# Comparing the 1.0 guides with CASA

Truth class: current descriptive
Last reality check: 2026-12-16
Verification: just docs-check

The [tutorial index](https://github.com/bglenden/casa-rs/tree/v1.0.0-rc3/tutorials)
lists the 20 scripts selected from [#2802](https://github.com/bglenden/casa-rs/pull/2802).
The [scope](https://github.com/bglenden/casa-rs/issues/2769) includes only
steps available in 1.0. The registry also identifies nine 1.1 guides and
one reference entry with no executable script. The tests below consume a
checkout at the candidate revision and an installed package.

## Run one guide

Use a native Python environment with the wheel and plotting dependencies,
a separate CASA 6.7.6.14 Python interpreter with casatools and casaplotms,
and a local measures directory. The disk example stages its FITS model and
antenna list from the checkout, so the compact measures tables suffice. Choose a fresh working directory on a
filesystem that supports CASA table locking. Avoid spaces in the path for
the external CASA tools. For the macOS runs, use APFS for both products
and scratch files. The TW Hya restart uses atomic file exchange, which
failed on an HFSX test volume. Set `TMPDIR` in both shells before
starting Python if the startup disk cannot hold the temporary MS copies.
Set `NATIVE_PYTHON`, `CASA_PYTHON` and
`CASA_RS_MEASURESPATH` to absolute paths. On macOS, if the soft file
descriptor limit is 256, raise it in the test shell with `ulimit -Sn 8192`
before running large mosaics. No system setting needs to change.

From the root of the checkout, with Jupytext installed in the driver environment,
run the following commands.

```sh
runner=tools/tutorial-parity/run_tutorial_parity.py
python3 "$runner" --list
python3 "$runner" --check --require-jupytext
mkdir -p target
work="$(mktemp -d "$PWD/target/paired.XXXXXXXX")"
python3 "$runner" --run sim_alma_ppdisk \
  --native-python "$NATIVE_PYTHON" --casa-python "$CASA_PYTHON" \
  --measures-path "$CASA_RS_MEASURESPATH" \
  --data-root "$PWD/target/tutorial-data" --work-root "$work" \
  --timeout 36000
```

The disk simulation uses a repository fixture. For public archives, add
`--download` on the first run. The [registry](https://github.com/bglenden/casa-rs/blob/v1.0.0-rc3/tools/tutorial-parity/registry.json)
gives the URL and expected content for each input. Keep the cache separate
from the work directory. Reusing a work directory replaces that guide's
previous products. Never supply an observation directory as workspace.

## Qualify the set

Replace `--run sim_alma_ppdisk` with `--all-implemented` or supply explicit
IDs in batches. The larger VLA runs take hours and a single guide can
require hundreds of GB including the cache and both output trees. The
timeout applies to each engine. Copy the reports and logs before recycling
scratch space. To rebuild the report from retained results, run

```sh
python3 "$runner" --report-only --work-root "$work" --embed-images
```

Read `summary.md` for the overall result, `summary.json` for the detailed
scores, and `report.html` for plots and timings. Each guide has separate
engine logs and a `comparison.json`. Check the candidate commit, interpreter
and package versions, measures source, input digests, engine return codes
and elapsed times in the release record. Timings include task setup and
I/O. Use an idle machine for performance claims.

A completed script can still fail comparison. The runner checks persisted
products with C++ casatools. It reports missing products, task errors and
plot failures, even if both interpreters encountered the same problem.
Check discrete flags and masks as well as numerical arrays. The usual
normalized RMS limit is 0.001. Product-specific checks include a tighter
relative limit of 0.00005 for sum of weights. Noise simulations have
separate statistical checks. Treat a task listed under `deferred` as
outside the tested surface. A documented cause does not change a failed
score. Retain the raw result and any independent control together.

## What the development runs establish

These observations are from the 1.0 backport tested during development.
Use the release PR for the candidate SHA, installed-wheel runs and the
decision on each remaining difference.

| Guide | Result or limitation |
| --- | --- |
| ALMA and VLA disk simulations | Both paired runs passed. The model is shared with the FITS tests. |
| First Look at Image Analysis, Imaging and Self-Calibration | All three paired runs passed. The original TW Hya data have five fields, 17 scans and 68,335 rows. The smoothed selection has one field, six scans and 44,772 rows. |
| TW Hya automasking | All 62 products passed, including the restart. The largest normalized RMS error was below 0.000002. The mask grew from 39,015 to 40,887 pixels in the restart control. |
| ACA simulation | 34 paired images passed. CASA failed during TP feathering. Four native feather products have no matching reference in this run. |
| ALMA simalma | 51 of 53 image checks passed. Two TP analysis images differ. Comparing against the ACA model instead reproduces CASA's output within 0.00000018. The two TP comparisons still fail. |
| VLA G192 | The 1,769,355-row MS, nine calibration tables and 22 plots passed. The model column error was below 0.00000068. |
| [W49A](w49a.md) | The five MS comparisons and 13 plots passed. Compact-array density accumulation and long CLEAN still fail the strict image checks. The largest restored image difference is 0.0284. |
| [Sunspot Band 6](sunspot-band6-images.md) | The field-versus-time text export matched all 1,788 CASA records. The 100,000-iteration Clark CLEAN and the single-dish flux conversion have distinct differences. See the controls below. |
| [M100 data weights](m100-data-weights.md) and combination | The full-resolution 12 m and 7 m inputs have different channel counts. Compare combined rows by key and report physical order separately. The combination uses the supplied TP cube from the ACA reference archive. The optional joint SDINT step is outside 1.0. |
| M100 single dish | The uncalibrated TP archive requires ASDM import options outside the 1.0 profile. Testing the imaging task in isolation cannot establish an end-to-end pass. |
| [VLA 3C391](vla-3c391.md) | All flags matched in both MeasurementSets. The first multiscale CLEAN failed the restored, PB-corrected and residual comparisons at 0.00107, 0.00209 and 0.02474. The self-calibrated images passed. |
| VLA G55 | The flags agree after time and frequency cropping. A later calibration-sensitive difference affects 2,452 of 699,494,400 flags. See the controls below. |
| VLA self-calibration | Both MeasurementSets, eight calibration tables and the SNR comparison passed. Four spectral-index or error images fail exact mask comparison. |
| [VLA 3C75](vla-3c75-polarization.md#full-guide-replay) | All seven calibration tables passed. The guide reported two missing plots and later flag and image differences. Paired point-source and scan controls isolate a CASA per-channel Briggs normalization error in the dirty cube. Later differences remain separate. |
| VLA 3C129 and MG0414 | Check the individual engine and product records for each guide. Optional 1.1 sections, including wideband PB correction, rotation-measure fitting, antenna plots and interactive viewers, do not contribute passes. |

See the [CASA behavior notes](<../CASA (C++) bugs.md>) for the restart,
model metadata and sky-model selection controls. The development runs
also corrected a native error in gridding parallel-hand flags. The earlier
TW Hya discrepancy was reproducible without any CLEAN iterations. For the
selected channel, 1,050 rows had just one correlation flagged. Matching
CASA's channel-level flag before interpolation reduced the sum-of-weights
error from 0.01336 to below 0.00000007, with double precision retained.

## Installed-wheel controls

On Apple silicon the first RC3 rehearsal wheel passed all three First
Look comparisons, 62 TW Hya images on APFS and 134 VLA disk images.
All 55 images passed in the installed `simalma` run. Keep the two
earlier TP failures in the development record. In the ACA simulation, 34 paired
images passed. The original report counted four more images after
checking only that their native values were finite and nonzero. CASA
[stopped during feathering](<../CASA (C++) bugs.md#simanalyze-crashes-calling-feather-when-combining-tp-int-datasets-2769>).
The runner now reports the failed call and all four unpaired images.

The ALMA disk simulation illustrates why the comparison checks several
products. The normalized RMS errors were 0.00000126 for the PSF and
0.0000882 for the restored image. The model (0.0146), residual (0.0372),
difference (0.00165) and fidelity (0.00140) failed. Repeated runs can
change the order of nearly equal CLEAN components.

In two traces, the first 4,525 locations agreed. Several earlier
exchanges of consecutive components canceled out. At the last minor
iteration before a visibility update (cycle 9, step 661, counting from
zero), the candidates at (75, 4) and (0, 27) differed in absolute
amplitude by about seven parts per million. Diagnostic runs selecting
the other pixel at that one step reduced the model error below 0.00000043
and the residual error below 0.000021 in two repeats. This isolates the
sensitivity to the selection at a cycle boundary. The wheel retains the
normal selector and the four failed comparisons.

## Sunspot controls

Using the same interferometer image separates the 100,000-iteration
Clark CLEAN sensitivity tracked in [#2777](https://github.com/bglenden/casa-rs/issues/2777)
from single-dish gridding and feathering. In the Linux PM03 comparison,
the Kelvin map had identical masks and 0.0000661 normalized RMS error.
The gridder-derived beam was 26.740592 arcsec. CASA's beam model gave
26.722411 arcsec. Converting Kelvin to Jy/beam squares the ratio of the
beam widths, giving a 0.001363 difference. Assigning CASA's beam to a
diagnostic copy reduced that error to 0.0000661. Keep the original beam
and record the failed comparison.

With the same CASA interferometer image for both runs, the final
primary-beam-corrected Kelvin image differed by 0.0000194. With the
single-dish beam also held fixed, the error fell to 0.000000752. Using
the same single-dish input as well reduced it to 0.000000316.
The independent images remain the release comparison.

The paired Band 6 run after the coordinate correction had identical
single-dish masks, with errors of 0.0000662 in the image and 0.000121 in
the weight image. The independent 100,000-iteration interferometer image
still differed by 0.353, and the final Kelvin image by 0.0271.

## M100 imaging

The 70-channel combination reached feathering on both engines. The dirty
PSF already differed by 0.0512 and the sum of weights by 0.00665. The
[CASA behavior notes](<../CASA (C++) bugs.md>) describe the per-array
controls that reproduced CASA's use of two coordinate frames in the cube
density weights. This is an independent comparison failure. The controls
do not establish that every later difference is due to weighting.

## VLA flagging and self-calibration

On G55, the initial phase and bandpass solutions have normalized errors
of 0.0000124 and 0.00000238. The corrected visibility error is 0.00000329.
Replaying the nine flagging and extension steps on a common calibrated
input gave identical flags and row flags on both engines. This held with
either engine supplying the input. It isolates the sensitivity to the
calibrated data, while the independent runs still fail exact agreement.

In the self-calibration guide, the preliminary spectral-index and error
masks differ at one pixel. The first self-calibrated pair differ at three.
For each engine, solving the two-term system with the PSF peaks and residual
planes and taking 10% of the positive peak of the zeroth solution reproduced
the intensity cutoff. Applying it to the restored intensity reproduced
each saved mask exactly. The cutoffs were about 12.3856 and 6.28134
microJy per beam. All four pixels lie within 0.00028 microJy per beam
of the corresponding cutoff on both engines.

For the two static overlays the native scripts export each series and
draw the pair with Matplotlib. CASA supplies the reference overlay. The
self-calibration phase series had 174 and six samples, with a maximum
difference of 0.0003 degrees. Both M100 weight series agreed exactly
over 414,120 and 77,554 samples. This checks the data used for each
figure. Persistent PlotMS sessions remain outside the 1.0 API.

## M100 visibility matching

For data weights the input windows have different numbers of channels.
Within each data description the comparator sorts by time, field and both
antenna IDs. It rejects duplicate keys, missing rows, inconsistent shapes
and mismatches in flags or UVW. It reads bounded chunks including flagged
data and reports both column errors and the physical ordering separately.
See [#168](https://github.com/bglenden/casa-rs/issues/168) for the keyed
comparison and [#2782](https://github.com/bglenden/casa-rs/issues/2782)
for physical row order.
