# ALMA protoplanetary disk tutorial

Truth class: current descriptive
Last reality check: 2026-12-23
Verification: just docs-check

This page records the CASA comparison for the single-interferometer disk
tutorial. See [simulation imaging and analysis](../casars-simanalyze-user-guide.md)
for multi-array and total-power workflows.

## Source and sequence

The source is [CASA Guide revision 41893](https://casaguides.nrao.edu/index.php?title=Protoplanetary_Disk_Simulation_CASA_6.6.6&oldid=41893),
labelled CASA 6.6.6. Its four illustrations retain CASA 5.4 filenames.
The numerical reference was generated with CASA **6.7.6.14**. The
original illustrations provide a visual comparison.

The public input is [ppdisk672_GHz_50pc.fits](https://bulk.cv.nrao.edu/almadata/public/casaguides/sim_inputs/ppdisk672_GHz_50pc.fits),
the Wolf & D'Angelo (2005) disk model. Cite that paper for scientific use.
The unmodified 270 KiB FITS is a small import regression fixture; full MS,
images, renderer arrays and transient runs stay outside default gates.
The antenna input is CASA's public `alma/simmos/alma.out20.cfg`, supplied
explicitly to both engines from the same runtime-data installation.

The Guide sequence is `imhead`; `ia.open/shape/toworld/close` and
`qa.formxxx` to inspect the centre; `simobserve`; `simanalyze`.
The observation uses J2000 `18h00m00.031s -22d59m59.6s`, a 0.76 arcsec map,
1200 seconds, ALMA out20 and no thermal noise. Imaging uses 192×192 pixels,
natural weighting, 10,000 Clark iterations, threshold `1e-7Jy`, the input
model as start model, and residual/convolved-model analysis panels.

### Explicit differences and classified steps

| Step | Classification and impact |
| --- | --- |
| CASA's interactive `default/inp/go` shell | External shell convenience. Both Python routes pass the same explicit task arguments and canonical defaults. |
| Header inspection | Both routes call their native `imhead` on the original FITS. Native FITS import now follows casacore's legacy `FREQ-LSR`, uppercase `HZ`, `RESTFREQ` and FITS brightness-unit aliases. |
| Image centre | The Guide supplies the observing direction explicitly. CASA measures the model centre at `18:00:00.03100 -022.59.59.602830`. The native simulation computes the centre during task preparation. |
| FITS start model | The literal Guide `simanalyze(modelimage='...fits')` fails in CASA 6.7.6.14 and the native RC1. CASA reports “Model image … is not a readable Table”. Both replay routes use their own lossless `importfits` first. |
| Stored observation time | The native replay uses `hourangle='35s'` to compensate for CASA [storing TAI as UTC](../CASA%20(C%2B%2B)%20bugs.md#the-simulator-stores-tai-as-utc) at the Guide's 2014 reference date. Both columns are labelled UTC, use seconds, and are compared within one representable binary64 step. |
| Screen display | External interactive display. Both evidence runs use headless `graphics='file'`, preserving every tutorial PNG and panel selection. The shared renderer also handles screen/both. |
| Fidelity | Preserve CASA's original result, plus an independent CASA control changing only its `%f` floor to full precision. Native fidelity follows the existing [documented corrections](../CASA%20(C%2B%2B)%20bugs.md#simanalyze-writes-the-fidelitys-floor-to-six-decimal-places): full-precision floor and dimensionless ratio. |
| Seven selected analysis panels | CASA warns about six axes, then draws fidelity over difference in the sixth panel. The native document retains both complete layers and their colour scales in that panel. |
| `.tclean.last` | Not produced: the programme's existing task-parameter policy does not save implicit last files. Numerical products are independent of graphics. |
| Failed rerun / selected input overlap | Native preparation preserves prior products and refuses input/output collisions, correcting CASA's deletion before preparation succeeds; recorded in the CASA bugs document. |

## Numerical and figure evidence

On the RC1 follow-up replay, the two J2000-to-HADEC conversions at the same
reference epoch and first antenna produced hour-angle offsets of
`-29425.513573028766 s` (CASA) and `-29425.513573230226 s` (casa-rs).
Adding the respective offsets to the leap-second-aligned reference time
and the integration midpoint reproduced both stored values exactly.
The roughly 0.20 µs difference in the hour-angle offsets crosses a
rounding boundary when added to about 4.9 billion MJD seconds. TIME and
TIME_CENTROID differ by one binary64 step (0.954 µs) on all 147,000 rows.
The comparator checks the UTC frame and seconds unit before applying that
one-step limit. Flags, weights and sigma still require exact equality.

The [historical machine-readable comparison](ppdisk-alma/comparison.json)
records the earlier run with exact stored TIME, all 15 image products,
masks/units/coordinates/beams, the full 147,000-row MS, and the four
figures' actual artists. Numerical acceptance is normalized
RMS ≤0.001. The figure check compares every plotted sample/pixel, panel
count, selection, axes, labels, units, display limits, markers, colours,
statistics annotations and font sizes. Numerical limits use the same
relative scientific tolerance; raster subtraction is not an acceptance gate.
WCS references, increments and reference pixels are checked axis by axis,
with frame identifiers and projection; negative controls reject angular
errors even when a much larger spectral value is unchanged.
Original CASA fidelity is reported separately from its corrected control.

Each row below places the original Guide illustration, current CASA and
native output side by side. The Guide and current CASA can differ because
of their versions; the current paired run is the scientific comparison.

| Guide figure | Guide / CASA 6.7.6.14 / casa-rs |
| --- | --- |
| `psim2-5.4.alma.out20.skymodel.png` | ![Sky model comparison](ppdisk-alma/skymodel-comparison.png) |
| `psim2-5.4.alma.out20.observe.png` | ![Observation comparison](ppdisk-alma/observe-comparison.png) |
| `psim2-5.4.alma.out20.image.png` | ![Image comparison](ppdisk-alma/image-comparison.png) |
| `psim2-5.4.alma.out20.analysis.png` | ![Analysis comparison](ppdisk-alma/analysis-comparison.png) |

![Native minus current CASA numerical differences](ppdisk-alma/numerical-differences.png)

## Reproduce

Run the canonical Jupytext script
[`tutorials/sim_alma_ppdisk.py`](../../tutorials/sim_alma_ppdisk.py) through the
shared parity harness
[`tools/tutorial-parity/run_tutorial_parity.py`](../../tools/tutorial-parity/run_tutorial_parity.py)
(see [TESTING.md](../../TESTING.md#casa-guide-tutorial-parity) for full options,
including `--casa-reference-root` to reuse a preserved CASA oracle without
overwriting it). The registry stages the repository FITS model and
`alma.out20.cfg` antenna list automatically, and each engine runs `importfits`
before passing the CASA image to `simanalyze`. Set `NATIVE_PYTHON` to a Python
interpreter with the release wheel and `plot` extra, `CASA_RS_CASA_PYTHON` to
CASA 6.7.6.14, and configure
[measures data](../install.md#measures-data-and-antenna-configurations).

```sh
mkdir -p target
work="$(mktemp -d "$PWD/target/ppdisk.XXXXXXXX")"
python3 tools/tutorial-parity/run_tutorial_parity.py \
  --run sim_alma_ppdisk \
  --native-python "$NATIVE_PYTHON" \
  --casa-python "$CASA_RS_CASA_PYTHON" \
  --measures-path "$CASA_RS_MEASURESPATH" \
  --data-root "${CASA_RS_TUTORIAL_DATA_ROOT:-$PWD/target/tutorial-data}" \
  --work-root "$work"
```

The runner compares all 15 image products (using the full-precision fidelity
control from CASA's convolved model and difference image), WCS coordinates,
UTC timestamps, exact flags/weights/sigma, and all four paired PNG figures,
writing `summary.json`, `summary.md`, `report.html`, and
`$work/sim_alma_ppdisk/comparison.json`.

The default end-to-end regression uses the same small eight-antenna inputs
as the existing graphics oracle and compares 13 products from an actual
CASA run, including the documented full-precision fidelity control.

```sh
cargo test -p casa-parity --test api legacy_simulation_fits
cargo test -p casa-parity --test api simanalyze_task_casa::
```

With the `test` and `plot` extras, check native rendering, retained plot
payloads, and WCS/UTC negative controls directly against
`tutorials/sim_alma_ppdisk.py` on a synthetic sky model.

```sh
"$NATIVE_PYTHON" -m pytest frontends/casars-python/python/tests/test_ppdisk_tutorial.py
```

## Timing

The historical comparison used release builds, the same host and inputs,
and serial runs. The times include import, startup, scientific outputs
and file rendering.

[Timing samples](ppdisk-alma/timing.json), median of three runs:

| Engine | Import | Simulate + figures | Image/analyze + figures | Total |
| --- | ---: | ---: | ---: | ---: |
| CASA 6.7.6.14 | 0.019 s | 2.385 s | 7.774 s | 10.182 s |
| casa-rs release | 0.013 s | 3.227 s | 3.340 s | 6.587 s |

Native total time is 1.55× faster on this case. Both runs include evidence artist capture; source/runtime imports and initial header inspection precede the timed task sequence.
