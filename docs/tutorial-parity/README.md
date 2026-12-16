# CASA Tutorial Parity

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

The CASA Guide "First Look" tutorials are checked section by section by the
declarative runner in `scripts/tutorial_parity`. Its twelve version-1 section
manifests (`scripts/tutorial_parity/sections/`) cover First Look at Image
Analysis (`imhead`, `imstat`, `immoments`, `exportfits`) and First Look at
Imaging (from `listobs` and the uv-coverage plots through cleaning and
primary-beam correction). Each section runs on three surfaces, CASA, the
command line and Python, and compares their products.

The [M100 replay](m100-data-weights.md) compares reweighting and visibility
weight plots on the public full-resolution 12 m and 7 m archives.

## Runtime contract

- `CASA_RS_TUTORIAL_DATA_ROOT` is the only tutorial-data root; it holds the
  pack paths the manifests declare.
- `CASA_RS_CASA_PYTHON` selects the optional CASA oracle interpreter.
- Native Python is found by `scripts/resolve-python.sh` and counts only when
  it can import the installed `casars._core` extension.
- Task and parameter names are allowlisted by the schema. Workers accept only
  JSON requests produced from validated manifests, never Python or shell
  fragments.
- A missing CASA, native Python, network or dataset is recorded as typed
  `unavailable` evidence, never as a success or a fallback to another surface.
- Plot sections compare text point manifests; casa-rs does not render PNG
  plots.

The [G192 bandpass sequence](vla-bandpass-slope.md) covers both calibration passes,
the fitted spectrum and [all 17 guide figures](artifacts/g192-guide-review.pdf).
The [3C286 replay](alma-3c286.md) covers self-calibration, the Q residual investigation and derived polarization.

The [VLA self-calibration replay](vla-self-calibration.md) records the
visibility split, gain solutions and MT-MFS images from both calibration chains.

## Commands

Validate the manifests and list the sections, without external resources:

```sh
python3 scripts/tutorial_parity/runner.py validate --all
python3 scripts/tutorial_parity/runner.py run --dry-run --all
```

Run one section (omit `--surface` for all three):

```sh
python3 scripts/tutorial_parity/runner.py run \
  --section alma-first-look-image-analysis:01-imhead-continuum-header \
  --surface casa --surface cli --surface python
```

Evidence, review records and the section's Markdown and HTML documentation are
written atomically under the pack paths the manifest declares. The runner's
tests run with `scripts/test-perf-tools.sh`.

The [VLA 3C391 continuum replay](vla-3c391.md) compares the published
headless calibration and imaging script on real data.

## ALMA IRAS 16293 Band 9

The [Band 9 replay](iras16293-band9.md) records the visibility preparation and
matched H13CN moment products from NRAO’s frozen cube.

## VLA IRC+10216

The [IRC+10216 replay](irc10216-calibration-transform.md) records
paired prior calibration, transform and continuum residual evidence.

## VLA adaptive-scale examples

The G55 standard-gridder and W-projection `deconvolver='asp'` commands are
experimental CASA references. Native `tclean` rejects them before imaging with
`deconvolver="asp" is not implemented by casa-rs yet (#223)`. The refusal applies
to the tutorial's `fusedthreshold` and `largestscale` combinations, including
the requests that save model visibilities.
[VLA guide, revision 36701](https://casaguides.nrao.edu/index.php?oldid=36701) ·
[CASA 6.7.6 release notes](https://casadocs.readthedocs.io/en/v6.7.6/notebooks/introduction.html#tclean)

## ALMA Band 6 Sunspot

The [image-domain comparison](sunspot-band6-images.md) records paired FITS imports,
solar-coordinate shifts, disk rescaling, regridding, crops, feathering and
Kelvin export with all seven guide figures.

The [Sunspot comparison](sunspot-band6.md) records paired dirty mosaics and the
image-domain feathering through Kelvin FITS export on the public data.

## VLA Sgr A source subtraction

The [Sgr A replay](vla-source-subtraction.md) separates visibility prediction
from image comparisons for the three array configurations.

## VLA 3C75 polarization

The [3C75 replay](vla-3c75-polarization.md) compares the calibration tables
and calibrated target visibilities from the published starting dataset.

## VLA 3C129 P-band continuum

The [3C129 comparison](vla-3c129-pband.md) separates correlation flagging,
gain and delay solves, visibility weights and wide-field imaging.

## Source pages

- CASA Guides: <https://casaguides.nrao.edu/index.php/Main_Page>
- ALMA tutorials: <https://casaguides.nrao.edu/index.php/ALMA_Tutorials>
- VLA tutorials:
  <https://casaguides.nrao.edu/index.php?title=Karl_G._Jansky_VLA_Tutorials>
- Simulation tutorials:
  <https://casaguides.nrao.edu/index.php/Simulating_Observations_in_CASA>
