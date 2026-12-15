# CASA image and coordinate tool tests

These are the 11 Python modules under `casatools/tests/tools/image/`,
the module under `casatools/tests/tools/coordsys/`, and the modules under
`casatools/tests/tools/regionmanager/`, `casatools/tests/tools/imagepol/`,
and `casatools/tests/tools/linearmosaic/` from CASA 6.7.6.14 at
`9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2` (there is no standalone
`imagemetadata` module in CASA 6.7.6.14; `test_tool_regionmanager.py`
exercises `imagemetadata` and uses `unittest/rgtool`). Copyright notices
and test assertions are retained. Trailing whitespace is removed. See the
shared [upstream license](../upstream-image-tests/6.7.6.14/LICENSE).

Run a module with `tools/casa-compat/upstream_image_tool_suite.py` under
the installed CASA Python. For `--implementation casa-rs`, the runner
uses the public `casars.tools.image` and `casars.tools.coordsys` entry
points. CASA still supplies the other tools used to build fixtures and
inspect results. Both runs get separate local fixture copies and working
directories. Each implementation writes its own pytest log and JUnit report.

### Image metadata

The 511 Wave 1 checks in [#2731](https://github.com/bglenden/casa-rs/pull/2731)
include 451 cases in 16 upstream task modules, 56 in three upstream tool
modules and four local comparisons. Count the shared `regionmanager`
module once. Its 34 cases are part of the 56. The
[four direct checks](../../../frontends/casars-python/python/tests/test_imagemetadata.py)
cover detached calls and reopening, single-beam headers, per-plane beams
and CASA readback after native edits. They generate their input images
with CASA 6.7.6.14. Run them with the native package and CASA installed.

```sh
python3 -m pytest -q frontends/casars-python/python/tests/test_imagemetadata.py
```

The [paired counts](../upstream-image-tests/README.md#wave-1-qualification)
include all 19 upstream modules. The
[release record](../upstream-plot-imaging-tests/README.md#verifying-the-staged-casa-tests)
lists the original assertions that failed after restoring the upstream
files. A local pass does not replace a failed upstream assertion.

### Large images and invalid inputs

The `image_statistics` case `test_CAS_11460` creates a 32.2 GiB Float
cube. Run it on a volume with room for the cube and its scratch data. To
run the other statistics cases on a smaller volume, use
`--only 'not test_CAS_11460'`.

On unequal beams, the two complex linear polarization tests remove
`hh` unconditionally. CASA leaves this incomplete product after failure.
The [separate checks](../../../tools/casa-compat/test_r11_native_outputs.py)
require a valid equal-beam product and no output for unequal beams.
