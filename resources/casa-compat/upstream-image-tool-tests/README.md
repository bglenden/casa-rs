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

The `image_statistics` case `test_CAS_11460` creates a 32.2 GiB Float
cube. Run it on a volume with room for the cube and its scratch data. To
run the other statistics cases on a smaller volume, use
`--only 'not test_CAS_11460'`.

In `test_tool_imagepol.py`, `po_complexfraclinpol_test.tearDown` and
`po_complexlinpol_test.test_multibeam` guard `shutil.rmtree('hh')` with
`ignore_errors` when `CASARS_UPSTREAM_TEST_IMPLEMENTATION == "casa-rs"` because
CASA's `complexlinpol` and `complexfraclinpol` create the output directory
before rejecting unequal per-plane beams, whereas `casa-rs` fails before
creating any output directory.
