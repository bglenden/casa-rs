# CASA image task tests

The suite files come from `casatasks/tests/tasks/` in the
[CASA 6.7.6.14 release](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatasks/tests/tasks?at=refs%2Ftags%2F6.7.6.14)
at commit `9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2`. Trailing whitespace
is removed. The imported assertions and copyright notices are retained.
See the [upstream license](6.7.6.14/LICENSE).

`tools/casa-compat/upstream_image_suite.py` runs each of the 29 imported image
task modules (`deconvolve`, `exportfits`, `feather`, `imbaseline`, `imcollapse`,
`imcontsub`, `imdev`, `imfit`, `imhead`, `imhistory`, `immath`, `immoments`,
`impbcor`, `importfits`, `impv`, `imrebin`, `imreframe`, `imregrid`, `imsmooth`,
`imstat`, `imsubimage`, `imtrans`, `imval`, `makemask`, `rmfit`, `specfit`,
`specflux`, `specsmooth`, `spxfit`) under installed CASA 6.7.6.14 and the casa-rs Python
task interface (or standalone with `--no-casa` via `run_upstream_release_suites.py`).
It stages the matching `casatestdata/unittest` fixture directory separately for each run,
retains pytest logs and JUnit results, and uses CASA's tools as independent
fixture builders and output readers. Before a native subprocess reads fixtures
built by an open CASA image tool, the harness flushes those tables to disk.

The `impv` suite retains the upstream `UnboundLocalError` assertions for the
CASA run. Its casa-rs run checks the specific validation errors for those
same calls, which avoid CASA's uninitialized local during error cleanup.

The `immath` beam precision test finds the native log records by their
message prefixes. The CASA run uses the upstream line offsets. Both runs
check the same beam values and precision.

The invalid-interpolation `imregrid` case checks CASA's `RuntimeError`
in the control run and the native task's interpolation-specific
`ValueError` from parameter validation.

The copied `imval` and `spxfit` modules retain CASA's original assertions.
[Separate checks](../../../tools/casa-compat/test_r11_native_outputs.py)
compare `imval` with the high-precision SIN projection and constrain
`spxfit` rounding and zero-degree-of-freedom log differences to the
measured pixels. See [the diagnosis](../../../docs/CASA%20%28C%2B%2B%29%20bugs.md).
