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

## Wave 1 qualification

The [R1.1 audit](https://github.com/bglenden/casa-rs/issues/2699)
matched all collected pytest IDs against both JUnit reports for each of
the 19 modules below. The totals count each ID once per side, including
when a suite ran multiple trials. There were no skips, missing IDs,
duplicate IDs within a trial or errors. Numbers in
the last column count failed assertions in the original modules. The
[release record](../upstream-plot-imaging-tests/README.md#verifying-the-staged-casa-tests)
documents their disposition. The
[four direct metadata tests](../upstream-image-tool-tests/README.md#image-metadata)
are separate from these totals.

| Suite | Collected and run per side | CASA passes | casa-rs passes | casa-rs failures |
| --- | ---: | ---: | ---: | ---: |
| imbaseline | 220 | 220 | 220 | 0 |
| imcollapse | 21 | 21 | 21 | 0 |
| imcontsub | 10 | 10 | 10 | 0 |
| imdev | 18 | 18 | 18 | 0 |
| imfit | 33 | 33 | 33 | 0 |
| imhistory | 9 | 9 | 9 | 0 |
| imrebin | 21 | 21 | 21 | 0 |
| imreframe | 6 | 6 | 6 | 0 |
| imsmooth | 13 | 13 | 13 | 0 |
| imval | 31 | 31 | 30 | 1 |
| makemask | 26 | 26 | 26 | 0 |
| rmfit | 11 | 11 | 11 | 0 |
| specfit | 20 | 20 | 20 | 0 |
| specflux | 5 | 5 | 5 | 0 |
| specsmooth | 2 | 2 | 2 | 0 |
| spxfit | 5 | 5 | 4 | 1 |
| imagepol | 17 | 17 | 15 | 2 |
| linearmosaic | 5 | 5 | 5 | 0 |
| regionmanager | 34 | 34 | 34 | 0 |
| **Total** | **507** | **507** | **503** | **4** |

These are paired runs from the same CASA release across several builds.
The `imval` and `linearmosaic` results are from Apple M2. The other
pairs ran on Linux x86-64. The `rmfit` and `imagepol` rows include the
rotation-measure correction after the integration merge. The
[seven supplemental tests](../../../frontends/casars-python/python/tests/test_rmfit.py)
failed on the merged implementation and passed with the correction.
They compare the stored products and masks, including signed turns, a
foreground, a narrow band, partial data and the
[independent chi-square control](../../../docs/CASA%20%28C%2B%2B%29%20bugs.md#rotation-measure-fit-statistics-can-depend-on-the-previous-spectrum).

### Rotation measure timings

On an Apple M2 with 24 GB, the release extension used one thread for
Rayon, OpenMP, OpenBLAS and Accelerate. The table gives the median of
three trials in milliseconds spent inside the task, including its file
I/O. The original task suite made 17 calls across 11 cases. The focused
measurements made one call per trial after one warm-up. Each wrote all
six products to fresh paths on the same disk.

| Input | CASA 6.7.6.14 | Before | After |
| --- | ---: | ---: | ---: |
| Original suite, 17 calls | 427.0 | 120.7 | 113.7 |
| Narrow band, `rmfg=1` | 40.35 | 28.50 | 27.51 |
| 30 MHz steps, `sigma=0.01`, `rmmax=500` | 67.07 | 27.95 | 26.04 |

The two focused inputs use the seeded 20 × 20 × 4 × 20 cubes in
[`test_rmfit.py`](../../../frontends/casars-python/python/tests/test_rmfit.py).
The earlier implementation failed all seven supplemental tests, so its
times describe cost only. Individual medians rose from 19.52 to 20.70 ms
for `test_algorithm`, 13.38 to 13.62 ms for `test_rmfit_basics` and
0.85 to 0.88 ms for `test_needsQUV`. CASA took 20.58 ms for
`test_algorithm`. All other case medians were below CASA's.

Run the following with each release extension on the Python path and
use separate output directories for each build.

```sh
"$CASA_RS_CASA_PYTHON" tools/casa-compat/upstream_image_suite.py rmfit \
  --casatestdata "$CASA_RS_TESTDATA_ROOT" --implementation both \
  --trials 3 --out target/rmfit-qualification
```

### Replaying imbaseline

Use CASA 6.7.6.14 and the `casatestdata` checkout at
`f661170943a0c6eafd6cd0b51ed09ddcb7b36f78`. Materialize the symlinks
and preserve the tracked `table.lock` files in the local copies.
`expected.bl.ms` records its 400 rows in the lock while `table.dat`
still reports zero. Omitting the lock prevents the private MS-to-image
helper from reading that table.

```sh
"$CASA_RS_CASA_PYTHON" tools/casa-compat/upstream_image_suite.py imbaseline \
  --casatestdata "$CASA_RS_TESTDATA_ROOT" --implementation both \
  --trials 1 --out target/imbaseline-qualification
```

The suite imports `casatasks.private.task_imbaseline.imbaseline`. The
runner keeps that import on the CASA side. Replacing it with the public
wrapper makes `test_imbaseline_01` fail on a path validation assertion
before the expected private `ValueError`. The native run substitutes
`casars.tasks.imbaseline` at both import sites. Each timing file has
171 distinct calls, comprising 120 generated execution cases, 48
generated output cases and three other calls including the expected
error. The other 49 tests exercise CASA's private helpers on both sides.
