# CASA tclean and PlotMS test sources

These files retain the original tests and copyright notices. Trailing
whitespace was removed. See the shared
[upstream license](../upstream-image-tests/6.7.6.14/LICENSE).

- [CASA 6.7.6.14](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse?at=refs%2Ftags%2F6.7.6.14)
  at `9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2` supplies the public
  `casatasks/tests/tasks/test_task_tclean.py`,
  `casatasks/tests/tasks/test_task_sdintimaging.py`,
  `casatools/tests/tools/synthesisutils/test_tool_synthesisutils.py`,
  `casatools/tests/tools/vpmanager/test_tool_vpmanager.py`, and the
  tclean-only regression and performance modules under `casatests/`. There
  are no standalone upstream test modules for `widebandpbcor`,
  `apparentsens`, `synthesisdeconvolver`, `synthesisimager`,
  `synthesismaskhandler`, `synthesisnormalizer`, `synthesisimstore`, or
  `iterbotsink` in CASA 6.7.6.14 (`test_task_tclean.py` exercises
  `widebandpbcor` and `synthesisimager`).
  Use [the accepted case scope](../tclean-case-scope.json) and #980 for
  the casa-rs imaging checks. The upstream modules require CASA fixtures
  and include MPI and performance configurations.
- [casaplotms 2.9.1](https://open-bitbucket.nrao.edu/projects/CASA/repos/casaplotms/browse/tests/plotms/test_task_plotms.py?at=e05a21b9b343f67f82b24ec1949ffd9d0367f362)
  at `e05a21b9b343f67f82b24ec1949ffd9d0367f362` supplies
  `tests/plotms/test_task_plotms.py`. It collects 106 tests with the pinned
  package and contains both definitions of the upstream duplicated PNG test
  name. The CASA runner uses `casatestdata/unittest/plotms`, a desktop or
  virtual display, and the pinned casaplotms package. #1032 owns the static
  casa-rs task comparisons and performance qualification.

## Generate the tclean case inventory

From the checkout root, use Python 3 to generate the case matrix and summary
from the vendored test and the [recorded CASA signature](../casa-6.7.6.14/tasks/tclean.json).
The reports record hashes of both inputs. The gap report classifies cases
against the checked-out casa-rs contract.

```sh
python3 -I tools/casa-compat/extract_tclean_test_cases.py
python3 -I tools/casa-compat/classify_tclean_test_cases.py \\
    --cases target/tclean-case-inventory/tclean-casa-test-cases.json \\
    --output target/tclean-case-inventory/tclean-casa-test-gaps.json
```

Pass the generated matrix to `tclean_case_matrix.py --cases` for a CASA
comparison. That comparison needs the pinned CASA runtime and casatestdata.

In `test_tool_vpmanager.py`, `vpmanager_test.tearDownClass` guards
`shutil.rmtree` for `aperture_pol9.im`, `imaperture_pol9.im`, and
`reaperture_pol9.im` with `ignore_errors`, and skips unlinking
`AntennaResponsesDesc.tabdsc` if absent, when
`CASARS_UPSTREAM_TEST_IMPLEMENTATION == "casa-rs"` because CASA C++
`ALMAAperture` ray-tracing leaves those scratch images in the working
directory during `test9` and `createantresp` leaves the scratch table
descriptor file `AntennaResponsesDesc.tabdsc` in the working directory
during `test12`-`test14`, whereas `casa-rs` resolves `AntennaResponses`
records and writes `<imdir>/AntennaResponses` without writing scratch
directories or files to the working directory.
