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

## R1.1 synthesis coverage

The inventory counts exposed names. The table records the narrower scope
exercised by [paired tests](../../../frontends/casars-python/python/tests/)
against CASA 6.7.6.14. Run them with `CASA_RS_TESTDATA_ROOT` pointing to
the directory containing `unittest/`. They require an importable casa-rs
build and CASA for the reference measurements.

| Item | Evidence under the Python test directory | Scope or outstanding limitation |
| --- | --- | --- |
| #2750 sdintimaging | [test_sdintimaging.py](../../../frontends/casars-python/python/tests/test_sdintimaging.py) | The 21 upstream cases exercise standard and mosaic cubes, Taylor terms, joint and separate inputs, flagged channels, automatic PSFs, polarization and major-cycle limits. Focused comparisons cover CASA and tclean, channel beams, coordinates, masks, PSF, residual, model, restored image, primary beam, iteration summaries and invalid inputs. |
| #2751 synthesisimager | [test_synthesisimager.py](../../../frontends/casars-python/python/tests/test_synthesisimager.py) | Standard Stokes I continuum and cube. Cross-read density grids, selected prediction and unchanged unselected cells. See the [standard grid edge exception](../../../docs/CASA%20%28C%2B%2B%29%20bugs.md#standard-gridft-loses-boundary-taps-in-the-psf-2751). |
| #2752 synthesisutils | [selection](../../../frontends/casars-python/python/tests/test_synthesisutils.py), [cube conversion](../../../frontends/casars-python/python/tests/test_synthesisutils_cube.py), [parameters](../../../frontends/casars-python/python/tests/test_synthesis_params.py), [partitions](../../../frontends/casars-python/python/tests/test_synthesis_partitions.py) | Checks grid completeness and frequency selection. The unchanged exact-frequency assertion still fails under the [approved one-step exception](#r11-evidence-index). |
| #2753 synthesisimstore and #2756 synthesisnormalizer | [test_synthesisnormalizer.py](../../../frontends/casars-python/python/tests/test_synthesisnormalizer.py) | Handle lifetime, partition gathering and single-term continuum normalization. These comparisons exclude facets, multi-term stores and specialized Briggs density metadata. |
| #2754 synthesismaskhandler | [test_synthesismaskhandler.py](../../../frontends/casars-python/python/tests/test_synthesismaskhandler.py) | Single-polarization mask pruning and returned counts and persisted pixels. |
| #2755 synthesisdeconvolver | [test_synthesisdeconvolver.py](../../../frontends/casars-python/python/tests/test_synthesisdeconvolver.py) | Högbom, Clark and two-term point-scale MT-MFS. Includes cycle records, restored images, spectral index and error, and PB correction. |
| #2757 iterbotsink | [test_iterbotsink.py](../../../frontends/casars-python/python/tests/test_iterbotsink.py) | Cycle limits, stopping decisions, reset and idle pause. The headless implementation rejects a pause that needs an active viewer. |
| #2758 combined workflow | [test_synthesis_cycle.py](../../../frontends/casars-python/python/tests/test_synthesis_cycle.py) and [example](../../../frontends/casars-python/examples/synthesis_cycle.py) | Two stop conditions, prediction, further major cycle, restored products, lock release and repeat execution. |

Use `unittest/vishead/ngc5921.ms` for the modular workflow,
`unittest/synthesisutils/` for frequency selection and
`unittest/tclean/refim_point.ms` for the small SDINT comparisons.
The full SDINT suite also needs `unittest/sdintimaging/`.

Both standalone suites run by default in release qualification. For focused checks from the repository
root, run each with the pinned CASA interpreter and the native package on
its import path.

```sh
for suite in synthesisutils sdintimaging; do
    "$CASA_RS_CASA_PYTHON" tools/casa-compat/run_upstream_release_suites.py \
        --suite "$suite" --implementation both --unfiltered \
        --casatestdata "$CASA_RS_TESTDATA_ROOT" --out "target/upstream-$suite"
done
```

SHA-256 checksums of the staged copies after whitespace normalization follow.

```text
beea344a522b82a5a215921308565382819d1ac654d579b4c6e1c1e4368eb2ed  casa-6.7.6.14/test_task_sdintimaging.py
f3d5904205799c59a90147583feee3e9bb410bf02c45fc2553248567881ae67f  casa-6.7.6.14/test_tool_synthesisutils.py
b4038922095dbfef8843afe5b24547a87e46420e6dafcf030d4cbb7eaee76d46  casa-6.7.6.14/test_tool_vpmanager.py
```

### Shared widebandpbcor cases

The `test_mosaic_mtmfs` class in the pinned `test_task_tclean.py`
calls `widebandpbcor` twice in each of `test_mtmfs_standard_onefield`
and `test_mtmfs_standard_twofield`. Both runs use CASA to generate the
input images so that the comparison isolates PB correction.

```sh
"$CASA_RS_CASA_PYTHON" tools/casa-compat/upstream_plot_imaging_suite.py widebandpbcor \
    --casatestdata "$CASA_RS_TESTDATA_ROOT" --fixture refim_oneshiftpoint.mosaic.ms \
    --out target/upstream-widebandpbcor --implementation both
```

### Verifying the staged CASA tests

The [R1.1 checksum list](../upstream-r11.sha256) covers the 45 modules
added for [#2699](https://github.com/bglenden/casa-rs/issues/2699), the
shared tclean module, nine earlier task modules from
[#644](https://github.com/bglenden/casa-rs/issues/644) and the MS statwt
tool module. From the repository root, run
`shasum -a 256 -c resources/casa-compat/upstream-r11.sha256` on macOS or
`sha256sum -c resources/casa-compat/upstream-r11.sha256` on Linux.
These hashes identify the files in this repository after whitespace
normalization and any edits listed below. Compare against the pinned
CASA source separately when checking upstream identity.

Seven modules select different behavior with
`CASARS_UPSTREAM_TEST_IMPLEMENTATION=casa-rs`. The runner's
`--unfiltered` option removes case filters only. Report results from
these branches separately from a run with the original CASA tests.

| Modules | Difference in the staged native run |
| --- | --- |
| [imval and spxfit](../upstream-image-tests/README.md) | imval uses a coordinate limit of `5e-16` in place of `1e-16`. spxfit uses `2.5e-7` in place of `2e-7` and normalizes zero-error log lines. |
| [phaseshift](../upstream-ms-tests/README.md) | Checks field directions with an absolute tolerance of `1e-10` rad in place of exact equality. |
| [conjugatevis](../upstream-ms-tests/README.md) | Checks the modification time in nanoseconds and the inode to detect an overwrite within a second. |
| [uvcontsub](../upstream-ms-tests/README.md), [imagepol](../upstream-image-tool-tests/README.md) and vpmanager | Cleanup tolerates missing files or directories that CASA leaves behind. |

The regionmanager suite also exercises imagemetadata. The runner
substitutes both tools for that suite. The two widebandpbcor cases use
the shared tclean module as described above. The paired checks below
cover apparentsens, msuvbin and mstransformer. Six modular tools without
standalone upstream tests use the focused comparisons in the synthesis
table.

### R1.1 evidence index

The [initial implementation PR](https://github.com/bglenden/casa-rs/pull/2731)
records the tested revisions, counts and three-trial timings below. For
later changes see [the release tracker](https://github.com/bglenden/casa-rs/issues/2699)
and the synthesis table above. Signature inventory alone does not establish
behavioral parity.

| PR evidence | Items |
| --- | --- |
| Wave 1, [image suites](../upstream-image-tests/) | makemask, imfit, imcontsub, imcollapse, imsmooth, imval, imrebin, imreframe, imhistory, specflux, specfit, specsmooth, spxfit, rmfit, imdev, imbaseline |
| Wave 1, [image tool suites](../upstream-image-tool-tests/) | regionmanager, imagemetadata, imagepol, linearmosaic |
| Wave 2, [MS cases](../upstream-ms-tests/) | asdmsummary, conjugatevis, cvel2, defintent, fixplanets, fixvis, flagcmd, importfitsidi, importuvfits, listfits, listhistory, listsdm, listvis, msuvbinflag, phaseshift, plotants, uvcontsub, vishead, visstat, msuvbinner |
| Wave 2, paired MS checks | [msuvbin](../../../tools/casa-compat/msuvbin_oracle.py), [mstransformer](../../../tools/casa-compat/mstransformer_oracle.py) |
| Wave 2, standalone tool | [vpmanager](casa-6.7.6.14/test_tool_vpmanager.py) |
| Wave 3a, [single dish](../upstream-calibration-tests/) | [sdtimeaverage, sdpolaverage and sdfixscan](../../../frontends/casars-python/python/tests/test_sdaverage_fixscan.py) |
| Wave 3b, imaging | [apparentsens and widebandpbcor](../../../tools/casa-compat/sensitivity_pb_oracle.py) |

The paired scripts run both implementations in the same Python environment.
Set `CASA_RS_TESTDATA_ROOT` to the parent of `unittest/vishead/ngc5921.ms`
and `unittest/msuvbinner/refim_point.ms`. Use the following from the
repository root with the native package on the Python path.

```sh
for suite in msuvbin mstransformer sensitivity_pb; do
    "$CASA_RS_CASA_PYTHON" "tools/casa-compat/${suite}_oracle.py" || exit 1
done
```

The [parity record](https://github.com/bglenden/casa-rs/issues/2759)
records 27 passing phaseshift cases after the ephemeris fix. For msuvbinflag,
only the two radial cases passed. Both upstream skips remain visible. See
[the updated MS timings](https://github.com/bglenden/casa-rs/issues/2761)
for fixvis, vishead and flagcmd, including the remaining slower cases.

The exact-frequency synthesisutils assertion and the msuvbinner fixed mean
remain visible upstream failures. The owner accepted those precision
differences on 2026-12-13, subject to passing independent
[frequency](../../../frontends/casars-python/python/tests/test_synthesisutils.py)
and [weighted mean](../../../frontends/casars-python/python/tests/test_msuvbinner.py)
checks. See [the measured differences](../../../docs/CASA%20%28C%2B%2B%29%20bugs.md).
