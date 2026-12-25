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

The original `vpmanager` class cleanup removes scratch files left by
CASA's ALMA aperture calculation and response-table creation. A separate
test checks the native output records, the table and absence of scratch
files. Keep the original cleanup error visible.

## R1.1 synthesis coverage

The inventory counts exposed names. The table records the narrower scope
exercised by [paired tests](../../../frontends/casars-python/python/tests/)
against CASA 6.7.6.14. Run them with `CASA_RS_TESTDATA_ROOT` pointing to
the directory containing `unittest/`. They require an importable casa-rs
build and CASA for the reference measurements.

The [paired timing report](../../../suites/perf/imager/evidence/issue2699-synthesis.md)
covers the integrated tool workflow and a joint SDINT cube, including the
extra cost of the short prediction and regridding case.

| Item | Evidence under the Python test directory | Scope or outstanding limitation |
| --- | --- | --- |
| #2750 sdintimaging | [test_sdintimaging.py](../../../frontends/casars-python/python/tests/test_sdintimaging.py) | The 21 upstream cases exercise standard and mosaic cubes, Taylor terms, joint and separate inputs, flagged channels, automatic PSFs, polarization and major-cycle limits. Focused comparisons cover CASA and tclean, channel beams, coordinates, masks, PSF, residual, model, restored image, primary beam, iteration summaries and invalid inputs. |
| #2751 synthesisimager | [test_synthesisimager.py](../../../frontends/casars-python/python/tests/test_synthesisimager.py) | Standard Stokes I continuum and cube. Cross-read density grids, selected prediction and unchanged unselected cells. See the [standard grid edge exception](../../../docs/CASA%20%28C%2B%2B%29%20bugs.md#standard-gridft-loses-boundary-taps-in-the-psf-2751). |
| #2793 synthesisimager CF cache | [test_synthesis_cfcache.py](../../../frontends/casars-python/python/tests/test_synthesis_cfcache.py) | AW-projection `drygridding`, selective/full `fillcfcache`, strict `reloadcfcache`, standard-grid NoOp controls, invalid call order and empty lists, incomplete/corrupt/incompatible rejection, bidirectional CASA CF-cache interoperability (`aterm` and `psterm`), and PSF/weight/PB/mask/dirty-image parity. See the [CASA reloadCFCache crash and empty-list SWIG bugs](../../../docs/CASA%20%28C%2B%2B%29%20bugs.md#synthesisimager-cf-cache-reload-crash-empty-list-and-unvalidated-blank-stubs-2793). |
| #2752 synthesisutils | [selection](../../../frontends/casars-python/python/tests/test_synthesisutils.py), [cube conversion](../../../frontends/casars-python/python/tests/test_synthesisutils_cube.py), [parameters](../../../frontends/casars-python/python/tests/test_synthesis_params.py), [partitions](../../../frontends/casars-python/python/tests/test_synthesis_partitions.py) | Checks grid completeness and frequency selection. The unchanged exact-frequency assertion still fails under the [approved one-step exception](#r11-evidence-index). |
| #2753 synthesisimstore, #2756 and #2794 synthesisnormalizer | [Store operations](../../../frontends/casars-python/python/tests/test_synthesisnormalizer.py) and [partition density exchange](../../../frontends/casars-python/python/tests/test_synthesisimager.py) | Handle lifetime; single-term, multi-term (`mtmfs`), faceted, and cube/multi-polarization gather, scatter, normalization, per-plane beam sets, and masks; 4D/5D uniform, Briggs, absolute Briggs, UV-tapered, and per-channel density gathering, scattering, and CASA cross-reading; atomic failure cleanup. |
| #2754 synthesismaskhandler | [test_synthesismaskhandler.py](../../../frontends/casars-python/python/tests/test_synthesismaskhandler.py) | Single-polarization mask pruning and returned counts and persisted pixels. |
| #2755 synthesisdeconvolver | [test_synthesisdeconvolver.py](../../../frontends/casars-python/python/tests/test_synthesisdeconvolver.py) | Högbom, Clark and two-term point-scale MT-MFS. Includes cycle records, restored images, spectral index and error, and PB correction. |
| #2757 iterbotsink | [test_iterbotsink.py](../../../frontends/casars-python/python/tests/test_iterbotsink.py) | Cycle limits, stopping decisions, reset and idle pause. The headless implementation rejects a pause that needs an active viewer. |
| #2758 combined workflow | [test_synthesis_cycle.py](../../../frontends/casars-python/python/tests/test_synthesis_cycle.py) and [example](../../../frontends/casars-python/examples/synthesis_cycle.py) | Two stop conditions, prediction, further major cycle, restored products, lock release and repeat execution. |

Use `unittest/vishead/ngc5921.ms` for the modular workflow,
`unittest/synthesisutils/` for frequency selection and
`unittest/tclean/refim_point.ms` for the small SDINT comparisons.
The full SDINT suite also needs `unittest/sdintimaging/`.

The [supplemental frequency tests](../../../frontends/casars-python/python/tests/test_synthesisutils.py)
read the fixtures in place. Stage `unittest/synthesisutils/` on a
filesystem that supports table locks and set `CASA_RS_TESTDATA_ROOT`
to the parent of `unittest/`. On the Mac's external volume CASA
reported an unsupported lock and returned a record without
`freqstart` for all three SOURCE queries. All four tests passed on
the internal volume after verifying that the 554 copied files matched
the originals byte for byte.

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
24361c87fdd4304417541f0a4612a0be9d8e56a712092ba0084ed4b426b79ad4  casa-6.7.6.14/test_tool_vpmanager.py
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
All 56 files match CASA commit
`9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2` after stripping trailing
whitespace and blank lines at EOF. Source paths are
`casatasks/tests/tasks/test_task_<name>.py` and
`casatools/tests/tools/<tool>/test_tool_<name>.py`. For `ms_statwt`
the tool directory is `ms`. Both implementations run the same assertions.
Compare JUnit IDs and skip status with the release runner's
`--unfiltered --implementation both`. The JSON report records each
outcome and the runner fails on missing, duplicate or mismatched cases.

Run the [supplemental checks](../../../tools/casa-compat/test_r11_native_outputs.py)
separately with the CASA interpreter, installed native package, measures
and `CASA_RS_TESTDATA_ROOT` set.

```sh
"$CASA_RS_CASA_PYTHON" -m pytest -q -s tools/casa-compat/test_r11_native_outputs.py
```

The paired replay on Apple M2 used CASA 6.7.6.14. All IDs matched and
neither implementation skipped any cases in this table. CASA passed each
case. Times are single-run pytest seconds including setup and teardown.
Failed runs can end early.

| Suite | IDs | Native passes | Failures | Errors | CASA s | Native s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| conjugatevis | 10 | 10 | 0 | 0 | 23.080 | 4.413 |
| hanningsmooth | 21 | 21 | 0 | 0 | 54.144 | 48.064 |
| imagepol | 17 | 15 | 2 | 0 | 0.262 | 0.224 |
| imval | 31 | 30 | 1 | 0 | 0.808 | 0.408 |
| phaseshift | 27 | 25 | 2 | 0 | 97.340 | 88.335 |
| spxfit | 5 | 4 | 1 | 0 | 4.257 | 1.207 |
| uvcontsub | 40 | 38 | 2 | 0 | 10.641 | 7.274 |
| vpmanager | 17 | 16 | 0 | 1 | 1.338 | 0.275 |

The `vpmanager` error occurred during class cleanup after all 17 bodies.
The two shadowed `imrebin` methods also passed on both sides when only
their names were made distinct in a temporary copy. These extra runs and
the supplemental cases are excluded from the upstream totals.

The owner accepted these nine results on 2026-12-15 under
[#2699](https://github.com/bglenden/casa-rs/issues/2699), conditional on
retaining the original failures and passing the supplemental checks.
All nine supplemental cases passed. The [separate concat replay](../upstream-ms-tests/README.md#concat)
covers the 22 cases for [#2782](https://github.com/bglenden/casa-rs/issues/2782).

The regionmanager suite also exercises imagemetadata. The runner
substitutes both tools for that suite. The two widebandpbcor cases use
the shared tclean module as described above. The paired checks below
cover apparentsens, msuvbin and mstransformer. Six modular tools without
standalone upstream tests use the focused comparisons in the synthesis
table.

### Paired qualification of the 45 standalone suites

The [per-suite record](../evidence/upstream-r11-20261215.json) for
[#2699](https://github.com/bglenden/casa-rs/issues/2699) links each
source checksum to the digest of the collected pytest IDs, the JUnit
checksums, counts and every nonpassing ID. For each suite, the IDs from
both implementations matched fresh collection exactly. Multiple trials
had the same outcomes within each selected set. Each ID counts once per
implementation. An omitted status in the record means zero.

| Group | Suites | IDs per side | CASA passes | CASA failures | casa-rs passes | casa-rs failures | casa-rs errors | Skips per side |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [Image tasks and tools](../upstream-image-tests/README.md#wave-1-qualification) | 19 | 507 | 507 | 0 | 503 | 4 | 0 | 0 |
| MS and vpmanager | 21 | 345 | 341 | 2 | 337 | 5 | 1 | 2 |
| Single dish | 3 | 62 | 62 | 0 | 62 | 0 | 0 | 0 |
| sdintimaging and synthesisutils | 2 | 34 | 33 | 1 | 33 | 1 | 0 | 0 |
| **Total** | **45** | **948** | **943** | **3** | **935** | **10** | **1** | **2** |

CASA had no errors. Each side executed 946 cases. The two
`msuvbinflag` skips remain in the collection count. The 49
`imbaseline` helper cases exercise CASA on both sides. The original
`vpmanager` teardown error counts as an error. Both CASA failures in
`fixplanets` used a materialized MMS. Both passed after preserving
the FIELD links, as [#2759](https://github.com/bglenden/casa-rs/issues/2759)
explains. The `synthesisutils` frequency assertion failed on both sides.

This record combines runs from multiple builds on Linux x86-64 and
Apple M2. It includes the [MS trials](https://github.com/bglenden/casa-rs/issues/2761),
the [full SDINT comparison](https://github.com/bglenden/casa-rs/issues/2750),
the restored assertions above and post-merge qualification. The
`rmfit` and `imagepol` runs use the rotation measure fix in
`b10b9f099`. The `imbaseline` runner in `31cf0e3b8` preserves the
original private CASA import. The release wheel still needs its own run.
Shared suites, paired scripts and supplemental tests are separate.

### Fixture staging for the release replay

The runner copies fixture data into a private directory. For a Multi-MS it
recreates links between tables that share the same directory in the input.
It copies independent tables separately, even if their contents match.
Some upstream tests pass the resolved input path to the shell unquoted.
If `--out` resolves to a path containing spaces or shell metacharacters,
the runner uses the system temporary directory for the staged inputs and
working copies. Choose a shell-safe `TMPDIR` with room for both copies.
The requested `--out` directory still holds the reports.

On 15 December 2026 a focused Apple M2 replay used CASA 6.7.6.14,
the existing native build and casatestdata `f66117094`. The staged
`fixplanets` MMS retained 18 root subtable links without sharing writes
with the original. All 17 cases passed on each implementation, with the
same case IDs as the earlier audit. This result leaves the historical
counts above intact. Repeat the comparison on the release wheel.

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
used a tolerance for phaseshift after the ephemeris fix. The original
assertions give the results above. For msuvbinflag,
only the two radial cases passed. Both upstream skips remain visible. See
[the updated MS timings](https://github.com/bglenden/casa-rs/issues/2761)
for fixvis, vishead and flagcmd, including the remaining slower cases.

The exact-frequency synthesisutils assertion and the msuvbinner fixed mean
remain visible upstream failures. The owner accepted those precision
differences on 2026-12-13, subject to passing independent
[frequency](../../../frontends/casars-python/python/tests/test_synthesisutils.py)
and [weighted mean](../../../frontends/casars-python/python/tests/test_msuvbinner.py)
checks. See [the measured differences](../../../docs/CASA%20%28C%2B%2B%29%20bugs.md).
