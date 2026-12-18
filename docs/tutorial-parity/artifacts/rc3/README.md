# 1.0 RC3 qualification record

The revised [release/1.0 candidate](https://github.com/bglenden/casa-rs/commit/a523333b1a18790fb328c4e8336483704dca94e3) is untagged and awaiting owner approval to tag `v1.0.0-rc3`. It merges [PR #2813](https://github.com/bglenden/casa-rs/pull/2813) onto the prior [blocked commit](https://github.com/bglenden/casa-rs/commit/ca93e5877c4928818ca85c9e72132c1ca0f1dec6), backporting the shared fixes from [#2704](https://github.com/bglenden/casa-rs/pull/2704) / [#782](https://github.com/bglenden/casa-rs/issues/782), [#2707](https://github.com/bglenden/casa-rs/pull/2707), and [#2811](https://github.com/bglenden/casa-rs/pull/2811) (plus tests) in addition to [#2803](https://github.com/bglenden/casa-rs/pull/2803), [#2808](https://github.com/bglenden/casa-rs/pull/2808), and [#2810](https://github.com/bglenden/casa-rs/pull/2810). Both blockers reported in [#2812](https://github.com/bglenden/casa-rs/issues/2812) (the Linux FFTW prime-pair cache bound and the unmodified MG0414 line cube preflight/restoring-beam failures) are resolved. This branch holds qualification evidence separately so updating records cannot move `release/1.0`.

- **Candidate commit:** `a523333b1a18790fb328c4e8336483704dca94e3` (tree `3ad3f4b936c9b1b262c37c4e6885b131bd0e311b`, `PR #2813`)
- **Planned tag (not yet created):** `v1.0.0-rc3`
- **Release CI (`scope=release`):** [run 50132922492](https://github.com/bglenden/casa-rs/actions/runs/50132922492) — all 8 jobs `success` (`ci_scope`, `coverage`, `smoke`, `rust_checks` `6,885` passed / `8` slow / `48` skipped / `0` failed including `casa-fft::api plan_memory::a_measured_prime_pair_fits_the_linux_cache_charge` PASS in `26.668s`, `python_package`, `perf_tools`, `docs`, `lint_test`)
- **Python Release (build-only):** [run 50132928219](https://github.com/bglenden/casa-rs/actions/runs/50132928219) — attempt 2 `success` (`release_checks` and `Publish release artifacts` `skipped`)
- **Bundle SHA-256:** `6c842a1baa6e8ff6571117b834db51f529e1c58487203be0a61b098715494c95`
- **Annotated receipt (`target/release-tag.txt`):** `casa-rs-release-v1 a523333b1a18790fb328c4e8336483704dca94e3 50132928219 50132922492 6c842a1baa6e8ff6571117b834db51f529e1c58487203be0a61b098715494c95 github`

## Checks on `a523333b1`

The [package and test record](final-package.json) stores all 9 release asset sizes/digests, workflow job records, installed package test results, T1.5 results, and source test counts for `a523333b1` (retaining `ca93e5877` under `previous_blocked_candidate`).

- **9-asset release bundle:** Linux and macOS copies of `fftw-3.3.11.tar.gz` (`5630c24...`) and `build-fftw.sh` (`067289a...`, matching `HEAD:scripts/build-fftw.sh`) are byte-identical; all 6 wheels (`cp310`–`cp312` Linux `manylinux2014_x86_64` and macOS `macosx_11_0_arm64`) have `Version: 1.0.0rc3`, `RECORD=37`, and bundled `LICENSE`, `COPYING.LESSER`, and `THIRD_PARTY_NOTICES.md`; the 4,459-file source distribution carries `Version: 1.0.0rc3` and license files. Verified by `python3 scripts/release_candidate.py assets`.
- **Local source checks on `a523333b1` tree (`f796d3ab5` / `a523333b1`):** `just arch-check`, `just docs-check`, `./scripts/check-spdx.sh`, `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, `python3 tools/tutorial-parity/run_tutorial_parity.py --check`, `ruff check --select E4,E7,E9,F`, `scripts/test-release-candidate.py` (`13/13`), `casa-fft` Linux (`9` lib + `6` api) and Mac (`9` lib + `5` api), `casa-imaging-deconvolution` (`173` passed, `1` ignored), `casa-imaging` (`486` passed, `13` skipped + `2` doc-tests, including `9/9` worker tests), sibling imaging crates (`casa-imaging-model` `110`, `casa-imaging-operator` `275`/`3` ignored, `casa-imaging-products` `129`, `casa-imaging-runtime` `190`/`4` ignored, `casa-imaging-singledish` `42`), `casa-simulation --lib` via nextest (`161` passed), `casars-cli --features imaging --test t1` (`294` passed), and `casacore-interop` focused imaging/simulator tests (`7` passed, `1` skipped vs `casacore-dev 3.5.0`).
- **Installed Linux packages (`Linux-6.18.65-x86_64-with-glibc2.39`, plus CI on `manylinux2014` glibc 2.17):** `cp310` (`3.10.22`) and `cp312` (`3.12.16`) clean venv wheel installs + `pip check` + isolated `tclean` smokes + snapshot measures passed; `cp312` clean `sdist` build (`maturin build --release --locked`) + smoke passed; `1.0.0rc2 <-> 1.0.0rc3` rollback passed; `MSv2 -> MSv4 -> MSv2` round-trip (`ms_trial.ms`) passed; focused Python science suite passed `65/65` (`25.60s`). Hosted CI also built/tested `cp310`–`cp312` on `manylinux2014` (`glibc 2.17`).
- **Installed Apple silicon packages (`macOS-27.2.1-arm64-arm-64bit`, Gatekeeper `assessments enabled`):** `cp310` (`3.10.22`), `cp311` (`3.11.18`), and `cp312` (`3.12.12`) clean wheel installs + `pip check` + isolated `tclean` smokes + snapshot measures passed; `cp312` clean `sdist` build + smoke (`6m28s`) passed; `1.0.0rc2 <-> 1.0.0rc3` rollback passed; `MSv2 -> MSv4 -> MSv2` round-trip passed; focused Python science suite passed `65/65` (`42.87s`).
- **T1.5 (14 CPU + Metal rows, `macOS-27.2.1` + CASA `6.7.6.14`):** `12/14` `ok: true`; `14/14` passed numerical, mask, and beam checks (`max_nrms = 0.00000402`), with only the two known `point-cube-briggs-global` `.gridwt` inventory failures (`#980`). Uses `CASA_RS_MEASURESPATH=/Users/brianglendenning/.casa/data` (`Nov 2026` IERS/geodetic tables aligned with the CASA oracle); with the April 2026 `casa-measures` snapshot both `1.0.0rc3` and `main` gave `sumwt[0]=207.678` vs CASA `0.0` at the channel-0 `TOPO -> LSRK` boundary.
- **Unmodified MG0414 final cube (`a523333b1` `cp312` wheel):** Passed cleanly (`exit_code=0`, `iterdone=18754`, `nmajordone=5`, `stopcode=2` `"threshold"`, `796.76s`, `ru_maxrss=3,881,385,984` bytes), matching CASA `fitPsfBeam` on all `466/466` channels (`float32` exact across `.psf`, `.image`, `.image.pbcor`; max `float64` diffs `1.78e-15` arcsec / `2.84e-14` deg), passing **8/8** products on common native MS (`image` NRMS `0.00009653`, spectrum NRMS `0.00000220`, ch `277` absorption minimum) and **5/8** products against independent CASA guide inputs (`image` NRMS `0.00040326`, spectrum NRMS `0.00002483`, ch `277`, while `model`/`residual`/`sumwt` retain the documented upstream calibration/flag differences). See [mg0414-weighting.md](mg0414-weighting.md#unmodified-last-call-on-the-revised-release-candidate-a523333b1) and [mg0414-beams.json](mg0414-beams.json).
- **Affected upstream imaging checks (`a523333b1` `cp312` wheel on Mac):** `tclean` restoring-beam NOW cases `7/7` passed, `tclean` `test_mask.*` NOW cases `18/18` passed, `tclean` `test_iterbot.*` NOW cases `32/33` passed (only pre-existing `test_iterbot_cube_nsigma.1` `.residual` NRMS `0.044475`; fullstokes cases passed with matched IERS epoch), `tclean-psfcutoff` `10/11` passed (`mtmfs_065` retains documented near-zero `.model.tt1` exception), and `deconvolve` (143 cases) scored `109/30/4` vs Mac CASA `136/3/4` with 0 regressions. See [imaging.md](imaging.md#revised-candidate-a523333b1-mac-installed-wheel-recheck).

## Remaining owner-disposition items

These previously documented items remain open for explicit owner disposition before/at tagging or release notes sign-off:
1. **3C129 complete post-fix image comparison:** Earlier run predated #2808/#2807 fixes; common-data calibration/smoothing/sampled TFCrop controls passed, full end-to-end 3C129 image rerun remains outstanding (not rerun by scope).
2. **3C75 polarization:** 7 calibration tables and 1 Jy control documented; independent guide CLEAN and flag differences remain open in [guides.md](guides.md).
3. **MG0414 independent guide inputs (`#172`):** Unmodified final cube passes `8/8` on common MS and restores image/spectrum on separate inputs, while `model`/`residual`/`sumwt` still reflect earlier upstream calibration/flag differences.
4. **T1.5 global-density `.gridwt` inventory (`#980`):** 2 raw inventory failures (`point-cube-briggs-global` CPU & Metal) due to CASA leaving temporary `.gridwt` on disk.
5. **macOS compatibility targets:** Tested on previously used `macOS 27.2.1` arm64 with Gatekeeper enabled; unverified on **macOS 11** and on a **fresh Mac** machine.
6. **Later branches:** `origin/main` (`c5c959a1d`) and `origin/release/1.1` (`285930547`) are unchanged since PR #2813; no open PRs and no unreviewed fix branches exist.

---

## Historical checks on prior blocked builds (`ca93e5877` and `700500667`)

The sections below preserve exact carried-forward evidence from earlier candidate SHAs (`ca93e5877`, `700500667`, `fbf9d4b9c`, `fa950b459`) with their original build identifiers.

### Blocked build `ca93e5877`

[Python Release](https://github.com/bglenden/casa-rs/actions/runs/49921097666) built all nine files on `ca93e5877` and skipped publication (`BUNDLE_SHA256 = 477abb66746fe6d834ab7c52c3446cf90af723ae0ab4e569f1e6e3ad3b716e87`).

- The [comparison with the preceding build](member-comparison.json) checked uncompressed member bytes and executable permissions. The 4,459-file source distribution and both FFTW files are byte-identical. All three Mac extensions are identical. Each Linux extension differs only in the GNU build ID and the static symbol name table. The executable sections are identical.
- `just release-cpp-interop` passed with casacore 3.7.1 in 258 seconds on `37c4161b` (`1078bcdbf` / `ca93e5877`). There were 552 passes, no failures and ten ignored entries (carried forward; unchanged C++ table surface for `a523333b1`, alongside fresh focused interop runs).
- On `ca93e5877`, [Release CI run 49921092502](https://github.com/bglenden/casa-rs/actions/runs/49921092502/job/153860375567) had 6,878 passes, one failure (FFTW `8191x8191` real cache bound `2,265,120 > 2,097,152`) and 48 skips — subsequently fixed in PR #2813 and passing on `a523333b1`.

## Installed packages from the preceding build (`700500667`)

The [preceding build](https://github.com/bglenden/casa-rs/commit/700500667044b036abb045d4025b1ca7cf2914f7) differs from `ca93e5877` in three corrected Markdown links.

[Python Release](https://github.com/bglenden/casa-rs/actions/runs/49902138181) built the six wheels, source distribution, FFTW source and build recipe. Publication was skipped. The [installation record](installation.json) contains the SHA-256 of each file and the bundle, Python versions, individual test names and imaging metrics.

| Environment | Checks on the installed `700500667` package |
| --- | --- |
| Linux x86-64 | Python 3.10.21, 3.11.16 and 3.12.14 imported the extension and ran `tclean`. The 65 selected Python tests passed on 3.12. The workflow also exercised the wheels on glibc 2.17. |
| Apple silicon | Python 3.10.22, 3.11.18 and 3.12.12 imported the extension and ran `tclean`. The same 65 tests passed on 3.12. Gatekeeper was enabled on this previously used Mac running macOS 27.2.1. |
| CPU and Metal | All 14 T1.5 rows passed the numerical, mask and beam checks (`max_nrms=0.00000402`), with two raw `.gridwt` inventory failures (`#980`). |

## Tutorial results (carried forward across `fa950b459`, `62c43514d`, `700500667`, and development runs)

[All 20 guides](guides.md) passed Jupytext conversion and notebook parsing. The [detailed comparison with side-by-side plots](comparison.md) renders per-guide correctness, timings, product tables, and all 220 comparison figures from the [measurements](guides.json) (spanning development runs and rehearsal wheels, plus the revised `a523333b1` MG0414 final cube figure). Eight passed outright, eleven had at least one raw failure and one stops at unsupported single-dish import options. Of 369 historically listed products, 156 now pass, 174 fail and 39 were not measured. Eight more product failures were outside the old list. Start with the [audit of the original #2805 dispositions](historical-products.md) before interpreting a failure. No accepted difference is counted as a numerical pass.

The [1.0 investigation](https://github.com/bglenden/casa-rs/blob/ca93e5877c4928818ca85c9e72132c1ca0f1dec6/docs/tutorial-parity/rc3.md) gives the controls and scope for each guide. The following observations matter for review.

| Guide | Interpretation of the measured result |
| --- | --- |
| M100 data weights | All seven MeasurementSets passed keyed comparisons, as did 491,674 overlay coordinates and 25 plots. Physical row order differs. [Re-rendering both spectra](m100-controls.json) after the margin change used all 354,664,268 samples. |
| M100 combination and single dish | The combination reached feathering. The dirty PSF and sum of weights differ by 0.0512 and 0.00665, respectively. The two-frame CASA weighting control isolates one cause. The separate uncalibrated single-dish guide stops at ASDM import options outside 1.0. |
| 3C129 | The first full run predates the corrections. Restored images differed by 0.07025 and 0.08130. On common data the [four corrected solves](3c129-controls.json) agreed on flags with maximum error 0.00000801 and all five smoothing controls matched. Restoring CASA's unselected correlation planes removed the TFCrop difference on the [sampled baselines](https://github.com/bglenden/casa-rs/blob/ca93e5877c4928818ca85c9e72132c1ca0f1dec6/docs/tutorial-parity/vla-3c129-pband.md). A complete post-fix image comparison is outstanding. |
| 3C75 | Seven calibration tables passed. The old skipped-flagging explanation does not apply to this run. A model substitution reproduced the 412 flag differences on one scan and window. The [1 Jy control](3c75-controls.json) isolates a separate CASA normalization problem with Briggs weighting and linear interpolation. CASA recovered 0.5767 Jy and the native result was 1.000001 Jy. The [full comparison](https://github.com/bglenden/casa-rs/blob/ca93e5877c4928818ca85c9e72132c1ca0f1dec6/docs/tutorial-parity/vla-3c75-polarization.md) still has later CLEAN and flag differences. |
| G55 and VLA self-calibration | G55 differs in 2,452 of 699,494,400 flags. Replaying both flaggers on either common input matched exactly. Four spectral-index masks in the self-calibration guide differ at the data-dependent cutoff. Earlier missing plots are preserved in the scores. The later coordinate controls are separate. |
| W49A, 3C391 and the Sunspot mosaic | The earlier CLEAN and weighting investigations still apply to the corresponding measurements. W49A reaches 0.0284 normalized RMS on a restored image. The initial 3C391 multiscale image differs by 0.00107 and its residual by 0.02474. The self-calibrated images pass. For the Sunspot guide the final Kelvin image differs by 0.0271 after the long Clark CLEAN. The single-dish image now agrees to 0.0000662. |
| ALMA disk and ACA simulations | A CLEAN selection between peaks differing by seven parts per million explains the disk model discrepancy. The restored image agrees within 0.0000882. CASA stopped before producing four ACA feather products. [Feathering on common inputs](guide-controls.json) checks that step separately. |
| MG0414 | Both engines use the [same NRAO correction records](mg0414-inputs.json). Full HTTP and HTTPS downloads agreed for all 17 years. A separate antenna-position control gave identical offsets and flags. An [independent replay of the initial image](mg0414-weighting.md) traces its 0.107854 difference to the precision of the Briggs density. CASA reproduced every native RFLAG decision on native data. The original `700500667` guide had 12 cross-correlation and 15,248 autocorrelation flag differences after manual selections and failed the cube memory check; see the revised `a523333b1` cube section above for the passing installed-wheel cube result. |

## Compatibility with upstream tests (carried forward from `fa950b459`, `fbf9d4b9c`, and `700500667`)

The [paired summary](summary.md) and [machine-readable results](summary.json) give the first complete 88-suite rehearsal at `fa950b459`. CASA and casa-rs collected the same 2,846 case IDs. CASA passed 2,719, failed eight and skipped 119. The native run passed 2,268, failed 473 and skipped 105. The 14 different skip decisions were all in `tsdimaging`. These counts belong to the first wheel.

The [TFCrop probe](cache.json) measured retained cell-cache bytes on two smaller inputs before and after the streaming change. Flagged samples and persisted column hashes were identical. Retained cell-cache bytes fell to zero on both inputs. This measures the cache alone.

The [case audit](case-audit.json) keeps the [same-build checks](qual-rechecks.json), [published RC2 controls](rc2-checks.json) and targeted later runs distinct. APFS reduced the `imregrid` failures from seven to two and the `importvla` failures from two to zero. The `tsdimaging` failure set was smaller by four cases than RC2. See the [imaging tests](imaging.md) for the independent Linux `deconvolve` and `tclean` results and the revised `a523333b1` Mac imaging rechecks.

On the wheel from `700500667`, 155 of the 156 targeted upstream cases passed. All 18 ACCOR cases passed, including the original selection regression. The [eight selection comparisons](accor-selection.json) and the [gain table and case results](calibration.json) retain the early failures. The only remaining failure in these nine suites is `gaincal_test.test_gainTypeSpline`, also present in RC2. The partial Linux `setjy` directory contained three of thirteen inputs. All 32 cases passed on the Mac with complete fixtures.

The [PlotMS comparison](focused-tests.json) ran the complete unmodified test file on the tested release tree and compared each case against the prior hosted package at `fbf9d4b9c`. Both passed 63 and failed 43, with identical outcomes. This is a separate check from the 88 suites.

## Record history

[Original preparation snapshot](preparation.md) · [Initial source inventory](preparation.json) · [Release procedure](https://github.com/bglenden/casa-rs/blob/ca93e5877c4928818ca85c9e72132c1ca0f1dec6/docs/release-process.md)

## Shared imaging repair and preserved CASA references

[PR #2811](https://github.com/bglenden/casa-rs/pull/2811) merged to [main](https://github.com/bglenden/casa-rs/commit/c5c959a1d1bde21bb79582e3e546916fca23fe1e) (`d162c1bbd` local Mac wheel test) before being backported to `release/1.0` in [PR #2813](https://github.com/bglenden/casa-rs/pull/2813) (`a523333b1`). The [archive manifests](oracle-archives.json) identify the CASA version, guide, inputs and SHA-256 digests for five completed references on the NAS (TW Hya automasking, M100 data weights, 3C75 polarization, 3C129 continuum, and MG0414 line). Readback verified the two latest archive files at 106,501,790,757 bytes for 3C129 and 75,462,060,950 bytes for MG0414. The separate ACA simulation snapshot is marked incomplete because CASA stopped during feathering. It cannot supply a complete reference.

The 3C75 and 3C129 snapshots identify the exact earlier scripts used to run CASA. The candidate changed plot file handling on 3C75 and added native flag export handling for 3C129. Their archived script hashes are not the candidate hashes. Check the manifest against the executed script before reuse. Keep the historical plot results separate.
