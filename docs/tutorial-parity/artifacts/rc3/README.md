# 1.0 RC3 qualification record

The [release/1.0 build](https://github.com/bglenden/casa-rs/commit/ca93e5877c4928818ca85c9e72132c1ca0f1dec6) is untagged. It includes [#2803](https://github.com/bglenden/casa-rs/pull/2803), [#2808](https://github.com/bglenden/casa-rs/pull/2808) and [#2810](https://github.com/bglenden/casa-rs/pull/2810). The shared fixes landed on main in [#2804](https://github.com/bglenden/casa-rs/pull/2804), [#2807](https://github.com/bglenden/casa-rs/pull/2807) and [#2809](https://github.com/bglenden/casa-rs/pull/2809). This branch holds evidence separately so that adding results cannot move the release commit.

The planned tag is `v1.0.0-rc3`. **This commit is blocked.** [Release CI](https://github.com/bglenden/casa-rs/actions/runs/49921092502) found one Rust test failure. The unmodified MG0414 guide separately reported a refusal to start the last cube. Neither result is waived.

## Checks on ca93e5877

[Python Release](https://github.com/bglenden/casa-rs/actions/runs/49921097666) built all nine files and skipped publication. The [package and test record](final-package.json) includes archive and member digests, job results, installed test names, C++ interoperability and the raw measurements. The SHA-256 of the release bundle is `477abb66746fe6d834ab7c52c3446cf90af723ae0ab4e569f1e6e3ad3b716e87`. It identifies this rehearsal only.

- The [comparison with the preceding build](member-comparison.json) checked uncompressed member bytes and executable permissions. The 4,459-file source distribution and both FFTW files are byte-identical. All three Mac extensions are identical. Each Linux extension differs only in the GNU build ID and the static symbol name table. The executable sections are identical.
- The three Python versions on each platform below installed the new wheels and ran `tclean` from clean environments. Both sets of 65 Python 3.12 cases passed. The selected round-trip columns matched exactly and the rollback checks passed.
- All 14 CPU and Metal rows met the numerical, mask and beam checks. Maximum normalized RMS was 0.00000391. The same two raw inventory checks failed on the CASA `.gridwt` directory.
- `just release-cpp-interop` passed with casacore 3.7.1 in 258 seconds on the same Git tree. There were 552 passes, no failures and ten ignored entries. The record identifies each ignored case.
- The [Rust test job](https://github.com/bglenden/casa-rs/actions/runs/49921092502/job/153860375567) had 6,878 passes, one failure and 48 skips. Planning a measured 8191 by 8191 real double-precision FFT on Linux retained 2,265,120 bytes. That exceeds the 2,097,152-byte per-pair charge. An isolated local run passed. The hosted observation still disproves the bound. The aggregate lint and test job reported the same failure. The coverage, docs, Python package, smoke and performance tooling jobs all passed.
- The [review of subsequent fixes](https://github.com/bglenden/casa-rs/pull/2803) was refreshed through main `70f409b48` and `prep/1.1.0-rc1` at `ee482d463`. The latter changes the 1.1 version and release documents. The FFTW allowance in [#2704](https://github.com/bglenden/casa-rs/pull/2704) applies to this Linux failure. Both branches also need the static-mask resource check investigated in [MG0414](mg0414-weighting.md).

## Installed packages from the preceding build

The [preceding build](https://github.com/bglenden/casa-rs/commit/700500667044b036abb045d4025b1ca7cf2914f7) differs from this candidate in three corrected Markdown links.

[Python Release](https://github.com/bglenden/casa-rs/actions/runs/49902138181) built the six wheels, source distribution, FFTW source and build recipe. Publication was skipped. The [installation record](installation.json) contains the SHA-256 of each file and the bundle, Python versions, individual test names and imaging metrics. The wheel checks covered every member in RECORD, package version, license files and platform tags.

| Environment | Checks on the installed package |
| --- | --- |
| Linux x86-64 | Python 3.10.21, 3.11.16 and 3.12.14 imported the extension and ran `tclean`. The 65 selected Python tests passed on 3.12. The workflow also exercised the wheels on glibc 2.17. |
| Apple silicon | Python 3.10.22, 3.11.18 and 3.12.12 imported the extension and ran `tclean`. The same 65 tests passed on 3.12. Gatekeeper was enabled on this previously used Mac running macOS 27.2.1. Fresh-machine and macOS 11 checks remain unverified. |
| Both platforms | Each smoke test wrote a PSF and residual. Installed measures worked. The RC2 environment still imported after the RC3 installation and switching back restored RC3. MSv2 to MSv4 to MSv2 preserved the selected main-table columns and spectral coordinates exactly. |
| CPU and Metal | All 14 T1.5 rows passed the numerical, mask and beam checks. Maximum normalized RMS was 0.00000402. Two rows failed the inventory check on the same global-density cube. CASA leaves a temporary `.gridwt` image on disk, as documented in [the CASA behavior log](https://github.com/bglenden/casa-rs/blob/ca93e5877c4928818ca85c9e72132c1ca0f1dec6/docs/CASA%20%28C%2B%2B%29%20bugs.md). |

[CI on the preceding build](https://github.com/bglenden/casa-rs/actions/runs/49902132837) failed on three documentation links outside the MkDocs site. The aggregate job reported the same failure. Rust and Python passed. [#2809](https://github.com/bglenden/casa-rs/pull/2809) and [#2810](https://github.com/bglenden/casa-rs/pull/2810) change only those links. Both passed `just docs-check`, the strict MkDocs build and a check of the rendered links against the source files. A release receipt requires successful checks on the commit to tag.

## Tutorial results

[All 20 guides](guides.md) passed Jupytext conversion and notebook parsing. The [measurements](guides.json) record individual builds, inputs, task errors, wall times and product comparisons. They span development runs and rehearsal wheels. Eight passed outright, eleven had at least one raw failure and one stops at unsupported single-dish import options. Of 369 historically listed products, 156 now pass, 174 fail and 39 were not measured. Eight more product failures were outside the old list. Start with the [audit of the original #2805 dispositions](historical-products.md) before interpreting a failure. No accepted difference is counted as a numerical pass.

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
| MG0414 | Both engines use the [same NRAO correction records](mg0414-inputs.json). Full HTTP and HTTPS downloads agreed for all 17 years. A separate antenna-position control gave identical offsets and flags. An [independent replay of the initial image](mg0414-weighting.md) traces its 0.107854 difference to the precision of the Briggs density. CASA reproduced every native RFLAG decision on native data. The original guide had 12 cross-correlation and 15,248 autocorrelation flag differences after manual selections. Its cube failed the memory check. |

## Compatibility with upstream tests

The [paired summary](summary.md) and [machine-readable results](summary.json) give the first complete 88-suite rehearsal at `fa950b459`. CASA and casa-rs collected the same 2,846 case IDs. CASA passed 2,719, failed eight and skipped 119. The native run passed 2,268, failed 473 and skipped 105. The 14 different skip decisions were all in `tsdimaging`. These counts belong to the first wheel.

The [TFCrop probe](cache.json) measured retained cell-cache bytes on two smaller inputs before and after the streaming change. Flagged samples and persisted column hashes were identical. Retained cell-cache bytes fell to zero on both inputs. This measures the cache alone.

The [case audit](case-audit.json) keeps the [same-build checks](qual-rechecks.json), [published RC2 controls](rc2-checks.json) and targeted later runs distinct. APFS reduced the `imregrid` failures from seven to two and the `importvla` failures from two to zero. The `tsdimaging` failure set was smaller by four cases than RC2. See the [imaging tests](imaging.md) for the independent Linux `deconvolve` and `tclean` results.

On the wheel from `700500667`, 155 of the 156 targeted upstream cases passed. All 18 ACCOR cases passed, including the original selection regression. The [eight selection comparisons](accor-selection.json) and the [gain table and case results](calibration.json) retain the early failures. The only remaining failure in these nine suites is `gaincal_test.test_gainTypeSpline`, also present in RC2. The partial Linux `setjy` directory contained three of thirteen inputs. All 32 cases passed on the Mac with complete fixtures.

The [PlotMS comparison](focused-tests.json) ran the complete unmodified test file on the tested release tree and compared each case against the prior hosted package at `fbf9d4b9c`. Both passed 63 and failed 43, with identical outcomes. This is a separate check from the 88 suites.

## Record history

[Original preparation snapshot](preparation.md) · [Initial source inventory](preparation.json) · [Release procedure](https://github.com/bglenden/casa-rs/blob/ca93e5877c4928818ca85c9e72132c1ca0f1dec6/docs/release-process.md)

## Shared imaging repair after qualification

[PR #2811](https://github.com/bglenden/casa-rs/pull/2811) merged to [main](https://github.com/bglenden/casa-rs/commit/c5c959a1d1bde21bb79582e3e546916fca23fe1e) with the tested tree `cab12ada33aa7ae63f5b07d62beb418e0be64155`. The [uncapped cube control](mg0414-weighting.md#unmodified-last-call-on-the-repaired-main-branch) passed on the corrected main sources. All eight products passed on identical input. With separate calibration, five passed and three retained the measured discrepancies. This repair is absent from the blocked release commit.

The main checks passed architecture, documentation, lint and all 297 CLI imaging cases. In the eight imaging crates 1,457 tests passed, including nine worker tests run separately, and 22 were ignored. The 14 CPU and GPU T1.5 comparisons passed numerical, mask and beam checks. The same two global-density inventory checks still report the missing CASA `.gridwt` directory. The maximum normalized RMS was 0.00000402.

## Preserved CASA references

The [archive manifests](oracle-archives.json) identify the CASA version, guide, inputs and SHA-256 digests for five completed references on the NAS. Those references cover TW Hya automasking, M100 data weights, 3C75 polarization, 3C129 continuum and the MG0414 line guide. Readback verified the two latest archive files at 106,501,790,757 bytes for 3C129 and 75,462,060,950 bytes for MG0414. The separate ACA simulation snapshot is marked incomplete because CASA stopped during feathering. It cannot supply a complete reference.

The 3C75 and 3C129 snapshots identify the exact earlier scripts used to run CASA. The candidate changed plot file handling on 3C75 and added native flag export handling for 3C129. Their archived script hashes are not the candidate hashes. Check the manifest against the executed script before reuse. Keep the historical plot results separate.
