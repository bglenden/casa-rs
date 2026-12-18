# Imaging comparisons

These measurements use the installed rehearsal packages, with controls on the preceding release candidate. The raw outcomes include every inventory and threshold failure.

## tclean

The pinned 6.7.6.14 inventory supplied 251 active NOW cases. The unchanged paired CPU harness passed 238 and failed 13 using double precision. The audit replayed all 13 failures with the published RC2 wheel in the same Linux environment. Every failure reproduced. Twelve full product records matched exactly. For cube nsigma the failing residual statistic was also identical. The [per-case record](tclean.json) contains the per-case outcome, extension digests and both sets of failing products.

- The point-cube global density case differs by CASA's retained `.gridwt` directory. The faceted image and residual lack 2,471 CASA PB masks. Cube 5 differs in sum of weights by 0.0017154 and cube nsigma in residual by 0.097648. See the CASA behavior notes for the distinct causes.
- Both full Stokes summary cases on refim_point_linXY.ms show 10, 140, 130 per-plane sum of weights in casa-rs versus 10, 140, 140 in CASA. All 140 rows and all correlations are unflagged. The first ten rows alone give 10, 10, 0 versus 10, 10, 10. The other 130 give 0, 130, 130 on both. The native last output centre is 1999977569.2368307 Hz. The native first row's converted endpoint is 1999977569.2368305 Hz, also the CASA image endpoint. One binary64 step excludes that integration from linear interpolation. Independently nudging the requested width to 499994392.30920756 Hz includes the integration on both engines. Explicit outframe TOPO also agrees. Nearest interpolation gives all 140 in every channel on both engines. Stokes I alone and the corresponding circular-feed fixture reproduce the default difference. This is an endpoint sensitivity with real scientific impact. No bound was widened.
- All four modelvis cases (16, 17, 24, 25) have 7,612 versus 7,608 selected mask pixels. Only (35,44) and (65,56) in zero-based channel 3 and (40,40) and (60,60) in channel 6 differ. Normalized RMS 0.0229235.
- Heterogeneous ALMA mosaics 3, 4 and 5 disagree in two, two and one PB mask pixels. Recovering the unblanked beam from sqrt(weight / channel maximum) locates every one within 0.0000004 of 0.05. The largest residual error is 0.0000372. These measurements are specific to this build.

## deconvolve

The [Linux results](deconvolve.json) use the same five fixtures and 143 upstream cases. CASA passed 141 and skipped two. RC2 and the first rehearsal each passed 59, skipped two and failed the same 82 cases. The later installed wheel at `fbf9d4b9c` passed 112, skipped two and failed 29. All 53 changed outcomes were improvements. These Linux results are distinct from the first Mac run in [the upstream report](summary.md).

On `refim_twochan.ms`, CASA copies the model and restored image memory metadata from `.sumwt`, falling back to the residual when `.sumwt` is absent. Changing only PSF metadata has no effect. Existing residuals keep their own pair. Preserving these keywords reproduced the improvement in an isolated build. Remaining failures include unsupported ASP, error-message matching, iteration summaries and repeated deconvolution.

## Revised candidate `a523333b1` Mac installed-wheel recheck

These checks run the hosted `1.0.0rc3` `cp312` macOS arm64 wheel (`ea834220...056c22f7`, extracted `_core.cpython-312-darwin.so` SHA-256 `bcd0a8738c5e00c9ba1096c26c401111725a879ae377958d5b9b6ac570b2dc17`) on `macOS-27.2.1-arm64-arm-64bit` with `CASA_RS_MEASURESPATH=/Users/brianglendenning/.casa/data` against CASA 6.7.6.14. They remain distinct from the earlier 251-case Linux `tclean` matrix (`fa950b459`) and Linux `deconvolve` run (`fbf9d4b9c`) above.

- **`tclean` restoring-beam NOW cases (7/7 passed):** All 7 beam cases (`test_onefield.test_onefield_cube_restoringbeam.{1,2}`, `test_onefield.test_onefield_mtmfs_restoringbeam.{1,2}`, `test_cube.test_cube_badchannel_restoringbeam.{1,2}`, `test_cube.test_cube_common_restoringbeam.1+2`) passed.
- **`tclean` `psfcutoff` cases (10/11 passed):** Matches the pre-existing exception recorded in `resources/casa-compat/evidence/tclean-psfcutoff-1140-20261105.json`: `mtmfs_065` failed solely on `im.model.tt1` (`nrms=0.99999958` on near-zero flat-spectrum point-source noise; beams, iterations, and all other products passed).
- **`tclean` `test_mask.*` NOW cases (18/18 passed):** All 18 NOW mask cases passed (100% match with [tclean.json](tclean.json)).
- **`tclean` `test_iterbot.*` NOW cases (32/33 passed):** Run in batches of 17 (`16/17`) and 16 (`16/16`). `test_iterbot.test_iterbot_cube_nsigma.1` retained the known `.residual` NRMS failure (`0.044475`). Both `test_iterbot_fullstokes_cube_fullsummary_{false,true}.1` cases passed because `/Users/brianglendenning/.casa/data` aligned with CASA 6.7.6.14's IERS/geodetic epoch rather than the April 2026 snapshot used on Linux.
- **Upstream `deconvolve` suite (143 cases):** Matched all 143 case IDs and 4 skips against Mac `deconvolve-casa.xml` (`136 passed, 3 failed, 4 skipped`). `casa-rs` scored `109 passed, 30 failed, 4 skipped`. All 5 differences from Linux `fbf9d4b9c` (`112 passed, 29 failed, 2 skipped`) are the 2 macOS-disabled `asp` tests skipped upstream (`test_onefield_asp`, `test_multirun_aspasp`) and 3 tests where Mac CASA itself fails identically on the Mac fixtures (`test_cube_chanchunks_auto` pixel `0.0` vs `1.5002`, `test_iterbot_cube_fullsummary_{false,true}` `iterdone=29` vs `31`), leaving 0 regressions.

## Revised candidate `843af39bd` Mac installed-wheel recheck & paired `.alpha` PB-mask oracle

These checks run the hosted `1.0.0rc3` `cp312` macOS arm64 wheel (`a14cfe45...7045e`, extracted `_core.cpython-312-darwin.so` SHA-256 `f6f240a56e67f9cedca9b18513f558e9ccd98b55a4accd3076562bcd8202119f`) on `macOS-27.2.1-arm64-arm-64bit` with `CASA_RS_MEASURESPATH=/Users/brianglendenning/.casa/data` against CASA `6.7.6.14`:

- **Paired MT-MFS `.alpha` PB-mask oracle (`384x384`, `8.0arcsec`, 3-component `refim_point.ms`, `pblimit=0.2`):** Places a `10 Jy` outlier outside `pblimit=0.2` alongside `2.5 Jy` central and `0.5 Jy` neighbor components inside the user mask (`niter=5`, `gain=0.1`). Both engines agree on `global_max = 10.0946 Jy/beam` (`10.094568` both) vs PB-masked `pb_max = 1.5503 Jy/beam` (CASA `1.550298`, native `1.550299`), leaving `534/534` discriminating in-PB pixels (`0.1 * pb_max < I0 <= 0.1 * global_max`) valid in both `.alpha` (`mask_diff=0`, `NRMS=2.245e-07`, `1,838` valid pixels) and `.alpha.error` (`mask_diff=0`, `NRMS=2.410e-07`), with `mask_diff=0` and `NRMS <= 3.88e-07` across `.pb.tt0`, `.residual.tt0`, `.image.tt0`, and `.image.tt1`.
- **`tclean` restoring-beam NOW cases (`7/7` passed):** All 7 beam cases passed (`0` regressions).
- **`tclean` `psfcutoff` cases (`10/11` passed):** Retained only the documented `mtmfs_065` near-zero `.model.tt1` exception (`0` regressions).
- **`tclean` `test_mask.*` NOW cases (`18/18` passed):** All 18 NOW mask cases passed (`0` regressions).
- **`tclean` `test_iterbot.*` NOW cases (`32/33` passed):** Batch 1 `16/17` (retaining only known `test_iterbot.test_iterbot_cube_nsigma.1`) and batch 2 `16/16` (`0` regressions).
- **Upstream `deconvolve` suite (`143` cases):** Scored `109 passed, 30 failed, 4 skipped` (`143/143` identical case-by-case outcomes vs `a523333b1`, `0` regressions).
