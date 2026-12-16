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
