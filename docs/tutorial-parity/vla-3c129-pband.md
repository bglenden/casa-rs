# 3C129 P-band continuum

Truth class: current descriptive
Last reality check: 2026-12-23
Verification: just docs-check

The [guide](https://github.com/bglenden/casa-rs/blob/41f192c3dc29d22bcc3c9de1e39331ca4738a004/tutorials/vla_3c129_pband_continuum.py)
uses VLA P-band data for 3C129 and calibrator 3C147. Both CASA 6.7.6.14
and `casa-rs` complete the full 48-call workflow. Original acceptance
thresholds are retained throughout: normalized RMS `<= 0.001` on array
values, `0` flag and image-mask differences, and `<= 5e-5` relative error
on `.sumwt`.

In the **1.2 independent run** (`casa-rs` on M4 vs golden CASA 6.7.6.14),
restored Taylor-zero images differ by **0.06996** normalized RMS before
self-calibration (`3C129_initial_clean.image.tt0`) and **0.08067**
afterwards (`3C129_clean_sc0.image.tt0`), matching the 1.1 independent
baseline (`0.07016` / `0.08057`). Both `.mask` and `.pb.tt0` products
match identically (`0` diffs). All **22 paired plots** pass; the
optional antenna map (`3C129_pband_plotants.png`) is tracked separately
below.

The 1.2 controlled comparison traces every downstream divergence across
the full 4,275,936-row measurement set, all 12 calibration tables, all
32 continuum/spectral-index/mask/sumwt images, and self-calibration:

1. **Upstream CASA TFCrop cross-correlation extension** accounts for all
   `71,284,446` flag differences at the TFCrop checkpoint (`0 /
   2,189,279,232` diffs when controlled).
2. **Upstream CASA `G0` solver defects** (`SDBList::aggregateTimeCentroid`
   rounding drift triggering false `CTTimeInterp1` neighbor flagging on
   `solint='int'`, and `SolveDataBuffer::enforceAPonData("P")` leaving
   unscaled weights on zero-amplitude visibilities) plus `#2799` (54
   out-of-scan `SYSPOWER` rows in `rq`) account for the remaining
   calibration and dirty-PSF divergence. Controlling for those brings
   all 10 initial calibration tables, target flags (`62.9693%` ==
   `62.9693%`), `statwt` (`0` diff on `spw=3~8`), and
   `3C129_initial_clean` `psf.tt0/1/2` (`0.00015–0.00018`),
   `sumwt.tt0/1/2` (`8.9e-7`), `pb.tt0` (`0`), and `mask` (`0`) into
   parity.
3. **`casa-rs` MT-MFS `Taylor::finalize` fix (landed in 1.2):**
   `Taylor::finalize` previously copied patch-updated `rhs` instead of
   refreshing the full plane via circular FFT and computing
   `max(|residual[0] * mask|)` after each step. Fixing `Taylor::finalize`
   matches golden CASA to six significant figures through `3C129_initial_clean`
   Major Cycles 1–3 (exact `iters = 23, 367, 1,852` and `stopCode = 2, 5, 5`),
   cuts self-cal `ScG0` NRMS by 69% (`0.00710 -> 0.00223`, `0` flag diffs),
   `ScB0` by 48% (`0.00663 -> 0.00345`), `3C129_initial_clean.image.tt0`
   from `0.02135 -> 0.01484`, and `3C129_clean_sc0.image.tt0` from
   `0.02912 -> 0.01747`.
4. **Upstream CASA `MultiTermMatrixCleaner` multi-step double-subtraction**
   (`cycleniter >= 5000`) accounts for the remaining `0.01484` /
   `0.01747` restored-image NRMS starting at Major Cycle 4.

The independent results remain open against the original thresholds for
[#171](https://github.com/bglenden/casa-rs/issues/171); controlled results
are reported alongside them rather than replacing them.

## Full-MS pre-TFCrop identity and TFCrop selection check

All 3,420,748,800 imported sample flags and 2,545,497,600 common
unflagged visibilities match before smoothing. After `hanningsmooth`
(`spw='0~15'`), `3C129_pband.ms` has **4,275,936 rows** and
**2,189,279,232 flags** (`585,615,744` flagged, `146,403,936` per
correlation). Comparing genuine CASA 6.7.6.14 `hanningsmooth` against
`casa-rs hanningsmooth` by row key gives bit-exact agreement across all
4,275,936 rows: `DATA NRMS = 0`, `WEIGHT max_rel = 0`, `SIGMA max_rel = 0`,
`0` sample flag differences, and `0` row flag differences. (Note that
Hanning-smoothed `WEIGHT` is scaled by `(126 * 8/3 + 2) / 128` relative
to `1 / SIGMA^2`, a `0.982%` difference if reconstructed from `SIGMA`,
so the controlled MS is staged directly from `hanningsmooth`.)

Starting from that identical pre-TFCrop MS, running the guide's two
TFCrop passes (`correlation='ABS_XY,ABS_YX'` then
`correlation='ABS_XX,ABS_YY'`) and separate `flagdata(mode='extend')`
across the full 4,275,936-row MS reproduces the exact `#171` count:

| Full-MS control (2,189,279,232 flags) | After Pass 1 (`ABS_XY,ABS_YX`) | After Pass 2 (`ABS_XX,ABS_YY`) | After separate `extend` |
| --- | ---: | ---: | ---: |
| Guide defaults (`extendflags=True`) | 49,879,554 (`XY/YX` diff `0`; CASA mutated `24,939,777` each in unselected `XX,YY`) | **71,284,446** (`XY/YX` CASA mutated `22,120,667` each; `XX/YY` `10,447,615` CASA-only, `3,073,941` native-only each) | 53,951,892 (`780,532,176` CASA vs `751,362,348` native) |
| Disable automatic extension (`extendflags=False`) | **0** (`605,532,323`) | **0** (`630,116,639`) | **0** (`736,181,420`) |
| Restore CASA's unselected planes after each TFCrop pass | **0** (`635,495,298`) | **0** (`714,868,838`) | **0** (`751,362,348`) |

In all three full-MS runs `casa-rs` never mutates unselected correlation
planes (`0` mutations), matching the 1.1 five-baseline SPW 11 replay
(`99,260` / `264,516` / `265,968` -> `0` / `0` / `0`) and confirming
[CASA's extension outside an explicit selection](<../CASA (C++) bugs.md#tfcrop-post-extension-can-flag-channels-outside-an-explicit-selection>).

## Controlled comparison through calibration and self-calibration

Three downstream configurations are compared against golden CASA 6.7.6.14
under the original thresholds (`NRMS <= 0.001`, `0` flag/mask diffs,
`sumwt <= 5e-5`):

* **Independent (1.2):** full unmodified 48-call guide from the raw ASDM.
* **Controlled (post-TFCrop):** starts from identical post-TFCrop/extend
  flags (`780,532,176`), smoothed data, and weights.
* **Controlled (+`G0`/`rq`, pre-fix and post-fix):** also supplies golden
  CASA's `G0` and `rq` (isolating upstream CASA `G0` time-centroid and
  zero-amplitude bugs and `#2799`), evaluated before and after the 1.2
  `Taylor::finalize` full-plane FFT refresh fix.

### All 12 calibration tables

| Table | Independent (1.2) | Controlled (post-TFCrop) | Controlled (+`G0`/`rq`, pre-fix) | Controlled (+`G0`/`rq`, post-fix) |
| --- | ---: | ---: | ---: | ---: |
| `3C129_pband.antpos` | `0.000e+00` (`0` fd) | `0.000e+00` (`0` fd) | `0.000e+00` (`0` fd) | `0.000e+00` (`0` fd) |
| `3C129_pband.rq` | rows `728,001/727,947` (`#2799`) | rows `728,001/727,947` (`#2799`) | `0.000e+00` (`0` fd) | `0.000e+00` (`0` fd) |
| `3C129_pband.tecim` | `4.957e-08` (`0` fd) | `4.957e-08` (`0` fd) | `0.000e+00` (`0` fd) | `0.000e+00` (`0` fd) |
| `3C129_pband.G0` | `5.689e-01` (`6,462` fd) | `1.040e-02` (`34` fd) | `0.000e+00` (`0` fd) | `0.000e+00` (`0` fd) |
| `3C129_pband.K0` | `8.326e-01` (`18` fd) | `8.496e-04` (`0` fd) | `1.170e-05` (`0` fd) | `1.170e-05` (`0` fd) |
| `3C129_pband.B0` | `5.638e-01` (`4,211` fd) | `3.374e-02` (`107` fd) | `2.091e-03` (`2` fd) | `2.091e-03` (`2` fd) |
| `3C129_pband.K1` | rows `378/405` | `1.408e-03` (`2` fd) | `1.007e-05` (`0` fd) | `1.007e-05` (`0` fd) |
| `3C129_pband.B1` | rows `351/378` | `1.148e-01` (`532` fd) | `1.379e-04` (`0` fd) | `1.379e-04` (`0` fd) |
| `3C129_pband.G1` | rows `51,300/54,729` | rows `51,300/51,327` | `1.565e-05` (`0` fd) | `1.565e-05` (`0` fd) |
| `3C129_pband.Gs1` | rows `51,300/54,729` | rows `51,300/51,327` | `8.190e-06` (`0` fd) | `8.190e-06` (`0` fd) |
| `3C129_pband_target.ScG0` | `1.288e-02` (`16` fd) | `8.242e-03` (`16` fd) | `7.098e-03` (`0` fd) | **`2.234e-03` (`0` fd)** |
| `3C129_pband_target.ScB0` | `5.332e-02` (`661` fd) | `1.364e-02` (`646` fd) | `6.628e-03` (`4` fd) | **`3.453e-03` (`4` fd)** |

Why the post-TFCrop `G0` control still differs by `34` flags and cascades
into `K0`/`B0`/`B1`:

* **CASA `SDBList::aggregateTimeCentroid` ±6.7 µs drift:** on identical
  post-TFCrop inputs (`solint='int'`), only 21/149 CASA timestamps in
  SPW 8 are exact while `casa-rs` is `0.000000 s` exact on 149/149.
  `CTTimeInterp1::interpolate` treats non-exact timestamps as linear
  interpolation and unions neighbor flags, dropping valid 3C147
  integrations in SPWs 2, 3, 8, 9, 11, 14, and 15 and shifting `K0` by
  up to `1.44 s` / `4.24 ns` (SPW 8) and `2.34 s` / `4.67 ns` (SPW 11).
  See [SDBList::aggregateTimeCentroid rounding drift](<../CASA (C++) bugs.md#sdblistaggregatetimecentroid-rounding-drift-triggers-false-neighbor-flagging-on-solintint-171>).
* **CASA `SolveDataBuffer::enforceAPonData("P")` zero-visibility weights:**
  unflagged exact-zero cross-baselines at SPW 7 `23:03:13` (144
  baselines), SPW 7 `23:03:15` (97 baselines), and SPW 13 `23:00:31`
  (14 baselines) retain ~200× unscaled weights in CASA, failing all 50
  solutions at SPW 7 `23:03:15` (`34` flag diffs, `0.77 rad` YY shift).
  See [SolveDataBuffer::enforceAPonData("P")](<../CASA (C++) bugs.md#solvedatabufferenforceapondatap-leaves-unscaled-weight-on-zero-amplitude-visibilities-171>).
* **`3C129_pband.rq` (`#2799`):** CASA includes 54 out-of-scan `SYSPOWER`
  rows (`728,001` vs `727,947`).

Once `G0` and `rq` are matched, `K0`, `K1`, `B1`, `G1`, and `Gs1` all
agree to `8.2e-6`–`1.4e-4` NRMS with `0` flag differences, post-`statwt`
target flags match (`996,394,808` vs `996,395,108`, both `62.9693%`),
and `statwt` on `spw=3~8` is bit-exact (`0` diff).

### All 32 continuum, spectral-index, PSF, mask, and sumwt images

Normalized RMS relative to golden CASA 6.7.6.14 (mask pixel differences
in parentheses; all non-`alpha` images have `0` mask differences in all
four columns):

| Product | Independent (1.2) | Controlled (post-TFCrop) | Controlled (+`G0`/`rq`, pre-fix) | Controlled (+`G0`/`rq`, post-fix) |
| --- | ---: | ---: | ---: | ---: |
| `3C129_initial_clean.psf.tt0` | `0.05112` | `0.04944` | `0.00015` | `0.00015` |
| `3C129_initial_clean.psf.tt1` | `0.13126` | `0.10705` | `0.00018` | `0.00018` |
| `3C129_initial_clean.psf.tt2` | `0.13028` | `0.10031` | `0.00015` | `0.00015` |
| `3C129_initial_clean.sumwt.tt0` | `0.00091` | `0.00201` | `8.9e-07` | `8.9e-07` |
| `3C129_initial_clean.sumwt.tt1` | `0.02287` | `0.02368` | `4.1e-06` | `4.1e-06` |
| `3C129_initial_clean.sumwt.tt2` | `0.00716` | `0.00707` | `1.3e-06` | `1.3e-06` |
| `3C129_initial_clean.pb.tt0` | `0.00000` | `0.00000` | `0.00000` | `0.00000` |
| `3C129_initial_clean.mask` | `0.00000` (`0`) | `0.00000` (`0`) | `0.00000` (`0`) | `0.00000` (`0`) |
| `3C129_initial_clean.model.tt0` | `0.04749` | `0.04723` | `0.03313` | `0.03205` |
| `3C129_initial_clean.model.tt1` | `0.28014` | `0.20832` | `0.18322` | `0.17040` |
| `3C129_initial_clean.residual.tt0` | `0.18471` | `0.09933` | `0.04282` | `0.03393` |
| `3C129_initial_clean.residual.tt1` | `0.29603` | `0.14472` | `0.05073` | `0.03581` |
| `3C129_initial_clean.image.tt0` | `0.06996` | `0.05392` | `0.02135` | **`0.01484`** |
| `3C129_initial_clean.image.tt1` | `0.27974` | `0.15493` | `0.05122` | **`0.03398`** |
| `3C129_initial_clean.alpha` | `0.32534` (`1,020,944`) | `0.19112` (`787,903`) | `0.06226` (`456,790`) | **`0.04521` (`427,679`)** |
| `3C129_initial_clean.alpha.error` | `0.31363` (`1,020,944`) | `0.18947` (`787,903`) | `0.06961` (`456,790`) | **`0.05155` (`427,679`)** |
| `3C129_clean_sc0.psf.tt0` | `0.05759` | `0.05236` | `0.00242` | `0.00162` |
| `3C129_clean_sc0.psf.tt1` | `0.14288` | `0.11075` | `0.00401` | `0.00242` |
| `3C129_clean_sc0.psf.tt2` | `0.14208` | `0.10377` | `0.00371` | `0.00243` |
| `3C129_clean_sc0.sumwt.tt0` | `0.00780` | `0.00921` | `0.01029` | `0.00111` |
| `3C129_clean_sc0.sumwt.tt1` | `0.00254` | `0.03545` | `0.01185` | `0.00329` |
| `3C129_clean_sc0.sumwt.tt2` | `0.00799` | `0.00337` | `0.01067` | `0.00184` |
| `3C129_clean_sc0.pb.tt0` | `0.00000` | `0.00000` | `0.00000` | `0.00000` |
| `3C129_clean_sc0.mask` | `0.00000` (`0`) | `0.00000` (`0`) | `0.00000` (`0`) | `0.00000` (`0`) |
| `3C129_clean_sc0.model.tt0` | `0.05524` | `0.05534` | `0.04624` | `0.04629` |
| `3C129_clean_sc0.model.tt1` | `0.28543` | `0.20901` | `0.19296` | `0.17404` |
| `3C129_clean_sc0.residual.tt0` | `0.22061` | `0.10773` | `0.05721` | `0.03687` |
| `3C129_clean_sc0.residual.tt1` | `0.33736` | `0.15262` | `0.08151` | `0.04971` |
| `3C129_clean_sc0.image.tt0` | `0.08067` | `0.05814` | `0.02912` | **`0.01747`** |
| `3C129_clean_sc0.image.tt1` | `0.31824` | `0.16257` | `0.07872` | **`0.04916`** |
| `3C129_clean_sc0.alpha` | `0.35961` (`1,106,572`) | `0.21278` (`834,825`) | `0.09301` (`267,686`) | **`0.06264` (`172,727`)** |
| `3C129_clean_sc0.alpha.error` | `0.34403` (`1,106,572`) | `0.21153` (`834,825`) | `0.09813` (`267,686`) | **`0.06800` (`172,727`)** |

### Minor-cycle verification and MT-MFS multi-step root cause

With the 1.2 `Taylor::finalize` full-plane circular FFT refresh,
`3C129_initial_clean` matches golden CASA 6.7.6.14 to six significant
figures across every single-step major cycle (Major Cycles 1–3, where
each minor cycle finishes in `< 2,000` iterations):

| Major Cycle (`3C129_initial_clean`) | Golden CASA (`iters`, `peakRes`, `modelFlux`, `stopCode`) | `casa-rs` post-fix (`iters`, `peakRes`, `modelFlux`, `stopCode`) |
| --- | --- | --- |
| Cycle 1 | `23`, `1.60951 -> 0.425038`, `0 -> 5.17906`, `stop=2` | `23`, `1.60951 -> 0.425037`, `0 -> 5.17907`, `stop=2` |
| Cycle 2 | `367`, `0.423372 -> 0.114659`, `5.17906 -> 23.8003`, `stop=5` | `367`, `0.423372 -> 0.114659`, `5.17907 -> 23.8004`, `stop=5` |
| Cycle 3 | `1852`, `0.114985 -> 0.0310402`, `23.8003 -> 37.2244`, `stop=5` | `1852`, `0.114985 -> 0.0310404`, `23.8004 -> 37.2242`, `stop=5` |
| Cycle 4 entry | `startPeak=0.0316624`, `cycleThresh=0.00845988` | `startPeak=0.0316623`, `cycleThresh=0.00845985` |
| Cycle 4 end | `6000`, `peakRes=0.0266478`, `model=42.9591`, `stop=4` (CASA double-/triple-subtraction bug) | `8085`, `peakRes=0.00847151`, `model=44.3731`, `stop=5` (clean convergence to threshold) |

Starting at Major Cycle 4 (`cycleniter = 17,758 >= 5,000`, which splits
the minor cycle into `2,000`-iteration `takeOneStep` chunks), CASA
6.7.6.14's `MultiTermMatrixCleaner::mtclean` never advances
`vecInitialModel_p` between steps, double-subtracting Step 1 on Step 2
and triple-subtracting Step 1 on Step 3 (`peakRes` jumps from `0.00867`
to `0.02665`, falsely tripping `stopCode = 4` divergence; see
[MultiTermMatrixCleaner double-subtracts earlier step models](<../CASA (C++) bugs.md#multitermmatrixcleaner-double-subtracts-earlier-step-models-when-cycleniter--5000-171>)).
`casa-rs` reaches a lower final `3C129_initial_clean` residual peak
(`0.00664` vs CASA `0.00690` Jy/beam) and keeps `3C129_clean_sc0.image.tt0`
peak flux at `1.5281` vs CASA `1.5279` Jy/beam (`0.01747` NRMS across
the full 4860² field).

## Plots: 22 paired plots and separate optional antenna map

`tools/tutorial-parity/compare_tranche5.py` and `html_report.py` now
separate the optional antenna map from the 22 paired plots:

* **22 paired plots (`22/22` pass):** `3C129_pband.ms.IGS_TEC_at_site.png`
  and all 21 `plotms` diagnostic PNGs are present, non-blank, and paired
  between golden CASA and `casa-rs`.
* **1 optional antenna map (reported separately, `+1 opt`):**
  `3C129_pband_plotants.png` is produced by CASA `plotants` and deferred
  in `casa-rs` (`#2699`). It is excluded from the 22 paired-plot pass
  denominator and rendered in its own optional-plot section (`22/22 (+1 opt)`).

## Matched-input performance comparison (#2838)

All native M4 timings below use the NEON SIMD FFTW build (`n1fv_ = 80`)
with `CASA_RS_VLA_ANTPOS_DIR` configured locally:

| Stage | CASA 6.7.6.14 | `casa-rs` independent (quiet M4 `277_r12`) | `casa-rs` matched-input post-fix (quiet M4) | `casa-rs` 24 GB M2 (`m2_09`) |
| --- | ---: | ---: | ---: | ---: |
| `hanningsmooth` (4,275,936 rows) | `82.92 s` (M4) | `24.96 s` | `24.96 s` (3.3× faster) | — |
| TFCrop ×2 + `extend` (full MS) | `140.99 s` (M4) | `23.20 s` | `23.20 s` (6.1× faster) | — |
| Target `statwt` (`spw=3~8` / all) | `675.7 s` (`spw=3~8`, M4) | `33.55 s` (all spws) | `35.10 s` (all spws; `7.14 s` `spw=3~8`) | — |
| `tclean` `3C129_initial_clean` (4860², w128, 20k iters) | `~9,200 s` (golden Linux) | `370.17 s` | `391.18 s` (CPU `261.57 s`) | — |
| `tclean` `3C129_clean_sc0` (4860², w128, 20k iters) | `~8,500 s` (golden Linux) | `362.07 s` | `361.48 s` (CPU `270.99 s`) | — |
| Full 48-call guide wall time | `~5.8 h` (golden Linux) | `1,014.11 s` (16.9 min) | `~1,035 s` (est. +20.4 s for full-plane FFT refreshes) | `2,427.90 s` (`FP = 17.30 GB`, `sw = 0`, `spills = 0`) |

On matched inputs, adding the exact full-plane FFT residual refresh in
`Taylor::finalize` changes the combined two-`tclean` wall time by only
`+20.4 s` (`752.66 s` vs `732.24 s`, `+2.8%`) while keeping peak working
memory strictly within `Taylor::working_bytes_prepared` (`0` extra
reservation for `scales = [0, 20, 30]`).

## 1.1 targeted controls (retained)

### Calibration on common data (scan 3 subset)

Use the 337,932 rows of scan 3 in windows 2, 5, 9, 11, 14 and 15.
Use the CASA flags saved before the first `applycal` for G0 and before
the second for K1, B1 and G1. Restore the input weights from SIGMA,
supply the same model and prior tables to each solve and compare by
window, time (0.0001 s tolerance) and antenna. Compare complex gains
or real delays on the common unflagged cells.

| Solve | Rows per engine | Flag differences | Largest per-window normalized RMS |
| --- | ---: | ---: | ---: |
| G0 phase | 24,111 | 0 | 0.00000172 |
| K1 delay | 135 | 0 | 0.00000607 |
| B1 bandpass | 108 | 0 | 0.00000801 |
| G1 complex gain | 16,011 | 0 | 0.00000564 |

Two native defects were visible even with those common inputs.

* At 23:02:27 UTC in window 14, all 22,292 usable cross-baseline
  samples in each parallel hand are zero. CASA omits the interval.
  The previous native G1 table had 27 extra antenna rows, including
  50 unflagged zero gains. Rejecting the unidentifiable solve gives
  3,996 rows in both tables. See the [exact-fit distinction](<../CASA (C++) bugs.md#viscalsolver2-fails-a-solve-whose-chi-square-is-exactly-zero>).
* The K1 timestamps differed by 0.978803 s in window 9 and 0.004647 s
  in window 5. B1 differed by 0.004648 s in window 5. Some averaged
  baselines have a zero median channel weight for every input row and
  a positive sum of usable spectral weights. CASA's `AveragingTvi2`
  then retains the first TIME as the centroid. `SolveDataBuffer`
  includes that centroid with its spectral weight. The native path
  formerly dropped these baselines from the timestamp calculation.

### Median smoothing on common gains

On identical G1 input in window 15, `smoothcal(smoothtype='median',
smoothtime=3600)` initially differed from CASA by up to 0.003122
normalized RMS. CASA's `CTGlobals.cc` calls `median(p(mask), false)`.
In casacore's `MaskArrMath.h` the threshold for averaging the two
middle values is **100 elements in the full series**, before applying
time and flag masks. In longer series `MaskArrMath.tcc` takes the lower
middle value. With two valid samples of 1 and 2 in a 149-row series,
the result is 1. The previous native implementation returned 1.5.

After matching this convention, nine controlled combinations of series
length, valid sample count and window width agree. Repeating the
smoothing with both engines on each of five G1 inputs from the flag
and prior substitutions gives identical flags and zero normalized RMS
on the common unflagged gains. This isolates smoothing from differences
already present in its inputs.

### A large weight difference on the calibrator

For antenna 25's XX autocorrelation at MS time 4931794827 s, window 15,
both reductions leave 76 channels usable. The calibrated weight is
7,576.25 in CASA and 951,327.13 in the native run. This is on 3C147,
outside the windows selected for imaging 3C129. It dominates the
relative weight error on the full smoothed measurement set.

1. Give both engines the same short selection from scan 3. Run the
   guide's last `applycal` using each set of prior and solved tables.
   Both engines produce the small weight with CASA's K1, B1 and Gs1
   and the large weight with the native solutions. In all four
   combinations of priors and solutions, the flags agree exactly,
   the weight error is below 0.000000067 and the corrected visibility
   error is below 0.00000077.
2. Hold the raw data, model, priors and solver fixed in CASA. Solve
   K1, B1 and G1, smooth G1, then apply the new solutions. Changing
   only the input flags from the second `applycal` backup moves the
   weight from 7,576.49 to 951,018.31. Using the native requantizer
   table as well gives the same large weight. This reproduces the
   amplification in CASA without changing its calibration arithmetic.

### Separating weights from imaging

On the first 30 target integrations in windows 3 and 6, start from the
pre-`statwt` flags and the same DATA column without a corrected column.
`statwt(datacolumn='data', timebin=30)` agrees exactly on all 90,720
weights and sigmas, row flags and channel flags. Truncating the second
time bin changes the estimate, so preserve complete bins for this test.

Use 9,072 target rows from four integrations (zero-based 19, 124, 274,
450), windows 3–8 and channels 61–66. Use the saved flags before
self-calibration, DATA and inverse squared SIGMA. Keep the 5 arcsec
cell, 128 W planes, two Taylor terms and Briggs robustness 0. Use a
1024 by 1024 dirty image with no model write or restoration. The
smaller field and channel subset limit this test to the imaging operator.

| Native input compared with CASA | PSF tt0 | Dirty residual tt0 |
| --- | ---: | ---: |
| Identical CASA inputs | 0.000000541 | 0.000000619 |
| Substitute native flags alone | 0.05258 | 0.23249 |
| Substitute native weights alone | 0.02560 | 0.05690 |
| Substitute native flags and weights | 0.08470 | 0.34896 |
| All independently processed inputs | 0.08470 | 0.17077 |

All three sums of weights match exactly on identical inputs. The flags
and weights suffice to reproduce the sampled PSF difference. Corrected
visibilities also matter for the residual. These substitutions interact,
so the individual errors cannot be added or used to predict the long
CLEAN result.
