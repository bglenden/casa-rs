# Running the CASA Guides

Truth class: current descriptive
Last reality check: 2026-12-23
Verification: `python3 tools/tutorial-parity/run_tutorial_parity.py --check`

Start with the [ALMA disk simulation](sim_alma_ppdisk.py) to make an
observation from a FITS model. The model is included in the repository.
For real data, try [First Look at Image Analysis](alma_first_look_image_analysis.py).
Each Python file preserves the explanatory Markdown cells and a pinned
revision link (`oldid=<rev>`) to the source
[NRAO CASA Guide](https://casaguides.nrao.edu/index.php/Main_Page).

See [TESTING.md](../TESTING.md#casa-guide-tutorial-parity) for the canonical
release-check workflow and thresholds,
[docs/release-process.md](../docs/release-process.md#rc-acceptance-checks) for
RC qualification and golden CASA oracle retention, and
[docs/tutorial-parity/README.md](../docs/tutorial-parity/README.md) for
per-guide parity reports and diagnostic controls.

## Run the disk example

Use a checkout of this repository and a Python environment with
[`casa-rs-python` and the measures data](../docs/install.md). For plots,
install the `plot` extra. The checkout includes the antenna configuration
and FITS model. From the root of the checkout, run

```sh
repo="$PWD"
mkdir -p "$repo/target"
work="$(mktemp -d "$repo/target/ppdisk.XXXXXXXX")"
cp "$repo/libs/casacore/casa-images/tests/data/ppdisk672_GHz_50pc.fits" "$work/"
export CASA_RS_TUTORIAL_ANTENNALIST="$repo/libs/casa/casa-simulation/tests/data/readantenna/alma.out20.cfg"
(cd "$work" && python "$repo/tutorials/sim_alma_ppdisk.py")
```

The default engine is `casars.tasks` and `casars.tools`. To use a notebook,
install Jupytext and run the following command. Open the notebook in
`$work` with the same Python environment. Use a fresh copy of the model
and an empty project directory for each run.

```sh
jupytext --to ipynb --output "$work/disk.ipynb" tutorials/sim_alma_ppdisk.py
```

**Use disposable working directories.** The guides exercise flagging,
calibration and overwrite operations. They can remove existing products
under familiar names. Keep your original observations elsewhere. See the
[registry](../tools/tutorial-parity/registry.json) for archive URLs,
checksums where available, and required paths by tutorial ID.

## Compare a guide with CASA

Use separate native and CASA 6.7.6.14 Python environments. The CASA
interpreter needs `casatools` and `casaplotms`. Use a fresh working directory
without spaces on a filesystem that supports CASA table locking (APFS on macOS;
raise `ulimit -Sn 8192` for large mosaics). The driver needs Jupytext for
`--require-jupytext` below. For offline VLA `gencal(caltype="antpos")` lookups,
set `CASA_RS_VLA_ANTPOS_DIR` to a local yearly baseline snapshot
([install guide](../docs/install.md#offline-vla-antenna-position-baseline-archive)).

```sh
runner=tools/tutorial-parity/run_tutorial_parity.py
python3 "$runner" --list
python3 "$runner" --check --require-jupytext
mkdir -p target
work="$(mktemp -d "$PWD/target/paired.XXXXXXXX")"
python3 "$runner" --run sim_alma_ppdisk \
  --native-python "$NATIVE_PYTHON" --casa-python "$CASA_PYTHON" \
  --measures-path "$CASA_RS_MEASURESPATH" \
  --data-root "$PWD/target/tutorial-data" --work-root "$work" \
  --timeout 36000
```

Add `--download` for guides that need external archives. For a full run,
use `--all-implemented` in place of `--run sim_alma_ppdisk`. To reuse a
preserved golden CASA 6.7.6.14 reference without overwriting it, pass
`--casa-reference-root /path/to/verified-casa-oracles` with a fresh
`--work-root` ([TESTING.md](../TESTING.md#casa-guide-tutorial-parity)).
Budget hours and hundreds of GB for the largest guides. Each timeout applies
to one engine. A rerun replaces that guide's working products. Keep input
archives outside the work directory.

The runner writes `summary.md`, `summary.json` and `report.html` under
`$work`. Rebuild the HTML offline with:

```sh
python3 "$runner" --report-only --work-root "$work" --embed-images
```

A script can complete yet fail the comparison. Read the engine logs and
`comparison.json` for missing outputs, task errors, masks and numeric
differences. Original thresholds apply throughout: `NRMS <= 0.001` on
deterministic arrays, `<= 5e-5` relative peak error on `.sumwt`, `0` discrete
flag and image-mask differences, and separate statistical checks for stochastic
noise simulations. Optional steps marked `deferred` are outside the tested
scope. A cause recorded in [CASA behavior notes](<../docs/CASA (C++) bugs.md>)
never converts a failed raw comparison into a silent pass.

The [original conversion results](https://github.com/bglenden/casa-rs/blob/9af60742180a3874d984f915ccecee9d9354815b/tutorials/README.md)
describe the earlier script versions, which bypassed several steps. The
1.0 backport in [#2803](https://github.com/bglenden/casa-rs/pull/2803)
identified a native gridding error on partially flagged correlations in
TW Hya. Correcting the flags before interpolation and preserving the
initial cycle masks through a restart gave 62 passing image comparisons
at the original tolerances.

## Script audit and status taxonomy

Every registered script is audited against `tools/tutorial-parity/registry.json`,
its pinned CASA Guide `oldid`, Jupytext `py:percent` formatting, explanatory
prose (`500`–`16,637` Markdown words per guide; no machine-local `file://`
links), and the
[1.1 RC1 tutorial comparison report](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md)
(plus 1.2 updates in [docs/tutorial-parity/vla-3c129-pband.md](../docs/tutorial-parity/vla-3c129-pband.md)):

- **Implemented (`27` scripts):** Executable Jupytext `.py` files checked by
  `run_tutorial_parity.py --check` (`20` Phase 1.0 scripts and `7` Phase 1.1
  scripts; `alma_m100_band3_singledish` moved from `Deferred` in 1.1 RC1 to
  native end-to-end execution in 1.2 under `#2841`, `#2851`, `#2852`, and
  `#2854`, with paired 9-EB CASA 6.7.6.14 parity tracked in `#2841`).
- **Deferred (optional subsections & historical 1.1 whole-guide boundary):**
  In 1.1 RC1, `alma_m100_band3_singledish` was the only whole-guide `Deferred`
  entry (unsupported `importasdm` `asis`/`bdfflags` under `#644`; now
  implemented in 1.2). Within implemented guides, optional or interactive
  subsections remain explicitly gated and recorded in `SUMMARY["deferred"]`:
  `widebandpbcor`/`rmfit` in 3C75, `plotants` in 3C129 and MG0414, `msview` in
  MG0414, `imcontsub` in M100 single-dish (`#2699`), `sdintimaging` in M100
  combine (`#2750`), and experimental `deconvolver='asp'` in G55 imaging
  (`#223`).
- **Pending (`1` guide):** `vla_leda44055_hi21cm_line` (`oldid=42382`,
  [#173](https://github.com/bglenden/casa-rs/issues/173)) requires an ~85 GB
  interactive NRAO Archive SDM-BDF download and multi-day upstream runtime; no
  executable script is checked in yet.
- **Reference only (`2` guides):** `sim_corruptions_tool` (`oldid=23241`,
  conceptual `simulator`-tool pseudocode without a runnable dataset) and
  `alma_renormalization` (`oldid=42187`,
  [#166](https://github.com/bglenden/casa-rs/issues/166), ALMA Pipeline-only
  `h_init`/`hifa_renorm` tasks without a standalone CASA task dataset).

## Figures, tables, and follow-ups for VLA #170, #171, and #172

Original acceptance thresholds (`NRMS <= 0.001` on deterministic arrays,
`<= 5e-5` relative error on `.sumwt`, `0` flag and image-mask diffs) are kept
for all three guides; controlled experiments are reported alongside raw
independent runs without altering raw verdicts.

### 1. VLA 3C75 polarization (`vla_3c75_polarization`, [#170](https://github.com/bglenden/casa-rs/issues/170))

- **Guide & reports:**
  [Guide `oldid=42490`](https://casaguides.nrao.edu/index.php?title=Polarization_Calibration_based_on_CASA_pipeline_standard_reduction:_The_radio_galaxy_3C75&oldid=42490) ·
  [3C75 parity report](../docs/tutorial-parity/vla-3c75-polarization.md) ·
  [1.1 RC1 entry](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_3c75_polarization)
- **Available paired plots (`31/31` pass in 1.1 RC1):** `27` `plotms` PNGs
  (including iterated `Antennaea01@W06` leakage pages and both time-averaged
  `data/model_vector` residual-ratio figures `plotms_3c75-uvdist_resid_RR.png`
  and `plotms_3c75-uvdist_resid_RL.png`) plus `4` Matplotlib figures
  (`FluxvFreq.png`, `LinPolFracvFreq.png`, `LinPolAnglevFreq.png`,
  `3C75_rmscript_8chan4px.png`).
- **Missing, optional, or interactive Guide figures and tables (vs. 46 Guide
  figures + 1 RM table):**
  - *Interactive / GUI-only figures (`18`):* `4` interactive `plotms`
    exploratory/re-inspection screenshots without script export calls
    (`CASA6.5.4_J0259+0747_AmpvUvdist.png`, `CASA6.5.4_3C75_AmpvUvwave.png`,
    `CASA6.5.4_3C48_PhasevChannel.png`, `CASA6.5.4_postflagAmpvFreq.png`);
    `3` interactive `tclean` masking GUI screenshots
    (`3C75-tclean-interactive-{start,300iters,residuals}-CASA6.2.1.png`;
    headless run uses supplied `3C75_final_large.mask`); `11` CARTA
    image-viewer displays (`CARTA-multiscale-initial{,Q,U,V}`,
    `3c75-initial_I`, `3c75-selfcal_2`, `3C75-final-{I,Q,U,V}`,
    `3C75-final-{Ptot,PAng}`; underlying CASA images are numerically compared).
  - *Optional / deferred tasks, figures, and table (`5` figures + `1` table):*
    deferred `widebandpbcor` (`#2699`) covers Guide Fig. 19A
    (`3C75-final-spindx-CASA6.5.4.png`); deferred `rmfit` (`#2699`) covers
    Guide Fig. 20B (`3C75-rmfit-8chan-CARTA-CASA6.5.4.png`) and the Guide's
    **4-point Rotation Measure comparison table** (`RM Lin. Fit.` vs.
    `RM RMFIT`; linear-fit script emits paired `3C75_rmscript_8chan4px.png`);
    the optional 512-channel per-channel IQUV cube bonus section covers Guide
    Figs. 21A–21B (`3C75_rmscript_512chan4px-CASA6.5.4.png`,
    `3C75-rmfit-512chan-CARTA-CASA6.5.4.png`).
- **Measured differences & follow-ups:** Parent MS (`TDRW0001_calibrated.ms`),
  all `7/7` caltables (`<= 7.39e-6` NRMS, `0` flags), `31/31` plots, and
  `34/66` images pass. Target `3C75.ms` has `29,088` flag diffs (`5` row flags)
  after residual flagging (follow-up tracked in `#2846`), and the 8-channel
  cube exhibits CASA's per-channel Briggs normalization defect (`psf` `0.01714`,
  `image` `0.03542`; 1-Jy control recovers `0.5767 Jy` in CASA vs.
  `1.000001 Jy` in `casa-rs`).

### 2. VLA 3C129 P-band continuum (`vla_3c129_pband_continuum`, [#171](https://github.com/bglenden/casa-rs/issues/171))

- **Guide & reports:**
  [Guide `oldid=41952`](https://casaguides.nrao.edu/index.php?title=VLA_Radio_galaxy_3C_129:_P-band_continuum_tutorial&oldid=41952) ·
  [3C129 parity report](../docs/tutorial-parity/vla-3c129-pband.md) ·
  [1.1 RC1 entry](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_3c129_pband_continuum)
- **Available paired plots (`22/22 (+1 opt)` after `#2858`; was `22/23` in 1.1 RC1):**
  `3C129_pband.ms.IGS_TEC_at_site.png` plus `21` `plotms` PNGs (`prebp`,
  `hanning`, `hanning_automatic`, `postbandpass_rflag`, `K1_delay`,
  `B1_{amp,phase}`, `G1_{amp,phase}`, `Gs1_{amp,phase}`, and iterated
  baseline/antenna pages).
- **Missing, optional, or interactive Guide figures and tables (vs. 15 Guide
  figures):**
  - *Optional deferred figure (`+1 opt`, separated from the 22 paired plots in
    `compare_tranche5.py` and `html_report.py` by `#2858`):*
    `3C129_pband_plotants.png` (Guide Fig. `3C129_pband_plotants_6.7.2.png`,
    deferred in script under `#2699`).
  - *Interactive / GUI-only figures (`4`):* `3C129 pband.ms.IGS TEC.im.png`
    (Fig. 4, CARTA spatial TEC map), `3C129_initial_clean.residual.tt0.png` and
    `3C129_initial_clean.image.tt0.png` (Figs. 9a–9b, interactive `tclean`
    inspection), and `3C129_radio_gal_cselfcal0v2.png` (final CARTA display).
    Guide Figs. 7a–8b also show interactive manual `plotms` outlier editing;
    the Guide has no standalone numerical summary table (all `12` caltables and
    `32` images are tabulated in
    [docs/tutorial-parity/vla-3c129-pband.md](../docs/tutorial-parity/vla-3c129-pband.md)).
- **Measured differences & follow-ups:** Independent 1.2 run matches 1.1 RC1
  (`3C129_initial_clean.image.tt0` `0.06996`, `3C129_clean_sc0.image.tt0`
  `0.08067`, `0` mask diffs on `.mask`/`.pb.tt0`, `22/22 (+1 opt)` plots).
  Full-MS controlled replay (`tools/tutorial-parity/run_3c129_controlled_parity.py`,
  `#2858`) attributes every remaining divergence to upstream CASA TFCrop
  unselected-correlation extension (`71,284,446` -> `0` diffs when controlled),
  CASA `G0` time-centroid/zero-weight bugs + `#2799` (54 out-of-scan
  `SYSPOWER` rows in `rq`), and CASA `MultiTermMatrixCleaner` multi-step
  double-subtraction (`cycleniter >= 5000`); after the 1.2 `Taylor::finalize`
  fix, controlled `3C129_initial_clean` matches CASA to 6 significant figures
  through Major Cycles 1–3 (`0.01484` / `0.01747` final NRMS). Offline `antpos`
  is supported via `CASA_RS_VLA_ANTPOS_DIR` (`#2855`).

### 3. VLA MG0414+0534 P-band spectral line (`vla_mg0414_pband_line`, [#172](https://github.com/bglenden/casa-rs/issues/172))

- **Guide & reports:**
  [Guide `oldid=42234`](https://casaguides.nrao.edu/index.php?title=MG0414%2B0534_P-band_Spectral_Line_Tutorial&oldid=42234) ·
  [1.1 RC1 entry](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_mg0414_pband_line) ·
  [RC3 weighting controls](https://github.com/bglenden/casa-rs/blob/c812e28920db7d2fddb425a9cbdf3826bd5929d3/docs/tutorial-parity/artifacts/rc3/mg0414-weighting.md)
- **Available paired plots (`14/14` pass in 1.1 RC1):** `2` `tec_maps` plots
  (`MG0414_d1_data.ms.IGS_TEC_at_site.png`,
  `MG0414_d1_data.ms__.IGS_TEC_at_site.png`) plus `12` `plotms` PNGs
  (`plotms_ea01_{pre,post}_flag.png`, `plotms_delays_cal.png`,
  `plotms_3C48_preapply_{amp,phase,scanphase,amp_time}.png`,
  `plotms_3C48_corr_{amp,phase}_{freq,time}.png`,
  `plotms_3C48_corr_amp_time_post_ea17.png`).
- **Missing, optional, or interactive Guide figures and tables (vs. 17 Guide
  figures):**
  - *Optional deferred figures (`3`, `#2699`):* `ant_locations.png` and
    `ant_logplot.png` (`plotants`, Guide Figs. 1a–1b
    `MG0414_plotants_6.7.2.png`, `Ant_logplot_6.7.2.png`; omitted on both
    engines in 1.1 RC1 because the script imports `msview, plotants` together
    from `casatasks`, where CASA 6.7.6.14 omits `msview`) and
    `MG0414_sc3ap_msview_6.7.2.png` (Guide Fig. 12, interactive `msview` GUI
    viewer, gated behind `RUN_INTERACTIVE_PLOTS`).
  - *Interactive / CARTA image-viewer figures (`3`):*
    `CARTA-MG0414_d1_cont_R03-6.7.2.png` (Fig. 10),
    `CARTA-MG0414_d1_cont_sc3ap_R03-6.7.2.png` (Fig. 11), and
    `CARTA-cube-6.7.2.png` (Fig. 14, HI absorption cube viewer; underlying `36`
    continuum and `466`-channel line-cube images are compared numerically,
    giving pixel `(131, 130)` spectrum NRMS `2.48e-5` and matching absorption
    minimum at channel `277`). The Guide has no numerical summary table (only a
    disclaimer banner) and mentions optional `uvcontsub` only in prose.
- **Measured differences & follow-ups:** `listobs`, initial MS (`1/5`),
  `10/12` caltables (including `antpos.cal` with all `81` antenna offsets),
  `14/14` plots, and `15/36` images pass; the unrestricted `466`-channel line
  cube completes (`#2811`) with restored and PB-corrected cubes `<= 4.04e-4`
  NRMS and all `466` refitted beams matching. Remaining differences trace to
  CASA's single-precision Briggs density accumulation (`0.36258` initial
  continuum `sumwt` NRMS propagating into `sc2.gcal`/`sc3ap.gcal` and `15,260`
  final flag diffs; common-input control matches every flag and all `8` cube
  products). Offline `antpos` is supported via `CASA_RS_VLA_ANTPOS_DIR`
  (`#2855`).

## Phase 1.1 verified parity results (2026-12-15/16, CASA 6.7.6.14 vs. `casa-rs`)

Seven runnable Phase-1.1 tutorials were implemented, executed against CASA 6.7.6-14 (`1.32x`–`3.71x` speedup on `casa-rs`), and verified (`0` unexpected failures; see the [1.1 RC1 comparison report](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md) for full installed-wheel timings and product tables). `alma_renormalization` (`oldid=42187`) is `reference_only` (`#166`), and `vla_leda44055_hi21cm_line` (`oldid=42382`) remains `pending` (`#173`).

| Tutorial | CASA (s) | `casa-rs` (s) | Result | Key Verified Metrics |
| --- | ---: | ---: | --- | --- |
| `alma_first_look_line_imaging` | 17.41 | 13.15 | **PASS** | `13/13` cube/pbcor/dirty images NRMS `<= 3.94e-7` (`0` mask diffs), `44,772`-row `twhya_selfcal.ms.contsub` exact flags & `0.0` DATA, `2/2` PNGs |
| `alma_3c286_band6_polarization` | 1516.29 | 535.78 | **Known disposition** | `4.37M`-row `3c286_Band6.pol.cal.ms` `0` flag diffs; `3/3` selfcal tables `<= 1.37e-5` (`0` flags); `44/46` images (`46/46` in 1.1 RC1 wheel) & `5/5` PNGs pass |
| `vla_sgra_source_subtraction` | 324.57 | 130.44 | **Known disposition** | `listobs`, `imfit`, `3/3` `plotms` PNGs, `6/6` MSs (`<= 5.79e-8` `CORRECTED_DATA`, `0` flags), & `53/63` images pass (`SgrA-Conly-noPNT.image=2.25e-4`); owner-accepted Högbom near-tie minor-cycle bifurcations |
| `vla_g55_imaging` | 1883.50 | 630.90 | **Known disposition** | `listobs`, `146.1M`-sample MS (`0` flags, `DATA`/`WEIGHT`/`SIGMA=0.0`), `imstat_pbcorr`, & `93/121` images pass; upstream CASA `widebandpbcor` non-regular `SpectralCoordinate` bug ([`CASA (C++) bugs.md`](../docs/CASA%20(C++)%20bugs.md)) + unmasked Hogbom/MultiScale/W-proj minor-cycle near-ties (`0` mask diffs) |
| `alma_antennae_band7_imaging` | 498.42 | 354.74 | **Known disposition** | `listobs`, `10/10` PNGs, pre-selfcal `uvcontsub` (`<= 5.07e-11`), `south_self_1.pcal` (`154` rows, `0` flags), & `32/61` continuum/FITS images (`1.10e-6`–`1.42e-6`) pass; documented upstream CASA `BriggsCubeWeightor` (`#162`/`#712`/`#818`) & `CTTimeInterp1` bugs |
| `alma_iras16293_band9_imaging` | 135.63 | 82.60 | **Known disposition** | `listobs`, `8/8` PNGs, `3/3` caltables (`<= 1.66e-6`, `0` flags), `24/24` pre-apcal continuum images (`8.29e-8`–`1.01e-6`), `chavg.ms` & `.contsub` (`<= 5.34e-11`) pass; documented upstream CASA `CTTimeInterp1` & `BriggsCubeWeightor` bugs |
| `vla_irc10216_spectral_line` | 450.90 | 121.48 | **Known disposition** | `listobs`, `plotweather`, `fluxscale`, `22/22` PNGs, `8/10` caltables (`10/10` `0` flags), & `24/45` images (`dirty` `<= 5.58e-4`) pass; upstream CASA `CTTimeInterp1` stale-exact bug on `cal.pbp`/`cal.ign`; isolated downstream `uvcontsub`+`statwt`, `cvel2`, `tclean`, `immoments`, `impv`, & `specfit` match `0.0`–`8.28e-6` NRMS |

## Tutorial inventory (27 implemented, 2 reference-only, 1 pending)

Every row pins the source CASA Guide revision (`oldid`) recorded in
[`tools/tutorial-parity/registry.json`](../tools/tutorial-parity/registry.json)
and links its parity report or
[1.1 RC1 comparison entry](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md).

| ID | Script | Pinned Guide (`oldid`) | Phase | Status | Parity report / notes |
| --- | --- | --- | --- | --- | --- |
| `sim_alma_ppdisk` | [sim_alma_ppdisk.py](sim_alma_ppdisk.py) | [`41893`](https://casaguides.nrao.edu/index.php?title=Protoplanetary_Disk_Simulation_CASA_6.6.6&oldid=41893) | 1.0 | Implemented | [ppdisk-alma.md](../docs/tutorial-parity/ppdisk-alma.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#sim_alma_ppdisk) |
| `alma_first_look_image_analysis` | [alma_first_look_image_analysis.py](alma_first_look_image_analysis.py) | [`41803`](https://casaguides.nrao.edu/index.php?title=First_Look_at_Image_Analysis&oldid=41803) | 1.0 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_first_look_image_analysis) (`Pass`) |
| `alma_first_look_imaging` | [alma_first_look_imaging.py](alma_first_look_imaging.py) | [`42657`](https://casaguides.nrao.edu/index.php?title=First_Look_at_Imaging&oldid=42657) | 1.0 | Implemented | [twhya-product-validity.md](../docs/tutorial-parity/twhya-product-validity.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_first_look_imaging) (`Pass`) |
| `vla_3c391_continuum_mosaic` | [vla_3c391_continuum_mosaic.py](vla_3c391_continuum_mosaic.py) | [`42338`](https://casaguides.nrao.edu/index.php?title=VLA_Continuum_Tutorial_3C391-CASA6.7.2&oldid=42338) | 1.0 | Implemented | [vla-3c391.md](../docs/tutorial-parity/vla-3c391.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_3c391_continuum_mosaic) |
| `alma_first_look_selfcal` | [alma_first_look_selfcal.py](alma_first_look_selfcal.py) | [`41720`](https://casaguides.nrao.edu/index.php?title=First_Look_at_Self_Calibration&oldid=41720) | 1.0 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_first_look_selfcal) (`Pass`) |
| `alma_automasking_twhya` | [alma_automasking_twhya.py](alma_automasking_twhya.py) | [`37429`](https://casaguides.nrao.edu/index.php?title=Automasking_Guide_CASA_6.5.4&oldid=37429) | 1.0 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_automasking_twhya) (`Pass`) |
| `alma_sunspot_band6_feathering` | [alma_sunspot_band6_feathering.py](alma_sunspot_band6_feathering.py) | [`41508`](https://casaguides.nrao.edu/index.php?title=Sunspot_Band6_Feathering&oldid=41508) | 1.0 | Implemented | [sunspot-band6.md](../docs/tutorial-parity/sunspot-band6.md) · [sunspot-band6-images.md](../docs/tutorial-parity/sunspot-band6-images.md) |
| `alma_m100_data_weights` | [alma_m100_data_weights.py](alma_m100_data_weights.py) | [`42056`](https://casaguides.nrao.edu/index.php?title=DataWeightsAndCombination&oldid=42056) | 1.0 | Implemented | [m100-data-weights.md](../docs/tutorial-parity/m100-data-weights.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_m100_data_weights) (`Pass`) |
| `alma_m100_band3_combine` | [alma_m100_band3_combine.py](alma_m100_band3_combine.py) | [`42118`](https://casaguides.nrao.edu/index.php?title=M100_Band3_Combine&oldid=42118) | 1.0 / 1.1 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_m100_band3_combine) (optional `sdintimaging` `#2750`) |
| `alma_m100_band3_singledish` | [alma_m100_band3_singledish.py](alma_m100_band3_singledish.py) | [`42088`](https://casaguides.nrao.edu/index.php?title=M100_Band3_SingleDish&oldid=42088) | 1.0 / 1.2 | Implemented (1.2) | `Deferred` in [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_m100_band3_singledish); native ASDM/SD support landed in 1.2 (`#2851`/`#2852`/`#2854`), 9-EB paired parity in `#2841` |
| `vla_self_calibration` | [vla_self_calibration.py](vla_self_calibration.py) | [`42559`](https://casaguides.nrao.edu/index.php?title=VLA_Self-calibration_Tutorial&oldid=42559) | 1.0 | Implemented | [vla-self-calibration.md](../docs/tutorial-parity/vla-self-calibration.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_self_calibration) |
| `vla_3c75_polarization` | [vla_3c75_polarization.py](vla_3c75_polarization.py) | [`42490`](https://casaguides.nrao.edu/index.php?title=Polarization_Calibration_based_on_CASA_pipeline_standard_reduction:_The_radio_galaxy_3C75&oldid=42490) | 1.0 | Implemented | [vla-3c75-polarization.md](../docs/tutorial-parity/vla-3c75-polarization.md) · `#170` · `#2846` |
| `vla_w49a_data_combination` | [vla_w49a_data_combination.py](vla_w49a_data_combination.py) | [`42192`](https://casaguides.nrao.edu/index.php?title=VLA_Data_Combination&oldid=42192) | 1.0 | Implemented | [w49a.md](../docs/tutorial-parity/w49a.md) · [w49a-plotms.md](../docs/tutorial-parity/w49a-plotms.md) |
| `vla_g55_flagging` | [vla_g55_flagging.py](vla_g55_flagging.py) | [`42307`](https://casaguides.nrao.edu/index.php?title=VLA_CASA_Flagging&oldid=42307) | 1.0 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_g55_flagging) |
| `vla_g192_bandpass_slope` | [vla_g192_bandpass_slope.py](vla_g192_bandpass_slope.py) | [`42408`](https://casaguides.nrao.edu/index.php?title=VLA_CASA_Bandpass_Slope&oldid=42408) | 1.0 | Implemented | [vla-bandpass-slope.md](../docs/tutorial-parity/vla-bandpass-slope.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_g192_bandpass_slope) (`Pass`) |
| `vla_3c129_pband_continuum` | [vla_3c129_pband_continuum.py](vla_3c129_pband_continuum.py) | [`41952`](https://casaguides.nrao.edu/index.php?title=VLA_Radio_galaxy_3C_129:_P-band_continuum_tutorial&oldid=41952) | 1.0 | Implemented | [vla-3c129-pband.md](../docs/tutorial-parity/vla-3c129-pband.md) · `#171` · `#2858` (`22/22 +1 opt` plots) |
| `vla_mg0414_pband_line` | [vla_mg0414_pband_line.py](vla_mg0414_pband_line.py) | [`42234`](https://casaguides.nrao.edu/index.php?title=MG0414%2B0534_P-band_Spectral_Line_Tutorial&oldid=42234) | 1.0 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_mg0414_pband_line) · `#172` |
| `sim_vla_ppdisk` | [sim_vla_ppdisk.py](sim_vla_ppdisk.py) | [`41904`](https://casaguides.nrao.edu/index.php?title=Protoplanetary_Disk_Simulation_-_VLA-CASA6.7.2&oldid=41904) | 1.0 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#sim_vla_ppdisk) (`Pass`) |
| `sim_alma_simalma` | [sim_alma_simalma.py](sim_alma_simalma.py) | [`41638`](https://casaguides.nrao.edu/index.php?title=Simalma&oldid=41638) | 1.0 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#sim_alma_simalma) (`Pass`) |
| `sim_aca` | [sim_aca.py](sim_aca.py) | [`36834`](https://casaguides.nrao.edu/index.php?title=ACA_Simulation&oldid=36834) | 1.0 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#sim_aca) (`CASA bug` on feather) |
| `sim_corruptions_tool` | — | [`23241`](https://casaguides.nrao.edu/index.php?title=Corrupting_Simulated_Data_(Simulator_Tool)&oldid=23241) | 1.0 | Reference only | Conceptual simulator-tool pseudocode; no runnable dataset |
| `alma_first_look_line_imaging` | [alma_first_look_line_imaging.py](alma_first_look_line_imaging.py) | [`41726`](https://casaguides.nrao.edu/index.php?title=First_Look_at_Line_Imaging&oldid=41726) | 1.1 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_first_look_line_imaging) (`Pass`) |
| `alma_antennae_band7_imaging` | [alma_antennae_band7_imaging.py](alma_antennae_band7_imaging.py) | [`41615`](https://casaguides.nrao.edu/index.php?title=AntennaeBand7_Imaging_6.6.6&oldid=41615) | 1.1 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_antennae_band7_imaging) |
| `alma_iras16293_band9_imaging` | [alma_iras16293_band9_imaging.py](alma_iras16293_band9_imaging.py) | [`41617`](https://casaguides.nrao.edu/index.php?title=IRAS16293_Band9_-_Imaging_for_CASA_6.6.6&oldid=41617) | 1.1 | Implemented | [alma-iras16293.md](../docs/tutorial-parity/alma-iras16293.md) · [iras16293-band9.md](../docs/tutorial-parity/iras16293-band9.md) |
| `alma_3c286_band6_polarization` | [alma_3c286_band6_polarization.py](alma_3c286_band6_polarization.py) | [`41655`](https://casaguides.nrao.edu/index.php?title=3C286_Band6Pol_Imaging&oldid=41655) | 1.1 | Implemented | [alma-3c286.md](../docs/tutorial-parity/alma-3c286.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#alma_3c286_band6_polarization) (`Pass`) |
| `alma_renormalization` | — | [`42187`](https://casaguides.nrao.edu/index.php?title=ALMA_Renormalization_Correction&oldid=42187) | 1.1 | Reference only | ALMA Pipeline-only procedure (`#166`); no standalone dataset |
| `vla_irc10216_spectral_line` | [vla_irc10216_spectral_line.py](vla_irc10216_spectral_line.py) | [`42680`](https://casaguides.nrao.edu/index.php?title=VLA_high_frequency_Spectral_Line_tutorial_-_IRC%2B10216-CASA6.7.2&oldid=42680) | 1.1 | Implemented | [irc10216-calibration-transform.md](../docs/tutorial-parity/irc10216-calibration-transform.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_irc10216_spectral_line) |
| `vla_leda44055_hi21cm_line` | — | [`42382`](https://casaguides.nrao.edu/index.php?title=HI_21cm_(1.4_GHz)_spectral_line_data_reduction:_LEDA_44055-CASA6.7.2&oldid=42382) | 1.1 | Pending | ~85 GB interactive NRAO Archive SDM-BDF download & multi-day runtime (`#173`) |
| `vla_g55_imaging` | [vla_g55_imaging.py](vla_g55_imaging.py) | [`36701`](https://casaguides.nrao.edu/index.php?title=VLA_CASA_Imaging-CASA6.5.4&oldid=36701) | 1.1 | Implemented | [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_g55_imaging) (optional `deconvolver='asp'` `#223`) |
| `vla_sgra_source_subtraction` | [vla_sgra_source_subtraction.py](vla_sgra_source_subtraction.py) | [`42447`](https://casaguides.nrao.edu/index.php?title=VLA_Source_Subtraction_Topical_Guide&oldid=42447) | 1.1 | Implemented | [vla-source-subtraction.md](../docs/tutorial-parity/vla-source-subtraction.md) · [1.1 RC1](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md#vla_sgra_source_subtraction) |
