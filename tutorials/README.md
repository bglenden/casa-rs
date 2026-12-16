# CASA Tutorials (`casa-rs`)

Truth class: current descriptive
Last reality check: 2026-12-16
Verification: `python3 tools/tutorial-parity/run_tutorial_parity.py --check`

This directory holds runnable **Jupytext percent-format (`py:percent`) Python scripts** converted from the official [NRAO CASA Guides](https://casaguides.nrao.edu/index.php/Main_Page). Each file preserves the complete explanatory text from the source web tutorial in `# %% [markdown]` cells alongside executable `# %%` Python cells.

They serve two purposes:
1. **Executable user help** — read or run any script directly with `python` (defaults to `casars.tasks` / `casars.tools`), or convert it into a Jupyter notebook with `jupytext`.
2. **CASA 6.7.6.14 parity regression suite** — run the exact same script under CASA (`CASA_RS_TUTORIAL_ENGINE=casa`) and `casa-rs` (`CASA_RS_TUTORIAL_ENGINE=native`) and compare outputs with C++ `casatools`.

Tracked in [GitHub issue #2769](https://github.com/bglenden/casa-rs/issues/2769).

## Running a tutorial

```sh
# Run directly with casa-rs (default)
python tutorials/sim_alma_ppdisk.py

# Convert to a Jupyter notebook (.ipynb) on demand
jupytext --to ipynb tutorials/sim_alma_ppdisk.py
```

Set `CASA_RS_TUTORIAL_ENGINE=casa` when executing under a CASA 6.7.6.14 Python interpreter to run the same task sequence against CASA.

## Running the CASA parity harness

```sh
# List all 30 registered tutorials and their 1.0 / 1.1 status
python3 tools/tutorial-parity/run_tutorial_parity.py --list

# Validate Jupytext headers, attribution, prose, and Python syntax
python3 tools/tutorial-parity/run_tutorial_parity.py --check

# Download staged public inputs and run paired CASA vs. casa-rs verification
# (emits summary.json, summary.md, and report.html under target/tutorial-parity-runs/)
python3 tools/tutorial-parity/run_tutorial_parity.py \
  --run sim_alma_ppdisk alma_first_look_image_analysis --download

# Or run all implemented tutorials at once
python3 tools/tutorial-parity/run_tutorial_parity.py \
  --all-implemented --download

# Rebuild report.html, summary.json, and summary.md from existing runs
# (add --embed-images for a single standalone HTML file with inlined PNGs)
python3 tools/tutorial-parity/run_tutorial_parity.py \
  --report-only --work-root target/tutorial-parity-runs
```

Useful harness flags: `--casa-python` (defaults to CASA 6.7.6.14 in `/Applications/CASA.app`), `--native-python`, `--measures-path` (`CASA_RS_MEASURESPATH`), `--data-root` (`CASA_RS_TUTORIAL_DATA_ROOT`), and `--report` (output directory override).

## Viewing the HTML report

After a paired run (or `--report-only`), open `target/tutorial-parity-runs/report.html` in a web browser:

```sh
# macOS
open target/tutorial-parity-runs/report.html

# Linux
xdg-open target/tutorial-parity-runs/report.html
```

The report starts with an **Overview** KPI strip and summary table, followed by **Timing Comparison** bars, a **Correctness & Reasons for Differences** table (linking documented dispositions and `#` issues), and **Test-by-Test Details** at the bottom with per-MS, per-image, FITS, summary-task, and clickable side-by-side plot comparisons. Pass `--embed-images` when sharing the HTML file outside the `target/tutorial-parity-runs/` directory.

## Tranche 1 verified parity results (2026-12-14, CASA 6.7.6.14 vs. `casa-rs`)

| Tutorial | CASA (s) | `casa-rs` (s) | Result | Key Verified Metrics |
| --- | ---: | ---: | --- | --- |
| `sim_alma_ppdisk` | 9.80 | 4.38 | **PASS** | 15/15 images NRMS `<= 8.73e-4` (0 mask mismatches; `fidelity` `3.27e-5` vs. full-precision floor), 147k-row MS `DATA` `2.43e-7` / exact flags & weights, 4/4 PNGs |
| `alma_first_look_image_analysis` | 3.85 | 0.13 | **PASS** | `imhead`/`imstat` matched, `twhya_n2hp.mom0` & `mom1` `0.0` NRMS, FITS exports `0.0` NRMS |
| `alma_first_look_imaging` | 28.28 | 5.89 | **PASS** | `listobs` matched, 19/19 images NRMS `<= 1.89e-5` (0 mask mismatches), `twhya_smoothed.ms` `0.0` NRMS / exact flags, 2/2 `plotms` PNGs |
| `vla_3c391_continuum_mosaic` | 650.18 | 469.50 | **Known `#2595` disposition** | 845k-row input & 765k-row target MS exact flags & NRMS `<= 5.31e-6`; 500-iter `ms_I.image` `1.04e-6`; final `selfcal1.image` `9.21e-4`; pre-selfcal 20k multiscale `.image` `1.24e-3` / `.pbcorimage` `2.30e-3` / `.residual` `2.75e-2` (known `#2595` step-1,577 near-tie, 0 mask mismatches) |

## Tranche 2 verified parity results (2026-12-14, CASA 6.7.6.14 vs. `casa-rs`)

| Tutorial | CASA (s) | `casa-rs` (s) | Result | Key Verified Metrics |
| --- | ---: | ---: | --- | --- |
| `alma_first_look_selfcal` | 85.63 | 42.97 | **PASS** | 30/30 images, 4/4 MS, 4/4 caltables, 4/4 `plotms` PNGs |
| `alma_automasking_twhya` | 75.64 | 7.40 | **Known `#2772` / `#944` disposition** | 13/62 images strictly pass (PB/.weight exact, 0 mask mismatches); 49 cube images hit `briggsbwtaper` (`#2772`, ~1.34%-3.56% NRMS) & `restart=True` (`#944`) |
| `sim_alma_simalma` | 25.40 | 14.75 | **Known `#2773` disposition** | 51/53 images, 5/5 MS, 14/14 PNGs; `aca.tp.skymodel.flat.regrid{.conv}` fails (`#2773` TP pixel scale vs. interferometric cell) |
| `sim_aca` | 19.73 | 11.74 | **Known CASA bug disposition** | 37/38 images, 6/6 MS, 8/8 PNGs; `m51c.aca.i.image` pixels agree to `4.42e-7` NRMS while CASA 6.7.6.14 crashes in `task_simanalyze.py:666` feathering (`casa-rs` completes `m51c.aca.i.feather*`) |
| `sim_vla_ppdisk` | 306.30 | 79.27 | **Known `#2771` disposition** | 134/134 images, 14/14 MS, 28/29 PNGs; `psimvla4mfs_uvcoverage.png` missing on `casa-rs` (`plotms coloraxis='channel'`, `#2771`) |

`sim_corruptions_tool` (`oldid=23241`) was reclassified `reference_only` because the guide presents conceptual prose and pseudocode without a runnable dataset.

## Tranche 3 verified parity results (2026-12-14, CASA 6.7.6.14 vs. `casa-rs`)

| Tutorial | CASA (s) | `casa-rs` (s) | Result | Key Verified Metrics |
| --- | ---: | ---: | --- | --- |
| `alma_sunspot_band6_feathering` | 1314.39 | 156.14 | **Known `#2776` / `#2777` / `#1032` disposition** | 1.54M-row 12m MS `0.0` NRMS / `0` flags; 5/20 images strictly pass (`.pb`, `.psf`, `.sumwt`, `.mask`, `.weight`); Part 3 `tsdimaging` blocked (`#2776`); Part 2 149-pointing Clark clean diverges (`#2777`, vs. NRAO ref FITS `2.95e-7`); standalone Part 4 feathering (`imhead`/`immath`/`imregrid`/`imsubimage`/`feather`/`impbcor`/`exportfits`) passes `<= 3.27e-7` NRMS (`0` mask diffs) |
| `vla_w49a_data_combination` | 386.85 | 109.36 | **Known `#939` / `#2778` / `#2595` disposition** | `listobs` matched; 4/5 `statwt` MSs `0.0` NRMS / `0` flags; `Aonly`/`Bonly` + combined `.pb`/`.psf`/`.sumwt` pass (`<= 3.48e-4`); 12/13 PNGs; `concat` VLA metadata rejected (`#939`, multi-MS `tclean` fallback used); `Conly`/`Donly` `robust=0` oversampled `sumwt` (`#2778`); unmasked 10k-iter combined `.image` Hogbom tie-breaks (`#2595`, peak & total flux `< 0.08%`) |
| `vla_g192_bandpass_slope` | 321.77 | 309.76 | **Known `#2779` disposition** | `listobs` matched; 1.77M-row MS `MODEL_DATA` `6.86e-7` NRMS / `0` flags; 9/9 caltables `<= 4.59e-6` NRMS (`0` flag diffs); `fluxscale` exact across all 64 spws; 21/22 PNGs; `G192-BP_3C147_model.png` missing (`plotms coloraxis='ant2'`, `#2779`) |
| `vla_g55_flagging` | 564.11 | 152.08 | **Known `#2780` / `#2781` / `#1032` / `#2699` disposition** | 2.73M-row `SNR_G55_10s.ms` `0.0` NRMS / `0` flags (619.3M samples); `SNR_G55_10s-hanning.ms` `DATA`/`WEIGHT`/`SIGMA` `0.0` NRMS (395.1M samples); 9/11 PNGs; full-MS `tfcrop`/`rflag`/`extend` gated (`#2780` 28-84 GB `Sample` OOM; standalone `scan='190', spw='0'` `tfcrop`+`extend` passes `0` flags / `0.0` NRMS); same-MS `initBP` passes `2.56e-4` NRMS (`0` flags) while `initPh` diverges when `ea24` flagged (`#2781`); `flagcmd` `#2699`, `Elevation_vs_Time.png` `#1032` |

## Tranche 4 verified parity results (2026-12-14, CASA 6.7.6.14 vs. `casa-rs`)

| Tutorial | CASA (s) | `casa-rs` (s) | Result | Key Verified Metrics |
| --- | ---: | ---: | --- | --- |
| `alma_m100_band3_singledish` | 394.25 | 0.13 | **Known `#644` / `#2783` / `#2776` / `#2699` disposition** | `importasdm` blocks on `asis`/`bdfflags`/`flagbackup` (`#644`); standalone probes from CASA intermediates pass `gencal(tsys)` (`0.0` NRMS, `0` flags), `plotbandpass` (`3/3` PNGs), `sdbaseline` `DATA` (`8.24e-13` NRMS, `186.3M` samples), `immoments` (`6.04e-10` NRMS); `sdcal` fails on cross-corr rows (`#2783`), `tsdimaging` rejects `field`/`outframe`/`mode` (`#2776`), `imcontsub` (`#2699`) |
| `alma_m100_data_weights` | 246.63 | 44.62 | **Known `#939` / `#2784` / `#1032` disposition** | `listobs`, `M100_12m_CO.ms` (`506.9M` samples), `M100_7m_CO.ms` (`191.0M` samples), and both `statwt` MSs (`16 GB` 12m `1.97B` samples, `11 GB` 7m `635.4M` samples) strictly pass at `0.0` NRMS and `0` flag disagreements (`5.5x` faster than CASA); `concat` (`#939`), MS `plotms` (`#1032`), full-MS `avgtime='1e8'` `plotms` OOM (`#2784`) |
| `alma_m100_band3_combine` | 488.00 | 7.38 | **Known `#2785` / `#2786` / `#2750` disposition** | `listobs`, `M100_12m_CO.ms` (`506.9M` samples), `M100_7m_CO.ms` (`191.0M` samples), and `imhead` TP restfreq strictly pass (`0.0` NRMS, `0` flags); `tclean` hits `RestFrequencyConflict` despite explicit `restfreq=` (`#2785`); standalone post-`tclean` `immoments`/`imsubimage`/`impbcor`/`imregrid`/`immath`/5 `exportfits` pass `0.0`–`2.12e-10` NRMS (`0` mask diffs); `feather` fails on `2.2 kHz` CO restfreq diff (`#2786`); `sdintimaging` deferred (`#2750`) |

## Tranche 5 verified parity results (2026-12-15, CASA 6.7.6.14 vs. `casa-rs`)

| Tutorial | CASA (s) | `casa-rs` (s) | Result | Key Verified Metrics |
| --- | ---: | ---: | --- | --- |
| `vla_3c75_polarization` | 10000.90 | 4615.63 | **Known `#2780` / `#2787` / `#2788` / `#1032` / `#2699` disposition** | `listobs` matched; `TDRW0001_calibrated.ms` `DATA` `0.0`, `MODEL_DATA` `2.37e-12`, `CORRECTED_DATA` `8.34e-4` NRMS; `Kcross_mbd` (`3.16e-4`), `3C75_initial.image.tt0` (`3.67e-4`), and all `.pb`/`.pb.tt0` maps pass; `28/31` PNGs; isolated post-flagging probes pass all 5 polarization caltables (`6.67e-8`–`7.40e-6` NRMS, `0` flags); full-MS `tfcrop`/`rflag`/`extend` gated (`#2780`); `plotms` `delay` on `Kcross` (`#2787`), `immath(mode='poli'|'pola')` 4-Stokes beam set (`#2788`), residual MS `plotms` (`#1032`), `widebandpbcor`/`rmfit` (`#2699`) |
| `vla_self_calibration` | 1393.41 | 454.21 | **Known `#1032` / rounding disposition** | `listobs` & `snr_stats` matched (`3.07x` faster); `obj.ms` (3.15M rows, 303.6M samples: `DATA=0.0`, `MODEL_DATA=4.36e-7`, `CORRECTED_DATA=1.36e-6`, `0` flags) & `obj_selfcal.ms` strict pass; `8/8` caltables (`5.63e-7`–`1.54e-6`, `0` flags); `6/6` `9600x9600` dirty images (`2.04e-7`); `28/28` non-alpha MTMFS images (`3.21e-7`–`2.23e-4`, `0` mask diffs); `23/24` PNGs; only multi-plot overlay (`#1032`) & `alpha`/`alpha.error` (`<= 1.01e-5` NRMS, 1–3/810k threshold-mask boundary pixels) differ |
| `vla_3c129_pband_continuum` | 18743.84 | 1947.64 | **Known `#2797` / `#2798` / `#2799` / `#2800` / `#2780` / `#644` / `#2699` disposition** | `listobs` matched; `3C129.ms` key-sorted across 19 SPWs (5.08M rows, 2.55B samples, `DATA=0.0`, `WEIGHT=0.0`, `0` flags); `3C129_pband.antpos` (`0.0`), `hanningsmooth` `DATA` (`0.0`), `setjy` `MODEL_DATA` (`1.09e-19`), and `21/21` `plotms` PNGs pass; `#171` probes pass `gencal(tecim)` (`4.96e-8`), `gencal(rq)` (`0.0`), & `smoothcal` (`7.11e-4`), and match clean SPWs in `K1`/`B1`/`G1` (`3.1e-7`–`6.8e-4`); missing `tec_maps` (`#2797`), `CasaEvlaCommon` rejects P-band (`#2798`), `importasdm` drops 5 `SYSPOWER` rows (`#2799`), RFI SPWs diverge (`#2800`), full-MS autoflag (`#2780`), `importflags.txt` (`#644`), `plotants` (`#2699`) |
| `vla_mg0414_pband_line` | 2358.87 | 1136.50 | **Known `#2797` / `#2798` / `#2801` / `#2780` / `#2699` disposition** | `listobs`, `antpos.cal` (`0.0`), `rq.cal` (`0.0`), `bandpass.cal` (`7.19e-4`), `amp.gcal` (`2.07e-5`), `setjy` (`1.17e-11`), & `MG0414_d1_data.ms` flags/DATA/WEIGHT (`0.0`, 1.78B samples) pass; `#172` isolated probes with CASA `tecim.cal` pass `gencal(tecim)` (`5.12e-8` NRMS) & all 7 primary caltables + `sc1`/`sc3ap` (`9.17e-7`–`8.09e-4`, `0` flags; `sc2.gcal` `1.64e-3`); missing `tec_maps` (`#2797`), `CasaEvlaCommon` rejects 390 MHz P-band (`#2798`), `plotms` rejects `avgchannel='1e8'` (`#2801`; `8/8` non-`1e8` `plotms` PNGs pass), `rflag` (`#2780`), `plotants`/`msview` (`#2699`) |

## Post-run tutorial-parity fixes (2026-12-15)

All 20 follow-up issues discovered during the 2026-12-14/15 tutorial runs were subsequently addressed on `feat/casa-tutorials-tranche-1`:

- **16 fixed in code** (verified with unit/integration tests and live small-dataset CASA 6.7.6-14 calibration probes): `#2771`, `#2773`, `#2776`, `#2779`, `#2780`, `#2781`, `#2783`, `#2784`, `#2785`, `#2786`, `#2787`, `#2788`, `#2797`, `#2798`, `#2800`, `#2801`.
- **4 documented as CASA deviations** in [CASA (C++) bugs.md](../docs/CASA%20(C++)%20bugs.md): `#2772`, `#2777`, `#2778`, `#2799`.

Full end-to-end multi-hour tutorial re-runs against CASA 6.7.6-14 after these fixes remain to be executed (regenerate `target/tutorial-parity-runs/report.html` and `summary.json` via `tools/tutorial-parity/run_tutorial_parity.py`).

## Phase 1.1 verified parity results (2026-12-15/16, CASA 6.7.6.14 vs. `casa-rs`)

Seven runnable Phase-1.1 tutorials were implemented, executed against CASA 6.7.6-14 (`1.32x`–`3.71x` speedup on `casa-rs`), and verified (`0` unexpected failures). `alma_renormalization` (`oldid=42187`) was marked `reference_only` (ALMA Pipeline-only tasks `#166` with no standalone public dataset), and `vla_leda44055_hi21cm_line` (`oldid=42382`) remains `pending` (requires an ~85 GB interactive NRAO Archive SDM-BDF download and multi-day upstream runtime `#173`).

| Tutorial | CASA (s) | `casa-rs` (s) | Result | Key Verified Metrics |
| --- | ---: | ---: | --- | --- |
| `alma_first_look_line_imaging` | 17.41 | 13.15 | **PASS** | `13/13` cube/pbcor/dirty images NRMS `<= 3.94e-7` (`0` mask diffs), `44,772`-row `twhya_selfcal.ms.contsub` exact flags & `0.0` DATA, `2/2` PNGs |
| `alma_3c286_band6_polarization` | 1516.29 | 535.78 | **Known disposition** | `4.37M`-row `3c286_Band6.pol.cal.ms` `0` flag diffs; `3/3` selfcal tables `<= 1.37e-5` (`0` flags); `44/46` images incl. `I/Q/U/V`, `poli`/`pola`/`pfrac` (`<= 3.24e-4`, `0` mask diffs) & `5/5` PNGs pass; unmasked nonlinear `IQUV_p1/final.residual` `1.29e-3`/`1.59e-3` |
| `vla_sgra_source_subtraction` | 324.57 | 130.44 | **Known disposition** | `listobs`, `imfit`, `3/3` `plotms` PNGs, `6/6` MSs (`<= 5.79e-8` `CORRECTED_DATA`, `0` flags), & `53/63` images pass (`SgrA-Conly-noPNT.image=2.25e-4`); owner-accepted Högbom near-tie minor-cycle bifurcations on `SgrA-Conly`, `GC-addPNT-B/C`, and `SgrA-Conly-noPNT.model` |
| `vla_g55_imaging` | 1883.50 | 630.90 | **Known disposition** | `listobs`, `146.1M`-sample MS (`0` flags, `DATA`/`WEIGHT`/`SIGMA=0.0`), `imstat_pbcorr`, & `93/121` images pass; upstream CASA `widebandpbcor` non-regular `SpectralCoordinate` bug ([`CASA (C++) bugs.md`](../docs/CASA%20(C++)%20bugs.md)) + unmasked Hogbom/MultiScale/W-proj minor-cycle near-ties (`0` mask diffs) |
| `alma_antennae_band7_imaging` | 498.42 | 354.74 | **Known disposition** | `listobs`, `10/10` PNGs, pre-selfcal `uvcontsub` (`<= 5.07e-11`), `south_self_1.pcal` (`154` rows, `0` flags), & `32/61` continuum/FITS images (`1.10e-6`–`1.42e-6`) pass; documented upstream CASA `BriggsCubeWeightor` (`#162`/`#712`/`#818`) & `CTTimeInterp1` bugs |
| `alma_iras16293_band9_imaging` | 135.63 | 82.60 | **Known disposition** | `listobs`, `8/8` PNGs, `3/3` caltables (`<= 1.66e-6`, `0` flags), `24/24` pre-apcal continuum images (`8.29e-8`–`1.01e-6`), `chavg.ms` & `.contsub` (`<= 5.34e-11`) pass; documented upstream CASA `CTTimeInterp1` & `BriggsCubeWeightor` bugs |
| `vla_irc10216_spectral_line` | 450.90 | 121.48 | **Known disposition** | `listobs`, `plotweather`, `fluxscale`, `22/22` PNGs, `8/10` caltables (`10/10` `0` flags), & `24/45` images (`dirty` `<= 5.58e-4`) pass; upstream CASA `CTTimeInterp1` stale-exact bug on `cal.pbp`/`cal.ign`; isolated `uvcontsub`+`statwt`, `cvel2`, `tclean`, `immoments`, `impv`, & `specfit` from CASA intermediates match `0.0`–`8.28e-6` NRMS |

General fixes landed on `feat/casa-tutorials-r11` alongside Phase-1.1 validation:
- `uvcontsub` `FLAG_ROW` synchronization (`all_true` per-row channel flags), `tclean` `savemodel="modelcolumn"` with `niter=0, calcres=True`, and `tclean` multi-domain (`outlierfile`) `savemodel="modelcolumn"` writeback.
- `gaincal` `MSIter2::discernEnforcedTimeBounds` scan-gap boundary splitting (`combine='scan'` across missing scan gaps).
- `plotms` `array_horizontal_pair` support for `(Time, derived_geometry)` axes (e.g. `Time` vs. `Elevation`) and `plot_limits` equal-bound axis autoscaling (e.g. `plotrange=[-1, -1, 0, 1]`).
- Upstream CASA `widebandpbcor` non-regular `SpectralCoordinate` cube frequency bug documented in [CASA (C++) bugs.md](../docs/CASA%20(C++)%20bugs.md).

## Tutorial inventory (27 implemented, 2 reference-only, 1 Phase-1.1 pending)

Tutorials marked **1.0** target tasks and tools present in `1.0`; tutorials marked **1.1** (as well as Phase-1.1 optional subsections such as `sdintimaging` [#2750] and `flagcmd`/`plotants`/`msview`/`imcontsub`/`widebandpbcor`/`rmfit` [#2699]) remain tracked in [#2769](https://github.com/bglenden/casa-rs/issues/2769).

| ID | Script | Phase | Tranche | Status |
| --- | --- | --- | --- | --- |
| `sim_alma_ppdisk` | [sim_alma_ppdisk.py](sim_alma_ppdisk.py) | 1.0 | Tranche 1 | Implemented |
| `alma_first_look_image_analysis` | [alma_first_look_image_analysis.py](alma_first_look_image_analysis.py) | 1.0 | Tranche 1 | Implemented |
| `alma_first_look_imaging` | [alma_first_look_imaging.py](alma_first_look_imaging.py) | 1.0 | Tranche 1 | Implemented |
| `vla_3c391_continuum_mosaic` | [vla_3c391_continuum_mosaic.py](vla_3c391_continuum_mosaic.py) | 1.0 | Tranche 1 | Implemented |
| `alma_first_look_selfcal` | [alma_first_look_selfcal.py](alma_first_look_selfcal.py) | 1.0 | Tranche 2 | Implemented |
| `alma_automasking_twhya` | [alma_automasking_twhya.py](alma_automasking_twhya.py) | 1.0 | Tranche 2 | Implemented |
| `alma_sunspot_band6_feathering` | [alma_sunspot_band6_feathering.py](alma_sunspot_band6_feathering.py) | 1.0 | Tranche 3 | Implemented |
| `alma_m100_data_weights` | [alma_m100_data_weights.py](alma_m100_data_weights.py) | 1.0 | Tranche 4 | Implemented |
| `alma_m100_band3_combine` | [alma_m100_band3_combine.py](alma_m100_band3_combine.py) | 1.0 / 1.1 | Tranche 4 | Implemented |
| `alma_m100_band3_singledish` | [alma_m100_band3_singledish.py](alma_m100_band3_singledish.py) | 1.0 / 1.1 | Tranche 4 | Implemented |
| `vla_self_calibration` | [vla_self_calibration.py](vla_self_calibration.py) | 1.0 | Tranche 5 | Implemented |
| `vla_3c75_polarization` | [vla_3c75_polarization.py](vla_3c75_polarization.py) | 1.0 | Tranche 5 | Implemented |
| `vla_w49a_data_combination` | [vla_w49a_data_combination.py](vla_w49a_data_combination.py) | 1.0 | Tranche 3 | Implemented |
| `vla_g55_flagging` | [vla_g55_flagging.py](vla_g55_flagging.py) | 1.0 | Tranche 3 | Implemented |
| `vla_g192_bandpass_slope` | [vla_g192_bandpass_slope.py](vla_g192_bandpass_slope.py) | 1.0 | Tranche 3 | Implemented |
| `vla_3c129_pband_continuum` | [vla_3c129_pband_continuum.py](vla_3c129_pband_continuum.py) | 1.0 | Tranche 5 | Implemented |
| `vla_mg0414_pband_line` | [vla_mg0414_pband_line.py](vla_mg0414_pband_line.py) | 1.0 | Tranche 5 | Implemented |
| `sim_vla_ppdisk` | [sim_vla_ppdisk.py](sim_vla_ppdisk.py) | 1.0 | Tranche 2 | Implemented |
| `sim_alma_simalma` | [sim_alma_simalma.py](sim_alma_simalma.py) | 1.0 | Tranche 2 | Implemented |
| `sim_aca` | [sim_aca.py](sim_aca.py) | 1.0 | Tranche 2 | Implemented |
| `sim_corruptions_tool` | `sim_corruptions_tool.py` | 1.0 | Reference | Reference only |
| `alma_first_look_line_imaging` | [alma_first_look_line_imaging.py](alma_first_look_line_imaging.py) | 1.1 | Tranche 6 | Implemented |
| `alma_antennae_band7_imaging` | [alma_antennae_band7_imaging.py](alma_antennae_band7_imaging.py) | 1.1 | Tranche 7 | Implemented |
| `alma_iras16293_band9_imaging` | [alma_iras16293_band9_imaging.py](alma_iras16293_band9_imaging.py) | 1.1 | Tranche 7 | Implemented |
| `alma_3c286_band6_polarization` | [alma_3c286_band6_polarization.py](alma_3c286_band6_polarization.py) | 1.1 | Tranche 6 | Implemented |
| `alma_renormalization` | `alma_renormalization.py` | 1.1 | Reference | Reference only |
| `vla_irc10216_spectral_line` | [vla_irc10216_spectral_line.py](vla_irc10216_spectral_line.py) | 1.1 | Tranche 7 | Implemented |
| `vla_leda44055_hi21cm_line` | `vla_leda44055_hi21cm_line.py` | 1.1 | 1.1 | Pending |
| `vla_g55_imaging` | [vla_g55_imaging.py](vla_g55_imaging.py) | 1.1 | Tranche 6 | Implemented |
| `vla_sgra_source_subtraction` | [vla_sgra_source_subtraction.py](vla_sgra_source_subtraction.py) | 1.1 | Tranche 6 | Implemented |
