# Milestone 1.2 Tutorial Qualification Record

Truth class: current descriptive
Last reality check: 2026-12-23
Verification: just docs-check

[Comparison Report](comparison.md) · [Measurements JSON](guides.json) · [1.2 Parity Overview](../../1.2.md) · [Tutorial Parity Index](../../README.md)

## Candidate & Build Identity

| Field | Value |
| --- | --- |
| Release candidate commit | `356dd88cd5` (PR `#2866`, including all Milestone 1.2 PRs `#2848`–`#2866`) |
| Unaffected Batch 1–2 standard-gridder guides commit | `db6548dd21` (12 guides with zero code changes between `db6548dd21` and `356dd88cd5`; recorded per guide in [guides.json](guides.json)) |
| Registry SHA-256 (`tools/tutorial-parity/registry.json`) | `442583ac9bd3…` (full digest recorded in [guides.json](guides.json)) |
| Primary sweep host | macOS 27.2.1 arm64 (`Apple M4`, 10 cores `4P+6E`, 32 GB unified memory) |
| Secondary constrained-RAM validation host | macOS arm64 (`Apple M2 Mac mini`, 24 GB unified memory — `3C75` `m2_11` and `3C129` `m2_12b`) |
| Native Python & FFTW SIMD build | Python `3.13.5`, release `casars-python` wheel linked against NEON SIMD FFTW (`nm _core.cpython-313-darwin.so \| grep -c n1fv_ == 80`) |
| Reference oracle | CASA `6.7.6-14` (`/Applications/CASA.app/Contents/MacOS/python3`) |
| Execution mode | 100% serial (one guide at a time), APFS-cloned inputs, standard headless release mode (`CASA_RS_TUTORIAL_PLOTS` unset, matching `tools/tutorial-parity/run_tutorial_parity.py`) |
| Offline VLA antenna positions | `CASA_RS_VLA_ANTPOS_DIR` pointing to local NRAO `vla-blines` baseline archive (`#2855`, [install guide](../../../install.md#offline-vla-antenna-position-baseline-archive)) |

## Milestone 1.2 Changes Verified in This Sweep

- **Guide #27 unblocked (`#2841`, `#2861`):** Full 9-EB `alma_m100_band3_singledish` execution (`importasdm` timestamp precision fix matching CASA's `(time_ns / 86_400e9) * 86_400.0`, `sdcal`/`sdbaseline`/`tsdimaging` optimizations), reducing cube NRMS from `2.15e-3` to `1.03e-5..2.00e-5` (`0` mask diffs, `10/10` MSs, `19/19` caltables, `7/7` PNGs; [alma-m100-singledish.md](../../alma-m100-singledish.md)).
- **Zero-atomic Metal `bin_tile` kernels (`#2837`, `#2863`) & deterministic `svd_hi` (`#2862`):** Active across `vla_3c75_polarization` (`6` `bin_tile=true` dispatches on `#39`, `#54`, `#60`; `844.57 s` on M4 and `1,562.73 s` on 24 GB M2, `sw=0`, `0.0` `summary.json` diff).
- **Improved W-stacking (`wgridder`) widefield engine (`#2838`, `#2864`, `#2866`):** Active on `vla_3c129_pband_continuum` (`#44 217.32 s`, `#48 204.80 s`, `749.65 s` total on M4 = `40.43×` vs CASA; `1,764.36 s` on 24 GB M2 with fused single-traversal `StreamingChunks + savemodel`, `sw=0`, `spills=0`). `WSTACK_MIN_FRESNEL_TURNS = 4.0` (`#2866`) preserves `WPlanes` parity on moderate widefield grids (`vla_g55_imaging` improved to `100/121` passing images!).
- **Exact Parseval mosaic CF support bound (`#2865`):** Caught during this release sweep on preserved Phase-1.1 CASA oracles (`alma_iras16293_band9_imaging` and `alma_antennae_band7_imaging`), replacing M14's lossy `1e-3` mosaic CF trim with an exact `1e-6` Parseval/L1 spillover bound while keeping zero-loss Lanczos-3 border trimming.
- **MT-MFS residual refresh (`#2858`) & offline VLA antpos (`#2855`) & consolidated replay harness (`#2860`):** Improved `vla_g55_imaging` (`93/121 → 100/121`) and `vla_irc10216_spectral_line` (`15/45 → 25/45`), enabled fully offline VLA runs, and unified replay tooling.

## Qualification Summary

- **27/27 executable CASA Guides passed** (`rc=0`, `0` task gaps, `0` PlotMS errors, `0` swaps, `282/282` non-blank native PNGs): **9 `Pass`, 9 `CASA bug`, 9 `Accepted diff`, 0 `Deferred`, 0 `Fail`**.
- **All 27 paired guides aggregate runtime:** CASA 6.7.6-14 **`79,519.55 s`** (`22.09 h`) vs `casa-rs` 1.2 **`3,584.41 s`** (`59m 44s`) — **`22.18×` aggregate speedup**, **`16.19×` median per-guide speedup**.
- **26 guides paired with 1.1 RC1:** `casa-rs` 1.1 RC1 `38,286.38 s` (`10.64 h`) → `casa-rs` 1.2 **`3,392.53 s`** (`56m 33s`) — **`11.29×` aggregate speedup vs 1.1 RC1** (**`6.94×` median**), **`23.11×` aggregate vs CASA** (**`16.35×` median**).
- **7 Phase-1.1 guides (same-host Apple M4 CASA oracles):** CASA M4 `4,826.71 s` vs `casa-rs` 1.2 M4 **`550.38 s`** — **`8.77×` aggregate speedup** (**`6.52×` median**), **`288/399` images passing** (`+9` net vs 1.1 RC1).
- **Peak memory:** `14.70 GB` RSS / `19.50 GB` memory footprint (`vla_3c129_pband_continuum`), `0` swaps across all 27 runs.

## Reproduction Commands

### 1. Verify environment & SIMD FFTW linkage

```sh
ulimit -Sn 8192
NATIVE_PYTHON="/path/to/casars-venv/bin/python"
CASA_PYTHON="/Applications/CASA.app/Contents/MacOS/python3"
export CASA_RS_MEASURESPATH="$HOME/.casa/data"
export CASA_RS_VLA_ANTPOS_DIR="/path/to/vla-blines"
export MPLBACKEND=Agg
export QT_QPA_PLATFORM=offscreen
unset CASA_RS_TUTORIAL_PLOTS

# Verify NEON SIMD FFTW symbols (expected: 80 on Apple Silicon)
SO="$("$NATIVE_PYTHON" -c "import casars, os; print(os.path.join(os.path.dirname(casars.__file__), '_core.cpython-313-darwin.so'))")"
nm "$SO" | grep -c 'n1fv_'

# Validate registry and all 27 Jupytext tutorial scripts
"$NATIVE_PYTHON" tools/tutorial-parity/run_tutorial_parity.py --check
```

### 2. Run a paired comparison against preserved read-only CASA 6.7.6-14 oracles

```sh
mkdir -p target
work="$(mktemp -d "$PWD/target/r12-parity.XXXXXXXX")"
"$NATIVE_PYTHON" tools/tutorial-parity/run_tutorial_parity.py \
  --run alma_first_look_line_imaging alma_antennae_band7_imaging \
        alma_iras16293_band9_imaging alma_3c286_band6_polarization \
        vla_g55_imaging vla_irc10216_spectral_line vla_sgra_source_subtraction \
  --native-python "$NATIVE_PYTHON" \
  --casa-python "$CASA_PYTHON" \
  --measures-path "$CASA_RS_MEASURESPATH" \
  --data-root "$CASA_RS_TUTORIAL_DATA_ROOT" \
  --casa-reference-root "/path/to/verified-casa-oracles/runs" \
  --work-root "$work" \
  --timeout 36000
```

### 3. Run all 27 implemented tutorials serially

```sh
"$NATIVE_PYTHON" tools/tutorial-parity/run_tutorial_parity.py \
  --all-implemented \
  --native-python "$NATIVE_PYTHON" \
  --casa-python "$CASA_PYTHON" \
  --measures-path "$CASA_RS_MEASURESPATH" \
  --data-root "$CASA_RS_TUTORIAL_DATA_ROOT" \
  --work-root "$work" \
  --timeout 36000
```

## Recorded Follow-Ups

- Interactive-only mode (`CASA_RS_TUTORIAL_PLOTS=1`) on `tutorials/vla_3c391_continuum_mosaic.py` (line 742) invokes `plotms(vis='3c391_ctm_mosaic_10s_spw0.K0', xaxis='antenna1', yaxis='delay', coloraxis='baseline', ...)`, which native `plotms` currently refuses with `unknown calibration plot axis "baseline"`. Standard release execution (`CASA_RS_TUTORIAL_PLOTS` unset, matching `run_tutorial_parity.py`) is unaffected; tracked for Milestone 1.3 follow-up.
