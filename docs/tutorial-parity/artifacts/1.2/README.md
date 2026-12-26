# Milestone 1.2 Tutorial Qualification Record

Truth class: current descriptive
Last reality check: 2026-12-26
Verification: just docs-check

[Comparison Report](comparison.md) · [Measurements JSON](guides.json) · [1.2 Parity Overview](../../1.2.md) · [Tutorial Parity Index](../../README.md)

## Candidate & Build Identity

| Field | Value |
| --- | --- |
| Same-host M2 sweep commit & wheel | `6becb7cca6` (`casa_rs_python-1.2.0rc1-cp312-cp312-macosx_11_0_arm64.whl`, SHA-256 `790c70a9…`, Python `3.12.12`, `n1fv_ = 80`). The sweep reused idle M2 runs for 3C75 (`db6548dd21`) and 3C129 (`356dd88cd5`). |
| Same-host M4 sweep commit | `356dd88cd5` (PR `#2866`, including all Milestone 1.2 PRs `#2848`–`#2866`; 12 unaffected Batch 1–2 standard-gridder guides timed on `db6548dd21`, Python `3.13.5`, `n1fv_ = 80`) |
| Registry SHA-256 (`tools/tutorial-parity/registry.json`) | `442583ac9bd3…` (full digest recorded in [guides.json](guides.json)) |
| Primary same-host comparison host (26 paired guides) | macOS arm64 (`Apple M2 Mac mini`, 24 GB unified memory — matches archived CASA 6.7.6-14 & `casa-rs` 1.1 host) |
| Apple M4 host (8 M4 CASA oracles + 27-guide M4 sweep) | macOS 27.2.1 arm64 (`Apple M4`, 10 cores `4P+6E`, 32 GB unified memory) |
| Reference oracle | CASA `6.7.6-14` (`/Applications/CASA.app/Contents/MacOS/python3`) |
| Execution mode | 100% serial (one guide at a time, zero contention), APFS-cloned inputs, standard headless release mode (`CASA_RS_TUTORIAL_PLOTS` unset, matching `tools/tutorial-parity/run_tutorial_parity.py`) |
| Offline VLA antenna positions | `CASA_RS_VLA_ANTPOS_DIR` pointing to local NRAO `vla-blines` baseline archive (`#2855`, [install guide](../../../install.md#offline-vla-antenna-position-baseline-archive)) |

## Milestone 1.2 Changes Verified in This Sweep

- **Guide #8 unblocked (`#2841`, `#2861`):** Full 9-EB `alma_m100_band3_singledish` execution (`importasdm` timestamp precision fix matching CASA's `(time_ns / 86_400e9) * 86_400.0`, `sdcal`/`sdbaseline`/`tsdimaging` optimizations), reducing cube NRMS from `2.15e-3` to `1.03e-5..2.00e-5` (`0` mask diffs, `10/10` MSs, `19/19` caltables, `7/7` PNGs; [alma-m100-singledish.md](../../alma-m100-singledish.md)).
- **Zero-atomic Metal `bin_tile` kernels (`#2837`, `#2863`) & deterministic `svd_hi` (`#2862`):** Active across `vla_3c75_polarization` (`6` `bin_tile=true` dispatches on `#39`, `#54`, `#60`; `844.57 s` on M4 and `1,562.73 s` on 24 GB M2, `sw=0`, `0.0` `summary.json` diff).
- **Improved W-stacking (`wgridder`) widefield engine (`#2838`, `#2864`, `#2866`):** Active on `vla_3c129_pband_continuum` (`1,764.36 s` on 24 GB M2 = `8.41×` vs 1.1 / `17.18×` vs CASA, fused single-traversal `StreamingChunks + savemodel`, `sw=0`, `spills=0`; `749.65 s` on M4 with `#44 217.32 s`, `#48 204.80 s`). `WSTACK_MIN_FRESNEL_TURNS = 4.0` (`#2866`) preserves `WPlanes` parity on moderate widefield grids (`vla_g55_imaging` improved to `100/121` passing images).
- **Exact Parseval mosaic CF support bound (`#2865`):** Caught during this release sweep on preserved Phase-1.1 CASA oracles (`alma_iras16293_band9_imaging` and `alma_antennae_band7_imaging`), replacing M14's lossy `1e-3` mosaic CF trim with an exact `1e-6` Parseval/L1 spillover bound while keeping zero-loss Lanczos-3 border trimming.
- **MT-MFS residual refresh (`#2858`) & offline VLA antpos (`#2855`) & consolidated replay harness (`#2860`):** Improved `vla_g55_imaging` (`93/121 → 100/121`) and `vla_irc10216_spectral_line` (`15/45 → 25/45`), enabled fully offline VLA runs, and unified replay tooling.

## Qualification Summary

- **All 27 CASA Guides completed on both M2 and M4** (`rc=0`, `0` task gaps, `0` PlotMS errors, `0` process swaps, `282/282` non-blank native PNGs): **9 `Pass`, 9 `CASA bug`, 9 `Accepted diff`, 0 `Deferred`, 0 `Fail`**.
- **Same-host Apple M2 Mac mini (26 paired guides):** CASA 6.7.6-14 **`78,390.62 s`** (`21.78 h`) → `casa-rs` 1.1 **`38,286.38 s`** (`10.64 h`) → `casa-rs` 1.2 **`6,916.06 s`** (`1h 55m 16s`) — **`5.54×` aggregate** (**`3.33×` median**) faster than 1.1, and **`11.33×` aggregate** (**`9.05×` median**) faster than CASA 6.7.6-14. All 27 guides on M2 (including `alma_m100_band3_singledish` at `452.96 s`): **`7,369.02 s`** (`2h 02m 49s`, peak RSS `18.33 GB`, `0` process swaps).
- **Same-host Apple M4 (8 guides with M4 CASA oracles — 7 Phase-1.1 + `alma_m100_band3_singledish`):** M4 CASA **`5,955.64 s`** (`1.65 h`) → M4 `casa-rs` 1.2 **`742.26 s`** (`12m 22s`) — **`8.02×` aggregate** (**`6.49×` median**) vs CASA (7 Phase-1.1 subset: `4,826.71 s → 550.38 s`, **`8.77×`** agg / **`6.52×`** med, **`288/399` images passing**, `+9` net vs 1.1). All 27 guides on M4: **`3,584.41 s`** (`59m 44s`, peak RSS `14.70 GB` / footprint `19.50 GB`, `0` swaps; full M4 CASA baseline tracked in [#2871](https://github.com/bglenden/casa-rs/issues/2871)).

## Reading the measurements

In [guides.json](guides.json), `native_seconds` and `native_build` describe the
M4 run. Use the following pairs for same-host ratios.

| Host | CASA seconds | `casa-rs` 1.2 seconds | Ratio | Rows |
| --- | --- | --- | --- | ---: |
| M2 | `casa_seconds` | `m2_native_seconds` | `m2_speedup_vs_casa` | 26 with a non-null M2 ratio |
| M4 | `m4_casa_oracle_seconds` | `native_seconds` | `speedup_vs_m4_casa_oracle` | 8 with an M4 oracle |

`speedup_vs_casa` follows the M2 ratio except for the single-dish guide
(row 8), where both `casa_seconds` and the ratio come from the M4. Sum
the recorded times before rounding. The eight M4 CASA times total
5,955.642 seconds. Adding the displayed two-decimal rows gives 5,955.65.

The `verification_mode` field distinguishes seven live CASA oracle checks,
one compact oracle check and 19 comparisons against previously verified
summaries and archived CASA results. Check `script_sha256` before reusing
a reference. The 1.2 data-weights script predates the PlotMS overlay change
in [a7c70f6da](https://github.com/bglenden/casa-rs/commit/a7c70f6daf6e2dc71077ce473801cebc201e2cbb).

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
SO="$("$NATIVE_PYTHON" -c 'import casars._core as core; print(core.__file__)')"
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
