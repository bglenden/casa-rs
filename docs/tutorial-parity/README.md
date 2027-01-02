# CASA Tutorial Parity

Truth class: current descriptive
Last reality check: 2026-12-23
Verification: just docs-check

All executable CASA Guide tutorials live as Jupytext Python scripts in
`tutorials/` (indexed in `tutorials/README.md`) and are validated and compared
against CASA 6.7.6.14 through the single shared harness
`tools/tutorial-parity/run_tutorial_parity.py` (backed by
`tools/tutorial-parity/registry.json` and
`tools/tutorial-parity/compare_products.py`).

See `TESTING.md` (section *CASA Guide tutorial parity*) for the full
release-check workflow and thresholds, [Release process](../release-process.md#rc-acceptance-checks)
for RC qualification and golden CASA oracle retention,
[1.2 guide qualification](1.2.md) ([full 27-guide comparison](artifacts/1.2/comparison.md))
for the Milestone 1.2 performance and parity release record, and
[1.1 RC1 guide notes](1.1-rc1.md) for the Phase 1.0/1.1 baseline overview.

## Performance history

Use the [release procedure](../release-process.md#rc-acceptance-checks) to
locate and preserve comparable per-guide timing records. The release README
summarizes a particular release; it is not the historical data store.
Use the versioned JSON files for longitudinal analysis and retain the evidence
paths, even after a newer benchmark is published.

| Capture or release | Implementation / host scope | Measurement record |
| --- | --- | --- |
| 1.0 RC3 / 1.1 RC1 qualification (December 2026) | Historical CASA 6.7.6-14 and native comparisons | [1.0 RC3 original measurements](https://github.com/bglenden/casa-rs/blob/c812e28920db7d2fddb425a9cbdf3826bd5929d3/docs/tutorial-parity/artifacts/rc3/guides.json), [1.1 RC1 original measurements](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/guides.json) |
| December 2026 (reconciled 2027-01-01) | CASA 6.7.6-14; 26 selected M2 elapsed timings, two superseded observations with unverified individual host | [deduplicated historical observations](artifacts/reference-casa/6.7.6-14/dec-2026-reconciled.json) |
| 1.2 qualification | CASA 6.7.6-14 and casa-rs 1.1/1.2; documented M2/M4 matched subsets | [1.2 measurements](artifacts/1.2/guides.json), [method and coverage](artifacts/1.2/README.md) |
| 1.3.0-rc1 | Published release candidate and performance summary | [immutable release README](https://github.com/bglenden/casa-rs/blob/v1.3.0-rc1/README.md) |
| 2027-01-01 (original capture) | Official CASA 6.7.7-19, M4 MacBook Air; 27 raw observations, two superseded | [original measured timings](artifacts/reference-casa/6.7.7-19/m4-2027-01-01.json) |
| 2027-01-01–02 (reconciled) | Official CASA 6.7.7-19, M4 MacBook Air; 27 selected standalone timings | [M4 final timing record](artifacts/reference-casa/6.7.7-19/m4-2027-01-02-reconciled.json) |
| 2027-01-01–02 (reconciled) | Official CASA 6.7.7-19, M2 Mac mini; 27 selected standalone timings | [M2 final timing record](artifacts/reference-casa/6.7.7-19/m2-2027-01-02-reconciled.json) |

The December 2026 reconciliation preserves 28 distinct CASA log hashes across
1.0 RC3 and 1.1 RC1, of which 26 are the 1.2-recorded M2 reference timings
(total 78,390.62 s). Nine raw M2 archives are already preserved on the NAS;
uncertain historical capture times or host identities remain explicitly unknown.
Do not count carried-forward timings as new captures. The verified archive
index is also stored under
`casa-rs/tutorial-data/oracles/casa-6.7.6-14/timing-baselines/dec-2026-reconciled/`.

The January 2027 reference collection is complete on both hosts, but is not
yet a scientifically qualified replacement for the pinned CASA reference.
The M4 total is 36,623.15 s (10.17 h);
the M2 total is 53,257.90 s (14.79 h).
Use the reconciled records for selected per-guide timings. Each replaces only
the two provisional VLA 3C129 and MG0414 observations, whose initial
antenna-position lookups had omitted calibration despite exit status zero.
The replacements verify the nonzero antenna-position table, gain/apply use,
and MG0414 tropospheric delay correction. Original captures remain preserved
and must not be counted twice. Frozen response replay excludes live network
latency. The full timing receipts, checksums, recovery records and provenance
are on the shared NAS under
`casa-rs/tutorial-data/oracles/casa-6.7.7-19/timing-baselines/`.
The compact versioned records are usable from any checkout, even without NAS
access. Both hosts used the distributed official 6.7.7-19 binary, not a
local build, and the pinned v1.3.0-rc1 tutorial recipe. The mini used both
direct APFS and an APFS sparsebundle with a space-free path; other frozen
runtime data differ across hosts. Treat aggregate values as descriptive,
not a controlled hardware speedup or CASA-version improvement. Do not infer
an improvement from changed inputs, storage, or an unavailable historical value.

## Runtime contract

- `CASA_RS_TUTORIAL_DATA_ROOT` (or `--data-root`) caches staged public archives
  by tutorial ID, kept separate from disposable `--work-root` run directories.
- `CASA_RS_CASA_PYTHON` (or `--casa-python`) selects the CASA 6.7.6.14
  reference interpreter with `casatools`, `casatasks`, and `casaplotms`.
- `CASA_RS_MEASURESPATH` (or `--measures-path`) selects the measures runtime
  data; set `CASA_RS_VLA_ANTPOS_DIR` for offline VLA `gencal(caltype="antpos")`
  lookups ([install guide](../install.md#offline-vla-antenna-position-baseline-archive)).
- Every paired run writes machine-readable `summary.json`, `summary.md`, and
  interactive `report.html`, plus per-guide `casa.log`, `native.log`,
  `compare.log`, `comparison.json`, and side-by-side PNG composites.
- Preserved golden CASA outputs (`<oracle-root>/<id>/casa/`) are reused
  read-only via `--casa-reference-root` with a fresh `--work-root`, never
  overwritten in place. Do **not** automatically re-run CASA when the pinned
  CASA version, tutorial script/inputs, and hardware platform have not changed;
  run only `casa-rs` against the preserved reference.

## Commands

Validate the registry and Jupytext tutorial scripts offline:

```sh
python3 tools/tutorial-parity/run_tutorial_parity.py --list
python3 tools/tutorial-parity/run_tutorial_parity.py --check --require-jupytext
```

Run a single paired comparison (add `--download` for external archives, or use
`--casa-reference-root /path/to/verified-casa-oracles` to reuse a preserved
CASA reference without overwriting it):

```sh
mkdir -p target
work="$(mktemp -d "$PWD/target/tutorial-parity.XXXXXXXX")"
python3 tools/tutorial-parity/run_tutorial_parity.py \
  --run sim_alma_ppdisk \
  --native-python "$NATIVE_PYTHON" --casa-python "$CASA_RS_CASA_PYTHON" \
  --measures-path "$CASA_RS_MEASURESPATH" \
  --data-root "${CASA_RS_TUTORIAL_DATA_ROOT:-$PWD/target/tutorial-data}" \
  --work-root "$work" --timeout 36000
```

Rebuild the reports offline from retained run outputs:

```sh
python3 tools/tutorial-parity/run_tutorial_parity.py \
  --report-only --work-root "$work" --embed-images
```

The harness unit tests run with `scripts/test-perf-tools.sh`.

## Per-guide parity reports and controls

- [ALMA protoplanetary disk simulation](ppdisk-alma.md): paired `simobserve` /
  `simanalyze` products, UTC alignment, full-precision fidelity, and artist checks.
- [TW Hya product validity](twhya-product-validity.md): First Look product and
  flag-gridding controls.
- [M100 data weights](m100-data-weights.md): reweighting and visibility weight
  plots on the public full-resolution 12 m and 7 m archives.
- [ALMA M100 Band 3 single dish](alma-m100-singledish.md): full 9-EB
  uncalibrated Total Power ASDM import, `sdcal`, `sdbaseline`, `tsdimaging`,
  and cube/moment parity.
- [G192 bandpass sequence](vla-bandpass-slope.md): both calibration passes,
  the fitted spectrum, and [all 17 guide figures](artifacts/g192-guide-review.pdf).
- [ALMA 3C286 polarization](alma-3c286.md): self-calibration, Q/U residual
  investigation, and derived polarization.
- [VLA self-calibration](vla-self-calibration.md): visibility split, gain
  solutions, SNR checks, and MT-MFS images.
- [VLA 3C391 continuum mosaic](vla-3c391.md): canonical guide replay and the
  distinct control replaying the exact published CASA 6.5.4 script.
- [ALMA IRAS 16293 Band 9](alma-iras16293.md) and [Band 9 frozen moments](iras16293-band9.md):
  visibility preparation, self-calibration, and H13CN cube/moment controls.
- [VLA IRC+10216 spectral line](irc10216-calibration-transform.md): paired prior
  calibration, transform, and isolated downstream checks.
- [ALMA Band 6 Sunspot](sunspot-band6.md) and
  [image-domain comparison](sunspot-band6-images.md): paired dirty mosaics,
  solar-coordinate shifts, feathering, and Kelvin export with all seven guide figures.
- [VLA W49A data combination](w49a.md) and [W49A PlotMS controls](w49a-plotms.md):
  multi-configuration combination, compact-array weighting, and plot checks.
- [VLA Sgr A source subtraction](vla-source-subtraction.md): visibility
  prediction separated from image comparisons across A, B, and C configurations.
- [VLA 3C75 polarization](vla-3c75-polarization.md): polarization calibration,
  residual-flagging controls, and per-channel Briggs cube normalization.
- [VLA 3C129 P-band continuum](vla-3c129-pband.md): full-MS TFCrop selection,
  calibration, MT-MFS controls, and 22 paired plots (+1 optional antenna map).

## VLA adaptive-scale examples

The G55 standard-gridder and W-projection `deconvolver='asp'` commands are
experimental CASA references. Native `tclean` rejects them before imaging with
`deconvolver="asp" is not implemented by casa-rs yet (#223)`. The refusal applies
to the tutorial's `fusedthreshold` and `largestscale` combinations, including
the requests that save model visibilities.
[VLA guide, revision 36701](https://casaguides.nrao.edu/index.php?oldid=36701) ·
[CASA 6.7.6 release notes](https://casadocs.readthedocs.io/en/v6.7.6/notebooks/introduction.html#tclean)

## Source pages

- CASA Guides: <https://casaguides.nrao.edu/index.php/Main_Page>
- ALMA tutorials: <https://casaguides.nrao.edu/index.php/ALMA_Tutorials>
- VLA tutorials:
  <https://casaguides.nrao.edu/index.php?title=Karl_G._Jansky_VLA_Tutorials>
- Simulation tutorials:
  <https://casaguides.nrao.edu/index.php/Simulating_Observations_in_CASA>
