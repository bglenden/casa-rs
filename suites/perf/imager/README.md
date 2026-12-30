# Imaging performance tools

From the checkout root, preflight a workload without CASA or its dataset:

```sh
suites/perf/imager/run_workload.py --dry-run wave1-standard-mfs-dirty-smoke
```

For a real run, set `CASA_RS_CASA_PYTHON` and the workload's
`dataset.root_env` to the installed CASA Python and staged data root.
For authoritative CASA timings, the interpreter must load the official
prebuilt pinned release, with provenance recorded per the
[reference binary policy](../../../TESTING.md#casa-reference-binaries-for-performance-measurements).
Locally compiled CASA builds are for diagnostics, not baseline timings.
Use `--artifact-root` or `CASA_RS_IMPERF_ARTIFACT_ROOT` to put bulk products
and scratch on a filesystem with room for the workload. Small receipts can
go to `--output-dir`. Keep accepted evidence outside disposable scratch.

Stage synthetic inputs with `stage_wave1_datasets.py` or
`stage_wave3_aw_dataset.py`. Supply `--data-root` or
`CASA_RS_IMPERF_DATA_ROOT`. Use direct MeasurementSet access for large
comparisons. Use copy staging for small workloads that write model columns
and need to preserve the input.

Mosaic benchmarks use each field's phase direction by default, matching
CASA's `usepointing=False`. Set `imaging.usepointing: true` for rows that
exercise POINTING-table lookup. The Wave 1 ALMA mosaic stores every POINTING
row at the same TIME. Using FIELD directions gives its seven fields separate
primary-beam centres. When reusing a CASA reference, match the pointing
selection recorded in its run alongside the other imaging parameters.

## Comparing builds

Use separate worktrees and release targets with the same FFTW build. Prebuild
both binaries and set `IMAGER_BENCH_PREBUILT=1` so Cargo checks stay out of the
timing blocks. Run the same workload on each revision:

```sh
suites/perf/imager/run_alternating_comparison.py \
  issue607-standard-mfs-dirty-representative \
  issue607-standard-mfs-dirty-representative \
  --gate blocking \
  --baseline-repo ../casa-rs-baseline --candidate-repo . \
  --output-root "$evidence_dir"
```

Run an A/A comparison to measure timing noise. Use the same input, worker
policy, backend, grid precision and CASA reference for the A/B.
`CASA_RS_BENCH_REUSE_CASA_PREFIX` reuses outputs from a prior run with that same
workload. The product comparator still needs CASA Python. Use the paired wall
time, peak RSS and product verdicts together. A missing verdict is inconclusive.

## Frozen VLASS recipes

Stage the verified archive with `stage_vlass_fragment.py --archive PATH --root
PATH`. Set `CASA_RS_VLASS_EVIDENCE_ROOT` to that root and
`CASA_RS_VLASS_DATA_ROOT` to the staged directory containing the MeasurementSet.
Put the output, artifact and CF-cache roots under the evidence root, on the
same device as the dataset. The run requires at least 1 TiB free and refuses
disposable paths. Mask and reused-output paths in the recipes resolve under
the evidence root.

Build the cold cache before timing the warm workload. Warm runs require the
matching completed cache receipt. Keep recipe overrides in a separate
workload so archived comparisons remain reproducible. The reported CASA
wall time covers the whole `tclean()` call. For a completed run whose
publication failed, use `run_workload.py --recover-receipt PATH` to recover
its bundle without rerunning the comparator.

## Interpreting results

An imager summary reports the resolved worker and memory policy, phase times,
host high-water marks and products. Use the full product verdicts to assess
scientific equivalence. Host submission time, Metal command duration and
source-stream wait measure different parts of the run. Preserve the exact
build, inputs and cache state with a retained comparison.

Use `bench_simobserve.py` with the Wave 1 plan for synthetic-MS comparison.
For writer throughput, disable prediction and use a filesystem representative
of the target hardware. Use the executable's `--help` and the workload
manifests for argument and workload inventories.

## Guarded Mac runs against frozen images

Use [run_frozen_imager.py](run_frozen_imager.py) for a single native CLI
measurement with a verified local CASA reference. Stage the input,
reference products and any mask separately. Record their tree hashes
with the [tree identity helper](perf_harness/tree_identity.py). Use a
fresh output directory for each attempt.

```sh
python3 suites/perf/imager/run_frozen_imager.py --plan target/plan.json --out target/attempt
```

The [plan example](test_run_frozen_imager.py) shows the required keys.
Use absolute paths in `argv`, `reference_prefix`, `casa_python` and
`turnaround`. Include `--stage-timing --log-stderr-priority INFO` and
omit `--imagename`. Pin the actual revision and binary digest. Use the
workload's full `comparison` object and the measured execution plan
(backend, precision and worker count). The owner of the run verifies
that the host is quiet and exclusively reserved. The runner checks for
a competing CLI and holds a per-user lock during the run and comparison.

Start with a bounded `turnaround` plan, then pass its `terminal.json`
as the `turnaround` of a `final` plan. Keep the same host, input, mode,
executable, worker and precision settings. Reduce the selection or
iteration limits for the probe. Supply a conservative time in seconds
for preparation, setup, first major cycle, each subsequent major cycle
including intervening minor work, product writing and comparison. Allow
for the full cost of a stage still in flight. The controller counts only
completed phases and revises subsequent cycle costs from measured times.
`progress.jsonl` reports predicted total seconds since launch.
The wall limit and sampled resource limits apply through comparison.
`execution.json` records native wall time separately. Preserve the launch
and terminal receipts and follow the [long-run rules](../../../TESTING.md#long-performance-runs)
after an abort or failed comparison.

Issue 827 records the [matched cube and Wave3 controls](evidence/issue827-cube-controls.md),
[nine-field cache measurements](evidence/issue827-nine-fields.md) and
[full-band VLASS comparison](evidence/issue827-vlass.md). Each record
links the exact arguments, input identities and product checks.
