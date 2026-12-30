# ADR-0016: Imaging foundation

Status: accepted
Date: 2026-10-07
Truth class: normative
Supersedes: the unified imaging resource authority ADR of 2026-08-18 (deleted
2026-11-02; git history keeps it); the "Migration" section and the
attestation wording of ADR-0009; the joint continuum-plus-line decision of
ADR-0011
Superseded by:

Amended: 2026-10-25, on owner direction: every imaging crate may depend on the
definitional crates (decision 10). 2026-10-28, on owner approval: the model
may also depend on `casa-observation` (decision 10; imaging port decision 1,
#932).

Amended: 2026-10-28, on owner direction of 2026-10-27 (#938): single-dish
image-plane gridding is its own operator family (decision 13).

Amended: 2026-11-02, on owner approval: the foundation plan this ADR cited
was deleted; its references now point to `docs/architecture.md`, `TESTING.md` or
git history, and the ticket and review-gate process (decision 12) is reduced
to what still holds.

Amended: 2026-11-25, on clean-sheet module reorganization: update Decision 10
crate names (`casa-core`, `casa-imaging` for `casa-imaging-application`), remove
`casa-imaging-reconstruction` reference, and document unconditional cross-platform
`casa-imaging-runtime -> casa-imaging-metal`.

## Context

Programme #486 delivered cube, MFS, Clark, multi-worker and Metal imaging as
several parallel routes: four CPU gridding drivers, two Metal drivers, closed
enums selecting gridders, a 20k-line replay cache standing in for re-reading
the MeasurementSet, and a runtime whose receipts, execution DAG, resource
topology and identity hashing were almost entirely write-only. W-projection,
AW-projection and mosaic could not reach the fast cube path or Metal. The
programme's own process machinery (a migration matrix, a 3,578-line checker
hashing Rust function bodies, per-ticket contract revisions) would resist any
consolidation. The owner reviewed this state on 2026-10-07 and approved the
imaging foundation plan, which git keeps at
`0b470017:docs/imaging-architecture/imaging-foundation-plan-20261007.md`.

## Decision

CASA-RS imaging is one measurement operator, one major-cycle pass, one
deconvolution driver and one execution model. This ADR records the binding
decisions. The plan's review rules (its section 10) are the imaging code
rules in `docs/architecture.md`, and its test tiers (section 7) are `TESTING.md`
"Imaging tiers and evidence"; the rest of the plan is the design as landed,
kept in git at the location above as a record, not a binding document.

1. **One operator.** `casa-imaging-operator` owns `Placement`/`SampleBlock`
   records, a `ConvolutionFunctionSet` trait with exactly four implementations
   (standard spheroidal, W-planes, AW catalog, mosaic PB), a `GridBackend`
   trait with exactly two implementations (CPU, Metal), `GridAccumulator`,
   `MeasurementOperator` and `WeightingGeneration`. Standard, W, AW, mosaic,
   MT-MFS, cube and MFS imaging are parameterisations of these types. Paired
   forward/adjoint choices (kernel set, conjugation, Mueller routing, phase
   gradient, phase-centre phasor, channel and polarisation maps, Taylor
   factors) live in the operator's kernel contract: the `Placement`,
   `SampleBlock` and `GridBackend` rustdoc (the plan's section 5.3 records
   the design as landed).
2. **One pass.** Every major cycle executes through `MajorCyclePass` over the
   same `MeasurementOperator` and grids residual samples. As a measured
   execution strategy, bounded cross-cycle `BlockCache` (compact observation
   blocks) and `WeightCache` (kept imaging weights) may retain visibility and
   weight state in RAM across major cycles within the `HostResources` /
   `OwnerBytes` admission budget, falling back cleanly to streaming when
   unadmitted.
3. **One driver.** `casa-imaging-deconvolution` owns the minor-cycle driver,
   the controller (thresholds, `cycleniter`, convergence and divergence rules)
   and a `Solver` trait with Hogbom, Clark, multiscale and Taylor
   implementations.
4. **Runtime core.** Resource handling is `HostResources`, a `ResourcePolicy`,
   one `admit()` per phase returning an RAII reservation, a sequential phase
   list with a cancel token, the Metal execution state and the bounded worker
   team. There are no execution receipts, execution DAG, lease epochs,
   logical/physical slot ledgers, cost-model profiles, adaptation transitions
   or plan identities. The only runtime record is an O(1)-per-phase run
   summary. The earlier unified resource authority is superseded in full.
5. **No identity hashing.** Compiled problems, plans, products and selections
   are compared directly or by ownership. No identity is persisted; an AW
   convolution-function cache is reused by its cell layout (decision 7).
   ADR-0014 (identity is ownership) remains in force and covers plans and
   run summaries. Nothing of casa-rs's is persisted in a MeasurementSet: no
   keywords, generations, identities or marker files. Imaging opens a
   MeasurementSet as CASA writes it (owner direction 2026-10-09, which
   amends ADR-0008).
6. **Grid precision.** Metal accumulates in f32; CPU defaults to f64 and
   offers f32 as a user-selectable request field. Acceptance is the 1e-3
   normalised tolerance of the owner's 2026-09-24 direction, not bitwise
   agreement.
7. **AW cache.** CASA CF images are read directly (headers at open, cells on
   demand into a bounded in-memory LRU). Native EVLA generation writes
   CASA-format CF images. There is no private content-addressed store,
   manifest, payload hash or eviction ledger.
8. **Request layer.** One `ImagingRequest` struct defaulted and validated from
   the provider-contracts catalog; one `CompiledProblem`; one availability
   gate. Capabilities that are rejected are not in the catalog.
9. **Diagnostics.** Library crates read no environment variables and emit no
   `eprintln!`; diagnostic switches are request fields; emission is `tracing`.
10. **Crates.** Eight compiler-enforced imaging crates live under
    `libs/imaging/`: `casa-imaging-model`, `casa-imaging-operator`,
    `casa-imaging-deconvolution`, `casa-imaging-products`,
    `casa-imaging-runtime`, `casa-imaging-singledish`, `casa-imaging-metal`,
    and `casa-imaging` (renamed from `casa-imaging-application`).
    `casa-imaging-runtime` depends unconditionally across platforms on
    `casa-imaging-metal`, and only `objc2-metal` inside `casa-imaging-metal`
    is gated under `cfg(target_os = "macos")`. Dependency direction is
    enforced by `scripts/check-workspace-arch.py` over `cargo metadata`.
    Every crate the policy covers, the model included, may depend on the
    **definitional crates**: crates that define values, units, quanta,
    measures and coordinate systems and the pure functions on them, do no
    file, network, process or environment I/O, start no threads, use no
    device, and depend on no workspace crate but one another. The
    definitional crates are `casa-core` and `casa-coordinates`. The model
    depends only on `casa-observation`, the observation boundary, whose
    catalogue, batches and pointing samples its batch geometry reads
    (amended 2026-10-28 on owner approval; imaging port decision 1 of
    2026-10-27, #932). The policy names the definitional crates
    and lists each crate's other workspace dependencies exactly. Adding a
    crate to the definitional set widens what every layer may use, so it is
    the owner's decision, recorded on its pull request; the checks above
    then apply to it. (Amended 2026-10-25 on owner direction: with no
    workspace dependencies at all, the model could not share the
    workspace's correlation, measure and coordinate vocabulary and kept
    private copies of it, such as `CorrelationType`, `DirectionFrame`,
    `FrequencyFrame` and `Epoch`.)
11. **Joint continuum-plus-line reconstruction** is removed from the code.
    [Sequential continuum subtraction](0009-mathematical-imaging-architecture.md#spectral-semantics)
    remains a visibility transform. A joint solver requires a separate ADR
    with its own scientific contract.
12. **Process.** The migration matrix, contract revisions, evidence
    registries and programme-specific closure rules are retired and are not
    restored. Every imaging change is held to the imaging code rules in
    `docs/architecture.md`; reviews follow `AGENTS.md` "Review".
13. **Single-dish gridding.** Single-dish (total-power) imaging, CASA's
    `SDGrid`, places each spectrum at its pointing's pixel and spreads it
    with a radial kernel: no FFT, no uv coordinates and no gridding
    correction. It is its own operator family, outside decision 1's
    measurement operator and its four kernel sets. `casa-imaging-singledish`
    joins decision 10's crates in the execution layer. It owns the
    single-dish kernels, the image-plane gridder and the degridder that the
    simulator's total-power prediction uses, its adjoint. It admits its grids
    through the runtime and grids on its worker team. (Amended 2026-10-28, on
    owner direction of 2026-10-27, #938.)
14. **GPU portability seam and capability-driven tuning.**
    `casa-imaging-operator` defines the backend-agnostic GPU portability seam
    (`DeviceCapabilities`, `DeviceTuning`, `DeviceAccounting`, `DeviceDriver`,
    `DeviceGridBackend`, `DirectRingLease`, `DirectFillSlice`,
    `StagedDeviceCells`) so `casa-imaging-runtime` carries zero dependency on
    `casa-imaging-metal` and stays portable across unified-memory (Apple
    Silicon Metal) and non-mappable discrete GPUs (staged host↔device DMA
    leases). The unconditional `casa-imaging-metal` dependency moves to the
    `casa-imaging` application composition layer, which wires `MetalDriver`
    into generic `casa-imaging-runtime`. Runtime/backend tuning thresholds
    (UV-tile dimensions, SLC residency thresholds, `svd22` minimum grid size
    and memory caps, direct-fill thresholds, and multi-domain GPU routing
    working-set budgets) are derived from explicit capability/cost formulas
    parameterized by `DeviceCapabilities`. (Amended 2026-12-22, #2840.)
15. **Widefield improved W-stacking (`wgridder`).**
    Single-domain continuum (`Constant` or `Taylor`) `gridder='wproject'`
    problems with Hermitian-closed polarization routing, padded grid side
    `>= 1024`, `wprojplanes != 1`, and Fresnel turn product
    `w_max · (1 − n_min) > 4.0` dispatch to improved W-stacking
    (`casa_imaging_operator::wstack`: exponential-of-semicircle 1D kernels,
    3D Hermitian folding `w < 0 -> (-u, -v, -w)`, shifted midpoint
    `n_mid = 0.5 · (n_min + 1)`, exact `w`-dependent PSF, and exact CASA
    `WProjectFT::owp` `|w|` admission), keeping `ConvolutionFunctionSet` at
    its exact four implementations and leaving moderate-`w` (`<= 4.0` Fresnel
    turns), small-grid, cube, multi-domain, AW, and mosaic runs on the existing
    convolution path. Against exact `f64` 3D DFT, `WStack` achieves `~2e-4`
    accuracy across the full image square (about `8×–245×` tighter than CASA
    `WProjectFT`'s `convSampling = 4` / `1e-3`-truncated kernels at large
    off-axis radii); keeping `w_max · (1 − n_min) <= 4.0` (`WPlanes`
    half-support `<= ~25` cells, e.g. VLA G55 at `3.13` turns) on `WPlanes`
    preserves CASA `WProjectFT` parity within `~3%` wall time while genuine
    widefield runs (e.g. 3C129 at `20.8` turns) receive multi-x `WStack`
    speedups and exact 3D DFT accuracy. GPU
    acceleration sits behind `DeviceWStacker` / `DeviceDriver::create_wstacker`
    / `DeviceAccounting::wstack_layer_bytes` in `casa-imaging-operator` so
    `casa-imaging-runtime` retains zero imports of `casa-imaging-metal`;
    `casa-imaging-metal` implements a fused 4-step Stockham 2D `f32` FFT for
    smooth `2^a·3^b·5^c` grids (with transparent CPU-FFTW fallback for other
    radices) and zero-atomic cell-owned `8×8 → 16×16` ES gridding/degridding.

    *Counting law (`OwnerBytes`).* Every W-stacking pass streams one `w`-layer
    at a time and frees its temporary `DeviceWStacker` buffers before minor
    cycles:
    - **1-layer working set (`grids`)**: on Metal,
      `wstack_layer_bytes(plan, modes) = batch_terms·grid_cells·8 + grid_cells·8 + (sky_accum + model_gpu) + out_images + 128 MiB stage cap + 24 MiB tile work + corr LUTs`
      (`~1.55 GB` residual / `~2.38 GB` initial `Data+PSF` at `4860²` padded
      `5832²`, `nterms = 2`, Stokes `I`); on CPU,
      `WStackPlan::cpu_layer_bytes(modes, precision)`.
    - **Single-copy sample store (`visibilities`)**:
      `WStackSampleStore::estimated_bytes(N, n_buckets, gpols) = N·(32 + 12·(gpols − 1)) + min(N, n_buckets·65536)·12 + headers`
      (replacing `WPlanes`, `KeptWeights`, and `BlockCache`, and transferred to
      its exact `resident_bytes()` reservation across major cycles, evicted
      automatically if a minor cycle needs headroom or on the final pass).
      When `store_bytes + predicted_bytes + layer_bytes + ingest_scratch`
      exceeds available memory (`ResourcePolicy` / `free_memory`, including
      after optional cache eviction in minor cycles or `Run::refresh`),
      `plan_wstack_residency` binary-searches the largest bounded
      `StreamingChunks` size `M` whose exact `wstack_pass_owners` total fits
      within budget, summing linear `NormalImages` across chunks. Uncached
      final passes and mandatory fresh predictions (after dropping any
      unusable retained store before admission) that write
      `savemodel='modelcolumn'` execute inside a single `source.begin`
      traversal (with `M >= min(max_samples, max(65_536, block_samples))`),
      charging the chunk's bounded buffered blocks (`ceil(M / block_samples)`
      `NativeBlock`s plus `Vec<NativeBlock>` headers), single-block output
      scratch, and write-back provenance `VecDeque` (`WStackWriteQueue`:
      power-of-two ring slots, per-block provenance, and all partition
      transitions including empty partitions) under `OwnerBytes::visibilities`.
      (Amended 2026-12-23, #2838; 2026-12-30, #2980.)

### Metal ring-slot `bin_tile` scratch counting law (#2837 Wave 2)

For `2×2`-anchor-binned `8×8` cell-owned `Spheroidal7` Metal kernels
(`bin_tile.metal` / `bin_tile.rs`), each ring slot lazily allocates bounded
scratch buffers on activation (`MAX_BIN_CHUNKS_PER_SLOT = 4096` × `24 B`
chunk descriptors, `MAX_UNIQUE_LEGS_PER_SLOT = 8192` × `24 B` deduplicated
forward legs, `MAX_SUB = 65,536` × `4 B` per-sample packed leg indices, and
`8192 × npol × 8 B` pre-gathered leg sums). The exact compile-time upper bound
across `RING = 4` slots (`4 × (557,056 + 65,536 × npol)` bytes; `3.20 MiB`
at `npol = 4`) is charged directly in `casa_imaging_metal::ring_bytes(npol)`
under `OwnerBytes`, adding `0 B` of extra grid or model memory.

## Consequences

Positive:
- One place for each scientific choice; W, AW and mosaic reach every backend
  and the cube streaming path.
- About 130k lines of parallel routes and write-only bookkeeping removed;
  target under 70k non-test imaging lines.
- Tests become laws and tolerances rather than fixture expectations.

Negative:
- Later major cycles re-read the MeasurementSet; the performance pass must
  show this is within the measured checkpoints or add a bounded cache.
- Execution receipts are gone; the run summary is the one run record.

Neutral / tradeoffs:
- Metal f32 accumulation differs from CPU f64 within tolerance; this is a
  precision choice, not a correctness gap.

## Alternatives considered

1. Keep the replay cache as the default residual path. Rejected: it is not
   scientifically required, its scratch footprint exceeds the input, and it
   duplicates the operator in a second record-based implementation.
2. Keep the earlier resource authority and trim it. Rejected: its admission
   decisions reduce to one arithmetic formula, and every other structure was
   write-only.
3. Keep the architecture checker and update its ratchets per commit.
   Rejected: it enforced programme process, not architecture.
4. (Amendment of 2026-10-25.) Keep the model free of workspace dependencies
   and convert between vocabularies at the application, or admit each
   definitional dependency into each crate's exact set. Rejected: the first
   keeps two types for one meaning; the second makes every use of a unit or
   measure a policy edit while guarding nothing, since a definitional crate
   brings in no persistence, I/O or device. `casa-numerics` and `casa-fft`
   are algorithms rather than definitions and stay listed where used.

## Enforcement

This decision is enforced by:
- tests: T0 operator laws and T1 end-to-end capability tests (`TESTING.md`
  "Imaging tiers and evidence")
- lint/import/dependency rules: `scripts/check-workspace-arch.py`
  (crate edges, definitional crates closed and free of I/O, device APIs only
  in `casa-imaging-metal`, no `std::env` or `eprintln!` in library crates, no
  content hashing in imaging crates)
- CI checks: `just arch-check`
- review trigger: the imaging code rules in `docs/architecture.md` for every
  imaging change; adding a definitional crate (decision 10) is the owner's
  decision
