# Architecture

Truth class: normative
Last reality check: 2026-12-04
Verification: just arch-check && just docs-check

Architecture rules, cross-cutting invariants and governance policies that are
not self-evident from the source or machine-enforced configuration. For the
enforced workspace layout, crate tiers, ADR-0016 imaging layers and source
restrictions, see
[`scripts/check-workspace-arch.py`](https://github.com/bglenden/casa-rs/blob/main/scripts/check-workspace-arch.py)
and [`resources/imaging-architecture/dependency-policy.json`](https://github.com/bglenden/casa-rs/blob/main/resources/imaging-architecture/dependency-policy.json)
(`just arch-check`). Accepted design decisions live in
[`docs/adr/`](https://github.com/bglenden/casa-rs/tree/main/docs/adr).
Developer and user guides are indexed in [`docs/README.md`](README.md).

## Architectural boundaries and invariants

- **Definitional crates:** `casa-core` and `casa-coordinates` sit beneath every
  layer, define values, units, quanta, measures, coordinates and pure functions
  on them, perform no I/O, threading or device access, and depend only on one
  another ([ADR-0016](adr/0016-imaging-foundation.md#decision), decision 10).
  Adding a crate to this set widens what every layer may depend on and requires
  an owner decision.
- **Measures injection:** `casa-core` defines the pure Measures API. An
  application opens a fallible `casa-measures` runtime once at an operation
  boundary and passes it inward rather than discovering it inside libraries.
- **Table state ownership:** Dirty table state stays under exclusive mutable
  ownership behind the public `casa-tables` API; storage managers choose byte
  order explicitly on `casa-aipsio`
  ([ADR-0008](adr/0008-casacore-storage-and-bounded-measurementset-writes.md)).
- **Shared task boundary:** `surfaces/` holds UI-free contracts, native
  adapters and renderer-neutral plot data so CLI executables and in-process
  Python invoke the same synchronous Rust adapters
  ([provider contracts](provider-contracts.md),
  [ADR-0017](adr/0017-python-first-surface.md)). Frontends own CLI/Python
  presentation, workspace scoping and (in Python) direct CASA tool bindings;
  native execution owns science, implementation selection, resource admission
  and publishing. Task cancellation joins the worker before returning control.
- **Backend selection and refusal:** `availability::check` validates a compiled
  imaging request for backend, precision and host before work starts.
  Unsupported requests return a typed refusal; a failure in the selected
  implementation is terminal (no silent fallback). Extend automatic Metal
  selection only after a T1 CPU comparison covers the case.
- **Single-node parallelism (`tclean` `parallel`):** `parallel` applies only
  to multi-node/multi-process distributed execution (which `casa-rs` does not
  yet implement). Single-node imaging always runs with
  `ResourcePolicy::Balanced` host multithreading and memory admission,
  including when `parallel=False` (matching CASA C++ OpenMP threading when
  `parallel=False`).
- **Imaging support and minor-cycle precision:** Mosaic gridding trims
  visibility-imaging convolution functions at the `1e-2` support threshold
  while keeping full `1e-3` support for `pb²` weight grids and conjugate-beam
  cells (matching CASA `HetArrayConvFunc` / `MosaicFT` support conventions).
  MT-MFS minor-cycle Taylor updates may run in `f32` while preserving the
  `~0.001` normalized RMS scientific parity contract
  ([ADR-0016](adr/0016-imaging-foundation.md)).
- **Persistence and live oracles:** Visibility-column updates remain
  independent of staged image publication
  ([ADR-0014](adr/0014-trusted-product-generation-without-content-attestation.md),
  [MeasurementSet contracts](measurement-set/contracts.md)). Live CASA and
  casacore oracles stay out of shipped execution
  ([TESTING.md](https://github.com/bglenden/casa-rs/blob/main/TESTING.md)).

## Imaging code rules

Every imaging change is reviewed against these rules, beside the ADRs and
the dependency checker. They are numbered so that code can cite them.

1. **Parse at the boundary, trust inside.** Validate user input,
   MeasurementSet contents and external files once, where they are read,
   and return a type that carries the proof. Nothing below re-checks the
   shape, finiteness, identity or ordering of what it received typed. A
   check needed in two places means the type is wrong.
2. **Typestate, not lifecycle checks.** "X before Y", "bound to this
   problem" and "sealed" are encoded by consuming `self` and returning the
   next state, not by flags, generation counters or `Result`s that fail only
   through programmer error.
3. **No silent fallbacks on required data.** `unwrap_or_default`,
   `unwrap_or(0)`, `.ok()?` and an `if let Some` that skips work are only for
   data whose type says it is optional.
4. **No content hashing for trust** (ADR-0014). No SHA-256 or CRC
   over scientific arrays, plans, summaries or same-run spill; identity is
   ownership. Checksums an external format defines are the only exception.
5. **One owner per invariant.** Each fact (worker count, memory budget, grid
   shape, channel map, weighting) is computed once, stored once and passed;
   projections of it are deleted, not synchronised. The owner of an
   allocation charges what it holds: retained capacities, overlapping
   temporaries and storage read footprints, not lengths. A change that adds
   or moves scratch ownership adds a counting law that measures the owner's
   peak against its charge under the inputs that grow it (wide cells, high
   native-to-output spectral ratios, several live owners).
6. **Bookkeeping does not scale with data.** Telemetry and the run summary
   are O(1) per phase. Nothing serialises, hashes or walks whole plans,
   models, sample streams or history for progress.
7. **No one-use abstractions.** A trait needs two production
   implementations (`GridBackend`, `ConvolutionFunctionSet`, `Solver`),
   except one that erases a type inside one owner or places an
   implementation behind a dependency boundary, whose rustdoc names that
   reason. Test doubles do not count. Factories that build one thing,
   wrappers that forward every method and builders for structs with public
   fields are removed.
8. **Errors are types.** Each crate has one `Error` enum whose variants a
   caller can act on; no `io::Error::other(format!(..))` for domain
   failures. Anything else is a bug and panics naming the invariant;
   `unreachable!` and `assert!` in production carry a message and are rare.
9. **No environment switches in libraries.** Diagnostic switches are
   `ImagingRequest.diagnostics` fields. Libraries may resolve relative paths
   against the working directory. Two boundaries also accept caller settings
   for path discovery (#709).
   - `casa-measures` locates catalogs through `CASA_RS_MEASURESPATH` or the
     home directory (`HOME`, with `USERPROFILE` as a Windows fallback).
     `CASA_RS_VLA_GAINCURVES` and `CASARS_EP_VLA_SURFACE` select VLA files.
   - The task runtime accepts `CASA_RS_STATE_DIR` for managed state.
     Antenna configuration discovery using `CASADATA`, `CASAPATH` or
     `CASA_RS_SIMOBSERVE_CONFIG_ROOT` belongs in frontends.

   The [dependency policy](https://github.com/bglenden/casa-rs/blob/main/resources/imaging-architecture/dependency-policy.json)
   lists the permitted calls by file.
10. **No narration.** Comments say why, not what: no step numbering,
    restated signatures or history. Rustdoc on public items states the
    contract.
11. **Delete in the same change.** A replacement migrates its callers and
    deletes the displaced code, tests, docs and resources in one PR; git
    history is the reference.
12. **Tests test laws and contracts:** adjoint identities, conservation,
    tolerance against a reference and resource bounds, not fixture-specific
    numbers. A test of an implementation detail that is not a promised
    contract is deleted. Resource-bound laws compare a charge with measured
    allocation (`capacity()`, RSS, footprint), not one formula with another.
    Interop laws use an independent casacore reader in its own process, held
    open across the write.
13. **No mode, flag or route to preserve old machinery.** A mechanism the
    shared types cannot express is raised as an issue, not kept as a second
    path.

## Approved dependency classes

- N-dimensional arrays and numeric containers: `ndarray`
- Dense linear algebra: `nalgebra` (confined to `casa-numerics`)
- FFT: direct, in-place FFTW 3 through `casa-fft`
- Error types: `thiserror`
- Adding a second library in any of these categories requires review.
