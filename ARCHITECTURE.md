# Architecture

Truth class: current descriptive
Last reality check: 2026-12-03
Verification: just docs-check

## System purpose

`casa-rs` implements native Rust libraries and applications that read, write,
and manipulate casacore-compatible tables, MeasurementSets, images,
coordinates, measures, and related workflows.

## Major modules / crates / packages

Production dependencies point from the frontends through the shared
surfaces into the libraries. `cargo metadata --no-deps --format-version 1`
supplies the workspace inventory.

| Tier | Responsibility |
|---|---|
| `frontends/` | CLI entry points and the PyO3 package |
| `surfaces/` | Shared task contracts, adapters and renderer-neutral plot data |
| `libs/casacore/` | Data and persistence foundations |
| `libs/casa/` | Scientific libraries and CASA workflows |
| `libs/imaging/` | Imaging operators, products, reconstruction and execution |
| `dev/`, `suites/` | Developer tools, independent oracles and opt-in tests |

## Dependency direction

General direction:

The frontends use `casa-contracts`, `casa-tasks`, and `casa-plot-data`.
These surfaces use the foundation, persistent storage, and scientific
libraries that implement their operations.

Imaging follows the stricter ADR-0016 layering:

`science -> observation / reconstruction -> products -> execution -> backends -> application -> frontends`

`resources/imaging-architecture/dependency-policy.json` lists each layer's
crates and each native crate's exact workspace dependencies.
`scripts/check-workspace-arch.py` (in `just arch-check`) enforces it and
rejects edges outside the layering, inexact dependency sets, definitional
crates that reach beyond one another or do I/O, device APIs outside
`casa-imaging-metal`, and environment reads, `eprintln!` and content hashing
in imaging crates. Its grandfathered-file lists only shrink.

The definitional crates, `casa-core` and `casa-coordinates`,
sit beneath every layer: they define values, units, quanta, measures and
coordinate systems and the pure functions on them, do no file, network,
process or environment I/O, start no threads, use no device and depend only
on one another, so every crate in the layering may use them (ADR-0016
decision 10). Adding a crate to that set is the owner's decision.

`casa-test-support` stays outside the product dependency chain.

### Crate boundaries

- Storage managers share the framed `casa-aipsio` codec and choose byte
  order explicitly. The public table API controls row, column and cell
  access. Dirty state remains under exclusive mutable ownership.
- `casa-core` defines the pure Measures API. An application opens a
  fallible `casa-measures` runtime at an operation boundary and passes
  it inward.
- `casa-contracts` defines [the shared task boundary](docs/provider-contracts.md).
  Frontends select a request and resource policy. Shared native execution
  owns science, implementation selection, resource admission and publishing.

### Imaging ownership

- `casa-imaging-model` owns the request science, the compiled problem (one
  `ProblemInput`, compiled at one site in the application), the Observation
  Snapshot and the geometry of observation batches (`GeometryPlan`,
  `BatchGeometry`) over `casa-observation`. It depends on no
  MeasurementSet, backend, device, cache or allocation API.
- `casa-imaging-operator` owns the measurement operator A and its adjoint:
  the four kernel sets (`Spheroidal`, `WPlanes`, `AwCatalog`, `MosaicPb`),
  the `GridBackend` contract and its CPU implementation, imaging weights, the
  one spectral resampler and CASA's visibility-domain continuum fit.
- `casa-imaging-deconvolution` owns the model lifecycle, the normal state a
  pass forms, the `MajorCycle` that pairs them, the masks and the minor-cycle
  driver and solvers.
- `casa-imaging-products` owns normalization, restoration, Taylor, PB and
  pbcor products and the CASA image writer. Its normalization rules are also
  the ones the minor cycle uses, so the units a solve sees and the units
  products publish are one definition.
- `casa-imaging-runtime` owns host resources, admission, the major-cycle
  pass and its worker teams, cancellation, the paged cube state and the run
  summary. `casa-imaging-metal` implements `GridBackend` on Metal.
- `casa-imaging` is the sole production composition. Its input
  is one `ImagingRequest`, made from the `tclean` parameters the provider
  catalog resolves; every route (command line, `--json-run`, Python) reaches
  it through that resolution, so the catalog is the only source of defaults.
  It opens one Measures provider for compile and run and injects it; no
  adapter or geometry discovers runtime data. `casars-imager` only resolves
  parameters, speaks the task protocol and presents the result.
- Availability is checked once (`availability::check`), on the compiled
  problem, backend, grid precision and host, before any phase. An
  unsupported request returns a typed unavailable result and starts no work;
  a selected implementation's failure is terminal, with no alternate
  implementation, retry or stage-level delegation. Component presence alone
  never makes a route available.

The workspace check also enforces physical crate tiers and registry dependency
versions, test and allocator isolation, UI-free libraries and surfaces,
in-process Python task execution, and directory entry points for Rust modules
with child files. `just arch-check` also enforces the 1,500-line file limit.

## Runtime model

The task frontends invoke the same synchronous Rust adapters. Python
runs them inside its interpreter process and carries the caller's
workspace with the invocation. Cancellation joins the worker before
returning control. The
[provider contract](docs/provider-contracts.md#the-shared-task-front-end-and-typed-replies)
describes the boundary.

### Imaging execution

Every mode uses the same compile, plan and run path and major-cycle pass.
The measurement equation, weighting, reconstruction and product contracts
are in [ADR-0009](docs/adr/0009-mathematical-imaging-architecture.md).
Multiple observations share one reconstruction and weighting plan with
source-specific selections and geometry. Each phase admits the bytes its
owners report. Paging keeps the retained model and normal state bounded.

`availability::check` admits the compiled request for the chosen backend,
precision and host before execution. Extend automatic Metal selection only
after a T1 CPU comparison covers the case. Read the run summary to find the
executed backend and precision.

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
   `ImagingRequest.diagnostics` fields; a library reads no `std::env`.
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

## Persistence / external systems

- [ADR-0008](docs/adr/0008-casacore-storage-and-bounded-measurementset-writes.md)
  governs casacore-compatible tables, locking and bounded writes.
  [The MeasurementSet boundary](docs/measurement-set/contracts.md)
  governs storage-independent access and updates.
- [ADR-0014](docs/adr/0014-trusted-product-generation-without-content-attestation.md)
  governs staged image publication and continuation. Visibility-column updates
  are independent of image publication, with their own destination checks and
  write guarantees.
- The [parameter guide](docs/task-parameters.md) defines sparse TOML and managed
  state. The [test strategy](TESTING.md) defines data discovery for the
  independent oracles.

## Public interfaces

The [Python package](docs/python/index.md), [standalone tasks](docs/install.md)
and [Rust libraries](docs/rust-api.md) share interoperable persistence.
The [provider contract](docs/provider-contracts.md) owns the machine boundary.

## Approved dependency classes

- N-dimensional arrays and numeric containers: `ndarray`
- FFT: direct, in-place FFTW 3 through `casa-fft`
- error types: `thiserror`
- Adding a second library in the same category requires review.

## Known constraints

Preserve interoperability and keep live oracles out of shipped execution.
See [TESTING.md](TESTING.md) for opt-in suites and environment prerequisites.

## ADR index

| ADR | Title | Status |
|---|---|---|
| 0006 | One parameter model and current sparse profiles | accepted |
| 0008 | Casacore storage and bounded MeasurementSet writes | accepted |
| 0009 | Mathematical imaging architecture | accepted |
| 0014 | Identity is ownership, without content attestation | accepted |
| 0016 | Imaging foundation | accepted |
| 0017 | Rust computation and CASA-shaped Python interfaces | accepted |
| 0020 | Build for one investigator | accepted |
