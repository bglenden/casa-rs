# MeasurementSet boundary: rules

Truth class: normative
Last reality check: 2026-12-03

`casa-observation` defines the shared observation contract.
`casa_ms::observation_io` implements it for MSv2 and MSv4. Use their rustdoc
for types, adapter behavior and typed refusals, and the
[format guide](../python/measurement-sets.md) for user-facing support.

## Rules

| Rule | Required behavior |
|---|---|
| C1. Source independence | Opening, creation, capabilities and diagnostics can inspect the store. Numerical consumers use the common catalogue and batches, independent of physical rows and keys. |
| C2. Faithful values | Use native `casa-core` Measures, explicit units, frames and precision, native flag and weight semantics, and full data-group association. Refuse an unrepresentable request. |
| C3. Layout independence | Keep sample topology, memory layout, scientific grouping and storage chunking separate. |
| C4. Bounded ownership | Admit all live buffers, indexes, codec scratch, caches and queues with cancellable backpressure. Keep shared storage charged through its last consumer. |
| C5. Invertible updates | A selection or sample-preserving reorder has a checked inverse. A reduction writes an explicit output. |
| C6. Honest guarantees | Refuse unsupported requests with typed diagnostics and state actual atomicity and locking guarantees. |
| C7. Bulk execution | Bind types, layout and invariant context once. Apply family-specific kernels over array slices. |

Use MSv4's native sample shape in the common boundary and adapt MSv2 at
opening. A migrated numerical consumer replaces its physical-store path.
Add another persistence profile for a concrete producer or dataset with
independent reader and writer checks.

## MSv2 row grids

The grid has room for one acquisition at each exact time and ordered
baseline. Keep exact per-baseline timing and split conflicting processor,
field and scan groups before building grids. Reject a remaining duplicate
cell instead of discarding either row. Preserve the original extent used
for imaging weights and charge unused grid cells to admission.

## Updates and new capabilities

Resolve a patch's affected extent and conflicts in the store's native
domain, after expanding broadcast and data-group aliases. Compose conflicting
patches by a defined rule or refuse them. For example, a
single channel update to a broadcast row `WEIGHT` needs a declared
whole-value scope, a bounded channel-resolved destination or a typed
refusal. Calibration owns reductions from channel to row weights.

New support must propagate each role faithfully. Keep real spectra and
complex visibilities as distinct variants. Preserve unknown flag reasons,
explicit occupancy, per-cell weight fallback, timing residuals, channel
exposures, and each group's field, UVW and polarization basis wherever the
profile carries them. A destination that cannot represent them needs a
declared conversion or refusal. Amplitude conversion by `a` scales weights
by `1 / |a|²`.

Keep batch, writer and decode work on the admitted resource path. Bind
calibration to the correct fields, windows, feeds and receptors.
Exercise publication failures, including interrupted chunk replacement and
disk exhaustion, by reopening both affected and unaffected data.
Changes to write, locking or partial-failure guarantees require a reviewed
ADR. Current casacore guarantees are in
[ADR-0008](../adr/0008-casacore-storage-and-bounded-measurementset-writes.md).

### Bulk Measures conversion

Bulk conversion must cover every supported Measures and quanta family.
Prepare a route, units and contextual terms once at their valid scope.
Apply the prepared transform to slices into reusable buffers, retaining
any required nonlinear or iterative work. A prepared transform depends on
all context that affects it, even when its reference enum stays the same.
Keep the ordering required by CASA-compatible interpolation across
batches. Verify scalar, bulk and CASA agreement for each family's production
consumer. Time binding and preparation separately from application and
compare with both the scalar path and any existing prepared production path.
