# Simplifying implementations

## Files and functions

**Keep an operation close to the private state it uses.** Put the entry
point where a caller will look for it. Split off a self-contained decision
such as syntax parsing or a storage codec when it can hide its own details.

- Keep the normal path easy to follow. Use early returns where the contract
  permits. Name intermediate values for important quantities, unit changes
  and reused computations. Keep a short equation near its units and signs.
- Extract a helper when its signature lets readers skip its body, it
  removes repeated logic or it bounds a lock or `unsafe` block. Try a
  private function in the same file first.
- If a split forces wider visibility, a struct just to pass locals or a clone to
  work around borrowing `&mut self`, reconsider it. Pass disjoint fields
  such as `&self.plan` and `&mut self.scratch` when that suffices.
- Proximity to a size limit alone doesn't warrant a split. When an edit
  would exceed a limit, remove redundant branches first, then extract
  a complete phase if needed.
- In a long `match`, mark the fields that vary. [`MsPlotSpec::from_preset`](../../../../surfaces/casa-plot-data/src/msexplore/specification.rs)
  selects the axes and color by preset, then constructs the common
  specification once. Adding a shared default now takes one edit.

**Worked example.** The old `imhead` adapter built flags for beam keys,
axis names, reference pixels and other cases, checked combinations and
then dispatched again. The current [adapter](../../../../surfaces/casa-tasks/src/images/imexplore.rs)
calls [`ImheadEdit::parse`](../../../../libs/casa/casa-imageanalysis/src/analysis/imhead_edit.rs)
once, converts the value and calls `edit.apply`. The parsed edit carries
the private `Target`. To add a beam alias, start with `target()`. Leave
argument spelling and task history in the adapter. A second list of beam
aliases in Python would undo the improvement.

## Rust expressions

**Make data movement and fallibility apparent in a few lines.**

- Prefer [borrowed inputs](https://rust-unofficial.github.io/patterns/idioms/coercion-arguments.html)
  such as `&str`, `&Path`, `&[T]` or array views. Take ownership to store or
  consume a value. Narrow a borrow or move the value before reaching for
  `clone`. A small deliberate copy can release a large backing buffer.
- Reserve `From` for obvious, infallible, value-preserving conversions.
  Use `TryFrom` for representability and a named method for rounding, clipping
  or unit conversion. In [TaQL `added_row_count`](../../../../libs/casacore/casa-tables/src/taql/exec/mutate.rs),
  `usize::try_from(count)` rejects a negative count before insertion.
  `count as usize` could turn `-1` into the largest possible request.
  See [`From` conventions](https://doc.rust-lang.org/std/convert/trait.From.html).
- Before writing a length prefix, check that the format can represent it.
  Before allocating from a stored count, check shape products for overflow
  and the encoded size against known input and object bounds, as in
  [AipsIO `block_len`](../../../../libs/casacore/casa-aipsio/src/buffer.rs).
  Account for bit packing. Bound variable-width reads as they proceed.
- Use iterators for direct transforms and reductions. A loop often
  expresses early exits, ordering or buffer reuse more clearly. Check
  equal extents before `zip` when losing a tail would drop data. Iterate
  a slice again for a second pass. If a hot loop needs materialized
  intermediate values, reuse a buffer across iterations.
- Default to a concrete type. A trait can support real variation, erase
  a type or enforce a dependency boundary. Skip builders that only restate
  public fields. Keep policy in ordinary Rust and reserve macros for
  repetitive mechanical expansions.

## Deletion

**Remove a reason for future edits.** In descending order of likely value,
look for an obsolete execution path, a duplicated policy, a redundant public
type or conversion, repeated setup, then local clutter. Follow references
through features, examples, macros, bindings and generators before declaring
anything dead. Edit the generator or catalog and regenerate its outputs.
Leave vendored upstream references independently usable.

When running two implementations temporarily to compare them, name the
evidence needed to retire the old path. After the last caller moves, check
for a leftover route switch, executable lookup, environment setting or
benchmark that still selects it. Preserve independent reference comparisons.

| Candidate | Simplify when… | Keep the distinction when… |
| --- | --- | --- |
| Forwarder | It repeats the same arguments, result and ownership. | It enforces safety, translates a protocol or supplies a real entry point. |
| Similar algorithms | Both implement the same mathematical rule. | Their numerical guarantees or measured execution constraints differ. Share only the invariant part. |
| Defaults | All callers agree on the meaning of omission. | An external interface distinguishes an empty value from an undefined one. |
| Common helper | One named operation replaces repeated decisions. | Sharing would introduce mode flags, callbacks and exceptions that each caller must understand. |

**Example.** Image and single-dish baselines share
[`MadLineFinder`](../../../../libs/casacore/casa-numerics/src/baseline/line_finder.rs).
The fixed-basis `imbaseline` auto-mask path checks controls while building
the plan. A single-dish baseline can skip a fully flagged spectrum before
checking widths and edges. Moving every check to the constructor would
turn a valid skip into an error. Share the detector and keep that distinction.

For a size-focused change, name the decisions or paths that disappeared.
If reporting SLOC, separate authored production, tests and generated or
vendored code. Avoid quotas. A type that rules out invalid states can
justify a few extra lines.
