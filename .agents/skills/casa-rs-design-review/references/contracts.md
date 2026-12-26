# CASA behavior and Rust types

## CASA correspondence

**Keep the domain recognizable and give Rust ownership of execution.**
Read the pinned upstream implementation before porting. Use familiar terms
such as spectral window, reference pixel and `DATA_DESC_ID`. Where a Rust
operation reorganizes several C++ classes, name the relevant upstream
routine beside the convention that depends on it.

| Boundary | Preserve | Local design freedom |
| --- | --- | --- |
| Python tasks and tools | Supported names, argument order, defaults, return types, exception behavior and observable side effects | Convert at the edge. Share native task resolution with the CLI. Keep direct tool state in the binding. |
| casacore storage and MSv4 | Exchange in both directions, supported metadata, cell definedness, manager bindings and locking guarantees for the applicable format | Choose native buffers, iterators and batching within those guarantees. |
| Rust internals | Scientific meaning and caller-controlled resource policy | Replace a class hierarchy, output parameters or a sentinel value with a function, return value or enum. Migrate local callers directly. |

For a task parameter, start at the [provider contracts](../../../../docs/provider-contracts.md)
and `surfaces/casa-contracts/resources/`. Check the upstream signature
(for example, [CASA `imhead`](https://casadocs.readthedocs.io/en/stable/api/tt/casatasks.information.imhead.html))
against the pinned version. Share a concept only when meanings and units
agree. Regenerate wrappers with `python3 scripts/generate-python-parameter-wrappers.py`.
Keep the [wire version rules](../../../../docs/provider-contracts.md#canonical-schema-discovery)
separate from [local API evolution](../../../../docs/adr/0020-single-investigator-development.md).

Compare omitted, explicit and replayed defaults. Before moving validation,
try two invalid inputs. Which errors combine or win? Could an output or
backup already exist?
For `tclean(vis="missing.ms", mask=17)`, Python and the JSON CLI should
report the missing input before the mask type error.

Distinguish observable behavior from incidental execution order. Preserve
deliberate behavior and conventions that affect science, such as the AW
partner hand for `w ≤ 0` in the documented case. Investigate unexplained
differences before copying a quirk. Correct crashes, data loss and behavior
contrary to documented intent. For example, TaQL transpose returns `[0, 2]`
for `[2, 0]` where CASA crashes. Record the reproducer and reason in
[CASA deviations](../../../../docs/CASA%20(C%2B%2B)%20bugs.md). Keep live CASA out of
shipped computation per [ADR-0017](../../../../docs/adr/0017-python-first-surface.md).

## Types

**Make the permitted states visible at the call site.**

- Use an enum for mutually exclusive choices with different payloads.
  [`FftThreshold`](../../../../libs/casacore/casa-numerics/src/baseline/basis.rs)
  has `Sigma(f32)` and `Top(usize)`. A mode string and two optional numbers
  would require each consumer to decide which combinations make sense.
  A boolean remains useful for a genuinely binary property with a clear name.
- Reuse `casa-core` and `casa-coordinates` for measures and frames. A newtype
  earns its cost when it carries a checked invariant or prevents a realistic
  mix-up across calls. If the next line unwraps it for arithmetic, try a
  unit-bearing name such as `height_m` first.
- Distinguish missing, invalid, empty and explicitly zero. For `imhead`, an
  empty string can clear a field. Preserve that meaning through conversion.
  Use `Option` for absence and `Result` for failure. Give defaults one owner
  and apply them only at the point the contract specifies.
- Parse external representations at entry. Validate each constraint where
  the relevant context is known and the contract requires it. Carry the
  result forward as a type. Keep JSON conversion at the boundary.
- Prefer exhaustive `match` for a closed set of cases. When a new variant
  needs a scientific decision, let the compiler identify every such site.
  Use a wildcard only when the remaining variants really share a policy.

These choices draw on the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/checklist.html)
and [Microsoft's guidance for agent-facing Rust APIs](https://microsoft.github.io/rust-guidelines/guidelines/ai/).
