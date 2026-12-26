# Ownership and interfaces

Review design before syntax. See [Google's code review guide](https://google.github.io/eng-practices/review/reviewer/looking-for.html).

## Ownership

**Put a decision where the facts needed to make it already live.** When
two callers branch alike, ask what would force both to change together.
Move the rule into the shared operation if it follows from that operation's
contract. Leave independent client policies with their callers, even if
they happen to agree today.

- Keep pure domain definitions below I/O and execution. Pass a prepared
  Measures runtime or run context inward. Keep host discovery, CLI parsing
  and Python objects out of numerical code.
- Imagine two Python tasks running in one process with different workspaces
  and log destinations. Resolve even [paths inside mask expressions](../../../../libs/casa/casa-imageanalysis/src/analysis/expression_workspace.rs)
  in the right workspace. Scope and restore per-call state. Check what a
  new worker inherits before relying on thread-local settings.
- Start a reusable algorithm in the narrowest existing module that all its
  real callers may depend on. A new crate should enforce a meaningful
  dependency, packaging or build boundary. Avoid a general utilities crate.
- Keep optional dependencies behind the owning feature. Check what a
  minimal consumer can import. A workspace build can mask a missing
  feature declaration if another crate enables it. See [Cargo feature unification](https://doc.rust-lang.org/cargo/reference/features.html#feature-unification).

**Example.** For `imregrid`, [`images::TASKS`](../../../../surfaces/casa-tasks/src/images/mod.rs)
maps the task name to its handler. [`imregrid::run`](../../../../surfaces/casa-tasks/src/images/imregrid.rs)
converts task inputs. `casa-imageanalysis` owns regridding. The
[binary](../../../../frontends/casars-cli/src/bin/imregrid.rs)
only selects its front end and enters the shared runner. Change only the
layer that owns the requested behavior.

## Interfaces

**A [deep module](https://web.stanford.edu/~ouster/cgi-bin/cs190-winter18/lecture.php?topic=modularDesign)
keeps callers simple.** Count what they must know, including call order,
units, defaults and cleanup. One `run(config)` can still require each caller
to assemble a complicated plan. Try changing a private decision on paper.
Would changing tile size force edits in the scientific consumers?

- Sketch the common call and its enclosing loop. Hide setup and cleanup
  while keeping the lifetime of expensive work clear. If a channel loop
  would rebuild a plan or allocate scratch on every call, let the operation
  own the loop or reuse a prepared plan and per-worker buffers. Expose a
  plan when callers need to reuse it, inspect its cost or control its lifetime.
- Keep caller decisions explicit. [`apparent_sensitivity`](../../../../libs/imaging/casa-imaging/src/apparentsens/run.rs)
  accepts `&RunContext` because the caller controls the budget and cancellation.
  Hiding those inputs behind host defaults would shrink the signature and
  weaken the contract.
- Choose one discoverable public path per concept. Start private, widen to
  `pub(super)` or `pub(crate)` as needed, and inspect re-exports and trait
  bounds from a consumer's perspective. In [`casa-fft`](../../../../libs/casacore/casa-fft/src/lib.rs),
  generic callers can choose `FftScalar` precision. The private `Fftw` trait
  keeps thread initialization under the library's control.
- Use a method when a value owns the operation. Group inputs that form
  a coherent request. Pass kernels the values they use. Keep the task
  session at the boundary.

## Example handoff

**Mechanical observation.** TaQL [`append_row`](../../../../libs/casacore/casa-tables/src/taql/exec/mutate.rs)
and Python [`tool_initial_value`](../../../../frontends/casars-python/src/tools/table/write_structure.rs)
both construct an empty record and delegate scalar defaults to
[`ColumnSchema::initial_value`](../../../../libs/casacore/casa-tables/src/schema.rs).
Should the record default also move to the schema?

**Design decision.** Keep the shared scalar rule on the schema. Its record
cells start undefined. TaQL and Python each promise a defined, empty record.
Moving that default would change other callers. Adding `python_mode` and
`taql_mode` would make the schema responsible for client conventions.

**How to check.** Compare a new row through all three paths. Distinguish
an undefined record from a defined empty one. Variable arrays should stay
undefined in all three. TaQL fixed arrays also need column-major layout.
