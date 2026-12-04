# Provider Contracts and Schema Bundles

CLI tasks and Python use the same Rust contract
([ADR-0006](adr/0006-unified-parameter-catalog-and-sparse-profiles.md),
[ADR-0017](adr/0017-python-first-surface.md)). The
[casa-contracts crate](https://github.com/bglenden/casa-rs/tree/main/surfaces/casa-contracts)
owns its types and catalogs. The
[casa-tasks crate](https://github.com/bglenden/casa-rs/tree/main/surfaces/casa-tasks)
owns resolution, validation and the native adapters.

## Parameter Catalog and Surface Definitions

Reuse a parameter concept when its meaning, normalization, units, role and
persistence agree. Matching spellings can still represent different concepts.
Each surface binding provides defaults and constraints for its own use of the
concept. Conditional defaults depend only on explicit parameter values and
form an acyclic graph. Dataset-derived suggestions are explicit inputs.

The application catalog chooses which tasks an executable exposes. It does
not affect the logic a task runs. Resolve through the common catalog and
adapter before starting scientific work.

Use the [parameter reference](https://bglenden.github.io/casa-rs/reference/task-parameters/)
for the current catalog. The [profile guide](task-parameters.md) owns the
sparse TOML format and saved-version policy.

## Canonical schema discovery

For a CLI task, use `--protocol-info` and `--json-schema`. The schema
includes the surface definitions, parameter concepts and common request
and reply shapes. Use the schema at the executable's revision. A frontend
may add presentation metadata, drawing or input conversion around the
canonical meanings.

Keep changes additive within a protocol version. Bump the version for a
breaking wire-shape change.

## Object Surfaces

For Python tools, use
[`casars.data.schema_bundle()`](python/data.md#object-protocol). Python
projections give ordered method parameters and defaults, since JSON Schema
object properties do not convey call order. Interpret implementation
annotations as available native routes. Behavioral evidence comes from
the [CASA compatibility reference](https://bglenden.github.io/casa-rs/reference/casa-compatibility/).

## The shared task front end and typed replies

`TaskFrontEnd` and in-process Python invoke the same typed adapters.
Using a family executable selects a surface through the application
catalog. The CLI owns process arguments and output formatting. Python
passes the workspace and performs CASA-shaped argument, return and exception
conversion. Python calls and machine requests leave managed Last state
untouched.

Use `--json-run SOURCE` for a machine request. Its stdout is one typed
reply. Use the `TaskRunRequest`, `TaskReply`, and `CasaValue` schemas
advertised by the task for input, success and refusal shapes. Stderr
carries diagnostics. A tagged parameter and its plain JSON spelling
cannot both set the same parameter. The resolver validates both with the
same surface contract.

An executable enters the selected workspace for task paths. Its CLI
control paths, such as the profile it loads, are relative to the invocation
directory. The Python adapter carries the workspace with the request so
independent calls can share the interpreter.

The reply separates a task's CASA-shaped value from the provider result used
for products and completion metadata. Distinguish invalid inputs, interrupted
runs, execution failures, and an invalid subprocess reply. A client can use
exit status and structured stdout without parsing human-readable logs.
