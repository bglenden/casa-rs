# Agent Operating Contract

Truth class: normative
Last reality check: 2026-12-11
Verification: just docs-check

See [docs/architecture.md](docs/architecture.md) and ADRs for crate
boundaries, [TESTING.md](TESTING.md) for test gates and interop matrices,
[GLOSSARY.md](GLOSSARY.md) for domain vocabulary, and
[docs/release-process.md](docs/release-process.md) for releases.

## Core Contracts

- Preserve bidirectional casacore on-disk interoperability and MSv4
  conformance for supported profiles.
- Scientific outputs should agree with CASA within about 0.001 normalized
  RMS (accepting scientifically equivalent rounding or nonlinear tie-break
  differences); document justified divergences and measure
  performance-sensitive changes.
- Read upstream CASA/casacore before porting behavior; when results differ,
  instrument both paths. CASA is an independent test oracle only — shipping
  tasks compute natively in Rust, with Python converting inputs, presenting
  CASA's API, and rendering plot data
  ([ADR-0017](docs/adr/0017-python-first-surface.md)).
- Keep one implementation per capability and avoid speculative compatibility
  shims for internal `casa-rs` APIs.

### CASA deviations

Record inputs, observed CASA behavior, `casa-rs` behavior, and rationale in
[docs/CASA (C++) bugs.md](<docs/CASA (C++) bugs.md>).

- Correct crashes, out-of-bounds reads, lost or corrupt data, and behavior
  that contradicts CASA's documentation or evident intent.
- Follow deliberate behavior and behavior scientific results depend on;
  refuse unsupported forms cleanly with an issue reference.

## Engineering Rules

- Use `casa-*` for libraries and `casars-*` for apps and frontends. Document
  public Rust APIs with rustdoc.
- Keep `// SPDX-License-Identifier: LGPL-3.0-or-later` on Rust files, use
  `module/mod.rs` for Rust modules with children and a separately named
  helper directory for Cargo test targets, and stay within the file/function
  size limits enforced by `just arch-check` (existing exceptions may only
  shrink).
- Attach an issue reference to `TODO`, `FIXME`, `XXX`, and `HACK` comments.
  Update `THIRD_PARTY_NOTICES.md` for copyleft or bundled native dependencies.
- Keep scratch files under `target/`.
- Do not close—or auto-close via `Fixes #N` / `Closes #N` in PR descriptions—GitHub issues opened by external humans without explicit owner approval; reference them as `Addresses #N` and remind the owner when an issue is ready to close.

## Checks

- Code changes: run `cargo fmt --all -- --check`,
  `cargo clippy --all-targets -- -D warnings`, `./scripts/check-spdx.sh`,
  `just arch-check`, and the affected Rust, Python, or interop tests (see
  [TESTING.md](TESTING.md)).
- Docs-only changes: run `just docs-check`.
- Imaging changes: follow [ADR-0016](docs/adr/0016-imaging-foundation.md) and
  the imaging rules in [docs/architecture.md](docs/architecture.md), run the
  T0/T1 suites and affected T1.5 rows, and document a counting law for any
  change in retained memory.
