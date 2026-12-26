# Agent Operating Contract

Truth class: normative
Last reality check: 2026-12-25
Verification: just docs-check

See [docs/architecture.md](docs/architecture.md) and ADRs for crate
boundaries, [TESTING.md](TESTING.md) for test gates and interop matrices,
[GLOSSARY.md](GLOSSARY.md) for domain vocabulary, and
[docs/release-process.md](docs/release-process.md) for releases.

## Ticket scope and exit criteria

- Before implementation or extended investigation, record the intended
  outcome, scope limits, and a short list of observable pass/fail criteria
  in the work summary. Name the test, comparison, or other evidence for
  each criterion. Reuse existing ticket requirements and repository gates.
- If the ticket is vague, state the narrowest interpretation that meets
  its goal. Ask up front when plausible interpretations would materially
  change the deliverable or acceptance threshold.
- Carry the criteria through handoffs. Record adjacent findings as
  follow-ups. Get agreement before expanding scope or relaxing criteria.
- Stop when the criteria and required checks pass. Report the evidence
  for each criterion and identify any unmet criterion if blocked.

## Core Contracts

- Preserve bidirectional casacore on-disk interoperability and MSv4
  conformance for supported profiles.
- Scientific outputs should agree with CASA within about 0.001 normalized
  RMS (accepting scientifically equivalent rounding or nonlinear tie-break
  differences); document justified divergences and measure
  performance-sensitive changes.
- Read upstream CASA/casacore before porting behavior. For unexplained
  scientific discrepancies, instrument both paths to establish the cause.
  CASA is an independent test oracle only — shipping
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

## Source review

- Use [`casa-rs-mechanical-review`](.agents/skills/casa-rs-mechanical-review/SKILL.md)
  on changed source and tests for checks a written rule or local code can
  settle. A smaller agent can review a diff or named files.
- Use [`casa-rs-design-review`](.agents/skills/casa-rs-design-review/SKILL.md)
  when a decision depends on callers, architecture, CASA behavior, science,
  cost or test intent. Give a capable agent the operation and its contract.
- One implementer can cover both roles. Hand off the location, evidence
  and open question only when needed.
- As you finish, remove code the change made redundant. Prefer a net
  reduction where behavior allows. Check production growth across callers
  separately from tests and generated files.

## Specialized workflows

- For imaging performance investigations, use `casa-rs-imaging-performance`.
- For consequential unresolved radio astronomy questions, use
  `radio-astronomy-oracle` to consult the local corpus.
- Consult the relevant architecture documents and ADRs when changing
  crate boundaries or public interfaces.

## Verification

Use `just --list` for maintained commands and [TESTING.md](TESTING.md)
for domain-specific acceptance requirements, long runs, and release gates.

- During development, run focused checks that distinguish the proposed
  change from existing behavior.
- Before completing code changes, run `just arch-check`, `just lint`,
  and affected Rust, Python, and interop tests.
- Use `just quick` for broad local verification and `just verify` when
  the Python package suite is required. Run overlapping checks once.
  Both recipes omit the Python lint step from `just lint`, so run
  `./scripts/check-python-lint.sh` separately when using either recipe
  to satisfy the code checks.
- Docs-only changes: run `just docs-check`.
- Imaging changes: follow [ADR-0016](docs/adr/0016-imaging-foundation.md) and
  the imaging rules in [docs/architecture.md](docs/architecture.md), run the
  T0/T1 suites and affected T1.5 rows, and document a counting law for any
  change in retained memory.
- Report failed or outstanding acceptance checks explicitly.
