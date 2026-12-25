# Documentation Index

Truth class: current descriptive
Last reality check: 2026-12-04
Verification: just docs-check

Use casa-rs from the Python package `casars` or the task executables in the
application catalog, such as `calibrate gaincal ...`. Python calls the
shared Rust task providers in process through `casars._core`.
[Python-first surface](adr/0017-python-first-surface.md).

## User documentation

- [CASA task and tool coverage](casa-coverage.md) lists every task, tool and public method by status.

- [Install](install.md): the suite installer, release channels, and
  building from source
- [Python](python/index.md): data access, tasks, CASA tools, parameter
  profiles and plotting, with the [data API](python/data.md) and the
  [API reference](python/api.md)
- [Calibration tasks user guide](casars-calibrate-user-guide.md)
- [Simulation imaging and analysis](casars-simanalyze-user-guide.md)
- [ALMA and ACA simulation](casars-simalma-user-guide.md)
- [Task parameter profiles](task-parameters.md): sparse TOML profiles, Last
  state, and the task command line
- [Task parameter reference](https://bglenden.github.io/casa-rs/reference/task-parameters/) and
  [CASA compatibility](https://bglenden.github.io/casa-rs/reference/casa-compatibility/), both generated
- [Rust API](rust-api.md)

The published site is `https://bglenden.github.io/casa-rs/`, with the Rust
API reference at `https://bglenden.github.io/casa-rs/rustdoc/`; both are
built from `main`.

## Contracts and developer reference

- [Architecture](architecture.md): architectural boundaries, invariants,
  imaging code rules and approved dependency classes
- [Provider contracts](provider-contracts.md): the schema bundles,
  application catalog and task front end that the executables and Python
  share
- [CASA (C++) bugs](CASA%20(C%2B%2B)%20bugs.md): every recorded divergence
  from CASA or casacore, and the CASA behaviours casa-rs follows for parity
- [Release process](release-process.md) for milestone triage and documentation
  cleanup
- `adr/`: accepted architecture decisions
- [MeasurementSet boundary](measurement-set/contracts.md): storage
  independence, bounded ownership and scientific update rules
- [Relational ASDM metadata merging](measurement-set/asdm-merge.md): upstream
  `ASDM_*` table inventory, tag/ID remapping, deduplication, provenance v2 and
  migration from separated 1.1 tables
- [Tutorial parity](tutorial-parity/README.md): CASA Guide parity runner and per-guide reports
- [Pure Rust FITS evaluation](fits-library-evaluation.md)

At the repository root,
[TESTING.md](https://github.com/bglenden/casa-rs/blob/main/TESTING.md) defines
the gates, oracle setup, and evidence rules, and
[GLOSSARY.md](https://github.com/bglenden/casa-rs/blob/main/GLOSSARY.md) the
domain vocabulary.

This directory holds stable reference material. Open work, status and history
live in GitHub issues and pull requests.
