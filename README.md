# casa-rs

Truth class: current descriptive
Last reality check: 2026-12-03
Verification: just docs-check

![casa-rs observatory assistant header](branding/headers/casa-rs-header.png)

casa-rs implements radio astronomy workflows from CASA in Rust. It provides
CASA-shaped Python tasks and tools, standalone commands, and reusable Rust
libraries for interoperable MeasurementSets and images. CASA and casacore
serve as independent test and benchmark references.

This is an experiment by Brian Glendenning (<brian@glendenning.net>), an
NRAO retiree. The source is almost entirely written by AI. There is no
institutional support.

## 1.0 Release Goals

1. **CASA Python task and tool compatibility with good performance.** Match
   the signatures and scientific behavior of CASA 6.7.6.14 and measure
   representative end-to-end workloads. The
   [CASA compatibility reference](https://bglenden.github.io/casa-rs/reference/casa-compatibility/)
   distinguishes signature coverage, supported modes, and measured behavior.
2. **MSv2 and MSv4 across the public MeasurementSet API.** Accept either format
   where the operation and metadata permit it, let callers select the format of
   new stores, preserve the format of in-place updates, and report information
   lost in conversion. Check the [format matrix](docs/python/measurement-sets.md#python-format-support)
   for current task and tool limits.
3. **Core casacore and CASA capabilities in Rust with interoperable files.**
   Provide idiomatic Rust APIs and verify exchange with casacore C++ and
   XRADIO. See [scientific acceptance and interoperability tests](TESTING.md).

### Deliberate limits

- The 1.0 surface is Python and headless tasks. Use Python to render or
  inspect plot data. CASA's desktop viewers and interactive PlotMS window
  remain outside the [product scope](docs/adr/0017-python-first-surface.md).
- MSv2 storage controls such as `tileshape` and `ddistart`, and raw
  casacore table access, apply to MSv2. MSv4 uses XRADIO data groups. Review
  [conversion losses](docs/python/measurement-sets.md#conversion-limits)
  before replacing an input.
- ASDM import covers eager fixed-field ALMA and VLA observations. Lazy
  output, Multi-MS, moving fields, total power, and selected scans with
  system-calibration spectra are outside the
  [supported profile](docs/python/measurement-sets.md#import-alma-asdm-and-vla-sdm).
- The Rust APIs support scientific workflows through their own types.
  Specialized casacore storage managers are added for concrete datasets or
  deployments. Custom virtual column engines require their application code
  and conversion policy. See the [storage backlog](https://github.com/bglenden/casa-rs/issues/12).

## Installation

See [Install](docs/install.md) for the suite, wheels, source builds,
runtime data, and stable/RC switching. Published assets are attached to
[GitHub releases](https://github.com/bglenden/casa-rs/releases).

## Using Python

Install the `casa-rs-python` distribution, then import `casars`:

```python
from casars import tasks

stats = tasks.imstat("target.image")
print(stats["rms"])
```

Use [CASA tools](docs/python/data.md) for persistent file access and
[task profiles](docs/task-parameters.md) for reusable parameters across the
CLI and Python. The [Python guide](docs/python/index.md) has examples.

## Representative performance

These wall times include scientific output writes. Hardware, backend,
inputs, and numerical comparisons are recorded with each run.

| Workload | casa-rs setup | CASA | casa-rs | Evidence |
|---|---|---:|---:|---|
| ALMA 1024² model, 256-channel visibility simulation | M2 Mac mini, Metal | 191.7 s | 11.30 s | [17.0×, simulation case 1](https://github.com/bglenden/casa-rs/pull/856) |
| VLASS 63-field 4096² AW-projection dirty image | M4 MacBook Air, CPU, four workers | 541 s | 39.5 s | [13.7×, VLASS B2](https://github.com/bglenden/casa-rs/issues/785#issuecomment-6281109988) |
| Cold-cache flux transfer on a 300,000-row calibration table | Linux x86_64 | 27.436 s | 0.603 s | [45.5×, fluxscale timing samples](resources/casa-compat/evidence/fluxscale-performance-large-cold-20261117.json) |

## Rust libraries and contributing

Start with the generated [Rust API](https://bglenden.github.io/casa-rs/rustdoc/)
or the [architecture](ARCHITECTURE.md) for crate boundaries. See
[TESTING.md](TESTING.md) before interpreting an imaging comparison or
benchmark, and the [release process](docs/release-process.md) for packaging.
The [documentation index](docs/README.md) links to workflows and contracts.

## License

Independently authored source is [LGPL-3.0-or-later](COPYING.LESSER).
FFTW-linked executables and Python extensions are distributed under
[GPL-3.0-or-later](COPYING). See the
[third-party notices](THIRD_PARTY_NOTICES.md) for the corresponding source.
