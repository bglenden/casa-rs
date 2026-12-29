# casa-rs

<!-- Truth class: current descriptive -->

Last updated: 2026-12-29 · [Changelog](CHANGELOG.md)

![casa-rs observatory assistant header](branding/headers/casa-rs-header.png)

*1,000,000 lines of code, 100,000,000,000 tokens, 0 users.*

This is a hobby project by Brian Glendenning (<brian@glendenning.net>), an NRAO
retiree. The source is almost entirely written by AI, but with a lot of steering from me and various correctness guardrails (e.g., comparisons with CASA results). There is no institutional
support (but in practice I should be pretty responsive to reported issues).

casa-rs implements CASA-style radio astronomy data reduction in Rust. It
might be of interest if:

1. You want Rust libraries with radio astronomy data handling and processing
   capabilities, and persistent on-disk structures interoperable with CASA
   (MeasurementSets, tables, images, etc.).
2. You want another version of CASA, implemented in Rust. The core CASA Python
   task and tool APIs are replicated, so existing CASA scripts mostly work with
   updated imports — and you can swap individual tasks or tools by importing
   them from `casars.tasks` / `casars.tools` instead of `casatasks` /
   `casatools` (see [Mixing CASA and casa-rs](#mixing-casa-and-casa-rs) below).
3. You want another version of CASA, but faster. I didn't do anything
   particularly clever, but without the constraints of 35 years of backwards
   compatibility — and with agentic AI quick-turnaround experimentation — I was
   able to use multiple workers (threads), more optimized I/O, and GPUs (macOS
   Metal only, since that's what I have access to) to speed things up,
   sometimes dramatically. If something seems slow, let me know — there are a
   lot of parameters.
4. You want another version of CASA, one able to use MSv4 or MSv2 (just about)
   interchangeably.
5. You are interested in the set of CASA bugs my agent purports to have found;
   see [CASA (C++) bugs](docs/CASA%20%28C%2B%2B%29%20bugs.md). While I generally
   told the agent to assume CASA was correct, sometimes a difference was
   ascribed to a bug in CASA.

## Boolean flags in older tables

**Releases before 1.1.1 have a packing bug in fixed-shape, direct Boolean
arrays stored by `StManAipsIO`.** The 1.2.0-rc1 prerelease is also affected.
When a cell's flag count isn't a multiple of eight, older writers can pack
successive rows into the same byte. Exchanging these tables with CASA can
silently change flags or cause a read error. Ordinary tiled and indirect
MeasurementSet `FLAG` columns are unaffected.

**Keep the originals and work on copies.** In some 2–7-row tables written by
older casa-rs versions, the old and CASA layouts have identical lengths and
can encode different flags in exactly the same bytes. Version 1.1.1 follows
CASA on ties, so those flags may read differently. An in-place update can
erase the original flags, even in rows you didn't edit. Recreate such tables
from trusted inputs and verify the flags before updating them. There is no
legacy importer. Ordinary reads still recognize a distinctly shorter legacy
single extent. Checked row reads reject that layout.

## CASA coverage

The [complete CASA task and tool tables](docs/casa-coverage.md) describe
the [1.1.1 release](https://github.com/bglenden/casa-rs/releases/tag/v1.1.1).
Check the status of individual methods and parameters before porting a
script. An available entry point can still have unreviewed modes. For a
published wheel, use the documentation for its [release](https://github.com/bglenden/casa-rs/releases).

## 1.1 scope

1. **CASA Python task and tool compatibility with good performance.** Match
   the signatures and scientific behavior of CASA 6.7.6.14 and measure
   representative end-to-end workloads.

   The Python package exposes 107 of 127 `casatasks` and 30 of 39 top-level
   `casatools` classes from CASA 6.7.6.14. It also provides `plotms` from
   `casaplotms`, the local tasks `calibrate`, `msconvert` and `msexplore`, and
   the `casars.tools.msuvbinner` submodule. See the
   [synthesis imaging example](frontends/casars-python/examples/synthesis_cycle.py)
   for a complete continuum imaging cycle. The
   [CASA compatibility reference](https://bglenden.github.io/casa-rs/reference/casa-compatibility/)
   distinguishes signature coverage, supported modes, and measured behavior,
   and records the complete inventory of implemented and unimplemented items
   (with omission reasons) in
   [unimplemented CASA tasks](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#unimplemented-casa-tasks)
   and
   [unimplemented CASA tools](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#unimplemented-casa-tools).
2. **MSv2 and MSv4 across the public MeasurementSet API.** Accept either format
   where the operation and metadata permit it, let callers select the format of
   new stores, preserve the format of in-place updates, and report information
   lost in conversion. Check the
   [format matrix](docs/python/measurement-sets.md#python-format-support) for
   current task and tool limits.
3. **Core casacore and CASA capabilities in Rust with interoperable files.**
   Provide idiomatic Rust APIs and verify exchange with casacore C++ and
   XRADIO. See [scientific acceptance and interoperability tests](TESTING.md).

### Try a CASA Guide

The [1.1 tutorial index](tutorials/README.md) links all 27 executable Python
scripts with notebook cells (20 from 1.0 plus 7 Phase-1.1 guides), from the
first ALMA image to VLA calibration, spectral-line imaging, and polarization.
See the [comparison notes](docs/tutorial-parity/1.1-rc1.md) for unsupported
steps and differences from CASA, and the
[1.1 RC1 tutorial comparison report](https://github.com/bglenden/casa-rs/blob/eb092747a2aed5d8a7d8f8145851776beb634eb3/docs/tutorial-parity/artifacts/1.1-rc1/comparison.md)
for per-guide verdicts, timings, and side-by-side plots.

After [installing the Python package and measures data](docs/install.md),
try the ALMA disk simulation. It uses two inputs included in the checkout.
From the repository root, prepare a fresh directory for each run. The
guide overwrites products in its working directory.

```sh
mkdir -p target
work="$(mktemp -d "$PWD/target/disk.XXXXXXXX")"
cp libs/casacore/casa-images/tests/data/ppdisk672_GHz_50pc.fits "$work/"
cp libs/casa/casa-simulation/tests/data/readantenna/alma.out20.cfg "$work/"
guide="$PWD/tutorials/sim_alma_ppdisk.py"
```

Run the script with `(cd "$work" && python "$guide")`. For a notebook,
install Jupytext and use `jupytext --to ipynb --output "$work/disk.ipynb" "$guide"`
in the same shell. Start the notebook in `$work` with the same Python
environment so it can find the model and antenna configuration.

### Deliberate limits

- The 1.1 release targets headless workflows. MPI, HPG and interactive
  GUI operation are outside the [product scope](docs/adr/0017-python-first-surface.md).
  Use Python to render or inspect plot data.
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
  and conversion policy. See the
  [storage backlog](https://github.com/bglenden/casa-rs/issues/12).
- Deprecated or superseded CASA tasks (`uvcontsub_old`, `cvel`, `exportuvfits`),
  Multi-MS/MPI cluster tasks (`partition`, `listpartition`, `virtualconcat`,
  `testconcat`), interactive shell/lock utilities (`clearstat`, `rmtables`),
  and legacy/niche importers or internal C++ plumbing are omitted by design.
  See the complete compatibility inventory for
  [unimplemented CASA tasks](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#unimplemented-casa-tasks)
  and
  [unimplemented CASA tools](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#unimplemented-casa-tools)
  (with per-item reasons), or
  [open an issue](https://github.com/bglenden/casa-rs/issues) if you need one
  added.

## Installation

Prebuilt Python wheels target macOS on Apple silicon and Linux x86_64. See
[Install](docs/install.md) for Python wheels, Rust library usage, source
builds, and runtime data. Published wheels are attached to
[GitHub releases](https://github.com/bglenden/casa-rs/releases), and recent
release highlights are summarized in the [changelog](CHANGELOG.md).

The entire casa-rs Python runtime ships as a single self-contained wheel with
only `numpy` as a required dependency — tens of megabytes instead of CASA's
multi-hundred-megabyte distribution, with no bundled Python, Qt, or C++/Fortran
runtime stack.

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

### Mixing CASA and casa-rs

In a Python environment with both CASA and `casa-rs-python` installed, you can
mix task and tool calls in the same script by choosing where each symbol is
imported from. Because both read and write interoperable MSv2, calibration
table, and image formats on disk, you can switch calls one at a time (close any
open tool handle before modifying the same file from the other library):

```python
from casatasks import listobs
from casars.tasks import gaincal, tclean
from casatools import image
from casars.tools import table
```

## Tutorials

See [Try a CASA Guide](#try-a-casa-guide) for the bundled ALMA disk
simulation quickstart and Jupytext notebook instructions across the
[1.1 tutorial index](tutorials/README.md) (27 executable scripts: 20 from
1.0 plus 7 Phase-1.1 guides).

To compare results, follow the [paired run instructions](tutorials/README.md#compare-a-guide-with-casa)
with separate Python environments for casa-rs and CASA 6.7.6.14, and review
the [comparison notes](docs/tutorial-parity/1.1-rc1.md). The runner saves a
summary, per-product comparisons and an HTML report in the working
directory. See [#2769](https://github.com/bglenden/casa-rs/issues/2769) for
the full inventory.

## Performance

These wall times include scientific output writes. Each evidence link records
the hardware, setup, and measurement details.

| Workload | casa-rs setup | CASA | casa-rs | Evidence |
| --- | --- | ---: | ---: | --- |
| ALMA 1024² model, 256-channel visibility simulation | M2 Mac mini, Metal | 191.7 s | 11.30 s | [17.0×, simulation case 1](https://github.com/bglenden/casa-rs/pull/856) |
| VLASS 63-field 4096² AW-projection dirty image | M4 MacBook Air, CPU, four workers | 541 s | 39.5 s | [13.7×, VLASS B2](https://github.com/bglenden/casa-rs/issues/785#issuecomment-6281109988) |
| Cold-cache flux transfer on a 300,000-row calibration table | Linux x86_64 | 27.436 s | 0.603 s | [45.5×, fluxscale timing samples](resources/casa-compat/evidence/fluxscale-performance-large-cold-20261117.json) |

These results should probably be considered more advertising than
representative, and there are so many different parameter regimes that it's
hard to be authoritative in any event. (I also basically only have access to
Macs, other than low-level VMs for CI and the like.) But still, I consider any
performance slower than CASA to be a bug, so let me know if there are any areas
that need to be sped up.

## Rust libraries and contributing

Start with the generated [Rust API](https://bglenden.github.io/casa-rs/rustdoc/)
or the [architecture](docs/architecture.md) for crate boundaries. See
[TESTING.md](TESTING.md) before interpreting an imaging comparison or
benchmark, and the [release process](docs/release-process.md) for packaging.
The [documentation index](docs/README.md) links to workflows and contracts.

## License

Independently authored source is [LGPL-3.0-or-later](COPYING.LESSER).
FFTW-linked executables and Python extensions are distributed under
[GPL-3.0-or-later](COPYING). See the
[third-party notices](THIRD_PARTY_NOTICES.md) for the corresponding source.
