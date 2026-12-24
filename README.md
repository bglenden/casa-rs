# casa-rs

<!-- Truth class: current descriptive -->

Last updated: 2026-12-23 · [Changelog](CHANGELOG.md)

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

## CASA coverage

The [complete CASA task and tool tables](docs/casa-coverage.md) describe
the 1.2 development branch. Check the status of individual methods and
parameters before porting a script. An available entry point can still
have unreviewed modes. For a published wheel, use the documentation for
its [release](https://github.com/bglenden/casa-rs/releases).

## 1.2 scope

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

The [1.2 tutorial index](tutorials/README.md) links all 27 executable Python
scripts with notebook cells (20 from 1.0 plus 7 Phase-1.1 guides), from the
first ALMA image to VLA calibration, spectral-line imaging, polarization,
and ALMA total-power single-dish reduction. All 27 scripts now execute
end-to-end with zero failures and zero deferred guides. See the
[1.2 comparison notes](docs/tutorial-parity/1.2.md) for accepted
differences from CASA, and the
[1.2 tutorial comparison report](docs/tutorial-parity/artifacts/1.2/comparison.md)
for per-guide verdicts, timings, memory use, and product checks.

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

- The 1.2 release targets headless workflows. MPI, HPG and interactive
  GUI operation are outside the [product scope](docs/adr/0017-python-first-surface.md).
  Use Python to render or inspect plot data.
- MSv2 storage controls such as `tileshape` and `ddistart`, and raw
  casacore table access, apply to MSv2. MSv4 uses XRADIO data groups. Review
  [conversion losses](docs/python/measurement-sets.md#conversion-limits)
  before replacing an input.
- ASDM import covers eager fixed-field ALMA (including total-power
  single-dish imports to MSv2) and VLA observations. Lazy output, Multi-MS,
  moving fields, selected scans with system-calibration spectra, and
  total-power or BDF-flag MSv4 output are outside the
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
[1.2 tutorial index](tutorials/README.md) (all 27 executable scripts: 20
from 1.0 plus 7 Phase-1.1 guides).

To compare results, follow the [paired run instructions](tutorials/README.md#compare-a-guide-with-casa)
with separate Python environments for casa-rs and CASA 6.7.6.14, and review
the [1.2 comparison notes](docs/tutorial-parity/1.2.md) and
[full 27-guide comparison report](docs/tutorial-parity/artifacts/1.2/comparison.md).
The runner saves a summary, per-product comparisons and an HTML report in
the working directory. See [#2769](https://github.com/bglenden/casa-rs/issues/2769)
for the full inventory.

## Performance

End-to-end wall times below come from running all **27/27 executable CASA
Guides** serially against CASA 6.7.6-14 (including MS/caltable/image writes
and all 282 native PNG plots, with zero swap across every run). Full
methodology, hardware notes, product checks, and per-guide breakdowns are
in the [1.2 tutorial comparison report](docs/tutorial-parity/artifacts/1.2/comparison.md).

- **All 27/27 CASA Guides (Apple M4, 32 GB RAM):** CASA 6.7.6-14
  **79,519.55 s (22.09 h)** vs `casa-rs` 1.2 **3,584.41 s (59m 44s)** —
  **22.18× aggregate speedup**, **16.19× median per-guide speedup**
  (range **4.89×–111.33×**).
- **Progress from `casa-rs` 1.1 RC1 (26 paired guides):** **38,286.38 s
  (10.64 h) → 3,392.53 s (56m 33s)** — **11.29× aggregate** (**6.94×
  median**) faster than 1.1 RC1, with peak RSS **14.70 GB** and **0 swaps**.
- **Same-host Apple M4 subset (7 Phase-1.1 guides vs preserved M4 CASA
  oracles):** **4,826.71 s → 550.38 s** — **8.77× aggregate** (**6.52×
  median**).
- **24 GB Apple M2 Mac mini validation (heaviest VLA guides):**
  `vla_3c129_pband_continuum` finished in **1,764.36 s** (**17.18×** vs
  CASA, 0 swaps, 0 spills) and `vla_3c75_polarization` in **1,562.73 s**
  (**13.46×** vs CASA, 0 swaps).

Representative guides from the 27-guide suite (`casa-rs` 1.2 on Apple M4):

| CASA Guide | Workload | CASA 6.7.6-14 | `casa-rs` 1.1 RC1 | `casa-rs` 1.2 | vs CASA | vs 1.1 RC1 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| [`vla_3c129_pband_continuum`](docs/tutorial-parity/artifacts/1.2/comparison.md#vla_3c129_pband_continuum) | VLA P-band widefield W-stacking (`5832²`) | 30,305.57 s | 14,844.00 s | **749.65 s** | **40.43×** | **19.80×** |
| [`vla_3c75_polarization`](docs/tutorial-parity/artifacts/1.2/comparison.md#vla_3c75_polarization) | VLA full-Stokes polarization & cubes | 21,029.61 s | 8,017.54 s | **844.57 s** | **24.90×** | **9.49×** |
| [`alma_m100_data_weights`](docs/tutorial-parity/artifacts/1.2/comparison.md#alma_m100_data_weights) | ALMA multi-MS weights, `concat` & `plotms` | 5,620.51 s | 2,613.57 s | **119.76 s** | **46.93×** | **21.82×** |
| [`vla_mg0414_pband_line`](docs/tutorial-parity/artifacts/1.2/comparison.md#vla_mg0414_pband_line) | VLA P-band 466-channel spectral cube | 5,211.41 s | 4,051.32 s | **457.20 s** | **11.40×** | **8.86×** |
| [`vla_g55_imaging`](docs/tutorial-parity/artifacts/1.2/comparison.md#vla_g55_imaging) | VLA wideband multi-term mosaic (same-host M4 CASA: `1,883.50 s`) | 2,241.72 s | 880.64 s | **231.56 s** | **9.68×** | **3.80×** |
| [`alma_3c286_band6_polarization`](docs/tutorial-parity/artifacts/1.2/comparison.md#alma_3c286_band6_polarization) | ALMA Band 6 full-Stokes polarization (same-host M4 CASA: `1,516.29 s`) | 2,046.20 s | 695.41 s | **102.39 s** | **19.98×** | **6.79×** |
| [`alma_m100_band3_singledish`](docs/tutorial-parity/artifacts/1.2/comparison.md#alma_m100_band3_singledish) | ALMA 9-EB total-power single-dish reduction (same-host M4 CASA) | 1,128.93 s | Deferred | **191.88 s** | **5.88×** | – |
| [`sim_vla_ppdisk`](docs/tutorial-parity/artifacts/1.2/comparison.md#sim_vla_ppdisk) | VLA multi-configuration disk simulation | 612.20 s | 248.22 s | **30.45 s** | **20.11×** | **8.15×** |
| [`alma_automasking_twhya`](docs/tutorial-parity/artifacts/1.2/comparison.md#alma_automasking_twhya) | ALMA TW Hya automask CLEAN & restart | 527.70 s | 22.94 s | **4.74 s** | **111.33×** | **4.84×** |
| [`alma_first_look_selfcal`](docs/tutorial-parity/artifacts/1.2/comparison.md#alma_first_look_selfcal) | ALMA continuum self-calibration & imaging | 490.97 s | 771.41 s | **13.51 s** | **36.34×** | **57.10×** |

For continuity with the 1.1 release record, the 26 archived CASA 6.7.6-14
timings above were measured primarily on an Apple M2 Mac mini while `casa-rs`
1.2 ran on Apple M4; see the same-host M4 table and 24 GB M2 Mac mini
comparisons in the [1.2 comparison report](docs/tutorial-parity/artifacts/1.2/comparison.md)
for hardware-controlled figures. There are so many parameter regimes that no
single benchmark suite covers everything (and I still basically only have
access to Macs, other than CI VMs for Linux x86_64). Still, I consider any
workload slower than CASA to be a bug, so please open an issue if you hit one.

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
