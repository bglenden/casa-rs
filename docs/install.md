# Install

The [release workflow](https://github.com/bglenden/casa-rs/blob/main/.github/workflows/python-release.yml)
publishes Python wheels on [GitHub releases](https://github.com/bglenden/casa-rs/releases)
for CPython 3.10–3.12 on macOS 11 or newer on Apple silicon and on
Linux x86_64 with glibc 2.17 or newer. Use a native interpreter with
`venv` support. We recommend Python 3.12 for new environments. Python
3.10 wheels support existing environments, but upstream Python
[security updates ended on 1 October 2026](https://peps.python.org/pep-0619/).

## Choose an installation

- [Install a Python wheel](#install-a-python-wheel) to run scripts or
  notebooks with `casars.tasks` and `casars.tools`.
- [Use the Rust libraries](#use-the-rust-libraries-in-your-own-project) in
  your own Rust program.
- [Build from source](#build-from-source) to track `main`,
  use a platform without wheels, or build the standalone CLI.

Tasks that perform astronomical conversions also need a measures data tree; see
[Measures data and antenna configurations](#measures-data-and-antenna-configurations).

## Install a Python wheel

These commands install the
[1.2 RC3](https://github.com/bglenden/casa-rs/releases/tag/v1.2.0-rc3)
wheel in a new environment. Pip selects the wheel for your platform.

```bash
python3.12 -m venv ~/venvs/casars-1.2-rc3
source ~/venvs/casars-1.2-rc3/bin/activate
python -m pip install --prefer-binary --only-binary=casa-rs-python \
  --find-links https://github.com/bglenden/casa-rs/releases/expanded_assets/v1.2.0-rc3 \
  'casa-rs-python==1.2.0rc3'
python -c 'import casars; print(casars.__version__, casars.__file__)'
```

Check that the version is `1.2.0rc3` and the path is inside the new environment.
For plotting, use `'casa-rs-python[plot]==1.2.0rc3'` in the same install command.
Set up [measures data](#measures-data-and-antenna-configurations) before
running tasks that need astronomical conversions.

**Check older Boolean tables before editing.** Releases before 1.1.1 and
1.2.0-rc1 can read or write incorrect values in fixed-shape Boolean arrays
stored with the Direct option in `StManAipsIO`. Ordinary tiled and indirect
MeasurementSet flags are unaffected. **Keep the originals, avoid in-place
edits and recreate affected tables from the source data.** When two layouts
fit the same bytes, 1.2.0-rc2 and later use CASA's interpretation. The original flags
cannot always be recovered automatically.

### Switch versions and roll back

GitHub removes superseded RC downloads when a newer candidate or the
final release of the same version is published. Keep the wheel if you
need that exact build. The original [Git tags](https://github.com/bglenden/casa-rs/tags)
remain available for [source builds](#build-from-source).

Keep your previous environment and data. Use a separate environment
for each version and try tasks on copies of your data. To switch back,
run `deactivate`, reactivate your previous environment and verify the
loaded package with `python -c 'import casars; print(casars.__version__, casars.__file__)'`.
Switching Python environments leaves changes to on-disk data in place.

Keep a copy of saved [task profiles](task-parameters.md#sparse-toml-format)
with the version that created them. If a command rejects a profile version,
start from its current template and copy over the settings you need.

See the [Python guide](python/index.md) for plotting extras and examples.

## Use the Rust libraries in your own project

Best if you are writing your own Rust programs against the `casa-*` crates
(for example `casa-tables`, `casa-ms`, `casa-images`, `casa-calibration`, or
`casa-imaging`).

The crates are not published on crates.io yet. Use Git dependencies pinned to
a tag or commit, or `path` dependencies against a local checkout. For 1.2 RC3,
you can pin to its tag in `Cargo.toml`.

```toml
[dependencies]
casa-tables = { git = "https://github.com/bglenden/casa-rs", tag = "v1.2.0-rc3" }
```

Use [Rust](https://rustup.rs/) at least as recent as the workspace
[`rust-version`](https://github.com/bglenden/casa-rs/blob/main/Cargo.toml).
Pure-Rust crates such as `casa-tables` need no extra system libraries. Crates
that read FITS files (`casa-images`, `casa-ms`) need a C/C++ toolchain and
CMake, and crates that use `casa-fft` (imaging, calibration, simulation, image
analysis, MS transform, and single-dish) also need `pkg-config` and the
single- and double-precision FFTW development libraries with thread support
(see [Build from source](#build-from-source) for system packages).

Browse the [Rust API reference](rust-api.md) and
[architecture](architecture.md) to choose crates.

## Build from source

Best if you want to modify `casa-rs`, build the latest `main` branch, run an
editable Python installation, build on a platform without prebuilt wheels, or
build the internal zero-Python CLI executables.

Install [Rust](https://rustup.rs/) at least as recent as the workspace
[`rust-version`](https://github.com/bglenden/casa-rs/blob/main/Cargo.toml),
a C/C++ toolchain, CMake, `pkg-config`, and the single- and double-precision
FFTW development libraries with thread support. On macOS,
`xcode-select --install` supplies the toolchain and
`brew install cmake fftw pkg-config` supplies the libraries and tools (add
`just` if you use the repository's `justfile` recipes). On Debian or Ubuntu,
use `build-essential cmake libfftw3-dev pkg-config` plus
`python3-dev python3-venv` for the Python package.

### Editable Python build

From the checkout root, in an activated virtual environment:

```bash
python -m pip install -e 'frontends/casars-python[plot]'
```

Maintainers use the
[release workflow](https://github.com/bglenden/casa-rs/blob/main/.github/workflows/python-release.yml)
and its SIMD FFTW recipe for packaged wheels and comparable performance runs.

### Zero-Python CLI executables (custom build)

The standalone task executables in `frontends/casars-cli` are maintained for
internal testing and benchmarking rather than shipped as prebuilt release
bundles. If you specifically want zero-Python shell/HPC invocation (for
example, running a task from a batch script with TOML parameter profiles) or
want `casars-imager` with its OS-returning allocator for tight-memory imaging
runs, you can build them from a source checkout:

```bash
cargo build --release -p casars-cli --bin casars-imager
```

Omit `--bin casars-imager` to build all CLI task executables into
`target/release/`. See [task parameters](task-parameters.md) for the CLI
options and TOML profile syntax.

## Measures data and antenna configurations

Tasks that perform astronomical conversions use a CASA measures data tree.
`casa-rs` looks in `CASA_RS_MEASURESPATH` when set and otherwise falls back to
`~/.casa/data`. It never downloads data silently at runtime.

Starting with `casa-rs-python` 1.0.0rc1, you can fetch or refresh the tree (including
ephemerides, current IERS Earth orientation tables, and `alma/simmos` antenna
configurations for simulation) using `casars-update-measures`:

```bash
casars-update-measures
```

The updater accepts a new or empty directory or a tree it previously
installed. Use CASA’s updater for a directory that CASA manages. To install
a separate tree for casa-rs, run:

```bash
casars-update-measures --data-dir "$HOME/.casa-rs/data"
export CASA_RS_MEASURESPATH="$HOME/.casa-rs/data"
```

On refresh, the command prints the location of the previous tree. It retains
the whole tree, including any local antenna configurations or other edits.
Copy any local files you still need before removing that previous tree.

The same updater is available from Python as
`casars.measures.update_measures()`.

From a Rust-only source checkout without Python, run the `casa-measures`
example instead:

```bash
cargo run -p casa-measures --features update --example update_measures -- \
  --data-dir /path/to/measures-data
export CASA_RS_MEASURESPATH=/path/to/measures-data
```

If you reuse a compact measures snapshot that omits `alma/simmos`, pass an
explicit antenna configuration path to simulation tasks or copy `alma/simmos`
from the
[CASA runtime data archives](https://casa.nrao.edu/download/casaconfig/data/)
into the measures data root.

## Offline VLA antenna-position baseline archive

Automatic VLA antenna-position lookup (`gencal(caltype="antpos")` with an empty
`antenna`) normally queries the NRAO baseline-correction web archive
(`evlais_blines.cgi`) for every year from 2010 through the current year. To run
offline or during NRAO outages, point `CASA_RS_VLA_ANTPOS_DIR` at a local
directory containing contiguous yearly archive snapshots (`2010.htm`,
`2011.htm`, ...; `.htm`, `.html`, or `.txt` files):

```bash
export CASA_RS_VLA_ANTPOS_DIR=/path/to/vla-blines
```

When set, `casa-rs` reads the local yearly files without making network requests
and reports an error if the directory is unreadable, missing a year, or stops
before the observation's year.
