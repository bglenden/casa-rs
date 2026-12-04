# Install

Prebuilt Python wheels are attached to
[GitHub releases](https://github.com/bglenden/casa-rs/releases). The
[release workflow](https://github.com/bglenden/casa-rs/blob/main/.github/workflows/python-release.yml)
builds wheels for CPython 3.10–3.12 on macOS arm64 and Linux x86_64. Linux
wheels from 1.0.0-rc1 target glibc 2.17 (`manylinux2014`) as their baseline.
Use a native interpreter with `venv` support.

## Choose an installation

Options are listed from simplest setup to most hands-on:

1. **CASA-like Python user** — You want to run Python scripts or notebooks with
   `casars.tasks` and `casars.tools` (or mix them with CASA in an existing
   Python environment). Start with
   [Install a Python wheel](#install-a-python-wheel).
2. **Prerelease tester** — You want to try a release candidate alongside a
   stable install without disturbing your working environment. See
   [Install a release candidate side by side](#install-a-release-candidate-side-by-side).
3. **Rust developer** — You want to write your own Rust programs using
   `casa-tables`, `casa-ms`, `casa-images`, `casa-imaging`, or other `casa-*`
   crates. See
   [Use the Rust libraries in your own project](#use-the-rust-libraries-in-your-own-project).
4. **Contributor or custom source build** — You want to track `main`, modify
   `casa-rs`, install an editable Python build, compile for a platform without
   prebuilt wheels, or build the internal zero-Python CLI executables for
   specialized shell/HPC or low-memory imaging workflows. See
   [Build from source](#build-from-source).

Tasks that perform astronomical conversions also need a measures data tree; see
[Measures data and antenna configurations](#measures-data-and-antenna-configurations).

## Install a Python wheel

Best if you want the CASA Python experience. The Python package runs all tasks
and tools in process, and installs into any compatible virtual environment
(including one that already has `casatasks` and `casatools`).

Download the matching wheel for your platform and Python version from
[GitHub releases](https://github.com/bglenden/casa-rs/releases), install it
in an activated virtual environment, and install the CASA measures data tree
if you do not already have one under `~/.casa/data`:

```bash
python -m pip install --prefer-binary /path/to/casa_rs_python.whl
casars-update-measures
python -c 'import casars; print(casars.__version__)'
```

Use the wheel's actual filename from the release assets. If you already have
CASA installed with measures data under `~/.casa/data` (or pointed to by
`CASA_RS_MEASURESPATH`), you can skip `casars-update-measures`. See the
[Python guide](python/index.md) for plotting extras and examples.

## Install a release candidate side by side

Best if you want to test a prerelease without changing your stable Python
environment.

Create a separate virtual environment and install the prerelease wheel from
[GitHub releases](https://github.com/bglenden/casa-rs/releases):

```bash
python3.12 -m venv ~/venvs/casars-rc
source ~/venvs/casars-rc/bin/activate
python -m pip install --prefer-binary /path/to/casa_rs_python.whl
python -c 'import casars; print(casars.__version__)'
```

Switch back to your stable release at any time by activating your stable
virtual environment instead.

## Use the Rust libraries in your own project

Best if you are writing your own Rust programs against the `casa-*` crates
(for example `casa-tables`, `casa-ms`, `casa-images`, `casa-calibration`, or
`casa-imaging`).

The crates are not published on crates.io yet. Add the ones you need to your
`Cargo.toml` as Git dependencies pinned to a release tag from
[GitHub releases](https://github.com/bglenden/casa-rs/releases) (or as `path`
dependencies against a local checkout):

```toml
[dependencies]
casa-tables = { git = "https://github.com/bglenden/casa-rs", tag = "v0.27.0" }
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

With `casa-rs-python` installed, fetch or refresh the tree (including
ephemerides, current IERS Earth orientation tables, and `alma/simmos` antenna
configurations for simulation) using `casars-update-measures`:

```bash
casars-update-measures
```

To install into a custom directory instead of `~/.casa/data`:

```bash
casars-update-measures --data-dir /path/to/measures-data
export CASA_RS_MEASURESPATH=/path/to/measures-data
```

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
