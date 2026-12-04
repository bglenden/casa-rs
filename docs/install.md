# Install

Choose a bundle and interpreter from the
[release assets](https://github.com/bglenden/casa-rs/releases). The suite
includes the standalone commands and a virtual environment for its wheel.
The [release workflow](https://github.com/bglenden/casa-rs/blob/main/.github/workflows/python-release.yml)
builds wheels for CPython 3.10–3.12 on macOS arm64 and Linux x86_64. Linux
release bundles from 1.0.0-rc1 use glibc 2.17 as their baseline. Use a native
interpreter with `venv` support.

## Install a stable release

Set `version` to a published release tag without its leading `v`:

```bash
: "${version:?Set version to a published release number without the leading v}"
curl -fsSL "https://github.com/bglenden/casa-rs/releases/download/v${version}/install-casa-rs.sh" \
  -o install-casa-rs.sh &&
  bash install-casa-rs.sh --version "$version" --python python3.12
```

Add `~/.local/bin` to your shell's `PATH` and activate the installed Python
environment. The following commands print the executable and package versions:

```bash
export PATH="$HOME/.local/bin:$PATH"
source "$HOME/.local/opt/casa-rs/current/python/bin/activate"
calibrate --protocol-info
python -c 'import casars; print(casars.__version__)'
```

The installer keeps existing files and links that point outside its suite.
Use `mstransform split` for the CASA split task. Run the standalone
`feather`, `immath` and `impv` executables from the suite's `bin/`
directory when you need their CLI.

On macOS, use the terminal installer above. Gatekeeper can refuse a
release executable extracted from a browser-downloaded archive.

## Install a release candidate side by side

Use the same command with the published prerelease tag. Stable installs
normally select `current`; RC installs collect under `rc`. Both keep version
directories under `~/.local/opt/casa-rs/`. Pass `--activate` at install time
to select the RC as the default, or try it explicitly:

```bash
calibrate-rc --protocol-info
source "$HOME/.local/opt/casa-rs/rc/python/bin/activate"
python -c 'import casars; print(casars.__version__)'
```

Use `msexplore-stable` and the `stable/python/bin/activate` script to use the
stable channel. To roll back the default commands, point `current` to an
already installed version and activate its Python environment again:

```bash
suite_root="$HOME/.local/opt/casa-rs"
: "${previous_version:?Set previous_version to an installed suite version}"
test -x "$suite_root/$previous_version/bin/msexplore" &&
  ln -sfn "$suite_root/$previous_version" "$suite_root/current" &&
  . "$suite_root/current/python/bin/activate"
```

## Python wheel only

For Python tasks and tools, you can install the matching downloaded wheel in
an existing virtual environment. The Python package runs tasks in process.
For the standalone commands, install the suite.

```bash
python -m pip install --prefer-binary /path/to/casa_rs_python.whl
```

Use the wheel's actual filename from the release assets. See the
[Python guide](python/index.md) for plotting extras and examples.

## Build from source

Install [Rust](https://rustup.rs/) at least as recent as the workspace
[`rust-version`](https://github.com/bglenden/casa-rs/blob/main/Cargo.toml),
a C/C++ toolchain, `pkg-config`, the single- and double-precision FFTW
development libraries with thread support, and `just`. On macOS,
`xcode-select --install` supplies the toolchain and
`brew install fftw pkg-config just` supplies the libraries and tools.
On Debian or Ubuntu, use `build-essential libfftw3-dev pkg-config` plus
`python3-dev python3-venv` for the Python package.

From the checkout root:

```bash
just install-local
```

For an editable Python build in an activated virtual environment, run
`python -m pip install -e 'frontends/casars-python[plot]'`. Maintainers use the
[release workflow](https://github.com/bglenden/casa-rs/blob/main/.github/workflows/python-release.yml)
and its SIMD FFTW recipe for packaged artifacts and comparable performance runs.

## Measures data and antenna configurations

Tasks that perform astronomical conversions use a CASA measures data tree.
Set `CASA_RS_MEASURESPATH` to its root, or install the data under
`~/.casa/data`. The code opens an existing runtime. From a source checkout,
the updater can fetch or refresh the tree:

```bash
cargo run -p casa-measures --features update --example update_measures -- \
  --data-dir /path/to/measures-data
export CASA_RS_MEASURESPATH=/path/to/measures-data
```

For simulation, pass an explicit antenna configuration path or put the
`alma/simmos` directory from the
[CASA runtime data archives](https://casa.nrao.edu/download/casaconfig/data/)
under the measures data root. The compact measures snapshot omits those
files.
