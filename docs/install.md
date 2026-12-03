# Install

`casa-rs` supports an installer-driven suite install on macOS `arm64` and
Linux `x86_64`.

The installer published with each release:

1. downloads the matching suite bundle
2. installs it into a versioned suite root
3. creates a suite-local Python environment from the bundled wheel
4. updates the stable/rc channel links, and links the suite's task
   executables into `~/.local/bin`

That keeps the task executables and the Python package behaving as one
installed suite: the suite's Python starts the executables in its own
suite's `bin/`.

## macOS prerequisites

Install the Apple command-line tools and a supported Python:

```bash
xcode-select --install
python3 --version
```

Release wheels are built for Python 3.10, 3.11 and 3.12.

## Linux prerequisites

Linux suites from 1.0.0-rc1 are built for `x86_64` with glibc 2.17 or newer.
The bundled release wheels support CPython 3.10, 3.11 and 3.12. The installer
also needs that interpreter's `venv` support.

## Install a stable release

Choose a published stable version from the
[releases page](https://github.com/bglenden/casa-rs/releases) and set `version`
to its tag without the leading `v`.

```bash
: "${version:?Set version to a published stable version without the leading v}"
curl -fsSL "https://github.com/bglenden/casa-rs/releases/download/v${version}/install-casa-rs.sh" \
  -o install-casa-rs.sh &&
  bash install-casa-rs.sh --version "$version" --python python3.12
```

That creates:

- `~/.local/opt/casa-rs/<version>`
- `~/.local/opt/casa-rs/stable`
- `~/.local/opt/casa-rs/current`
- for each task executable in the suite's `bin/`, such as `calibrate`,
  `msexplore`, `imexplore`, `mstransform` and `casars-imager`:
  `~/.local/bin/<command>` and `~/.local/bin/<command>-stable`

`feather`, `immath` and `impv` are not linked into `~/.local/bin`, and there
is no `split` command: they are CASA names that are also system commands
(`split` is a coreutil) or generic words. Run split as `mstransform split`;
Python starts all of them from the suite's `bin/`. A link in `~/.local/bin`
that points into the install root but no longer resolves, such as one to a
command a newer suite does not have, is removed. A file of your own, or a
link elsewhere, already at one of these names is left in place, and the
installer says so.

## Install a release candidate side by side

Choose an available prerelease from the
[releases page](https://github.com/bglenden/casa-rs/releases) and set `version`
to its tag without the leading `v`. The installer updates the `rc` channel
links and preserves `current` by default.

```bash
: "${version:?Set version to a published release candidate without the leading v}"
curl -fsSL "https://github.com/bglenden/casa-rs/releases/download/v${version}/install-casa-rs.sh" \
  -o install-casa-rs.sh &&
  bash install-casa-rs.sh --version "$version" --python python3.12
```

That creates:

- `~/.local/opt/casa-rs/<version>`
- `~/.local/opt/casa-rs/rc`
- `~/.local/bin/<command>-rc` for each command, such as
  `~/.local/bin/calibrate-rc`

If you want the RC install to become the default suite immediately, add
`--activate`.

## Put the suite on PATH

The installer links the suite's commands into `~/.local/bin`. Add that
directory to your shell startup file such as `~/.zshrc`:

```bash
export PATH="$HOME/.local/bin:$PATH"
```

Reload the shell:

```bash
source ~/.zshrc
```

## Use Python from the suite

Activate the suite-local virtual environment:

```bash
source "$HOME/.local/opt/casa-rs/current/python/bin/activate"
python -c "import casars; print(casars.__version__)"
```

The Python environment runs tasks through its installed `casars._core`
extension. A wheel installed with pip provides the same `casars.tasks` and
`casars.tools` APIs. When installing a downloaded wheel directly on an older
Linux system, use `python -m pip install --prefer-binary <wheel>` to prefer
a compatible NumPy wheel. The standalone CLI executables are available in the
suite bundle.

## Stable and RC installs

Stable releases and release candidates can live on the same machine at the same
time. The installed layout is:

```text
~/.local/opt/casa-rs/<version>/
  bin/                  (every task executable of the catalog)
  python/               (the suite's virtual environment)
  wheels/
  bundle-manifest.json
~/.local/opt/casa-rs/stable -> ~/.local/opt/casa-rs/<stable-version>
~/.local/opt/casa-rs/rc -> ~/.local/opt/casa-rs/<rc-version>
~/.local/opt/casa-rs/current -> ~/.local/opt/casa-rs/<version>
~/.local/bin/
  calibrate -> ~/.local/opt/casa-rs/current/bin/calibrate
  calibrate-stable -> ~/.local/opt/casa-rs/stable/bin/calibrate
  calibrate-rc -> ~/.local/opt/casa-rs/rc/bin/calibrate
  ...                   (the same links for each executable in bin/,
                         except feather, immath and impv)
```

Switch the default suite by repointing `~/.local/opt/casa-rs/current`,
re-running the installer with `--activate`, or keep multiple installs in place
and select one by activating that suite's Python virtual environment or
running its versioned command links.

## Build from source

If you are working from a checkout instead of a published release asset, install
Rust and build locally:

```bash
curl https://sh.rustup.rs -sSf | sh
source "$HOME/.cargo/env"
cargo build --release --workspace --bins
```

Use `pip install -e frontends/casars-python` to build and install the native
Python extension from a working checkout.

To package a local release-style bundle, run:

```bash
scripts/build-python-dist.sh dist/python
scripts/package-suite-bundle.sh \
  --version "$(sed -n 's/^version = \"\\(.*\\)\"/\\1/p' Cargo.toml | head -n 1)" \
  --platform "$(scripts/install-suite.sh --print-platform)" \
  --bin-dir target/release \
  --wheel-dir dist/python \
  --out-dir dist/python
```

To build, bundle, and install the current checkout in one step, run:

```bash
just install-local
```

`just install-local` runs `just install-local-suite`. Use `--force` for an
ad-hoc reinstall of the same checkout version:

```bash
just install-local -- --force
```

To install a published release suite without rebuilding the checkout or
rerunning release verification gates, run:

```bash
just install-release 0.17.0
```
