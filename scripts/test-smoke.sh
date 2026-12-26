#!/usr/bin/env bash

set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"
export CARGO_INCREMENTAL=0

python_bin="$("$repo_root/scripts/resolve-python.sh" 3.10)"
tmp_root="$(mktemp -d)"
trap 'rm -rf "$tmp_root"' EXIT

wheel_venv="$tmp_root/wheel-venv"
wheelhouse="$tmp_root/wheelhouse"

echo "==> Building calibrate binary for wheel smoke checks"
cargo build -q -p casars-cli --bin calibrate

echo "==> Building distributable casars wheel"
mkdir -p "$wheelhouse"
"$python_bin" -m pip wheel --no-deps --wheel-dir "$wheelhouse" frontends/casars-python
wheel_path="$(find "$wheelhouse" -maxdepth 1 -name 'casa_rs_python-*.whl' | head -n 1)"
[[ -n "$wheel_path" ]] || {
  echo "failed to locate built casa-rs-python wheel" >&2
  exit 1
}

echo "==> Installing wheel into a clean environment and running smoke checks"
"$python_bin" -m venv "$wheel_venv"
"$wheel_venv/bin/python" -I -m pip install "$wheel_path"
"$wheel_venv/bin/python" -I - <<'PY'
import inspect
import casars
from casars import tasks
from casars.parameters import TaskParameters

assert not hasattr(casars, "Image")
assert not hasattr(casars, "Table")
assert callable(casars.tools.image)
assert callable(casars.tools.table)
assert casars.__version__

assert callable(tasks.calibrate)
assert "vis" in inspect.signature(tasks.calibrate).parameters
assert TaskParameters.defaults("calibrate").surface == "calibrate"
PY

echo "==> Running Rust demo examples"
cargo run -p casa-aipsio --example t_aipsio
cargo run -p casa-tables --example t_table
