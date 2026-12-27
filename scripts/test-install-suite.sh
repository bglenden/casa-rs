#!/usr/bin/env bash

set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/test-install-suite.sh [--hide-checkout]

Builds the suite's release binaries and wheel, packages and installs the
suite into a temporary root, and checks the installed suite from outside the
checkout: the commands on PATH (never split, feather, immath or impv), every
executable's discovery, and a task run from its command and from the
suite's Python after the CLI commands have been hidden.

--hide-checkout moves the source checkout aside while the installed suite is
checked, and back afterwards, so nothing the suite runs can reach it.
A working checkout is left in place without this option.
EOF
}

hide_checkout="false"
case "${1:-}" in
  "") ;;
  --hide-checkout) hide_checkout="true" ;;
  -h|--help) usage; exit 0 ;;
  *) usage >&2; exit 2 ;;
esac

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"
export CARGO_INCREMENTAL=0

python_bin="$("$repo_root/scripts/resolve-python.sh" 3.10)"
tmp_root="$(mktemp -d)"
hidden_root="$repo_root.hidden-for-suite-test"
cleanup() {
  if [[ -d "$hidden_root" && ! -e "$repo_root" ]]; then
    mv "$hidden_root" "$repo_root"
  fi
  rm -rf "$tmp_root"
}
trap cleanup EXIT

install_root="$tmp_root/install-root"
bin_dir="$tmp_root/bin"

version="$(
  sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -n 1
)"
[[ -n "$version" ]] || {
  echo "test-install-suite.sh: failed to determine workspace version" >&2
  exit 1
}
channel="stable"
if [[ "$version" == *-rc* ]]; then
  channel="rc"
fi

# What the checks need from the checkout, copied out before it is hidden.
suite_binaries=()
while read -r binary; do
  suite_binaries+=( "$binary" )
done < <(scripts/list-suite-binaries.py)
work="$tmp_root/work"
mkdir -p "$work" "$bin_dir"
tar -xzf libs/casacore/casa-ms/tests/fixtures/mssel_test_small.ms.tgz -C "$work"
cp scripts/install-suite.sh "$tmp_root/install-suite.sh"
# A link an older suite left for the retired casars launcher, and a user's
# own command with a suite command's name, which the installer must keep.
ln -s "$install_root/current/bin/casars" "$bin_dir/casars"
printf '#!/bin/sh\necho my imregrid\n' > "$bin_dir/imregrid"
chmod +x "$bin_dir/imregrid"

echo "==> Installing the local suite with an explicit Python and relative paths"
# The selected interpreter must override the build's environment, too.
relative_root="$("$python_bin" -c 'import os, sys; print(os.path.relpath(sys.argv[1]))' "$tmp_root")"
PYTHON_BIN="$tmp_root/missing-python" scripts/install-local-suite.sh \
  --python "$python_bin" \
  --install-root "$relative_root/install-root" \
  --bin-dir "$relative_root/bin" \
  --activate

if [[ "$hide_checkout" == "true" ]]; then
  echo "==> Hiding the checkout at $hidden_root"
  mv "$repo_root" "$hidden_root"
fi
cd "$tmp_root"

echo "==> Checking that failed installations leave the old commands and Python usable"
reject_install() {
  local root="$1" expected="$2"
  if PIP_NO_INDEX=1 ./install-suite.sh --bundle incompatible.tar.gz --python "$python_bin" \
      --install-root "$root" --bin-dir bin --force >reject.log 2>&1; then
    echo "test-install-suite.sh: accepted an unusable bundle" >&2
    exit 1
  fi
  grep -F "$expected" reject.log || { cat reject.log >&2; exit 1; }
}
mkdir -p incompatible/bin incompatible/wheels
cp "$install_root/$version/bundle-manifest.json" incompatible/
tar -czf incompatible.tar.gz incompatible
reject_install ./install-root "no bundled wheel matched interpreter tag"

# Match the interpreter tag but leave the wheel empty so pip rejects it
# after the new version directory and venv have been created.
for wheel in "$install_root/$version/wheels/"*.whl; do
  touch "incompatible/wheels/${wheel##*/}"
done
tar -czf incompatible.tar.gz incompatible
# Model an incomplete Python installation without the venv entry point.
mkdir -p incomplete/venv
touch incomplete/venv/__init__.py
PYTHONPATH="$tmp_root/incomplete" reject_install ./install-root "venv.__main__"
reject_install ./install-root "is invalid"
reject_install ./fresh "is invalid"
test ! -e "fresh/$version"

cd "$work"
# The installed suite runs with no override, suite root or cargo setting.
for variable in $(compgen -e); do
  case "$variable" in
    CASARS_*|CARGO_TARGET_DIR) unset "$variable" ;;
  esac
done

echo "==> Verifying the commands on PATH"
[[ ! -e "$bin_dir/casars" && ! -L "$bin_dir/casars" ]] || {
  echo "test-install-suite.sh: the stale casars link was kept" >&2
  exit 1
}
for binary in "${suite_binaries[@]}"; do
  installed="$install_root/$version/bin/$binary"
  test -x "$installed"
  "$installed" --protocol-info >/dev/null
  case "$binary" in
    split|feather|immath|impv)
      for link in "$bin_dir/$binary" "$bin_dir/$binary-$channel"; do
        [[ ! -e "$link" && ! -L "$link" ]] || {
          echo "test-install-suite.sh: $link shadows a system command or generic word" >&2
          exit 1
        }
      done
      ;;
    imregrid)
      [[ "$("$bin_dir/imregrid")" == "my imregrid" ]] || {
        echo "test-install-suite.sh: the installer replaced a user's own imregrid" >&2
        exit 1
      }
      "$bin_dir/$binary-$channel" --protocol-info >/dev/null
      ;;
    *)
      "$bin_dir/$binary" --protocol-info >/dev/null
      "$bin_dir/$binary-$channel" --protocol-info >/dev/null
      ;;
  esac
done

echo "==> Running a task from its command"
"$bin_dir/flagmanager" --vis mssel_test_small.ms --mode list > flagmanager.txt
grep -q '"name": "main"' flagmanager.txt
# The command line records Last in its workspace.
test -f .casa-rs/parameters/flagmanager/last-successful.toml

echo "==> Verifying installed Python package with CLI commands unavailable"
mv "$install_root/$version/bin" "$install_root/$version/bin-hidden-for-test"
"$install_root/$version/python/bin/casars-update-measures" --help >/dev/null
no_cli_path="$tmp_root/no-commands"
mkdir "$no_cli_path"
PATH="$no_cli_path" "$install_root/$version/python/bin/python" -I - "${suite_binaries[@]}" <<'PY'
import inspect
import pathlib
import shutil
import sys

import casars
from casars import tasks
from casars.parameters import TaskParameters

assert casars.__version__
assert all(shutil.which(binary) is None for binary in sys.argv[1:])
for name in ("calibrate", "importvla", "msexplore", "tclean", "immoments", "impv", "imsubimage", "immath", "exportfits", "importfits"):
    assert callable(getattr(tasks, name))
assert "vis" in inspect.signature(tasks.calibrate).parameters
assert TaskParameters.defaults("calibrate").surface == "calibrate"

completion = tasks.run("flagmanager", vis="mssel_test_small.ms", mode="list")
assert completion.successful, completion.describe()
# The CASA-signature wrapper returns CASA's value: no saved versions, and
# the MeasurementSet's absolute path.
ms = str(pathlib.Path("mssel_test_small.ms").resolve())
assert tasks.flagmanager(vis="mssel_test_small.ms", mode="list") == {"MS": ms}
PY

echo "==> Suite install smoke test completed"
