#!/usr/bin/env bash

set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 <wheel-or-sdist> <expected-python-version>" >&2
  exit 2
fi

repo_root="$(cd "$(dirname "$0")/.." && pwd)"

# pip rebuilds metadata when it turns an sdist into a wheel. Check the
# published PKG-INFO as well as the installed version below.
if [[ "$1" == *.tar.gz ]]; then
  python3.12 -I - "$1" "$2" <<'PY'
from email.parser import BytesHeaderParser
import sys
import tarfile

with tarfile.open(sys.argv[1]) as archive:
    info = archive.extractfile(f"casa_rs_python-{sys.argv[2]}/PKG-INFO")
    versions = BytesHeaderParser().parse(info).get_all("Version")
    assert versions == [sys.argv[2]], ("PKG-INFO", versions, sys.argv[2])
PY
fi

tmp_root="$(mktemp -d)"
trap 'rm -rf "$tmp_root"' EXIT
python_bin="$tmp_root/venv/bin/python"

"${PYTHON_BIN:-python}" -m venv "$tmp_root/venv"
"$python_bin" -m pip install --prefer-binary "$1"

measures_root="$tmp_root/casa-measures"
# Prepare the fixture with the release tooling's Python 3.12. Older patch
# releases of Python 3.10 lack the tarfile data filter used by the installer.
python3.12 "$repo_root/scripts/install-measures-snapshot.py" "$measures_root"
mkdir "$tmp_root/work" "$tmp_root/no-commands"
tar -xzf "$repo_root/libs/casacore/casa-ms/tests/fixtures/mssel_test_small.ms.tgz" -C "$tmp_root/work"
cd "$tmp_root/work"

# Run the packaged task from an empty workspace apart from the fixture, with
# its own measures runtime and no CLI or Cargo commands available.
PATH="$tmp_root/no-commands" CARGO_TARGET_DIR="$tmp_root/no-commands" \
  CASA_RS_MEASURESPATH="$measures_root" "$python_bin" -I - "$2" "$repo_root" <<'PY'
from importlib.metadata import distribution
import inspect
from pathlib import Path
import re
import sys

import casars
import casars._core
from casars import data, tasks
from casars.parameters import TaskParameters

for module in (casars, casars._core):
    module_path = Path(module.__file__).resolve()
    assert Path(sys.prefix).resolve() in module_path.parents, module_path
assert casars.__version__ == sys.argv[1], (casars.__version__, sys.argv[1])
rust_version = re.sub(r"rc(\d+)$", r"-rc\1", sys.argv[1])
binding_version = data.protocol_info().binding_version
assert binding_version == rust_version, (binding_version, rust_version)

# Verify what users receive, including the wheel pip builds from the sdist.
files = distribution("casa-rs-python").files or ()
for name in ("LICENSE", "COPYING", "COPYING.LESSER", "THIRD_PARTY_NOTICES.md"):
    expected = (Path(sys.argv[2]) / name).read_bytes()
    copies = [path for path in files if path.name == name]
    assert copies and all(path.read_binary() == expected for path in copies), f"missing or stale {name}"

for name in ("calibrate", "deconvolve", "importvla", "msexplore", "tclean", "immoments", "impbcor", "exportfits", "importfits"):
    assert callable(getattr(tasks, name)), name
assert "vis" in inspect.signature(tasks.calibrate).parameters
assert "imagename" in inspect.signature(tasks.immoments).parameters
assert "imagename" in inspect.signature(tasks.deconvolve).parameters
assert TaskParameters.defaults("calibrate").surface == "calibrate"

# This field and spectral window contain unflagged cross-correlations.
result = tasks.tclean(
    vis="mssel_test_small.ms",
    imagename="smoke",
    field="1",
    spw="1",
    datacolumn="data",
    imsize=32,
    cell="0.04arcsec",
    backend="cpu",
    restoration=False,
)
assert result["nmajordone"] == 1, result
assert Path("smoke.psf").is_dir()
assert Path("smoke.residual").is_dir()
print(f"Installed casa-rs-python {casars.__version__} ran tclean and wrote PSF and residual images")
PY
