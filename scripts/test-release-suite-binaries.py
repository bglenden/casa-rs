#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Run the executables shipped in both release archives."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile


def check_archive(path, version):
    root = path.name.removesuffix(".tar.gz")
    checked = set()
    with tempfile.TemporaryDirectory() as directory, tarfile.open(path, "r|gz") as archive:
        for member in archive:
            parts = member.name.split("/")
            if len(parts) != 3 or parts[:2] != [root, "bin"]:
                continue
            name = parts[2]
            if not member.isfile() or not member.mode & 0o111 or name in ("", ".", "..") or name in checked:
                raise RuntimeError(f"invalid executable entry in {path.name}: {member.name}")
            executable = Path(directory) / name
            with archive.extractfile(member) as source, executable.open("wb") as destination:
                shutil.copyfileobj(source, destination)
            executable.chmod(0o755)
            result = subprocess.run([str(executable), "--protocol-info"], capture_output=True, text=True)
            if result.returncode:
                raise RuntimeError(f"{path.name} / {name} failed: {result.stderr.strip()}")
            if json.loads(result.stdout).get("binary_version") != version:
                raise RuntimeError(f"{path.name} / {name} has the wrong protocol version: {result.stdout}")
            executable.unlink()
            checked.add(name)
    if not checked:
        raise RuntimeError(f"{path.name} contains no executables")
    print(f"{path.name}: checked {len(checked)} executables")
    return checked


def main():
    version, suite, standalone = sys.argv[1:]
    # Both archives are built from the same list and can have the same omissions.
    catalog = Path(__file__).with_name("list-suite-binaries.py")
    expected = set(subprocess.check_output([sys.executable, catalog], text=True).splitlines())
    for path in (Path(suite), Path(standalone)):
        actual = check_archive(path, version)
        if actual != expected:
            raise RuntimeError(
                f"{path.name}: missing {sorted(expected - actual)}, unexpected {sorted(actual - expected)}"
            )


if __name__ == "__main__":
    main()
