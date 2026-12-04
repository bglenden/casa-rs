#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-3.0-or-later

set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 <wheel-directory> <expected-python-package-version>" >&2
  exit 2
fi

wheel_dir=$1
package_version=$2
script_dir="$(cd "$(dirname "$0")" && pwd)"
shopt -s nullglob
wheels=("$wheel_dir"/*.whl)
if [[ ${#wheels[@]} -ne 3 ]]; then
  echo "expected three release wheels in $wheel_dir, found ${#wheels[@]}" >&2
  exit 1
fi

for minor in 10 11 12; do
  matching=("$wheel_dir"/*-cp3"$minor"-*.whl)
  if [[ ${#matching[@]} -ne 1 ]]; then
    echo "expected one CPython 3.$minor wheel in $wheel_dir, found ${#matching[@]}" >&2
    exit 1
  fi
  PYTHON_BIN="python3.$minor" bash "$script_dir/test-release-python-artifact.sh" \
    "${matching[0]}" "$package_version"
done
