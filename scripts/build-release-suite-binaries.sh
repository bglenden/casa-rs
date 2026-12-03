#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-3.0-or-later

set -euo pipefail

cd "$(dirname "$0")/.."
entries="$(scripts/list-suite-binaries.py --package-binary)"
while read -r package binary; do
  cargo build -q --locked --release -p "$package" --bin "$binary" "$@"
done <<< "$entries"
