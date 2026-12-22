#!/usr/bin/env bash

set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

required_files=(
  "AGENTS.md"
  "docs/architecture.md"
  "TESTING.md"
  "docs/adr/TEMPLATE.md"
)

required_sections=(
  "## Architectural boundaries and invariants"
  "## Imaging code rules"
  "## Approved dependency classes"
)

for path in "${required_files[@]}"; do
  [[ -f "$path" ]] || {
    echo "arch-check: missing required file $path" >&2
    exit 1
  }
done

python3 scripts/check-parameter-surface-catalog.py
python3 scripts/check-casa-inventory.py
python3 scripts/test-casa-compat-semantics.py
python3 scripts/test-install-measures-snapshot.py
python3 scripts/check-no-casa-runtime.py
python3 scripts/check-workspace-arch.py --self-test
python3 scripts/check-workspace-arch.py
python3 scripts/test-check-file-length.py
python3 scripts/check-file-length.py
python3 scripts/check-function-length.py

for heading in "${required_sections[@]}"; do
  grep -Fq "$heading" docs/architecture.md || {
    echo "arch-check: docs/architecture.md is missing section: $heading" >&2
    exit 1
  }
done

shopt -s nullglob
adr_files=(docs/adr/[0-9][0-9][0-9][0-9]-*.md)
shopt -u nullglob

if [[ ${#adr_files[@]} -eq 0 ]]; then
  echo "arch-check: no ADR files found under docs/adr/" >&2
  exit 1
fi

for adr_file in "${adr_files[@]}"; do
  base="$(basename "$adr_file")"
  adr_id="${base%%-*}"
  shopt -s nullglob
  matches=(docs/adr/"${adr_id}"-*.md)
  shopt -u nullglob
  if [[ ${#matches[@]} -ne 1 ]]; then
    echo "arch-check: expected exactly one ADR file for $adr_id, found ${#matches[@]}" >&2
    exit 1
  fi

  grep -Eq '^Status: (proposed|accepted|superseded|retired)$' "$adr_file" || {
    echo "arch-check: ADR $adr_file is missing a valid Status line" >&2
    exit 1
  }
done
