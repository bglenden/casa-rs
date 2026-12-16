#!/usr/bin/env bash

set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

pyright_bin=""
if command -v basedpyright >/dev/null 2>&1; then
  pyright_bin="$(command -v basedpyright)"
elif command -v pyright >/dev/null 2>&1; then
  pyright_bin="$(command -v pyright)"
elif [[ -x "$HOME/Library/Application Support/Zed/languages/basedpyright/node_modules/.bin/basedpyright" ]]; then
  pyright_bin="$HOME/Library/Application Support/Zed/languages/basedpyright/node_modules/.bin/basedpyright"
elif [[ -x "${XDG_DATA_HOME:-$HOME/.local/share}/zed/languages/basedpyright/node_modules/.bin/basedpyright" ]]; then
  pyright_bin="${XDG_DATA_HOME:-$HOME/.local/share}/zed/languages/basedpyright/node_modules/.bin/basedpyright"
fi

if [[ -n "$pyright_bin" ]]; then
  echo "check-python-lint: running $(basename "$pyright_bin") (repo root and frontends/casars-python)"
  "$pyright_bin"
  "$pyright_bin" -p frontends/casars-python/pyproject.toml
else
  echo "check-python-lint: skipping pyright/basedpyright (not installed)"
fi

if command -v ruff >/dev/null 2>&1; then
  echo "check-python-lint: running ruff check frontends/casars-python tutorials tools/tutorial-parity"
  ruff check frontends/casars-python tutorials tools/tutorial-parity
else
  echo "check-python-lint: skipping ruff (not installed)"
fi

echo "check-python-lint: validating executable tutorial sources"
python3 tools/tutorial-parity/run_tutorial_parity.py --check
