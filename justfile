set shell := ["bash", "-eu", "-o", "pipefail", "-c"]

default:
    @just --list

setup:
    cargo fetch

quick:
    just arch-check
    ./scripts/check-spdx.sh
    cargo fmt --all -- --check
    CARGO_INCREMENTAL=0 cargo clippy --workspace --all-targets -- -D warnings
    bash scripts/test-workspace.sh
    python3 scripts/test-task-cli-hosts.py
    bash scripts/test-perf-tools.sh --if-available

verify:
    just quick
    ./scripts/test-python-package.sh

smoke:
    bash scripts/test-smoke.sh

lint:
    ./scripts/check-spdx.sh
    ./scripts/check-python-lint.sh
    cargo fmt --all -- --check
    CARGO_INCREMENTAL=0 cargo clippy --workspace --all-targets -- -D warnings

typecheck:
    CARGO_INCREMENTAL=0 cargo check --workspace --all-targets

test:
    bash scripts/test-workspace.sh
    ./scripts/test-python-package.sh
    bash scripts/test-smoke.sh
    ./scripts/test-install-suite.sh

release-cpp-interop:
    bash scripts/test-release-cpp-interop.sh

release-perf:
    bash scripts/test-release-perf.sh

# Tests of the imaging performance and evidence tools (suites/perf/imager).
perf-tools-test *args:
    bash scripts/test-perf-tools.sh {{ args }}

arch-check:
    bash scripts/arch-check.sh

docs-check:
    bash scripts/docs-check.sh

# List (or with --apply, remove) worktrees and local branches already merged or squash-merged into origin/main.
tidy *args:
    bash scripts/tidy-git.sh {{ args }}

# Run the daily housekeeping now (merged worktrees and branches, old build output, stale target/ scratch); add --dry-run to preview.
housekeeping *args:
    bash scripts/housekeeping-if-due.sh --now {{ args }}

install-local *args:
    bash scripts/install-local.sh {{ args }}

install-local-suite *args:
    bash scripts/install-local-suite.sh {{ args }}

install-release version *args:
    bash scripts/install-release.sh {{ version }} {{ args }}
