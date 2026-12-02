#!/usr/bin/env bash

set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/run-coverage.sh [--ci-like] [--casa-pairs]

Runs the workspace LLVM source-coverage gate using Rust and Python tests.

Options:
  --ci-like  Rebuild with casacore C++ discovery disabled so coverage matches the
             GitHub Actions minimal environment where casacore C++ interop is
             unavailable.
  --casa-pairs  Also run paired MeasurementSet and image tests with CASA 6.7.6.14 on Linux x86-64.
EOF
}

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

ci_like="false"
python_checks=(--plot --editable-only)
for arg in "$@"; do
  case "$arg" in
    --ci-like)
      ci_like="true"
      ;;
    --casa-pairs)
      python_checks+=(--casa-pairs)
      ;;
    -h|--help|help)
      usage
      exit 0
      ;;
    *)
      usage >&2
      exit 1
      ;;
  esac
done

coverage_fail_under="${COVERAGE_FAIL_UNDER:-75}"
coverage_target="${COVERAGE_TARGET:-78}"

export CARGO_INCREMENTAL=0

run_llvm_cov() (
  export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-"$repo_root/target"}/llvm-cov-target"
  # Both suites write to one coverage target. Merge profiles by binary so
  # nextest's per-test processes do not create thousands of raw profiles.
  export LLVM_PROFILE_FILE_NAME='casa-rs-%m.profraw'
  local instrumentation
  instrumentation="$(cargo llvm-cov show-env --sh)" || return
  eval "$instrumentation" || return
  if [[ "$ci_like" == "true" ]]; then
    echo "==> Running CI-like coverage (disabling casacore C++ discovery)"
    # Rebuild before switching the casacore configuration in build.rs.
    cargo llvm-cov clean --workspace || return
    export CASACORE_NO_PKG_CONFIG=1
  else
    cargo llvm-cov clean --profraw-only || return
  fi

  # Keep the coverage gate focused on shipped code plus functional tests.
  # Large perf/profile harnesses are useful for benchmarking, but they make
  # line-coverage drift when benchmarks are added, renamed, or explicitly ignored.
  # Thin binary entrypoints are exercised indirectly through library/runtime
  # tests and otherwise add denominator without meaningful extra signal.
  # The casars-imager library root is the runtime orchestration layer for the
  # shipped imager app; its algorithmic work is covered in casa-imaging,
  # casa-images, task-contract tests, and slow fixture runs, while the remaining
  # direct CLI/workflow plumbing is already checked by functional tests.
  local ignored_files
  ignored_files='(^|/)src/bin/|(^|/)src/main\.rs$|(^|/)examples/|(^|/)tests/.*perf.*\.rs$|(^|/)surfaces/casa-tasks/src/imaging/mod\.rs$|(^|/)dev/casa-test-support/src/|(^|/)frontends/casars-python/src/'

  local coverage_args=(--workspace)
  if cargo run -q -p casa-test-support --bin casatestdata-preflight -- \
    --tier slow-parity \
    --require measurementset/vla/ngc5921.ms \
    --require unittest/tclean/refim_twochan.ms \
    --require unittest/tclean/refim_point.ms; then
    echo "==> Including slow parity suites in coverage"
    coverage_args+=(--features casa-ms/slow-tests)
  else
    echo "coverage warning: slow parity datasets unavailable; coverage omits slow parity suites" >&2
  fi

  # Some tests require fresh process-wide resource state.
  cargo nextest run --profile ci \
    "${coverage_args[@]}" \
    --exclude casars-python \
    --exclude casa-test-support \
    --exclude casa-dev-tools \
    --exclude casacore-interop \
    --exclude casa-parity \
    --exclude casa-perf-suite \
    --color never \
    --tests || return

  # The editable extension covers Rust tool paths only exposed to Python.
  MATURIN_PEP517_ARGS="${MATURIN_PEP517_ARGS:-} --profile dev" \
    scripts/test-python-package.sh "${python_checks[@]}" || return

  cargo llvm-cov report \
    --ignore-filename-regex "$ignored_files" \
    --fail-under-lines "$coverage_fail_under" \
    --color never
)

coverage_log="$(mktemp -t casa-rs-llvm-cov.XXXXXX.log)"
cleanup() {
  rm -f "$coverage_log"
}
trap cleanup EXIT

: > "$coverage_log"
set +e
run_llvm_cov 2>&1 | tee "$coverage_log"
coverage_status=${PIPESTATUS[0]}
set -e

if (( coverage_status != 0 )); then
  exit "$coverage_status"
fi

line_coverage="$(
  awk '/^TOTAL[[:space:]]/ { value = $10; gsub(/%/, "", value); print value }' "$coverage_log" | tail -n 1
)"

if [[ -z "$line_coverage" ]]; then
  echo "coverage warning: could not parse TOTAL line coverage from cargo llvm-cov output" >&2
  exit 0
fi

if awk -v got="$line_coverage" -v target="$coverage_target" 'BEGIN { exit !((got + 0) < (target + 0)) }'; then
  echo "coverage warning: line coverage ${line_coverage}% is below target ${coverage_target}% but above enforced ${coverage_fail_under}%" >&2
else
  echo "coverage target satisfied: line coverage ${line_coverage}% >= ${coverage_target}%"
fi
