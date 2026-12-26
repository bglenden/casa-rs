#!/usr/bin/env bash

set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/package-suite-bundle.sh --version <version> --platform <platform> \
       --bin-dir <dir> --wheel-dir <dir> --out-dir <dir>

Creates release bundle archives for one supported platform:
  - casa-rs-suite-<version>-<platform>.tar.gz
  - casa-rs-binaries-<version>-<platform>.tar.gz

The suite bundle contains:
  - bin/* entries selected by the provider application catalog include_in_suite=true
  - wheels/*.whl
  - bundle-manifest.json
  - LICENSE, COPYING, COPYING.LESSER, THIRD_PARTY_NOTICES.md

The binaries bundle contains:
  - bin/* entries selected by the provider application catalog include_in_suite=true
  - LICENSE, COPYING, COPYING.LESSER, THIRD_PARTY_NOTICES.md
EOF
}

die() {
  echo "package-suite-bundle.sh: $*" >&2
  exit 1
}

version=""
platform=""
bin_dir=""
wheel_dir=""
out_dir=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version)
      version="${2:-}"
      shift 2
      ;;
    --platform)
      platform="${2:-}"
      shift 2
      ;;
    --bin-dir)
      bin_dir="${2:-}"
      shift 2
      ;;
    --wheel-dir)
      wheel_dir="${2:-}"
      shift 2
      ;;
    --out-dir)
      out_dir="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      usage
      die "unexpected argument: $1"
      ;;
  esac
done

[[ -n "$version" ]] || { usage; die "--version is required"; }
[[ -n "$platform" ]] || { usage; die "--platform is required"; }
[[ -n "$bin_dir" ]] || { usage; die "--bin-dir is required"; }
[[ -n "$wheel_dir" ]] || { usage; die "--wheel-dir is required"; }
[[ -n "$out_dir" ]] || { usage; die "--out-dir is required"; }

[[ -d "$wheel_dir" ]] || die "wheel directory does not exist: $wheel_dir"

repo_root="$(git rev-parse --show-toplevel)"
# A failing catalog reader can still have printed a partial list. Capture its
# exit status before copying any executables into either archive.
catalog="$("$repo_root/scripts/list-suite-binaries.py")"
[[ -n "$catalog" ]] || die "the application catalog selected no suite binaries"
binaries=()
while IFS= read -r binary; do
  [[ -x "$bin_dir/$binary" ]] || die "missing executable $bin_dir/$binary"
  binaries+=( "$binary" )
done <<< "$catalog"

shopt -s nullglob
wheels=( "$wheel_dir"/*.whl )
shopt -u nullglob
(( ${#wheels[@]} > 0 )) || die "no wheels found in $wheel_dir"

channel="stable"
if [[ "$version" == *-rc* ]]; then
  channel="rc"
fi

mkdir -p "$out_dir"
tmp_root="$(mktemp -d)"
cleanup() {
  rm -rf "$tmp_root"
}
trap cleanup EXIT

suite_dir="$tmp_root/casa-rs-suite-$version-$platform"
binaries_dir="$tmp_root/casa-rs-binaries-$version-$platform"
mkdir -p "$suite_dir/bin" "$suite_dir/wheels" "$binaries_dir/bin"

for binary in "${binaries[@]}"; do
  cp "$bin_dir/$binary" "$suite_dir/bin/"
  cp "$bin_dir/$binary" "$binaries_dir/bin/"
done
cp "${wheels[@]}" "$suite_dir/wheels/"
for notice in LICENSE COPYING COPYING.LESSER THIRD_PARTY_NOTICES.md; do
  cp "$repo_root/$notice" "$suite_dir/$notice"
  cp "$repo_root/$notice" "$binaries_dir/$notice"
done

manifest_path="$suite_dir/bundle-manifest.json"
wheel_json="$(
  printf '%s\n' "${wheels[@]}" | while IFS= read -r wheel; do
    python3 - "$wheel" <<'PY'
import json
import pathlib
import sys

print(json.dumps(pathlib.Path(sys.argv[1]).name))
PY
  done | paste -sd, -
)"

cat >"$manifest_path" <<EOF
{
  "bundle_format": 1,
  "suite_name": "casa-rs",
  "version": "$version",
  "platform": "$platform",
  "channel": "$channel",
  "binaries": [$(printf '%s\n' "${binaries[@]}" | python3 -c 'import json,sys; print(",".join(json.dumps(line.strip()) for line in sys.stdin if line.strip()))')],
  "wheel_files": [${wheel_json}]
}
EOF

suite_archive="$out_dir/casa-rs-suite-$version-$platform.tar.gz"
binaries_archive="$out_dir/casa-rs-binaries-$version-$platform.tar.gz"

tar -C "$tmp_root" -czf "$suite_archive" "$(basename "$suite_dir")"
tar -C "$tmp_root" -czf "$binaries_archive" "$(basename "$binaries_dir")"

echo "Created:"
echo "  $suite_archive"
echo "  $binaries_archive"
