#!/usr/bin/env bash

set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/install-suite.sh (--version <version> | --bundle <path-or-url>) [options]
       scripts/install-suite.sh --print-platform

Installs a published casa-rs suite bundle into a local suite root, creates a
Python virtual environment from the bundled wheel, and manages stable/rc
symlinks plus PATH-facing links to the suite's commands. split, feather,
immath and impv, CASA names that are system commands or generic words, are
left off PATH, and a file or foreign link already at a command's name is
kept.

Options:
  --version <version>       Version to install, for example 0.15.0 or 0.16.0-rc1
  --bundle <path-or-url>    Local bundle path or explicit bundle URL
  --repo <owner/name>       GitHub repository to download from
                            (default: bglenden/casa-rs)
  --python <python>         Python interpreter to use
                            (default: CPython 3.10–3.12 from PATH)
  --install-root <dir>      Suite install root (default: ~/.local/opt/casa-rs)
  --bin-dir <dir>           PATH-facing symlink directory (default: ~/.local/bin)
  --activate                Update the generic current/bin links to this install
  --no-activate             Do not update the generic current/bin links
  --force                   Replace an existing install directory for this version
  --print-platform          Print the installer platform label and exit
  -h, --help                Show this help
EOF
}

die() {
  echo "install-suite.sh: $*" >&2
  exit 1
}

detect_platform() {
  local os
  local arch
  os="$(uname -s)"
  arch="$(uname -m)"
  case "$os/$arch" in
    Darwin/arm64)
      echo "macos-arm64"
      ;;
    Linux/x86_64)
      echo "linux-x86_64"
      ;;
    *)
      die "unsupported platform $os/$arch"
      ;;
  esac
}

bundle_url_for() {
  local repo="$1"
  local version="$2"
  local platform="$3"
  local asset="casa-rs-suite-$version-$platform.tar.gz"
  echo "https://github.com/$repo/releases/download/v$version/$asset"
}

read_manifest_field() {
  local manifest="$1"
  local field="$2"
  local python_bin="$3"
  "$python_bin" - "$manifest" "$field" <<'PY'
import json
import pathlib
import sys

manifest = pathlib.Path(sys.argv[1])
field = sys.argv[2]
data = json.loads(manifest.read_text())
value = data[field]
if isinstance(value, str):
    print(value)
else:
    raise SystemExit(f"manifest field {field!r} is not a string")
PY
}

python_tag() {
  local python_bin="$1"
  "$python_bin" - <<'PY'
import sys

if sys.implementation.name != "cpython":
    raise SystemExit("only CPython is supported by the bundled wheels")

major = sys.version_info.major
minor = sys.version_info.minor
print(f"cp{major}{minor}")
PY
}

find_suite_python() {
  local candidate
  for candidate in python3.12 python3.11 python3.10 python3 python; do
    case "$(python_tag "$candidate" 2>/dev/null)" in
      cp312|cp311|cp310)
        printf '%s\n' "$candidate"
        return
        ;;
    esac
  done
  die "no bundled CPython version (3.10–3.12) found on PATH. Use --python with a supported interpreter."
}

select_wheel() {
  local wheels_dir="$1"
  local python_bin="$2"
  local tag
  tag="$(python_tag "$python_bin")"

  shopt -s nullglob
  local matches=( "$wheels_dir"/*-"$tag"-"$tag"-*.whl )
  shopt -u nullglob

  if (( ${#matches[@]} == 1 )); then
    printf '%s\n' "${matches[0]##*/}"
    return 0
  fi

  if (( ${#matches[@]} == 0 )); then
    die "no bundled wheel matched interpreter tag $tag in $wheels_dir"
  fi

  die "multiple bundled wheels matched interpreter tag $tag in $wheels_dir"
}

version=""
bundle_source=""
repo="${CASARS_INSTALL_REPOSITORY:-bglenden/casa-rs}"
python_bin="${PYTHON_BIN:-}"
install_root="$HOME/.local/opt/casa-rs"
bin_dir="$HOME/.local/bin"
activate=""
force="false"
print_platform="false"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version)
      version="${2:-}"
      shift 2
      ;;
    --bundle)
      bundle_source="${2:-}"
      shift 2
      ;;
    --repo)
      repo="${2:-}"
      shift 2
      ;;
    --python)
      python_bin="${2:-}"
      shift 2
      ;;
    --install-root)
      install_root="${2:-}"
      shift 2
      ;;
    --bin-dir)
      bin_dir="${2:-}"
      shift 2
      ;;
    --activate)
      activate="true"
      shift
      ;;
    --no-activate)
      activate="false"
      shift
      ;;
    --force)
      force="true"
      shift
      ;;
    --print-platform)
      print_platform="true"
      shift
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

platform="$(detect_platform)"
if [[ "$print_platform" == "true" ]]; then
  echo "$platform"
  exit 0
fi

if [[ -z "$version" && -z "$bundle_source" ]]; then
  usage
  die "one of --version or --bundle is required"
fi

if [[ -z "$python_bin" ]]; then
  python_bin="$(find_suite_python)"
else
  command -v "$python_bin" >/dev/null 2>&1 || die "python interpreter not found: $python_bin"
fi

command -v tar >/dev/null 2>&1 || die "tar is required"

if [[ -z "$bundle_source" ]]; then
  bundle_source="$(bundle_url_for "$repo" "$version" "$platform")"
fi

# Extract on the install filesystem so both the payload and any previous
# installation can be moved by rename without copying the binaries again.
mkdir -p "$install_root"
install_root="$(CDPATH='' cd -- "$install_root" && pwd)"
stage="$(mktemp -d "$install_root/.install.XXXXXXXX")"
cleanup() {
  rm -rf "$stage"
}
trap cleanup EXIT

if [[ "$bundle_source" =~ ^https?:// ]]; then
  command -v curl >/dev/null 2>&1 || die "curl is required"
  curl -fsSL "$bundle_source" -o "$stage/bundle.tar.gz"
  bundle_source="$stage/bundle.tar.gz"
fi

extract_root="$stage/extracted"
mkdir "$extract_root"
tar -xzf - -C "$extract_root" < "$bundle_source"

bundle_root="$(find "$extract_root" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
[[ -n "$bundle_root" ]] || die "bundle did not contain a top-level directory"
manifest_path="$bundle_root/bundle-manifest.json"
[[ -f "$manifest_path" ]] || die "bundle is missing bundle-manifest.json"

manifest_version="$(read_manifest_field "$manifest_path" version "$python_bin")"
manifest_platform="$(read_manifest_field "$manifest_path" platform "$python_bin")"
channel="$(read_manifest_field "$manifest_path" channel "$python_bin")"
[[ "$manifest_platform" == "$platform" ]] || die "bundle platform $manifest_platform does not match installer platform $platform"

if [[ -n "$version" && "$manifest_version" != "$version" ]]; then
  die "bundle version $manifest_version does not match requested version $version"
fi
version="$manifest_version"

# Check compatibility before --force moves a working installation.
wheel_name="$(select_wheel "$bundle_root/wheels" "$python_bin")"
mkdir -p "$bin_dir"
bin_dir="$(CDPATH='' cd -- "$bin_dir" && pwd)"
install_dir="$install_root/$version"

# A venv embeds its absolute path in console scripts. Build it in place,
# keeping the old version available for rollback until pip succeeds.
created=false
rollback_install() {
  if [[ "$created" == true ]]; then
    mv "$install_dir" "$stage/failed" || return 1
  fi
  if [[ -e "$stage/previous" || -L "$stage/previous" ]]; then
    if [[ -e "$install_dir" || -L "$install_dir" ]] || ! mv "$stage/previous" "$install_dir"; then
      echo "install-suite.sh: previous installation retained at $stage/previous" >&2
      return 1
    fi
  fi
  cleanup
}
trap rollback_install EXIT
if [[ -e "$install_dir" || -L "$install_dir" ]]; then
  [[ "$force" == "true" ]] || die "install directory already exists: $install_dir (use --force to replace it)"
  mv "$install_dir" "$stage/previous"
fi
mkdir "$install_dir"
created=true
mv "$bundle_root/bin" "$bundle_root/wheels" "$manifest_path" "$install_dir/"

"$python_bin" -m venv "$install_dir/python"
"$install_dir/python/bin/python" -m pip install --upgrade pip
# An older runtime can use a compatible NumPy wheel even when the newest
# release would require a source build and a newer toolchain.
"$install_dir/python/bin/python" -m pip install --prefer-binary "$install_dir/wheels/$wheel_name"

trap cleanup EXIT
ln -sfn "$install_dir" "$install_root/$channel"

if [[ -z "$activate" ]]; then
  if [[ "$channel" == "stable" ]]; then
    activate="true"
  else
    activate="false"
  fi
fi
if [[ "$activate" == "true" ]]; then
  ln -sfn "$install_dir" "$install_root/current"
fi

# A link into this suite root whose command a newer suite no longer has, such
# as the retired casars launcher (#931), is removed.
for link in "$bin_dir"/*; do
  if [[ -L "$link" && ! -e "$link" ]]; then
    case "$(readlink "$link")" in
      "$install_root"/*) rm -f "$link" ;;
    esac
  fi
done

# Link target to destination, unless destination is something this installer
# did not make: a file, or a link pointing outside the install root. That is
# left as it is, with a warning.
link_command() {
  local target="$1"
  local destination="$2"
  if [[ -e "$destination" || -L "$destination" ]]; then
    if [[ ! -L "$destination" ]]; then
      echo "install-suite.sh: leaving $destination, which is not a suite link" >&2
      return
    fi
    case "$(readlink "$destination")" in
      "$install_root"/*) ;;
      *)
        echo "install-suite.sh: leaving $destination, which links outside $install_root" >&2
        return
        ;;
    esac
  fi
  ln -sfn "$target" "$destination"
}

# The suite's commands go on PATH, as <command>-<channel> and, when active,
# <command>. Keep system commands and generic words off PATH.
path_commands=()
for executable in "$install_dir"/bin/*; do
  command_name="$(basename "$executable")"
  case "$command_name" in
    split|feather|immath|impv) continue ;;
  esac
  path_commands+=( "$command_name" )
  link_command "$install_root/$channel/bin/$command_name" "$bin_dir/$command_name-$channel"
  if [[ "$activate" == "true" ]]; then
    link_command "$install_root/current/bin/$command_name" "$bin_dir/$command_name"
  fi
done

cat <<EOF
Installed casa-rs $version for $platform
  suite root: $install_dir
  channel link: $install_root/$channel
  channel commands in $bin_dir: ${path_commands[*]/%/-$channel}
EOF

if [[ "$activate" == "true" ]]; then
  cat <<EOF
  active commands in $bin_dir: ${path_commands[*]}
  active suite root: $install_root/current
EOF
else
  cat <<EOF
  active commands unchanged; use --activate to switch the default suite
EOF
fi

cat <<EOF

If $bin_dir is not already on PATH, add:
  export PATH="$bin_dir:\$PATH"

Activate the suite Python environment with:
  source "$install_dir/python/bin/activate"
EOF
