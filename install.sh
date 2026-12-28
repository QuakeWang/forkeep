#!/bin/sh
# Quick installer for forkeep (darwin/linux, arm64/amd64).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh
#   curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh -s -- --version v0.1.0 --dir /usr/local/bin
#   curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh -s -- --uninstall

set -eu

REPO="${FORKEEP_REPO:-QuakeWang/forkeep}"
VERSION="${FORKEEP_VERSION:-}"
VERSION_FLAG=0
INSTALL_DIR="${FORKEEP_INSTALL_DIR:-}"
DOWNLOAD_BASE_URL="${FORKEEP_DOWNLOAD_BASE_URL:-}"
UNINSTALL=0

TMP_DIR=""
STAGED_DIR=""

cleanup() {
  if [ -n "$STAGED_DIR" ] && [ -d "$STAGED_DIR" ]; then
    rm -rf "$STAGED_DIR"
  fi
  if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() { printf 'error: %s\n' "$*" >&2; exit 1; }

usage() {
  cat <<'EOF'
Install or uninstall the forkeep CLI from GitHub Releases.

Usage: install.sh [options]

Options:
  -v, --version <ver>   Install a specific release version (e.g. v0.1.0 or 0.1.0)
  -d, --dir <path>      Target bin directory (default: $HOME/.local/bin)
      --uninstall       Remove the installed forkeep binary (keeps ~/.forkeep data)
  -h, --help            Show this help message

Environment variables:
  FORKEEP_VERSION       Same as --version
  FORKEEP_INSTALL_DIR   Same as --dir
EOF
}

parse_args() {
  while [ $# -gt 0 ]; do
    case "$1" in
      -v|--version)
        case "${2:-}" in ''|-*) fail "missing value for $1" ;; esac
        VERSION=$2; VERSION_FLAG=1; shift 2 ;;
      --version=*)
        VERSION=${1#*=}
        [ -n "$VERSION" ] || fail "missing value for --version"
        VERSION_FLAG=1; shift ;;
      -d|--dir)
        case "${2:-}" in ''|-*) fail "missing value for $1" ;; esac
        INSTALL_DIR=$2; shift 2 ;;
      --dir=*)
        INSTALL_DIR=${1#*=}
        [ -n "$INSTALL_DIR" ] || fail "missing value for --dir"
        shift ;;
      --uninstall) UNINSTALL=1; shift ;;
      -h|--help)   usage; exit 0 ;;
      --)          shift; [ $# -eq 0 ] || fail "unexpected argument: $1"; break ;;
      *)           fail "unknown option: $1 (run with --help for usage)" ;;
    esac
  done
}

normalize_tag() {
  raw=$1
  case "$raw" in
    *'
'*) fail "version must be a single line" ;;
    v*) tag=$raw ;;
    *)  tag="v$raw" ;;
  esac
  printf '%s\n' "$tag" | grep -Eq '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$' \
    || fail "invalid version '$raw' (expected vX.Y.Z or vX.Y.Z-rc.N)"
  printf '%s\n' "$tag"
}

download_file() {
  url=$1 dest=$2
  case "$url" in
    file://*)
      src=${url#file://}
      [ -f "$src" ] || fail "local archive not found: $src"
      cp "$src" "$dest"
      ;;
    https://*)
      curl -fsSL --proto '=https' --proto-redir '=https' --tlsv1.2 "$url" -o "$dest"
      ;;
    *)
      fail "unsupported download URL: $url (expected https:// or file://)"
      ;;
  esac
}

resolve_latest_tag() {
  latest_url="https://github.com/${REPO}/releases/latest"
  effective_url=$(curl -fsSLI --proto '=https' --proto-redir '=https' --tlsv1.2 \
    -o /dev/null -w '%{url_effective}' "$latest_url")
  case "$effective_url" in
    */releases/tag/v*)
      tag=${effective_url##*/releases/tag/}
      normalize_tag "${tag%%[?#]*}"
      ;;
    *)
      fail "could not determine latest release tag from $latest_url (got: ${effective_url:-empty}); pass --version vX.Y.Z"
      ;;
  esac
}

verify_checksum() {
  archive_name=$1 archive_path=$2 checksums_path=$3
  expected=$(awk -v f="$archive_name" '$2 == f || $2 == ("*" f) { print $1; exit }' "$checksums_path" | tr '[:upper:]' '[:lower:]')
  [ -n "$expected" ] || fail "checksum entry for $archive_name not found in checksums.txt"
  printf '%s\n' "$expected" | grep -Eq '^[0-9a-f]{64}$' || fail "malformed SHA-256 checksum for $archive_name in checksums.txt"

  if command -v sha256sum >/dev/null 2>&1; then
    actual=$(sha256sum "$archive_path" | awk '{print $1}')
  else
    actual=$(shasum -a 256 "$archive_path" | awk '{print $1}')
  fi
  actual=$(printf '%s\n' "$actual" | tr '[:upper:]' '[:lower:]')
  [ "$actual" = "$expected" ] || fail "SHA-256 mismatch for $archive_name (expected $expected, got $actual)"
}

do_uninstall() {
  if [ -d "$INSTALL_DIR" ]; then
    INSTALL_DIR=$(CDPATH='' cd -P -- "$INSTALL_DIR" && pwd -P)
  fi
  target="${INSTALL_DIR%/}/forkeep"
  if [ ! -e "$target" ] && [ ! -L "$target" ]; then
    printf 'forkeep is not installed at %s\n' "$target"
    return 0
  fi

  if [ -x "$target" ]; then
    case "$("$target" daemon status --json 2>/dev/null || true)" in
      *'"running": true'*|*'"running":true'*)
        printf 'Note: a forkeep daemon is currently running and was not stopped.\n'
        printf '      Stop it manually if needed before cleanup.\n'
        ;;
    esac
  fi

  rm -f "$target"
  data_dir="${FORKEEP_HOME:-${HOME:+$HOME/.forkeep}}"
  printf 'Removed %s\n' "$target"
  printf 'Data directory (%s) was kept intact.\n' "${data_dir:-\$HOME/.forkeep}"
}

do_install() {
  command -v tar >/dev/null 2>&1 || fail "tar is required"
  command -v sha256sum >/dev/null 2>&1 || command -v shasum >/dev/null 2>&1 \
    || fail "sha256sum or shasum is required to verify download checksum"
  case "$DOWNLOAD_BASE_URL" in
    file://*) ;;
    *) command -v curl >/dev/null 2>&1 || fail "curl is required for HTTPS downloads" ;;
  esac

  case "$(uname -s)" in
    Darwin) os=darwin ;;
    Linux)  os=linux ;;
    *)      fail "unsupported OS '$(uname -s)' (prebuilt binaries support darwin and linux)" ;;
  esac
  case "$(uname -m)" in
    arm64|aarch64) arch=arm64 ;;
    x86_64|amd64)  arch=amd64 ;;
    *)             fail "unsupported architecture '$(uname -m)' (supported: arm64, amd64)" ;;
  esac

  if [ -n "$VERSION" ]; then
    tag=$(normalize_tag "$VERSION")
  elif [ -n "$DOWNLOAD_BASE_URL" ]; then
    fail "--version (or FORKEEP_VERSION) is required when FORKEEP_DOWNLOAD_BASE_URL is set"
  else
    tag=$(resolve_latest_tag)
  fi
  ver=${tag#v}

  archive_dir="forkeep_${ver}_${os}_${arch}"
  archive_name="${archive_dir}.tar.gz"
  base_url="${DOWNLOAD_BASE_URL:-https://github.com/${REPO}/releases/download/${tag}}"
  base_url=${base_url%/}

  tmp_root=${TMPDIR:-/tmp}
  TMP_DIR=$(mktemp -d "${tmp_root%/}/forkeep-install.XXXXXX")
  archive_path="${TMP_DIR}/${archive_name}"
  checksums_path="${TMP_DIR}/checksums.txt"
  extract_dir="${TMP_DIR}/extract"
  mkdir -p "$extract_dir"

  printf 'Downloading forkeep %s (%s/%s)...\n' "$tag" "$os" "$arch"
  download_file "${base_url}/${archive_name}" "$archive_path"
  download_file "${base_url}/checksums.txt" "$checksums_path"
  verify_checksum "$archive_name" "$archive_path" "$checksums_path"
  printf 'Verified SHA-256 checksum.\n'

  tar -xzf "$archive_path" -C "$extract_dir"
  extracted_dir="${extract_dir}/${archive_dir}"
  [ ! -L "$extracted_dir" ] && [ -d "$extracted_dir" ] || fail "expected directory in archive: ${archive_dir}"
  extracted_bin="${extracted_dir}/forkeep"
  [ ! -L "$extracted_bin" ] && [ -f "$extracted_bin" ] || fail "expected regular file in archive: ${archive_dir}/forkeep"

  mkdir -p -- "$INSTALL_DIR"
  INSTALL_DIR=$(CDPATH='' cd -P -- "$INSTALL_DIR" && pwd -P)
  [ -w "$INSTALL_DIR" ] || fail "install directory is not writable: $INSTALL_DIR (pass another --dir or check permissions)"
  target="$INSTALL_DIR/forkeep"
  [ ! -d "$target" ] || fail "install target is a directory: $target"

  STAGED_DIR=$(mktemp -d "${INSTALL_DIR}/.forkeep-stage.XXXXXX")
  staged_bin="$STAGED_DIR/forkeep"
  cp "$extracted_bin" "$staged_bin"
  chmod 0755 "$staged_bin"
  installed_version=$("$staged_bin" --version) || fail "could not run staged binary: $staged_bin"
  [ "$installed_version" = "forkeep $ver" ] || fail "expected forkeep $ver, got: $installed_version"
  mv -f "$staged_bin" "$target"
  rmdir "$STAGED_DIR"
  STAGED_DIR=""
  printf 'Installed %s to %s\n' "$installed_version" "$target"

  case ":${PATH:-}:" in
    *":${INSTALL_DIR}:"*)
      resolved=$(command -v forkeep 2>/dev/null || true)
      if [ -n "$resolved" ] && [ "$resolved" != "$target" ]; then
        printf "\nWarning: 'forkeep' in PATH currently resolves to %s (not %s).\n" "$resolved" "$target"
      fi
      ;;
    *)
      quoted_dir=$(printf '%s\n' "$INSTALL_DIR" | sed "s/'/'\\\\''/g")
      printf "\nAdd %s to your PATH:\n  export PATH='%s':\"\$PATH\"\n" "$INSTALL_DIR" "$quoted_dir"
      ;;
  esac

  case "$("$target" daemon status --json 2>/dev/null || true)" in
    *'"version_mismatch": true'*|*'"version_mismatch":true'*|*'"daemon_outdated": true'*|*'"daemon_outdated":true'*)
      printf '\nThe running forkeep daemon needs a restart.\n'
      printf 'Wait for active dispatches to finish, then run:\n  forkeep daemon restart && forkeep doctor\n'
      ;;
    *)
      printf '\nNext steps:\n  forkeep doctor\n  forkeep install-skill\n'
      ;;
  esac
}

main() {
  parse_args "$@"
  if [ "$UNINSTALL" -eq 1 ] && [ "$VERSION_FLAG" -eq 1 ]; then
    fail "--version cannot be used with --uninstall"
  fi
  if [ -z "$INSTALL_DIR" ]; then
    [ -n "${HOME:-}" ] || fail "HOME is not set; specify --dir <path>"
    INSTALL_DIR="$HOME/.local/bin"
  fi
  if [ "$UNINSTALL" -eq 1 ]; then
    do_uninstall
  else
    do_install
  fi
}

main "$@"
