#!/usr/bin/env bash
# Build ck-entorhinal with its clean source revision stamped in the manifest.
set -euo pipefail

cd "$(dirname "$0")/.."

die() { printf 'release-build.sh: %s\n' "$*" >&2; exit 1; }
# shellcheck source=scripts/check-release-binaries.sh
. ./scripts/check-release-binaries.sh

revision=$(git rev-parse HEAD)
[[ "$revision" == "${RELEASE_REVISION:-$revision}" ]] || die "expected $RELEASE_REVISION, checked out $revision"

# Refuse a dirty tree rather than claim that its bytes were built from HEAD.
dirty=$(git status --porcelain --untracked-files=all)
if [[ -n "$dirty" ]]; then
  die "refusing to stamp a dirty tree: commit or stash first, or use a plain cargo build for a dev binary"
fi

version=${RELEASE_VERSION:-}
if [[ -z "$version" ]]; then
  version=$(cargo metadata --locked --no-deps --format-version 1 \
    | release_python -c 'import json,sys; print(next(p["version"] for p in json.load(sys.stdin)["packages"] if p["name"] == "entorhinal-module"))')
fi

host=$(rustc --print host-tuple)
sysroot=$(rustc --print sysroot)
[[ -n "${CARGO_HOME:-}" || -n "${HOME:-}" ]] || die "CARGO_HOME or HOME must be set"
cargo_home=${CARGO_HOME:-${HOME}/.cargo}

# Panic messages and C assertion strings carry source paths. Rename the build
# computer's folders in them so no runner or user path ships in the binary.
remap_script=scripts/release/remap_paths.py
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    command -v cygpath >/dev/null || die "cygpath is required for Windows release path remapping"
    root_arg=$(cygpath -w "$(pwd -P)" | tr -d '\r')
    cargo_home_arg=$(cygpath -w "$cargo_home" | tr -d '\r')
    sysroot_arg=$(cygpath -w "$sysroot" | tr -d '\r')
    ;;
  *)
    root_arg=$(pwd -P)
    cargo_home_arg=$cargo_home
    sysroot_arg=$sysroot
    ;;
esac
remap_flags=$(release_python "$remap_script" rustflags "$root_arg" "$cargo_home_arg" "$sysroot_arg") || \
  die "failed to compute release path remapping flags"
[[ -n "$remap_flags" ]] || die "remap_paths.py produced no path remapping flags"

# RUSTFLAGS in the environment would replace .cargo/config.toml's +crt-static
# flag on Windows. CARGO_TARGET_<TRIPLE>_RUSTFLAGS joins with it instead.
target_rustflags_var="CARGO_TARGET_$(printf '%s' "$host" | tr 'a-z-' 'A-Z_')_RUSTFLAGS"
if [[ -n "${CARGO_ENCODED_RUSTFLAGS:-}" ]]; then
  unit_sep=$(printf '\037')
  encoded_remap=$(printf '%s' "$remap_flags" | tr ' ' '\037')
  CARGO_ENCODED_RUSTFLAGS="${CARGO_ENCODED_RUSTFLAGS}${unit_sep}${encoded_remap}"
  export CARGO_ENCODED_RUSTFLAGS
elif [[ -n "${RUSTFLAGS:-}" ]]; then
  RUSTFLAGS="$RUSTFLAGS $remap_flags"
  export RUSTFLAGS
else
  export "$target_rustflags_var=$remap_flags"
fi

case "$host" in
  *-pc-windows-msvc)
    # Extract registry sources so Cargo's metadata names the aws-lc-sys folder.
    cargo fetch --locked --target "$host"
    win_cargo_home=$(cygpath -w "$cargo_home" | tr -d '\r')
    aws_manifest=$(cargo metadata --locked --format-version 1 \
      | release_python -c 'import json,sys; print(next(p["manifest_path"] for p in json.load(sys.stdin)["packages"] if p["name"] == "aws-lc-sys"))')
    aws_dir=$(release_python -c 'import os,sys; print(os.path.dirname(sys.argv[1]))' "$aws_manifest")
    aws_dir_win=$(cygpath -w "$aws_dir" | tr -d '\r')

    # aws-lc-sys replaces CFLAGS with AWS_LC_SYS_CFLAGS for its own C sources and
    # converts its source folder to 8.3 short names on Windows; giving it flags
    # for its whole source folder removes the AWS-LC~ name along with CARGO_HOME.
    CFLAGS=$(release_python "$remap_script" cflags "$host" "$win_cargo_home")
    AWS_LC_SYS_CFLAGS=$(release_python "$remap_script" aws-lc-cflags "$host" "$aws_dir_win")
    export CFLAGS AWS_LC_SYS_CFLAGS
    # Git Bash must pass these values to Cargo and the C compilers unchanged.
    msysexcl="CFLAGS;AWS_LC_SYS_CFLAGS;$target_rustflags_var;CARGO_ENCODED_RUSTFLAGS;RUSTFLAGS"
    if [[ -n "${MSYS2_ENV_CONV_EXCL:-}" ]]; then
      msysexcl="$MSYS2_ENV_CONV_EXCL;$msysexcl"
    fi
    export MSYS2_ENV_CONV_EXCL="$msysexcl"
    ;;
esac

echo "building at $revision"
build=(build --release --locked)
release_dir=target/release
case "${1:-}" in
  '') ;;
  x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu)
    # Link aws-lc-sys against glibc 2.28 so the release runs on older Linux distributions.
    build=(zigbuild --release --locked --target "$1.2.28")
    release_dir="target/$1/release"
    ;;
  *) die "unsupported Linux release target: $1" ;;
esac
# Entorhinal's build.rs reads Git directly; no external stamp override is needed.
CARGO_TARGET_DIR=target cargo "${build[@]}" --workspace --bin ck-entorhinal

after_rev=$(git rev-parse HEAD)
dirty=$(git status --porcelain --untracked-files=all)
if [[ "$after_rev" != "$revision" || -n "$dirty" ]]; then
  die "refusing to report provenance: checkout changed during the build (expected clean $revision; HEAD is $after_rev)"
fi

check_release_binaries "$release_dir" "$version" "$revision"
