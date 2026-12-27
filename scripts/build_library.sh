#!/bin/sh
# Builds the native library for one system and packs it as a release has it.
#
#     scripts/build_library.sh x86_64-unknown-linux-gnu DIR
#
# The processor has to be that of this machine. For musl it needs Docker, for glibc Rust. A library for glibc needs at
# least the version that it was built with, so releases use the oldest system that GitHub has.
set -eu
target=$1
mkdir -p "$2"
out=$(cd "$2" && pwd)
root=$(cd "$(dirname "$0")/.." && pwd)
crate=$root/native/tempo_db_nif
build=$root/_build/library/$target
version=$(sed -n 's/^  @version "\(.*\)"$/\1/p' "$root/mix.exs")
rust=$(sed -n 's/^channel = "\(.*\)"$/\1/p' "$root/rust-toolchain.toml")
name=libtempo_db_nif-v$version-nif-2.16-$target.so

case $target in
  "$(uname -m)"-unknown-linux-*) ;;
  *) echo "This machine cannot build for $target." >&2; exit 1 ;;
esac
mkdir -p "$build"

case $target in
  *-musl)
    docker run --rm -u "$(id -u):$(id -g)" -e CARGO_HOME=/build/cargo -e CARGO_TARGET_DIR=/build \
      -v "$crate:/crate:ro" -v "$build:/build" -w /crate "rust:$rust-alpine" \
      cargo build --release --locked --target "$target"
    ;;
  # From the crate, so that Cargo finds its settings.
  *) (cd "$crate" && CARGO_TARGET_DIR="$build" cargo build --release --locked --target "$target") ;;
esac

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$build/$target/release/libtempo_db_nif.so" "$work/$name"
tar -czf "$out/$name.tar.gz" -C "$work" "$name"
echo "$out/$name.tar.gz"
