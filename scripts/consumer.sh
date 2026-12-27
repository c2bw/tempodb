#!/bin/sh
# Installs the Hex package in a new application outside this project, and runs examples/consumer/check.exs there. This
# shows that the package is complete.
#
#     scripts/consumer.sh                       builds the package, and its library from source
#     scripts/consumer.sh PACKAGE.tar           takes that package and the library of its release, without Rust
#     scripts/consumer.sh PACKAGE.tar ARCHIVES  the same with the libraries in a directory, before there is a release
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/tempo_db"

if [ $# = 0 ]; then
  export TEMPO_DB_BUILD_FROM_SOURCE=1
  (cd "$root" && TEMPO_DB_PACKAGE_WITHOUT_CHECKSUMS=1 MIX_ENV=dev mix hex.build --output "$work/package.tar")
else
  cp "$1" "$work/package.tar"
  # Fails if anything builds a library after all.
  mkdir "$work/bin"
  printf '#!/bin/sh\necho "Nothing should need Rust here." >&2\nexit 1\n' > "$work/bin/cargo"
  chmod +x "$work/bin/cargo"
  export PATH="$work/bin:$PATH"
  # Where a library would be if it had been downloaded before. Its checksum is compared all the same.
  mkdir "$work/cache"
  export RUSTLER_PRECOMPILED_GLOBAL_CACHE_PATH="$work/cache"
  if [ $# = 2 ]; then cp "$2"/*.tar.gz "$work/cache"; fi
fi

tar -xOf "$work/package.tar" contents.tar.gz | tar -xz -C "$work/tempo_db"
echo "Package contents:"
(cd "$work/tempo_db" && find . -type f | sort)
if (cd "$work/tempo_db" && find . -type f | grep -E '(test|bench|tmp|target|\.so|\.vortex|\.log|\.env)(/|$)'); then
  echo "The package has files that do not belong in it." >&2
  exit 1
fi

cd "$work"
mix new sample --sup >/dev/null
cd sample
sed -i 's|# {:dep_from_hexpm.*|{:tempo_db, path: "../tempo_db"}|' mix.exs
cp "$root/examples/consumer/check.exs" .
export MIX_ENV=prod
mix deps.get >/dev/null
mix compile
mix run check.exs write "$work/data" &
writer=$!
# The writer kills its own VM, so this fails.
if wait "$writer"; then echo "The writer should have been killed." >&2; exit 1; fi
mix run check.exs read "$work/data"
mix run check.exs restore "$work/data"
