#!/bin/sh
# Builds the Hex package, unpacks it into a new application outside this project, and runs
# examples/consumer/check.exs there. This shows that the package is complete.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

cd "$root"
MIX_ENV=dev mix hex.build --unpack --output "$work/tempo_db"
echo "Package contents:"
(cd "$work/tempo_db" && find . -type f | sort)
if (cd "$work/tempo_db" && find . -type f | grep -E '(test|bench|tmp|\.vortex|\.log|\.env)(/|$)'); then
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
