#!/bin/sh
# Runs scripts/consumer.sh with a package in an image of Elixir, on Debian or Alpine.
#
#     scripts/consumer_in_docker.sh elixir:1.20-otp-29-alpine PACKAGE.tar [ARCHIVES]
set -eu
image=$1
root=$(cd "$(dirname "$0")/.." && pwd)
package=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
set -- -v "$root/scripts:/repo/scripts:ro" -v "$root/examples:/repo/examples:ro" -v "$package:/package.tar:ro" \
  ${3:+-v "$(cd "${3:-.}" && pwd):/archives:ro"}

# The data is on a volume, as the file system of the container is not one that is tested. Alpine has a `flock` that lacks
# options.
docker run --rm "$@" -v /data -e TMPDIR=/data "$image" sh -euc '
  if command -v apk >/dev/null; then apk add --no-cache util-linux >/dev/null
  else (apt-get update && apt-get install -y ca-certificates) >/dev/null; fi
  if command -v cargo; then echo "This image has Rust." >&2; exit 1; fi
  mix local.hex --force >/dev/null
  mix local.rebar --force >/dev/null
  if [ -d /archives ]; then set -- /archives; fi
  /repo/scripts/consumer.sh /package.tar "$@"
'
