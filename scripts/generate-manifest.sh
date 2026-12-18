#!/bin/sh
# Run after editing schema/manifest.fbs. Ordinary builds use the checked-in bindings.
set -eu
cd "$(dirname "$0")/.."
if [ "$(flatc --version)" != "flatc version 24.12.23" ]; then
    echo "Install flatc 24.12.23 to regenerate the manifest bindings." >&2
    exit 1
fi
flatc --rust --gen-mutable --gen-all --rust-module-root-file --gen-object-api \
    -I schema -o src/generated schema/manifest.fbs
