#!/bin/bash
# Builds the Go benchmark binaries into bench/bin, inside Docker (libzstd and zlib are linked statically).
set -e
cd "$(dirname "$0")"
docker image inspect tinywire-bench >/dev/null 2>&1 || docker build -q -t tinywire-bench - < Dockerfile
docker run --rm -v "$PWD/..":/src -v tinywire-gocache:/go/pkg -v tinywire-buildcache:/root/.cache -w /src tinywire-bench \
  sh -c 'for c in server load codec interop; do go build -o bench/bin/$c ./bench/cmd/$c || exit 1; done'
