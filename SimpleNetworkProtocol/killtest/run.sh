#!/usr/bin/env bash
# Kill the server again and again while files are written, and compare the files afterwards.
# In Docker; about 45 s after the build.
#
# Usage: SimpleNetworkProtocol/killtest/run.sh [--packet-size SIZE] [--seconds N] [--server-options OPTIONS]
#                                                 [--encryption] [--forge]
#   the default is 8K and --direct-writes, where the server does several writes of one file
#   at the same time; see killtest.py
#
# Environment:
#   BUILD_DIR   use the binaries of this existing build dir instead, without building, relative
#               to the repo root (the default is the RelWithDebInfo build of bench/run.sh)
#   BASE_IMAGE  toolchain image to build on (default: clang-tidy-image)
#
# Exit status: 0 if all files are right on both sides.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO=$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)
export BASE_IMAGE=${BASE_IMAGE:-clang-tidy-image}
BENCH="$REPO/SimpleNetworkProtocol/bench"

if [ -z "${BUILD_DIR:-}" ]; then
    BUILD_DIR=SimpleNetworkProtocol/build-bench
    "$BENCH/build.sh" "$BUILD_DIR"
fi
docker build --quiet --build-arg BASE_IMAGE="$BASE_IMAGE" --tag snp-bench-image "$BENCH" >/dev/null

# --privileged: it mounts FUSE.
docker run --rm --init --privileged --network none --device /dev/fuse --security-opt label=disable \
    --tmpfs /work:size=2g \
    --mount "type=bind,src=$REPO/$BUILD_DIR,dst=/binaries,readonly" \
    --mount "type=bind,src=$SCRIPT_DIR,dst=/killtest,readonly" \
    --entrypoint python3 snp-bench-image /killtest/killtest.py "$@"
