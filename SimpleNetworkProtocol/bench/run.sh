#!/usr/bin/env bash
# Measure the speed of the filesystem: server and client on this machine, in Docker.
# How to read the results, and earlier ones: docs/performance.md.
#
# Usage: SimpleNetworkProtocol/bench/run.sh [--rounds N] [--packet-size SIZE] [--tests LIST]
#                                              [--server-options OPTIONS]
#   see bench.py for the options; the default is 5 rounds of all tests with 1300 bytes
#
# The server and client are built first in SimpleNetworkProtocol/build-bench: RelWithDebInfo,
# no sanitizers. Nothing else should run on the machine meanwhile. The files lie in memory, so
# about 8 GB of it must be free.
#
# Environment:
#   BUILD_DIR    use the binaries of this existing build dir instead, without building,
#                relative to the repo root
#   COMPARE      binaries of other commits, measured in turn with these: "name=dir name=dir"
#   SHARE_DIR    keep the server's files in a folder snp-bench there, to measure with a disk
#   BASE_IMAGE   toolchain image to build on (default: clang-tidy-image)
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO=$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)
BASE_IMAGE=${BASE_IMAGE:-clang-tidy-image}
IMAGE=snp-bench-image

if [ -z "${BUILD_DIR:-}" ]; then
    BUILD_DIR=SimpleNetworkProtocol/build-bench
    mkdir -p "$REPO/$BUILD_DIR"
    echo '*' >"$REPO/$BUILD_DIR/.gitignore"
    echo "Building server and client (RelWithDebInfo, no sanitizers) in $BUILD_DIR" >&2
    docker run --rm -u "$(id -u):$(id -g)" --security-opt label=disable \
        --mount type=bind,src="$REPO",dst=/build --entrypoint bash "$BASE_IMAGE" -c "
            set -e
            CC=clang CXX=clang++ cmake -S /build/SimpleNetworkProtocol -B /build/$BUILD_DIR -G Ninja \
                -DCMAKE_BUILD_TYPE=RelWithDebInfo -DENABLE_TESTS=OFF \
                -DENABLE_TSAN=OFF -DENABLE_ASAN=OFF -DENABLE_UBSAN=OFF >/dev/null
            cmake --build /build/$BUILD_DIR --target SimpleNetworkProtocolServer SimpleNetworkProtocolClient
        " >"$REPO/$BUILD_DIR/build.log" 2>&1 || {
        tail -n 40 "$REPO/$BUILD_DIR/build.log" >&2
        echo "error: build failed, see $BUILD_DIR/build.log" >&2
        exit 2
    }
fi

docker build --quiet --build-arg BASE_IMAGE="$BASE_IMAGE" --tag "$IMAGE" "$SCRIPT_DIR" >/dev/null

ARGS=()
MOUNTS=()
add_binaries() { # name, directory
    ARGS+=(--bin "$1=/bin-$1")
    MOUNTS+=(--mount "type=bind,src=$(cd "$2" && pwd),dst=/bin-$1,readonly")
}
for entry in ${COMPARE:-}; do
    add_binaries "${entry%%=*}" "${entry#*=}"
done
# -dirty: with changes that are not committed.
add_binaries "$(git -C "$REPO" describe --always --dirty --abbrev=7 --exclude '*')" "$REPO/$BUILD_DIR"

if [ -n "${SHARE_DIR:-}" ]; then
    MOUNTS+=(--mount "type=bind,src=$(cd "$SHARE_DIR" && pwd),dst=/disk")
fi

# --privileged: it mounts FUSE and tmpfs, and counts the memory traffic with perf.
docker run --rm --init --privileged --network none --device /dev/fuse --security-opt label=disable \
    "${MOUNTS[@]}" --mount type=bind,src="$SCRIPT_DIR",dst=/bench-scripts,readonly \
    "$IMAGE" -c 'mkdir -p /bench && mount -t tmpfs -o size=7g,huge=always tmpfs /bench && exec python3 /bench-scripts/bench.py "$@"' \
    bench "${ARGS[@]}" "$@"
