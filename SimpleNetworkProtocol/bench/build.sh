#!/usr/bin/env bash
# Build the server and the client in Docker: RelWithDebInfo, no sanitizers, no tests.
# Usage: SimpleNetworkProtocol/bench/build.sh <build dir, relative to the repo root>
#   BASE_IMAGE  toolchain image (default: clang-tidy-image)
set -euo pipefail

BUILD_DIR=$1
REPO=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
mkdir -p "$REPO/$BUILD_DIR"
echo '*' >"$REPO/$BUILD_DIR/.gitignore"
echo "Building server and client (RelWithDebInfo, no sanitizers) in $BUILD_DIR" >&2
# ccache only in the CI, which keeps .ccache. The user has no home directory in the
# image, so ccache needs to be told where to write.
CCACHE_ARGS=(-e CCACHE_DISABLE=1)
if [ -n "${GITHUB_ACTIONS:-}" ]; then
    CCACHE_ARGS=(-e CCACHE_DIR=/build/.ccache -e CCACHE_MAXSIZE)
fi
docker run --rm -u "$(id -u):$(id -g)" --security-opt label=disable \
    "${CCACHE_ARGS[@]}" \
    --mount type=bind,src="$REPO",dst=/build --entrypoint bash "${BASE_IMAGE:-clang-tidy-image}" -c "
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
