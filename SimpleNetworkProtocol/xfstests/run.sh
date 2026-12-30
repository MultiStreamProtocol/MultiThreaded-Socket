#!/usr/bin/env bash
# Run xfstests against the SimpleNetworkProtocol FUSE filesystem in Docker.
#
# Usage: SimpleNetworkProtocol/xfstests/run.sh [--update-baseline] [check args...]
#   (no args)           basic, fast tests from basic.list
#   -g quick            the whole xfstests "quick" group
#   generic/001 ...     specific tests
#   --update-baseline   rewrite expected-failures.list from this run
#
# By default the server and client are built first in SimpleNetworkProtocol/build-xfstests:
# RelWithDebInfo, no sanitizers (they are enabled only in Debug builds) and no tests.
# ThreadSanitizer makes every request ~20x slower, which turns the metadata-heavy
# tests into many minutes.
#
# Environment:
#   BUILD_DIR       use the binaries of this existing build dir instead, without building,
#                   relative to the repo root (e.g. SimpleNetworkProtocol/build for the
#                   Debug + sanitizers build)
#   PACKET_SIZE     --packet-size of the server and the client: 1300 (default) or 8K
#   SERVER_OPTIONS  more options of the server, such as --direct-writes
#   BASE_IMAGE      toolchain image to build on (default: clang-tidy-image)
#   XFSTESTS_IMAGE  name of the runner image (default: snp-xfstests-image)
#
# Results: $BUILD_DIR/xfstests-results (check.log, per-test output, daemon logs).
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO=$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)

# When this runs inside a dev container that talks to the host Docker daemon,
# bind mounts need the host path of the workspace (same as .claude/scripts).
HOST_SRC=$(awk '/\/workspace /{print $4; exit}' /proc/self/mountinfo)
HOST_SRC=${HOST_SRC:-$REPO}

BASE_IMAGE=${BASE_IMAGE:-clang-tidy-image}
XFSTESTS_IMAGE=${XFSTESTS_IMAGE:-snp-xfstests-image}

if [ -z "${BUILD_DIR:-}" ]; then
    BUILD_DIR=SimpleNetworkProtocol/build-xfstests
    mkdir -p "$REPO/$BUILD_DIR"
    echo '*' >"$REPO/$BUILD_DIR/.gitignore"
    echo "Building server and client (RelWithDebInfo, no sanitizers) in $BUILD_DIR"
    # ccache only in the CI, which keeps .ccache. The user has no home directory in the
    # image, so ccache needs to be told where to write.
    CCACHE_ARGS=(-e CCACHE_DISABLE=1)
    if [ -n "${GITHUB_ACTIONS:-}" ]; then
        CCACHE_ARGS=(-e CCACHE_DIR=/build/.ccache -e CCACHE_MAXSIZE)
    fi
    docker run --rm \
        -u "$(id -u):$(id -g)" \
        "${CCACHE_ARGS[@]}" \
        --mount type=bind,src="$HOST_SRC",dst=/build \
        --entrypoint bash \
        "$BASE_IMAGE" -c "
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

docker build --quiet \
    --build-arg BASE_IMAGE="$BASE_IMAGE" \
    --tag "$XFSTESTS_IMAGE" \
    "$SCRIPT_DIR" >/dev/null

TTY_ARGS=()
[ -t 1 ] && TTY_ARGS=(-t)

docker run --rm "${TTY_ARGS[@]}" \
    --privileged \
    --device /dev/fuse \
    --mount type=bind,src="$HOST_SRC",dst=/build \
    -e SNP_BIN_DIR="/build/$BUILD_DIR" \
    -e SNP_RESULTS_DIR="/build/$BUILD_DIR/xfstests-results" \
    -e SNP_PACKET_SIZE="${PACKET_SIZE:-1300}" \
    -e SNP_SERVER_OPTIONS="${SERVER_OPTIONS:-}" \
    -e HOST_UID="$(id -u)" \
    -e HOST_GID="$(id -g)" \
    "$XFSTESTS_IMAGE" \
    /build/SimpleNetworkProtocol/xfstests/run-in-container.sh "$@"
