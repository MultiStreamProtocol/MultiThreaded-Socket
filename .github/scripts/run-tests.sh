#!/bin/bash
# Builds the tests in the image and runs them: run-tests.sh <image> [cmake options].
# CC, CXX and the *SAN_OPTIONS of the environment go to the containers. What was
# compiled stays in .ccache for the next run.
#
# Most tests wait more than they compute, so several containers run them at a
# time. Each has its own network, since the tests share ports, and its own /tmp.
# The heavy test keeps most cores busy and has a deadline: it runs alone, after
# the others.
set -euo pipefail

image=$1
shift
parts=3
heavy=RemoteFileSystemTest.ParallelListAndReadFiles
root=$(cd "$(dirname "$0")/../.." && pwd)
build=/workspace/SimpleNetworkProtocol/build
settings=(-v "$root:/workspace" -w "$build" --entrypoint "" -e CC -e CXX
    -e TSAN_OPTIONS -e ASAN_OPTIONS -e UBSAN_OPTIONS
    -e CCACHE_DIR=/workspace/.ccache -e CCACHE_MAXSIZE=1G
    # Some runners are much slower than others.
    -e SNP_TEST_TIME_SCALE=2)

# The runners differ in speed: a test that ran out of time needs this to be judged.
echo "=== machine: kernel $(uname -r), $(nproc) CPUs, $(free -h | awk '/^Mem/ { print $2 }') of memory"
lscpu | grep -E 'Model name|MHz|L3' || true

containers=()
cleanup() {
    if ((${#containers[@]})); then
        docker rm -f "${containers[@]}" >/dev/null || true
    fi
}
trap cleanup EXIT

# Runs a part of the tests: <name> <parts> <part> <filter>
run_tests() {
    local name=$1 start=$SECONDS status=0 pid
    pid=$(docker inspect -f '{{.State.Pid}}' "snp-$name")
    # The settings of the host do not reach the network of the container. Those
    # that are not per network are not there, and hold for all.
    sudo nsenter -t "$pid" -n sysctl -q -e -p "$root/SimpleNetworkProtocol/sysctl.conf" 2>/dev/null || true
    sudo nsenter -t "$pid" -n tc qdisc replace dev lo root fq
    # Shown as it comes: a hung test must be seen when the job is cut off.
    docker exec -e GTEST_TOTAL_SHARDS="$2" -e GTEST_SHARD_INDEX="$3" -w /tmp "snp-$name" \
        "$build/SimpleNetworkProtocolTest" --gtest_filter="$4" 2>&1 | sed -u "s/^/$name| /" || status=$?
    echo "=== $name: exit code $status, $((SECONDS - start)) s"
    return "$status"
}

start_container() {
    containers+=("snp-$1")
    docker run -d --init --name "snp-$1" --privileged --device /dev/fuse \
        --security-opt apparmor:unconfined "${settings[@]}" "$image" sleep infinity >/dev/null
}

docker run --rm "${settings[@]}" "$image" bash -c \
    '# Images before v18 do not have it; without it the build is only slower.
    command -v ccache >/dev/null || dnf install -y -q ccache || true
    cmake -G Ninja -DCMAKE_BUILD_TYPE=Debug "$@" .. && cmake --build . -- -j"$(nproc)" || exit 1
    if command -v ccache >/dev/null; then ccache -s; chmod -R a+rwX "$CCACHE_DIR"; fi' build "$@"
echo "=== built in $SECONDS s"

failed=0
jobs=()
for ((part = 0; part < parts; ++part)); do
    start_container "part$part"
    run_tests "part$part" "$parts" "$part" "-$heavy" &
    jobs+=($!)
done
for job in "${jobs[@]}"; do
    wait "$job" || failed=1
done
start_container heavy
run_tests heavy 1 0 "$heavy" || failed=1
exit "$failed"
