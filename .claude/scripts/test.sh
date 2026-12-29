#!/usr/bin/env bash
# Run SimpleNetworkProtocolTest inside Docker.
# Usage: test.sh [gtest_filter]
#   Without a filter all tests run, in several containers at the same time.
#
# Environment:
#   TEST_SHARDS           how many (default: a half of the CPUs, 6 at most; 1 with a filter)
#   SNP_TEST_PACKET_SIZE  1300 (default) or 8K
#   BUILD_DIR             where the test binary is (default: SimpleNetworkProtocol/build)
#
# Logs of several containers: $BUILD_DIR/test-logs.
set -euo pipefail

FILTER="${1:-*}"
BUILD_DIR=${BUILD_DIR:-SimpleNetworkProtocol/build}
SHARDS=${TEST_SHARDS:-}
if [ -z "$SHARDS" ]; then
  SHARDS=$(($(nproc) / 2))
  SHARDS=$((SHARDS > 6 ? 6 : SHARDS))
  if [ "$FILTER" != "*" ] || [ "$SHARDS" -lt 1 ]; then
    SHARDS=1
  fi
fi

REPO=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
HOST_SRC=$(awk '/\/workspace /{print $4; exit}' /proc/self/mountinfo)
HOST_SRC=${HOST_SRC:-$REPO}

# As root: some tests create devices or write as another user.
run_shard() {
  docker run --rm --init \
    --device /dev/fuse \
    --cap-add SYS_ADMIN \
    --mount type=bind,src="$HOST_SRC",dst=/build \
    --security-opt label=disable \
    --security-opt apparmor=unconfined \
    -e SNP_TEST_PACKET_SIZE="${SNP_TEST_PACKET_SIZE:-1300}" \
    -e GTEST_TOTAL_SHARDS="$SHARDS" \
    -e GTEST_SHARD_INDEX="$1" \
    -e GTEST_FILTER="$FILTER" \
    clang-tidy-image -c "/build/$BUILD_DIR/SimpleNetworkProtocolTest"
}

if [ "$SHARDS" -eq 1 ]; then
  run_shard 0
  exit
fi

LOGS="$REPO/$BUILD_DIR/test-logs"
mkdir -p "$LOGS"
PIDS=()
for ((i = 0; i < SHARDS; ++i)); do
  run_shard "$i" >"$LOGS/$i.log" 2>&1 &
  PIDS+=($!)
done

FAILED=0
for ((i = 0; i < SHARDS; ++i)); do
  CODE=0
  wait "${PIDS[$i]}" || CODE=$?
  echo "Part $((i + 1)) of $SHARDS: exit $CODE, $(grep -ac '^\[       OK' "$LOGS/$i.log" || true) passed, $(grep -ac '^\[  SKIPPED \] .*ms)' "$LOGS/$i.log" || true) skipped"
  if [ "$CODE" -ne 0 ]; then
    FAILED=1
    grep -aE '^\[  FAILED  \] .*ms\)|: Failure$|ThreadSanitizer: |runtime error: ' "$LOGS/$i.log" | sort -u | head -n 20 || true
    echo "  see $LOGS/$i.log"
  fi
done
exit "$FAILED"
