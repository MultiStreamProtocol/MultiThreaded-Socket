#!/bin/bash
# Runs xfstests against the SimpleNetworkProtocol FUSE filesystem.
# Runs inside snp-xfstests-image as root; start it through run.sh.
#
# Usage: run-in-container.sh [--update-baseline] [check args...]
#   no check args       run the tests listed in basic.list
#   check args          passed to xfstests ./check, e.g. `-g quick` or `generic/001`
#   --update-baseline   rewrite expected-failures.list from this run
#
# Environment:
#   SNP_BIN_DIR       dir with SimpleNetworkProtocolServer/Client (required)
#   SNP_RESULTS_DIR   where results and daemon logs go (required)
#   SNP_PACKET_SIZE   --packet-size of the server and the client (default: 1300)
#   SNP_SERVER_OPTIONS  more options of the server
#   HOST_UID/HOST_GID owner to give the results and updated baseline
#
# Exit status: 0 when every failure is listed in expected-failures.list,
# 1 on a new failure (regression), 2 on a setup error.
set -uo pipefail

HERE=$(dirname "$(readlink -f "$0")")
XFSTESTS=/opt/xfstests
BASELINE="$HERE/expected-failures.list"

UPDATE_BASELINE=false
if [ "${1:-}" = "--update-baseline" ]; then
    UPDATE_BASELINE=true
    shift
fi

: "${SNP_BIN_DIR:?SNP_BIN_DIR is not set}"
: "${SNP_RESULTS_DIR:?SNP_RESULTS_DIR is not set}"
for bin in SimpleNetworkProtocolServer SimpleNetworkProtocolClient; do
    if [ ! -x "$SNP_BIN_DIR/$bin" ]; then
        echo "error: $SNP_BIN_DIR/$bin not found; build the project first" >&2
        exit 2
    fi
done

# Strip comments and blank lines from a test list file.
read_list() { sed -e 's/#.*//' -e 's/[[:space:]]//g' -e '/^$/d' "$1"; }

STATE_DIR=/var/lib/snp-xfstests
LOG_DIR="$SNP_RESULTS_DIR/logs"
rm -rf "$SNP_RESULTS_DIR" "$STATE_DIR"
mkdir -p "$SNP_RESULTS_DIR" "$LOG_DIR" "$STATE_DIR" /mnt/snp-test /mnt/snp-scratch

install -m 0755 "$HERE/mount.fuse.snp" /usr/sbin/mount.fuse.snp
cat >/etc/snp-xfstests.conf <<EOF
SNP_BIN_DIR=$SNP_BIN_DIR
SNP_STATE_DIR=$STATE_DIR
SNP_LOG_DIR=$LOG_DIR
SNP_PACKET_SIZE=${SNP_PACKET_SIZE:-1300}
SNP_SERVER_OPTIONS="${SNP_SERVER_OPTIONS:-}"
EOF
cp "$HERE/local.config" "$XFSTESTS/local.config"

# Daemons started by mount.fuse.snp run detached; stop them and unmount on exit.
cleanup() {
    umount -l /mnt/snp-test 2>/dev/null
    umount -l /mnt/snp-scratch 2>/dev/null
    /usr/sbin/mount.fuse.snp --stop-all
    if [ -n "${HOST_UID:-}" ]; then
        chown -R "$HOST_UID:${HOST_GID:-$HOST_UID}" "$SNP_RESULTS_DIR"
        $UPDATE_BASELINE && chown "$HOST_UID:${HOST_GID:-$HOST_UID}" "$BASELINE"
    fi
}
trap cleanup EXIT

if [ $# -eq 0 ]; then
    mapfile -t CHECK_ARGS < <(read_list "$HERE/basic.list")
else
    CHECK_ARGS=("$@")
fi

cd "$XFSTESTS" || exit 2
echo "xfstests: ./check ${CHECK_ARGS[*]}"
RESULT_BASE="$SNP_RESULTS_DIR/xfstests" ./check "${CHECK_ARGS[@]}" 2>&1 | tee "$SNP_RESULTS_DIR/check.log"

# ./check prints the summary as "Ran: ...", "Not run: ...", "Failures: ...".
summary() { sed -n "s/^$1: //p" "$SNP_RESULTS_DIR/check.log" | tail -n1 | tr ' ' '\n' | sed '/^$/d' | sort -u; }
RAN=$(summary "Ran") # includes the "Not run" tests
NOT_RUN=$(summary "Not run")
FAILED=$(summary "Failures")
if [ -z "$RAN" ]; then
    echo "error: xfstests ran no tests, see $SNP_RESULTS_DIR/check.log" >&2
    exit 2
fi
PASSED=$(comm -23 <(echo "$RAN") <(printf '%s\n' "$FAILED" "$NOT_RUN" | sort -u))
EXPECTED=$(read_list "$BASELINE" | sort -u)

NEW_FAILURES=$(comm -23 <(echo "$FAILED") <(echo "$EXPECTED") | sed '/^$/d')
NOW_PASSING=$(comm -12 <(echo "$PASSED") <(echo "$EXPECTED") | sed '/^$/d')

if $UPDATE_BASELINE; then
    # Keep entries for tests that did not run this time, replace the rest.
    {
        echo "# xfstests that are known to fail on the SimpleNetworkProtocol FUSE filesystem."
        echo "# run.sh fails only on failures missing from this list. Regenerate with"
        echo "# \`run.sh --update-baseline [check args]\` after a change fixes or breaks tests."
        { comm -23 <(echo "$EXPECTED") <(echo "$RAN"); echo "$FAILED"; } | sed '/^$/d' | sort -u
    } >"$BASELINE.new"
    mv "$BASELINE.new" "$BASELINE"
    echo "Baseline updated: $BASELINE"
    exit 0
fi

echo
count() { echo "$1" | sed '/^$/d' | wc -l; }
echo "Passed: $(count "$PASSED"), failed: $(count "$FAILED"), not run: $(count "$NOT_RUN") (known failures: expected-failures.list)"
if [ -n "$NOW_PASSING" ]; then
    echo "Now passing, remove from expected-failures.list (or run with --update-baseline):"
    echo "$NOW_PASSING" | sed 's/^/  /'
fi
if [ -n "$NEW_FAILURES" ]; then
    echo "NEW FAILURES (not in expected-failures.list):"
    echo "$NEW_FAILURES" | sed 's/^/  /'
    echo "Details: $SNP_RESULTS_DIR/xfstests/<test>.out.bad, .full; daemon logs: $LOG_DIR"
    exit 1
fi
echo "No new failures."
