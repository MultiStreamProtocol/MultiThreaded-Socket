#!/usr/bin/env bash
# Resolves host-side mount path and lists the C/C++ files changed since the branch left master,
# also those not committed. New files count once they are added (`git add`).
# Output: first line is HOST_SRC=<path>, then one file per line.
set -euo pipefail

HOST_SRC=$(awk '/\/workspace /{print $4; exit}' /proc/self/mountinfo)
HOST_SRC=${HOST_SRC:-$(git -C "$(dirname "$0")" rev-parse --show-toplevel)}
cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
echo "HOST_SRC=$HOST_SRC"

BASE=$(git merge-base origin/master HEAD 2>/dev/null || git merge-base master HEAD)
git diff "$BASE" --name-only --diff-filter=d -- "*.cpp" "*.cc" "*.cxx" "*.c" "*.hpp" "*.hxx" "*.h"
