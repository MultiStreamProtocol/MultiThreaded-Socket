---
allowedTools:
  - Bash
---

Run xfstests against the SimpleNetworkProtocol FUSE filesystem inside Docker (`snp-xfstests-image`, built on `clang-tidy-image` automatically). `run.sh` first builds the server and client itself in `SimpleNetworkProtocol/build-xfstests` (RelWithDebInfo, no sanitizers, no tests); no `/build` needed.

## Steps

1. **Run xfstests:**
   ```bash
   SimpleNetworkProtocol/xfstests/run.sh $ARGUMENTS
   ```

2. **Report results:**
   - Give the passed / failed / not run counts from the last lines.
   - List any **NEW FAILURES** (failures missing from `SimpleNetworkProtocol/xfstests/expected-failures.list`). These are regressions.
   - List tests that are **now passing** and should be removed from the baseline.
   - Do not attempt to fix failures unless the user asks.

## Notes
- No arguments: the basic, fast tests in `SimpleNetworkProtocol/xfstests/basic.list` (about 3 minutes, plus the first build).
- Other arguments go to xfstests `./check`: `-g quick` (whole quick group, slow), `generic/001 generic/257`.
- `--update-baseline` (first argument) rewrites `expected-failures.list` from the run. Use it only when the user asks to accept the new results.
- `BUILD_DIR=SimpleNetworkProtocol/build SimpleNetworkProtocol/xfstests/run.sh ...` runs on an existing build (e.g. Debug + TSan) without building. Much slower: TSan costs ~20x per request.
- Results go to `SimpleNetworkProtocol/build-xfstests/xfstests-results/`: `check.log`, `xfstests/generic/<test>.out.bad` and `.full`, and daemon logs in `logs/`.
- The container runs `--privileged` (it mounts FUSE as root).
