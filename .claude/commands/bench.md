---
allowedTools:
  - Bash
---

Measure the speed of the filesystem with a server and a client on this machine, in Docker. `docs/performance.md` describes the tests and has earlier results.

## Steps

1. **Stop whatever else loads the machine**, or tell the user what does. 8 GB of memory must be free.

2. **Run the tests:**
   ```bash
   SimpleNetworkProtocol/bench/run.sh $ARGUMENTS
   ```
   To judge a change, measure both versions in one run: build the old commit in a worktree with its own `SimpleNetworkProtocol/bench/build.sh` (or copy `build-bench` before the change), then `COMPARE="<hash>=<dir with the binaries>"`.

3. **Report results:**
   - Both numbers with their ranges. If the ranges overlap, call it no difference.
   - What got slower, too.
   - Commit, packet size, and where the files were (tmpfs or a disk).

## Notes
- `link` as the first argument measures over a link with delay and loss: `--rate GBIT`, `--rtt MS`, `--loss PERCENT`, `--tests read,write,share-read,share-write,tcp-first,tcp-late`. Use it for every change to the transport: loopback has neither.
- Options without `link`: `--rounds N`, `--packet-size 8K`, `--tests read,write,small,random`, `--server-options=--direct-writes`. `SHARE_DIR` puts the server's files on a disk.
- About 20 s per round and version for all tests, and the first build.
- Add results to `docs/performance.md` only for a commit, not for a tree with changes (`-dirty`).
