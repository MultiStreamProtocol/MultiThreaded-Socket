---
allowedTools:
  - Bash
  - Edit
  - Read
---

Run clang-tidy on all C/C++ files changed vs master (committed or not), auto-fix all warnings, then run clang-format on those same files. Uses the local Docker image `clang-tidy-image`.

## Steps

1. **Get changed files and resolve host path:**
   ```bash
   .claude/scripts/tidy-get-files.sh
   ```
   Parse `HOST_SRC=<path>` from the first line of output. Collect the remaining lines as the file list.
   If there are no files, report that and stop.

2. **Build compile_commands.json, run clang-tidy --fix, and clang-format:**
   ```bash
   .claude/scripts/tidy-fix.sh <HOST_SRC> <FILES>
   ```

3. **Verify — re-run clang-tidy without --fix** to collect any remaining diagnostics:
   ```bash
   .claude/scripts/tidy-verify.sh <HOST_SRC> <FILES>
   ```

3a. **Fix remaining errors manually** — for each remaining clang-tidy warning/error:
   - Read the affected file
   - Understand the diagnostic and fix it directly using the Edit tool
   - Re-run `tidy-verify.sh` on that file to confirm the fix
   - Repeat until all diagnostics are resolved
   - Only ask the user for guidance if you genuinely cannot determine the correct fix (e.g. ambiguous design decision, missing context, or a change that could break unrelated code).

4. **Report results** — show which files were modified and summarize any remaining issues.

## Notes
- The Docker image is `clang-tidy-image` (built from `clang-tidy-docker/`). If it's not present, tell the user to build it first: `cd clang-tidy-docker && ./builddocker.sh build`
- `HOST_SRC` is the path of the repo on the host, which Docker needs. If Claude Code itself runs in a container (repo at `/workspace`), it is another path than the one seen there: `tidy-get-files.sh` finds it in both cases.
- `git add` new files first, or they are not in the list.
- The repo root is mounted at `/build` inside the container
- File paths passed to clang-tidy/clang-format inside the container must use the `/build/` prefix
