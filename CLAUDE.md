# MultiThreaded-Socket


High-performance custom transport protocol over UDP with a FUSE3-based remote filesystem (Linux). Written in C++23.

## Repository Structure

```
/
├── SimpleNetworkProtocol/     # Main project (C++23, CMake)
├── MS Network API test/       # Legacy Windows prototype using WinSock select API
├── clang-tidy-docker/         # Docker image definition, see its Dockerfile
└── docs/                      # Documentation: architecture.md, status.md, performance.md
```

The build output is in `SimpleNetworkProtocol/build/`.

### MS Network API test/

Early Windows prototype of the network API built on WinSock2 `select()`. Contains `IPacket`/`IPipe` interfaces and `SelectPipe`/`SelectWriteThread` implementations. Superseded by `SimpleNetworkProtocol/`.

## Build & Workflow

All commands run inside the `clang-tidy-image` Docker container (repo root mounted at `/build`).

| Task | Command |
|------|---------|
| Configure (Debug) | `/generate-project` |
| Configure (Release) | `/generate-project-release` |
| Build | `/build` |
| Run tests | `/test` |
| Lint & format | `/tidy` |
| xfstests (FUSE fs) | `/xfstests [check args]` |
| Measure the speed | `/bench [options]` |
| Kill the server while files are written | `SimpleNetworkProtocol/killtest/run.sh` |

Run `/tidy` before committing — it auto-fixes clang-tidy warnings and applies clang-format.

**Without a shell** (agents of agent-factory): the slash commands are not for you, the factory and CI build, lint and test after you. New `.cpp`/`.hpp` files under `src/`, `include/` and `test/` are found by CMake, do not list them. The compiler and clang-tidy treat every warning as an error, so read the declaration of what you call. CI applies clang-format itself.

## Rules

Read `.claude/skills/architecture/SKILL.md` before you plan, implement or review a change to the protocol, jobs, client cache, server tree or transport, and `docs/status.md` for the known gaps. In every change:

- **Each bug fix has a regression test** that fails without the fix. Do not make a test pass with a longer timeout, a sleep or a weaker check.
- **Each FUSE request gets exactly one reply**, on errors and during unmount too. Reads that wait for a block are always answered or asked again.
- **State belongs to one queue**; move work there instead of adding a lock:
  - main queue: the `Leaf` tree, `ClientMetadata`, `ServerFiles`, `ClientSession`, `SessionRecovery`;
  - the inode's `cacheTreeQueue` shard: `BlockCache` with its parts, the entries of `CacheIndex`.
- **Packets are created only at start** and destroyed at the end, on client and server. Each one returns to the pool it came from, on every path.
- **A change covered by `fsync` must not get lost.** Without it, a crash of the client may undo the last changes, but never an earlier one and not a later one. If the server's file changed too, the ranges the client wrote win, the rest comes from the server, and it is logged.
- **A claim about speed needs a measurement** (RelWithDebInfo, before and after): `/bench`. Results, and what did not help, go to `docs/performance.md`, not to `docs/architecture.md`.
- **A change to writes, the journal or sessions** also has to pass the kill test.
- Keep a refactoring and a change in behaviour in separate pull requests.

## Project Structure

```
SimpleNetworkProtocol/
├── ProtocolCommon/            # Jobs, queues, message types and streams used by both sides
├── ProtocolClient/            # Client: jobs for FUSE requests and answers, block cache jobs, journal, recovery
├── ProtocolServer/            # Server: jobs that answer requests, order of requests, inotify events
├── SimpleNetworkProtocolLib/  # Core transport library: connections, queues, congestion control, serialization
├── FileSystemCommon/          # File tree, block cache, sessions, file handles (no libfuse)
├── FileSystemClient/          # FUSE3 daemon and kernel notifications (links libfuse3)
├── FileSystemServer/          # inotify watcher
├── Packet/                    # IPacket abstraction — header types, seq numbers, payload
├── Logger/                    # Thread-safe logging (LOGGER macro, timestamps, stdout)
├── Memory/                    # PMR-compatible pool allocators (per-thread + global)
├── LockedList/                # Thread-safe MultiList with blocking wait / splice semantics
├── Thread/                    # SpinLock
├── ui/                        # Electron UI, only a stub
├── test/                      # Google Test files (auto-discovered by CMake)
├── bench/                     # Performance tests: run.sh, results in docs/performance.md
├── killtest/                  # Kills the server while files are written, then compares them
├── xfstests/                  # xfstests runner: Docker image, mount.fuse.snp helper, test list, known-failure baseline
└── external/                  # googletest, tracy (git submodules)
```

Read [docs/architecture.md](docs/architecture.md) before you change a module, a queue, a thread or a flow: it has the modules, the threads with the state each owns, the main flows (read, local change, `fsync`, session), the durability of writes, the key classes with their headers, and the design decisions. Update it in the same change as any change to a module, queue, thread or flow.

### A new operation

A file operation is a chain of jobs, e.g. for create: `RequestCreateJob` (client, sends) → `ResponseCreateJob` (server, does it and answers) → `ResponseCreateInJob` (client, applies the answer and replies to FUSE). A new operation needs these three, a `MessageType`, and a case in `ServerMessageTypeReadJob` and `ClientMessageTypeReadJob`.

### test/

Google Test files, one per subject. Before writing helpers look at `FakeSession` (real FUSE requests without a mount), `ServerJobHelpers` and `MetadataCacheFixture` (jobs without a network), `RemoteServers` and `MountHelpers` (client and server with a real mount), `FileHelpers`. Prefer a test without a mount: it runs without `/dev/fuse`.

## CMake Options

| Option | Default | Purpose |
|--------|---------|---------|
| `ENABLE_PRECOMPILE_HEADERS` | ON | Speed up builds |
| `ENABLE_CCACHE` | ON | Compile with ccache if it is installed: files compiled before are taken from its cache |
| `ENABLE_TRACY` | OFF | Tracy profiler integration |
| `ENABLE_TSAN` | ON | Thread sanitizer (Debug builds only; ~4x RSS per allocation) |
| `ENABLE_ASAN` | OFF | Address sanitizer (Debug only; mutually exclusive with TSan) |
| `ENABLE_UBSAN` | ON | Undefined behavior sanitizer (Debug only) |
| `ENABLE_TESTS` | ON | Build test binary |

## Code Style

- **Formatter:** clang-format, WebKit base style, 4-space indent, no column limit, pointer-left (`int* p`)
- **Linter:** clang-tidy with all checks enabled, warnings treated as errors
  - Key disabled checks: `magic-numbers`, `trailing-return-type`, `misc-include-cleaner`, `cognitive-complexity`, `bugprone-easily-swappable-parameters`
- `UNIT_TESTING=1` is defined in test builds

## Architecture

See [docs/architecture.md](docs/architecture.md). In short:

- **Linux only:** CMake adds the modules only on Linux
- **The server connects, the client accepts**
- **Sending:** `MessageWriter → SendMessageJob → IConnection → SendQueue → UDPQueue → Socket`; sent packets wait in `InFlightQueue` for their acknowledgement
- **Receiving:** `Socket → UDPQueue → RecvQueue → IConnection::Recv → MessageTypeReadJob → MessageReader` → job
