# MultiThreaded-Socket


High-performance custom transport protocol over UDP with a FUSE3-based remote filesystem (Linux). Written in C++23.

## Repository Structure

```
/
├── SimpleNetworkProtocol/     # Main project (C++23, CMake)
├── MS Network API test/       # Legacy Windows prototype using WinSock select API
├── clang-tidy-docker/         # Docker image definition (Fedora 45: clang, clang-tidy, g++, CMake, libfuse3)
├── build/                     # CMake build output (Debug, RelWithDebInfo)
└── readme/                    # HTML documentation with images
```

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

Run `/tidy` before committing — it auto-fixes clang-tidy warnings and applies clang-format.

**Without a shell** (agents of agent-factory): the slash commands are not for you, the factory and CI build, lint and test after you. New `.cpp`/`.hpp` files under `src/`, `include/` and `test/` are found by CMake, do not list them. The compiler and clang-tidy treat every warning as an error, so read the declaration of what you call. CI applies clang-format itself.

## Rules

Read `.claude/skills/architecture/SKILL.md` before you plan, implement or review a change to the protocol, jobs, client cache, server tree or transport, and `status.md` beside it for the known gaps. In every change:

- **Each bug fix has a regression test** that fails without the fix. Do not make a test pass with a longer timeout, a sleep or a weaker check.
- **Each FUSE request gets exactly one reply**, on errors and during unmount too. Reads that wait for a block are always answered or asked again.
- **State belongs to one queue**; move work there instead of adding a lock:
  - main queue: the `Leaf` tree, `ClientMetadata`, `ServerFiles`, `ClientSession`, `SessionRecovery`;
  - the inode's `cacheTreeQueue` shard: `BlockCache` with its parts, the entries of `CacheIndex`.
- **Packets are created only at start** and destroyed at the end, on client and server. Each one returns to the pool it came from, on every path.
- **A change the client has confirmed must not get lost.** If the server's file changed too, the ranges the client wrote win, the rest comes from the server, and it is logged.
- **A claim about speed needs a measurement** (RelWithDebInfo, before and after).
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
├── xfstests/                  # xfstests runner: Docker image, mount.fuse.snp helper, test list, known-failure baseline
└── external/                  # googletest, tracy (git submodules)
```

### ProtocolCommon/, ProtocolClient/, ProtocolServer/

Orchestrates network I/O and filesystem operations via a worker queue. Key classes: `Job` (base task), `MainJob` (executable work unit), `TaskScheduler` (dispatcher), `NetworkStream` (I/O wrapper), plus specialized job handlers for filesystem requests and file caching, and `SessionRecovery` (client: what a server started anew is told, and the changes an earlier client left in the journal). Bridges `SimpleNetworkProtocolLib` and the `FileSystem*` modules.

A file operation is a chain of jobs, e.g. for create: `RequestCreateJob` (client, sends) → `ResponseCreateJob` (server, does it and answers) → `ResponseCreateInJob` (client, applies the answer and replies to FUSE). A new operation needs these three, a `MessageType`, and a case in `ServerMessageTypeReadJob` and `ClientMessageTypeReadJob`.

### SimpleNetworkProtocolLib/

Core reliable UDP transport library. `FastTransportContext` owns all connections and runs send/recv threads. Each `Connection` is a state machine (`SendingSyn → WaitingSynAck → Data → Closing → Closed`) with three queues: `SendQueue` (outgoing), `RecvQueue` (reorder buffer; its window follows the packets the application gives back), `InFlightQueue` (unacked packets + congestion control). `SpeedController` is the congestion control, after BBR: it measures the speed and the round trip of the link and keeps about as much on its way as the link holds; `InFlightQueue` asks it which packets are lost. `MessageWriter`/`MessageReader` provide `<<`/`>>` streaming over packet lists; `ConnectionWriter`/`ConnectionReader` add async/blocking wrappers on top.

### FileSystemCommon/, FileSystemClient/, FileSystemServer/

FUSE3 daemon (Linux only) that mounts a remote volume at the given directory. Handles directory traversal, metadata, and piece-based cached reads/writes with hash verification. Key classes: `FileSystem` (FUSE daemon), `FileCache` (LRU file handle cache), `File`, `Leaf` (an entry of the tree: names, children, references) with its `BlockCache` (the file's cached blocks, owned by the shard's queue, with `BlockFetches`: the blocks on their way and the reads that wait, `ReadAhead`: how far ahead to fetch, and `DiskBlocks`: the space in the cache file) and `ClientMetadata` (attributes and unconfirmed own changes, main queue), `CacheIndex` (which files have cached data, the limits and what to evict, by shard), `ServerFiles` (the server's side of the tree: which file a `Leaf` is, the IDs given to the client, what the client holds; main queue), `ClientSession` (the client's exchange with the server: requests on their way, open files, unsynced changes; main queue).

### Packet/

Defines `IPacket` — the fundamental network unit. Carries header fields (magic, connection IDs, seq/ack numbers, packet type) and payload. Packets are managed in `MultiList` containers and pooled for reuse throughout the stack.

### Logger/

Header-only, macro-based logging (`LOGGER << ...`). Writes timestamped lines to stdout with a mutex-protected sync stream. Uses stack-allocated buffers via `std::pmr` to avoid heap allocations on the hot path.

### Memory/

Custom `std::pmr::memory_resource` implementations: `PoolAllocator` (global, thread-safe) and `LocalPoolAllocator` (per-thread, lock-free). Used throughout the stack to avoid repeated `malloc`/`free` calls.

### LockedList/

`LockedList<T>` — a `MultiList` wrapped with a mutex and condition variable. Supports blocking `wait`, atomic push/pop, and O(1) splice for producer-consumer handoff between protocol threads. The list nodes come from `NodeAllocator`: each thread keeps the nodes it freed for its next ones.

### test/

Google Test files, one per subject. Before writing helpers look at `FakeSession` (real FUSE requests without a mount), `ServerJobHelpers` and `MetadataCacheFixture` (jobs without a network), `RemoteServers` and `MountHelpers` (client and server with a real mount), `FileHelpers`. Prefer a test without a mount: it runs without `/dev/fuse`.

## CMake Options

| Option | Default | Purpose |
|--------|---------|---------|
| `ENABLE_PRECOMPILE_HEADERS` | ON | Speed up builds |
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

- **Linux-only:** `FileSystem*` and `Protocol*` modules; Windows builds only SimpleNetworkProtocolLib
- **Data flow:** `ConnectionWriter → MessageWriter → SendQueue → InFlightQueue → UDPQueue → Socket` (write); reverse on read
