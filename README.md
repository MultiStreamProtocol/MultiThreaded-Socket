# MultiThreaded-Socket

High-performance custom transport protocol over UDP with a FUSE3-based remote filesystem (Linux). Written in C++23.

It is meant to replace NFS where the network is the problem:

- **Networks with loss and a long round trip.** Lost packets alone do not slow it down.
- **A local cache.** The client keeps the files used in the last 30 minutes. Writes, and most changes of names and attributes, are answered at once and sent in the background; `fsync` waits until the server has them on its disk.

A round trip of 100 ms, 2 % of the packets lost each way, both on one computer with an emulated link (2026-12-30, one run each; `~`: estimated, as NFS was stopped after 25 s):

| | This project | NFS 4.2 |
|---|---|---|
| Read 1000 files of 1 to 16 KB, 16 threads | 2.9 s | 20.9 s |
| Read 1000 files again | 0.03 s | ~123 s |
| `ls -l` of 15000 files | 0.85 s | ~2054 s |
| 1000 random writes of 4 KB, then `fsync` | 1.3 s | 4.5 s |
| 1000 random reads of 4 KB in a file of 256 MB, 16 threads | 11.1 s | 8.2 s |

On a fast network without delay NFS is faster for most operations on small files and takes 2 to 5 times less CPU on the client. How it was measured, and all other results: [docs/performance.md](docs/performance.md).

What is missing is in [docs/status.md](docs/status.md).

[docs/architecture.md](docs/architecture.md) describes the modules, the threads, the main flows, the durability of writes, the key classes and the design decisions.

## Building with CMake

The CMake project lives in `SimpleNetworkProtocol/`. All paths below are relative to the repository root.

### Requirements

- A C++23 compiler: Clang or GCC (the reference versions are those of the Docker image, see `clang-tidy-docker/Dockerfile`)
- CMake 3.25 or newer
- Ninja (the project scripts use the `Ninja` generator)
- `lld` (Release/RelWithDebInfo builds link with `-fuse-ld=lld` and ThinLTO)
- FUSE3 development files (`fuse3-devel` / `fuse3` on Fedora) for the Linux-only FileSystem and Protocol modules
- OpenSSL 3 and LZ4 development files (`openssl-devel` and `lz4-devel` on Fedora) for `PacketSealer`
- Static libstdc++ (`libstdc++-static` on Fedora), because the binaries link with `-static-libstdc++`
- Git submodules: `googletest` and `tracy` (both are required, see below)

See `clang-tidy-docker/Dockerfile` for the full list of packages.

### Get the sources

```bash
git clone --recurse-submodules <repo-url>
```

If you already cloned without submodules:

```bash
git submodule update --init --recursive
```

### Configure

Debug:

```bash
CC=clang CXX=clang++ cmake -S SimpleNetworkProtocol -B SimpleNetworkProtocol/build -G Ninja -DCMAKE_BUILD_TYPE=Debug
```

Release (with debug info):

```bash
CC=clang CXX=clang++ cmake -S SimpleNetworkProtocol -B SimpleNetworkProtocol/build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
```

`-DCMAKE_BUILD_TYPE=Release` also works.

### Build

```bash
cmake --build SimpleNetworkProtocol/build
```

This produces two binaries in `SimpleNetworkProtocol/build/`: `SimpleNetworkProtocolServer` and `SimpleNetworkProtocolClient`. When tests are on, it also produces `SimpleNetworkProtocolTest` there.

### Run

The server exports a directory, the client mounts it:

```
SimpleNetworkProtocolServer <bind_addr> <bind_port> <dst_addr> <dst_port> <share_dir> <cache_dir>
SimpleNetworkProtocolClient <bind_addr> <bind_port> <mount_point> <cache_dir> [fuse_options] [options]
```

The server connects to the client, so `<dst_addr>` and `<dst_port>` are the address and port the client binds to. Addresses are IPv4, or names that have an IPv4 address; IPv6 is not supported. Each side uses four consecutive UDP ports, beginning with `<bind_port>`. Run either program without arguments to see its options.

On a network with jumbo frames (an MTU of 9000 on both cards and every switch between them) start both programs with `--packet-size=8K`. The default, 1300 bytes, passes everywhere. The two sides must use the same size. With `--direct-writes` the server then writes large files to the disk at once, past its page cache where that is faster, which pays off with some fast local disks. Do not use it on a network volume, such as EBS of AWS: it was ten times slower there.

With `--key-file` on both sides everything in the files, their names and all requests is encrypted (AES-256-GCM), and neither program talks to one without the key. Make the file once and copy it to the other computer over a safe way:

```bash
(umask 077 && echo "1 $(openssl rand -hex 32)" > snp.keys)
```

To replace the key, add a line with another number to the client's file and start the client anew, then put the new key first in the server's file and start that anew, and remove the old line at last. What is not hidden: how much is sent and when, and the headers of the packets.

What is encrypted is compressed before, while the network is slower than the compression. `--compression=never` or `always` (both programs, each for what it sends) changes that.

The server takes up to about 1.3 GB of memory and the client 1.7 GB, but only when they need it; what was not used for a minute goes back to the system, except for a part and the data in the cache. Idle they take 0.25 and 0.32 GB, with packets of 8 KB far less. `--network-memory` (both), `--cache-memory` and `--max-unsynced` (client) set the limit; `--key-file` takes the memory for the network twice. A fast network with a long round trip or loss needs much of it: with 10 Gbit/s, 100 ms and 2 % loss reads got 19 % faster with `--network-memory=640M --cache-memory=1G` on the client. Of `--max-unsynced` (512 MB) a writer gets more than 256 MB only if the network holds that much.

The directories may be relative to the directory the program is started in.

### Kernel limits for the socket buffers

Each socket asks for a buffer of 10 MB in each direction. Linux cuts this to `net.core.rmem_max` and `net.core.wmem_max` without an error; the program then logs a warning at start with the actual and the wanted size. When the receive buffer is full, the kernel drops packets, which looks like loss on the network.

Raise the limits on both the server and the client machine, then restart the programs. To raise only these two until the next boot:

```bash
sudo sysctl -w net.core.rmem_max=10485760 net.core.wmem_max=10485760
```

To apply the settings that CI uses, which also change the default buffer sizes and other network settings for the whole machine:

```bash
sudo sysctl -p SimpleNetworkProtocol/sysctl.conf
```

To keep settings after a reboot, put them in a file under `/etc/sysctl.d/`.

### Run tests

The tests use Google Test and are built by default (`ENABLE_TESTS=ON`). Run the test binary directly. CTest test discovery is not enabled.

```bash
SimpleNetworkProtocol/build/SimpleNetworkProtocolTest
```

`SNP_TEST_PACKET_SIZE=8K` runs them with large packets instead of 1300 bytes. CI does not: it runs xfstests with both sizes (Long Checks).

To run only some tests:

```bash
SimpleNetworkProtocol/build/SimpleNetworkProtocolTest --gtest_filter='<Suite>.<Test>'
```

Some tests use FUSE, so they need access to `/dev/fuse` and `fusermount3`.

### Run xfstests

[xfstests](https://git.kernel.org/pub/scm/fs/xfs/xfstests-dev.git) runs against the FUSE filesystem through a server + client pair on `127.0.0.1`, all inside Docker:

```bash
SimpleNetworkProtocol/xfstests/run.sh                 # basic, fast tests from basic.list (~8 min)
SimpleNetworkProtocol/xfstests/run.sh -g quick        # the whole "quick" group (slow)
SimpleNetworkProtocol/xfstests/run.sh generic/001     # specific tests
PACKET_SIZE=8K SERVER_OPTIONS=--direct-writes SimpleNetworkProtocol/xfstests/run.sh  # with large packets, past the page cache
```

The script builds the `snp-xfstests-image` image (`clang-tidy-image` plus a pinned xfstests build) on first use. The container runs `--privileged` because it mounts FUSE as root. It first builds the server and client in `SimpleNetworkProtocol/build-xfstests` as RelWithDebInfo without sanitizers: ThreadSanitizer makes every request about 20 times slower. Results go to `SimpleNetworkProtocol/build-xfstests/xfstests-results/`. Set `BUILD_DIR` (e.g. `SimpleNetworkProtocol/build`) to run on the binaries of an existing build instead, without building.

Some tests still fail. `SimpleNetworkProtocol/xfstests/expected-failures.list` lists the known failures. `run.sh` exits with an error only when a test fails that is not on that list, and it prints the tests from the list that now pass. After a change fixes tests, run `run.sh --update-baseline` to rewrite the list.

### Kill the server while files are written

```bash
SimpleNetworkProtocol/killtest/run.sh
```

It kills the server about 30 times in 35 s while six files are written through the mount, then compares each file on both sides with what was written. The Long Checks run it every night.

### Measure the speed

```bash
SimpleNetworkProtocol/bench/run.sh
```

It runs a server and a client on this machine and prints a table. How to compare two commits, and the results so far with the machine they come from: [docs/performance.md](docs/performance.md).

### CMake options

| Option | Default | Purpose |
|--------|---------|---------|
| `ENABLE_PRECOMPILE_HEADERS` | `ON` | Use precompiled headers to speed up builds |
| `ENABLE_CCACHE` | `ON` | Compile with ccache if it is installed |
| `ENABLE_TRACY` | `OFF` | Turn on Tracy profiler instrumentation |
| `ENABLE_TSAN` | `ON` | Thread Sanitizer (Debug builds only) |
| `ENABLE_ASAN` | `OFF` | Address Sanitizer (Debug builds only, cannot be combined with TSan) |
| `ENABLE_UBSAN` | `ON` | Undefined Behavior Sanitizer (Debug builds only) |
| `ENABLE_TESTS` | `ON` | Build the `SimpleNetworkProtocolTest` binary |

Sanitizers only apply when `CMAKE_BUILD_TYPE=Debug`. `ENABLE_TSAN` and `ENABLE_ASAN` cannot both be on. For example, to switch a Debug build from TSan to ASan:

```bash
cmake -S SimpleNetworkProtocol -B SimpleNetworkProtocol/build -G Ninja -DCMAKE_BUILD_TYPE=Debug -DENABLE_TSAN=OFF -DENABLE_ASAN=ON
```

### Platform notes

The FileSystem and Protocol modules are Linux-only. Linux is the supported build platform.

### Docker (optional)

The reference toolchain is the `clang-tidy-image` Docker image, defined in `clang-tidy-docker/`. To build the image locally:

```bash
cd clang-tidy-docker
docker build --pull --tag clang-tidy-image .
```

(`clang-tidy-docker/builddocker.sh` builds it for x86-64 and arm64 and also pushes both to `ghcr.io` under one tag, which needs registry credentials; `builddocker.sh build` only builds.)

Run the configure and build commands inside the container, with the repository root mounted at `/build`:

```bash
docker run --rm -u $(id -u) \
  -e CCACHE_DISABLE=1 \
  --security-opt label=disable \
  --mount type=bind,src="$PWD",dst=/build \
  clang-tidy-image -c "
    CC=clang CXX=clang++ cmake -S /build/SimpleNetworkProtocol -B /build/SimpleNetworkProtocol/build -G Ninja -DCMAKE_BUILD_TYPE=Debug &&
    cmake --build /build/SimpleNetworkProtocol/build
  "
```

To run the tests in the container, give it FUSE access. They run as root there: some create devices or write as another user.

```bash
docker run --rm --init \
  --device /dev/fuse --cap-add SYS_ADMIN \
  --security-opt label=disable --security-opt apparmor=unconfined \
  --mount type=bind,src="$PWD",dst=/build \
  clang-tidy-image -c "/build/SimpleNetworkProtocol/build/SimpleNetworkProtocolTest"
```

For an interactive shell in the container, run `./rundocker.sh` from `clang-tidy-docker/`.
