# MultiThreaded-Socket

High-performance custom transport protocol over UDP with a FUSE3-based remote filesystem (Linux). Written in C++23.

## Building with CMake

The CMake project lives in `SimpleNetworkProtocol/`. All paths below are relative to the repository root.

### Requirements

- A C++23 compiler: Clang or GCC (the reference Docker image uses Fedora 44 packages `clang` and `gcc-c++`)
- CMake 3.25 or newer
- Ninja (the project scripts use the `Ninja` generator)
- `lld` (Release/RelWithDebInfo builds link with `-fuse-ld=lld` and ThinLTO)
- FUSE3 development files (`fuse3-devel` / `fuse3` on Fedora) for the Linux-only FileSystem and Protocol modules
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

This produces `SimpleNetworkProtocol/build/SimpleNetworkProtocol`. When tests are on, it also produces `SimpleNetworkProtocol/build/SimpleNetworkProtocolTest`.

### Run tests

The tests use Google Test and are built by default (`ENABLE_TESTS=ON`). Run the test binary directly. CTest test discovery is not enabled.

```bash
SimpleNetworkProtocol/build/SimpleNetworkProtocolTest
```

To run only some tests:

```bash
SimpleNetworkProtocol/build/SimpleNetworkProtocolTest --gtest_filter='<Suite>.<Test>'
```

Some tests use FUSE, so they need access to `/dev/fuse` and `fusermount3`.

### CMake options

| Option | Default | Purpose |
|--------|---------|---------|
| `ENABLE_PRECOMPILE_HEADERS` | `ON` | Use precompiled headers to speed up builds |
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

The FileSystem and Protocol modules are Linux-only. Linux is the supported build platform. The `MS Network API test/` directory is a separate legacy Windows prototype and is not part of the CMake build.

### Docker (optional)

The reference toolchain is the `clang-tidy-image` Docker image, defined in `clang-tidy-docker/`. To build the image locally:

```bash
cd clang-tidy-docker
docker build --pull --tag clang-tidy-image .
```

(`clang-tidy-docker/builddocker.sh` does the same and also pushes the image to `ghcr.io`, which needs registry credentials.)

Run the configure and build commands inside the container, with the repository root mounted at `/build`:

```bash
docker run --rm -u $(id -u) \
  --mount type=bind,src="$PWD",dst=/build \
  clang-tidy-image -c "
    CC=clang CXX=clang++ cmake -S /build/SimpleNetworkProtocol -B /build/SimpleNetworkProtocol/build -G Ninja -DCMAKE_BUILD_TYPE=Debug &&
    cmake --build /build/SimpleNetworkProtocol/build
  "
```

To run the tests in the container, give it FUSE access:

```bash
docker run --rm -u $(id -u) \
  --device /dev/fuse --cap-add SYS_ADMIN \
  --mount type=bind,src="$PWD",dst=/build \
  --mount type=bind,src=/usr/bin/fusermount3,dst=/usr/bin/fusermount3,readonly \
  clang-tidy-image -c "/build/SimpleNetworkProtocol/build/SimpleNetworkProtocolTest"
```

For an interactive shell in the container, run `./rundocker.sh` from `clang-tidy-docker/`.
