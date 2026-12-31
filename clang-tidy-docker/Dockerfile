FROM fedora:45

LABEL org.opencontainers.image.source=https://github.com/MultiStreamProtocol/MultiThreaded-Socket

RUN dnf upgrade -y && dnf clean all

RUN dnf install -y \
    wget \
    gcc \
    gcc-c++ \
    libstdc++-static \
    libtsan \
    libasan \
    libubsan \
    clang \
    clang-tools-extra \
    lld \
    cmake \
    make \
    openssl-devel \
    lz4-devel \
    ninja-build \
    ccache \
    fuse3-devel \
    fuse3 \
    nfs-utils \
    rpcbind \
    python3 \
    kernel-headers \
    git \
    time \
    && dnf clean all


WORKDIR /build
ENTRYPOINT ["/bin/bash"]
