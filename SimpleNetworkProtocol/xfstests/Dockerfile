# xfstests runner image: the project toolchain image plus a built xfstests.
#
# Build (run.sh does this automatically):
#   docker build -t snp-xfstests-image SimpleNetworkProtocol/xfstests
#   docker build --build-arg BASE_IMAGE=ghcr.io/multistreamprotocol/clang-tidy-image:v16 ...
ARG BASE_IMAGE=clang-tidy-image
FROM ${BASE_IMAGE}

# Build and runtime dependencies of xfstests (see xfstests README, "Fedora").
# gdb: stacks of a hung server or client (docker exec ... gdb -p PID -batch -ex "thread apply all bt").
RUN dnf install -y \
        acl attr autoconf automake bc diffutils e2fsprogs findutils gawk gdb \
        hostname libacl-devel libaio-devel libattr-devel libcap-devel libtool \
        liburing-devel libuuid-devel make perl procps-ng psmisc python3 sed \
        util-linux which xfsprogs xfsprogs-devel \
    && dnf clean all

# Pinned xfstests revision. Bump deliberately: new upstream tests change the
# baseline in expected-failures.list.
ARG XFSTESTS_REPO=https://git.kernel.org/pub/scm/fs/xfs/xfstests-dev.git
ARG XFSTESTS_COMMIT=d07dca72d2455f4ba8c660ad4c008541ccccb707
RUN git init -q /opt/xfstests \
    && git -C /opt/xfstests fetch -q --depth 1 "${XFSTESTS_REPO}" "${XFSTESTS_COMMIT}" \
    && git -C /opt/xfstests checkout -q FETCH_HEAD \
    && make -C /opt/xfstests -j"$(nproc)" \
    && rm -rf /opt/xfstests/.git

# Users some tests switch to (_require_user / _require_group).
RUN groupadd -f fsgqa \
    && (id fsgqa >/dev/null 2>&1 || useradd -m -g fsgqa fsgqa) \
    && (id fsgqa2 >/dev/null 2>&1 || useradd -m -g fsgqa fsgqa2) \
    && (id 123456-fsgqa >/dev/null 2>&1 || useradd -m -g fsgqa 123456-fsgqa)

# The mount helper (mount.fuse.snp) and config are installed from the repo by
# run-in-container.sh at run time, so editing them needs no image rebuild.

WORKDIR /opt/xfstests
ENTRYPOINT ["/bin/bash"]
