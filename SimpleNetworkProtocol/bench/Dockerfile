# The image of the performance tests: the project toolchain image with python3, perf and what makes a slow link.
# run.sh builds it.
ARG BASE_IMAGE=clang-tidy-image
FROM ${BASE_IMAGE}

RUN dnf install -y ethtool iperf3 iproute iproute-tc perf procps-ng python3 util-linux \
    && dnf clean all

ENTRYPOINT ["/bin/bash"]
