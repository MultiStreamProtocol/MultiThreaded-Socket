# The image of the performance tests: the project toolchain image with python3 and perf.
# run.sh builds it.
ARG BASE_IMAGE=clang-tidy-image
FROM ${BASE_IMAGE}

RUN dnf install -y iproute-tc perf procps-ng python3 util-linux \
    && dnf clean all

ENTRYPOINT ["/bin/bash"]
