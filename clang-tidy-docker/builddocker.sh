#!/bin/bash
# Builds the image for x86-64 and arm64 and publishes both under one tag: Docker takes
# the one for the machine. The image for this machine becomes `clang-tidy-image`.
#
#   builddocker.sh          build, then publish
#   builddocker.sh build    only build
#   builddocker.sh publish  publish what was built
#
# Publishing needs a login to ghcr.io that may write packages: `docker login ghcr.io`
# before, or GH_USER and CR_PAT (the token) in the environment. The image of the other
# architecture is built with QEMU (qemu-user-static), which takes much longer.
#
# A published version is never replaced: the CI would change without a commit. Raise
# VERSION here and in .github/workflows.
set -euo pipefail

VERSION=v19
IMAGE=ghcr.io/multistreamprotocol/clang-tidy-image
ARCHS=(amd64 arm64)
STEP=${1:-all}

cd "$(dirname "$0")"

if [ "$STEP" != publish ]; then
  PIDS=()
  for ARCH in "${ARCHS[@]}"; do
    docker build --no-cache --pull --platform "linux/$ARCH" --tag "$IMAGE:$VERSION-$ARCH" . &
    PIDS+=($!)
  done
  FAILED=0
  for PID in "${PIDS[@]}"; do
    wait "$PID" || FAILED=1
  done
  [ "$FAILED" -eq 0 ] || exit 1
  docker image tag "$IMAGE:$VERSION-$(docker version -f '{{.Server.Arch}}')" clang-tidy-image
fi

if [ "$STEP" != build ]; then
  if [ -n "${CR_PAT:-}" ]; then
    echo "$CR_PAT" | docker login ghcr.io -u "$GH_USER" --password-stdin
  fi
  if FOUND=$(docker manifest inspect "$IMAGE:$VERSION" 2>&1); then
    echo "$IMAGE:$VERSION is published already" >&2
    exit 1
  elif [[ "$FOUND" != *"manifest unknown"* ]]; then
    echo "$FOUND" >&2
    exit 1
  fi
  for ARCH in "${ARCHS[@]}"; do
    docker image push "$IMAGE:$VERSION-$ARCH"
  done
  docker buildx imagetools create --tag "$IMAGE:$VERSION" "${ARCHS[@]/#/$IMAGE:$VERSION-}"
fi
