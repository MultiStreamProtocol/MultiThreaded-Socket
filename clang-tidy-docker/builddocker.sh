#!/bin/bash

#export CR_PAT=<TOKEN>
echo $CR_PAT | docker login ghcr.io -u "$GH_USER" --password-stdin
docker build --no-cache --pull --tag clang-tidy-image .
docker image tag clang-tidy-image ghcr.io/multistreamprotocol/clang-tidy-image:v16
docker image push ghcr.io/multistreamprotocol/clang-tidy-image:v16
