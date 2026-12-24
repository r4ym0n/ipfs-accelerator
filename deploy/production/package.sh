#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
./deploy/production/build.sh
cd dist/ipfs-accelerator-0.4.0-rc.4-linux-amd64
if [ -e .env ]; then echo "Refusing to package site configuration" >&2; exit 1; fi
if docker info >/dev/null 2>&1; then set -- docker; else set -- sudo docker; fi
"$@" compose --profile logo build accelerator logo
"$@" image inspect ipfs-accelerator:0.4.0-rc.4 --format '{{.Id}}' > IMAGE_ID
"$@" image save ipfs-accelerator:0.4.0-rc.4 ipfs-accelerator-logo:0.4.0-rc.4 >image.tar
sha256sum .dockerignore .env.example .env.advanced.example Dockerfile compose.yaml VERSION *.py acceleratord bsc-blockfeed *.whl logo.lock logo-wheels/*.whl README.md kubo-tune.sh IMAGE_ID image.tar >SHA256SUMS
sha256sum -c SHA256SUMS
