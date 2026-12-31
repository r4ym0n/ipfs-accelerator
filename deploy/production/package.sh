#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
./deploy/production/build.sh
cd dist/ipfs-accelerator-0.4.0-rc.8-linux-amd64
if [ -e .env ]; then echo "Refusing to package site configuration" >&2; exit 1; fi
if docker info >/dev/null 2>&1; then set -- docker; else set -- sudo docker; fi
"$@" compose build accelerator
"$@" image inspect ipfs-accelerator:0.4.0-rc.8 --format '{{.Id}}' > IMAGE_ID
"$@" image save ipfs-accelerator:0.4.0-rc.8 >image.tar
sha256sum .dockerignore .env.example .env.advanced.example Dockerfile compose.yaml VERSION *.py acceleratord bsc-blockfeed *.whl README.md feed-ab.sh kubo-tune.sh IMAGE_ID image.tar >SHA256SUMS
sha256sum -c SHA256SUMS
