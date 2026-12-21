#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
./deploy/field/build.sh
cd dist/ipfs-accelerator-0.3.0-rc.3-linux-amd64
if [ -e .env ]; then echo "Refusing to package site configuration" >&2; exit 1; fi
if docker info >/dev/null 2>&1; then set -- docker; else set -- sudo docker; fi
"$@" compose build
"$@" image inspect ipfs-accelerator:0.3.0-rc.3 --format '{{.Id}}' > IMAGE_ID
"$@" image save ipfs-accelerator:0.3.0-rc.3 >image.tar
sha256sum .dockerignore .env.example Dockerfile compose.yaml VERSION *.py acceleratord *.whl README.md IMAGE_ID image.tar >SHA256SUMS
sha256sum -c SHA256SUMS
