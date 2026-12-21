#!/bin/sh
set -eu
cd "$(dirname "$0")"
if [ ! -f compose.yaml ]; then cd ../..; fi
if [ "$(uname -m)" != x86_64 ] || [ "$(uname -s)" != Linux ]; then
  echo "This build requires Linux x86_64" >&2
  exit 1
fi
docker compose version >/dev/null
if [ -f SHA256SUMS ]; then
  sha256sum -c SHA256SUMS
  id=$(docker image inspect ipfs-accelerator:0.1.0 --format '{{.Id}}' 2>/dev/null || true)
  if [ -z "$id" ]; then
    docker load -i image.tar
  elif [ "$id" != "$(cat IMAGE_ID)" ]; then
    echo "Image tag already in use by another build. Stopping." >&2
    exit 1
  fi
  test "$(docker image inspect ipfs-accelerator:0.1.0 --format '{{.Id}}')" = "$(cat IMAGE_ID)"
fi
docker compose config -q
docker compose up -d --wait --wait-timeout 100
docker compose ps
