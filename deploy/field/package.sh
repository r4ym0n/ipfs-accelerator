#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
if docker info >/dev/null 2>&1; then set -- docker; else set -- sudo docker; fi
dest=dist/ipfs-accelerator-0.1.0-linux-amd64
mkdir -p "$dest"
cp compose.yaml VERSION deploy/field/up.sh deploy/field/check.py deploy/field/README.md "$dest/"
"$@" image inspect ipfs-accelerator:0.1.0 --format '{{.Id}}' > "$dest/IMAGE_ID"
"$@" image save ipfs-accelerator:0.1.0 > "$dest/image.tar"
(cd "$dest" && sha256sum image.tar compose.yaml VERSION check.py IMAGE_ID README.md up.sh > SHA256SUMS)
echo "$dest"
