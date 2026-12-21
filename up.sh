#!/bin/sh
set -eu
cd "$(dirname "$0")"
if ! docker image inspect ipfs-accelerator:0.1.0 >/dev/null 2>&1; then
    ./deploy/field/build.sh
fi
exec ./deploy/field/up.sh
