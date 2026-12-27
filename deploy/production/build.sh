#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
if [ -x .tools/go/bin/go ]; then
  export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache"
fi
export GOTOOLCHAIN=local GOOS=linux GOARCH=amd64
stage=dist/ipfs-accelerator-0.4.0-rc.6-linux-amd64
mkdir -p "$stage"
CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags="-s -w" -o "$stage/acceleratord" ./cmd/accelerator
# BSC chainfeed types pull BLS code that requires cgo; netgo+static keeps release binaries portable.
CGO_ENABLED=1 go build -tags netgo -mod=readonly -trimpath -ldflags="-s -w -linkmode external -extldflags=-static" -o "$stage/bsc-blockfeed" ./cmd/bsc-blockfeed
CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags="-s -w" -o "$stage/wantsniff" ./cmd/wantsniff
py=${PYTHON:-python3}
if [ -x .venv/bin/python ] && .venv/bin/python -m pip --version >/dev/null 2>&1; then py=.venv/bin/python; fi
"$py" -m pip download --only-binary=:all: --no-deps --platform manylinux2014_x86_64 --python-version 3.12 --implementation cp --abi cp312 --require-hashes -r deploy/production/requirements.lock -d "$stage"
mkdir -p "$stage/logo-wheels"
"$py" -m pip download --only-binary=:all: --no-deps --platform manylinux2014_x86_64 --platform manylinux_2_27_x86_64 --platform manylinux_2_28_x86_64 --python-version 3.12 --implementation cp --abi cp312 --require-hashes -r deploy/production/logo.lock -d "$stage/logo-wheels"
cp services/field/unified.py services/field/logo.py deploy/production/logo.lock "$stage/"
cp compose.yaml .env.example .env.advanced.example VERSION deploy/production/Dockerfile services/field/ab.py services/field/bsc.py services/field/logo_feed.py services/field/service.py services/field/start.py services/field/health.py services/field/ads.py services/field/ad_images.py services/field/settings.py services/field/telemetry.py services/fetchd/src/fetchd*.py services/fetchd/src/geyser_pb2.py services/fetchd/src/geyser_pb2_grpc.py services/fetchd/src/solana_storage_pb2.py services/field/watch.py services/field/probe.py services/field/ipni_store.py services/field/wantsniff.py "$stage/"
cp services/field/check.py deploy/production/README.md deploy/production/scripts/kubo-tune.sh "$stage/"
printf '%s\n' '**' '!*.whl' '!acceleratord' '!bsc-blockfeed' '!start.py' '!ab.py' '!bsc.py' '!logo_feed.py' '!unified.py' '!logo.py' '!logo.lock' '!logo-wheels/*.whl' '!service.py' '!health.py' '!ads.py' '!ad_images.py' '!telemetry.py' '!settings.py' '!fetchd*.py' '!geyser_pb2.py' '!geyser_pb2_grpc.py' '!solana_storage_pb2.py' '!watch.py' '!probe.py' '!ipni_store.py' '!wantsniff.py' '!wantsniff' >"$stage/.dockerignore"
echo "$stage"
