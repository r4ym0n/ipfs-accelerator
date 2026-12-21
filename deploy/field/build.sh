#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
if [ -x .tools/go/bin/go ]; then
  export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache"
fi
export GOTOOLCHAIN=local CGO_ENABLED=0 GOOS=linux GOARCH=amd64
mkdir -p build/field bin
go build -mod=readonly -trimpath -ldflags="-s -w" -o bin/gateway ./cmd/gateway
go build -mod=readonly -trimpath -ldflags="-s -w" -o bin/acceleratord-v01 ./cmd/accelerator
py=${PYTHON:-python3}
if [ -x .venv/bin/python ]; then py=.venv/bin/python; fi
"$py" -m pip download --only-binary=:all: --no-deps --platform manylinux2014_x86_64 --python-version 3.12 --implementation cp --abi cp312 -r fetchd/requirements.txt -d build/field
stage=$(mktemp -d "$PWD/build/context-XXXXXXXX")
wheel=$(find build/field -name 'websockets-15.0.1-cp312*manylinux2014_x86_64.whl' -print -quit)
printf '64dee438fed052b52e4f98f76c5790513235efaa1ef7f3f2192c392cd7c91b65  %s\n' "$wheel" | sha256sum -c -
cp "$wheel" bin/gateway deploy/field/Dockerfile deploy/field/service.py deploy/field/start.py deploy/field/ads.py deploy/field/health.py fetchd/src/fetchd.py deploy/r128/watch.py deploy/r129/probe.py "$stage/"
cp bin/acceleratord-v01 "$stage/acceleratord"
if docker info >/dev/null 2>&1; then set -- docker; else set -- sudo docker; fi
"$@" build --network none -t ipfs-accelerator:0.1.0 "$stage"
echo "Built ipfs-accelerator:0.1.0"
