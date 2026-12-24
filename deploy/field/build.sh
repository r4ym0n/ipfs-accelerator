#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
if [ -x .tools/go/bin/go ]; then
  export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache"
fi
export GOTOOLCHAIN=local CGO_ENABLED=0 GOOS=linux GOARCH=amd64
stage=dist/ipfs-accelerator-0.4.0-rc.4-linux-amd64
mkdir -p "$stage"
go build -mod=readonly -trimpath -ldflags="-s -w" -o "$stage/acceleratord" ./cmd/accelerator
py=${PYTHON:-python3}
if [ -x .venv/bin/python ] && .venv/bin/python -m pip --version >/dev/null 2>&1; then py=.venv/bin/python; fi
"$py" -m pip download --only-binary=:all: --no-deps --platform manylinux2014_x86_64 --python-version 3.12 --implementation cp --abi cp312 --require-hashes -r deploy/field/requirements.lock -d "$stage"
mkdir -p "$stage/logo-wheels"
"$py" -m pip download --only-binary=:all: --no-deps --platform manylinux2014_x86_64 --platform manylinux_2_27_x86_64 --platform manylinux_2_28_x86_64 --python-version 3.12 --implementation cp --abi cp312 --require-hashes -r deploy/field/logo.lock -d "$stage/logo-wheels"
cp deploy/field/unified.py deploy/field/logo.py deploy/field/logo.lock "$stage/"
cp compose.yaml .env.example .env.advanced.example VERSION deploy/field/Dockerfile deploy/field/ab.py deploy/field/bsc.py deploy/field/logo_feed.py deploy/field/service.py deploy/field/start.py deploy/field/health.py deploy/field/ads.py deploy/field/ad_images.py deploy/field/settings.py deploy/field/telemetry.py fetchd/src/fetchd*.py deploy/r128/watch.py deploy/r129/probe.py "$stage/"
cp deploy/field/check.py deploy/field/README.md "$stage/"
printf '%s\n' '**' '!*.whl' '!acceleratord' '!start.py' '!ab.py' '!bsc.py' '!logo_feed.py' '!unified.py' '!logo.py' '!logo.lock' '!logo-wheels/*.whl' '!service.py' '!health.py' '!ads.py' '!ad_images.py' '!telemetry.py' '!settings.py' '!fetchd*.py' '!watch.py' '!probe.py' >"$stage/.dockerignore"
echo "$stage"
