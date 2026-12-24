#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")/.."
if [ -x .tools/go/bin/go ]; then
  export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache"
fi
export GOTOOLCHAIN=local
mkdir -p bin
# Only repository packages. runs/ includes standalone historical Go snippets.
go test -mod=readonly ./cmd/... ./internal/... ./research/rounds/... ./research/experiments/... ./research/tools/... ./tests/tools/...
go vet -mod=readonly ./cmd/... ./internal/... ./research/rounds/... ./research/experiments/... ./research/tools/... ./tests/tools/...
CGO_ENABLED=0 go build -mod=readonly -o bin/acceleratord ./cmd/accelerator
# BSC chainfeed types pull BLS code that requires cgo; netgo+static keeps release binaries portable.
CGO_ENABLED=1 go build -tags netgo -mod=readonly -ldflags="-linkmode external -extldflags=-static" -o bin/bsc-blockfeed ./cmd/bsc-blockfeed
go build -mod=readonly -o bin/checknode ./research/experiments
py=${PYTHON:-python3}
if [ -x .venv/bin/python ]; then
  py=.venv/bin/python
fi
"$py" -m pytest -q services/fetchd/tests research/experiments/test_p0.py research/experiments/test_nats.py research/rounds/r249/test_r249.py
