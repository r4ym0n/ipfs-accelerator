#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")/.."
if [ -x .tools/go/bin/go ]; then
  export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache"
fi
export GOTOOLCHAIN=local CGO_ENABLED=0
mkdir -p bin
go test -mod=readonly ./...
go vet -mod=readonly ./...
go build -mod=readonly -o bin/acceleratord ./cmd/accelerator
go build -mod=readonly -o bin/checknode ./experiments
.venv/bin/python -m pytest -q fetchd/tests experiments/test_p0.py experiments/test_nats.py
