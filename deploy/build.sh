#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")/.."
if [ -x .tools/go/bin/go ]; then
  export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache"
fi
export GOTOOLCHAIN=local CGO_ENABLED=0
mkdir -p bin
# Only repository packages. runs/ includes standalone historical Go snippets.
go test -mod=readonly ./cmd/... ./internal/... ./deploy/... ./experiments/...
go vet -mod=readonly ./cmd/... ./internal/... ./deploy/... ./experiments/...
go build -mod=readonly -o bin/acceleratord ./cmd/accelerator
go build -mod=readonly -o bin/checknode ./experiments
py=${PYTHON:-python3}
if [ -x .venv/bin/python ]; then
  py=.venv/bin/python
fi
"$py" -m pytest -q fetchd/tests experiments/test_p0.py experiments/test_nats.py
