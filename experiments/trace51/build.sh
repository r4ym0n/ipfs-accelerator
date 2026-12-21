#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
python3 experiments/trace51/instrument.py
go test -overlay=experiments/trace51/overlay.json -mod=readonly ./internal/engine
go build -mod=readonly -overlay=experiments/trace51/overlay.json -o bin/acceleratord-trace51 ./cmd/accelerator
