#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
python3 research/experiments/admission69/overlay.py
go test -overlay=research/experiments/admission69/overlay.json -mod=readonly ./internal/engine
go build -mod=readonly -overlay=research/experiments/admission69/overlay.json -o bin/acceleratord-admission69 ./cmd/accelerator
