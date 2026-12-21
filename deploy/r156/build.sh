#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
mkdir -p runs/r156/bin
CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags='-s -w' -o runs/r156/bin/raceproxy ./cmd/raceproxy
CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags='-s -w' -o runs/r156/bin/labkubo ./cmd/labkubo
