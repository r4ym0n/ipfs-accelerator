#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
mkdir -p runs/r194/bin
CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags='-s -w' -o runs/r194/bin/raceproxy ./research/tools/raceproxy
CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags='-s -w' -o runs/r194/bin/labkubo ./research/tools/labkubo
