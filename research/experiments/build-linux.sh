#!/bin/sh
# Run from the release root. Toolchain may be installed locally under build-cache.
set -eu
umask 077
export PATH="$PWD/build-cache/go/bin:$PATH" GOPATH="$PWD/build-cache/gopath"
export GOCACHE="$PWD/build-cache/cache" GOTOOLCHAIN=local CGO_ENABLED=0
mkdir -p .lab-kubo
go version
(
 cd abnode
 go test -mod=readonly ./cmd/sidecar
 go build -mod=readonly -ldflags="-s -w" -o ../.lab-kubo/sidecar ./cmd/sidecar
 go build -mod=readonly -ldflags="-s -w" -o ../.lab-kubo/disknode .
)
(cd probe && go build -mod=readonly -ldflags="-s -w" -o ../.lab-kubo/platform .)
sha256sum .lab-kubo/disknode .lab-kubo/platform .lab-kubo/sidecar > SHA256SUMS
