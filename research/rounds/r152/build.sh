#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0; 
mkdir -p runs/r152
sed 's/127.0.0.1:29880/127.0.0.1:29881/;s/127.0.0.1:29501/127.0.0.1:29502/' runs/r148/external.go >runs/r152/control.go
go build -mod=readonly -trimpath -ldflags='-s -w' -o runs/r152/control runs/r152/control.go
go build -mod=readonly -trimpath -ldflags='-s -w' -o runs/r152/external runs/r148/external.go
