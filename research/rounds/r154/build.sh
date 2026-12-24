#!/bin/sh
set -eu
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
mkdir -p runs/r154
sed 's/:29880/:39656/g;s/:29501/:39657/g' runs/r148/external.go > runs/r154/external.go
go build -mod=readonly -trimpath -o runs/r154/external runs/r154/external.go
sed -i 's/Online: true/Online: false/' runs/r154/external.go
go build -mod=readonly -trimpath -o runs/r154/offline runs/r154/external.go
