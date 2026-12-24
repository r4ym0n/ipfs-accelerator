set -eu
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
mkdir -p runs/r87; python3 research/rounds/r85/build.py; .tools/go/bin/gofmt -w runs/r85/probe.go; python3 research/rounds/r87/build.py
gofmt -w runs/r87/probe.go
go test -mod=readonly -overlay=runs/r87/overlay.json ./internal/engine
go build -mod=readonly -overlay=runs/r87/overlay.json -ldflags="-s -w" -o runs/r87/acceleratord ./cmd/accelerator
sha256sum runs/r87/acceleratord
