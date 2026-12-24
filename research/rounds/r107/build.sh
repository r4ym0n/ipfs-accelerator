set -eu
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
python3 research/rounds/r107/build.py
gofmt -w runs/r107/probe.go
go test -mod=readonly -overlay=runs/r107/overlay.json ./internal/engine
go build -mod=readonly -overlay=runs/r107/overlay.json -ldflags="-s -w" -o runs/r107/acceleratord ./cmd/accelerator
sha256sum runs/r107/acceleratord
