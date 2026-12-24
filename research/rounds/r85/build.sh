set -eu
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
python3 research/rounds/r85/build.py
gofmt -w runs/r85/probe.go
go test -mod=readonly -overlay=runs/r85/overlay.json ./internal/engine
go build -mod=readonly -overlay=runs/r85/overlay.json -ldflags="-s -w" -o runs/r85/acceleratord ./cmd/accelerator
sha256sum runs/r85/acceleratord
