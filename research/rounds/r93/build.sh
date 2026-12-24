set -eu
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
python3 research/rounds/r93/build.py
gofmt -w runs/r93/probe.go
go test -mod=readonly -overlay=runs/r93/overlay.json ./internal/engine
go build -mod=readonly -overlay=runs/r93/overlay.json -ldflags="-s -w" -o runs/r93/acceleratord ./cmd/accelerator
sha256sum runs/r93/acceleratord
