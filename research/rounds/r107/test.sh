set -eu
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
go test -count=1 -mod=readonly -overlay=runs/r107/tests.json ./internal/engine
