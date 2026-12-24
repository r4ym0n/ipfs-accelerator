set -eu
export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
cd research/experiments/probe
go build -overlay=../../runs/r100/overlay.json -mod=readonly -ldflags='-s -w' -o ../../runs/r100/probe .
