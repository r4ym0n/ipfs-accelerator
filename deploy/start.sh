#!/bin/sh
# Start the new pair against an explicitly selected Kubo. Fetchd retains its own fallback paths.
set -eu
umask 077
cd "$(dirname "$0")/.."
: "${IPFS_API:?explicit local Kubo API required}"
: "${IPFS_GATEWAY:?explicit local gateway required}"
mkdir -p runs
runtime=$(mktemp -d "$PWD/runs/service-XXXXXXXX")
export ACCELERATOR_SOCKET="$runtime/accelerator.sock"
export STATE_DB="${STATE_DB:-$PWD/runs/fetchd.sqlite}"
export BIND="${BIND:-127.0.0.1}"
bin/acceleratord -socket "$ACCELERATOR_SOCKET" -kubo "$IPFS_API" &
engine=$!
worker=
cleanup() {
  if [ -n "$worker" ]; then kill -TERM "$worker" 2>/dev/null || :; fi
  kill -TERM "$engine" 2>/dev/null || :
  wait "$engine" 2>/dev/null || :
  if [ -n "$worker" ]; then wait "$worker" 2>/dev/null || :; fi
}
trap cleanup EXIT
trap 'exit 143' INT TERM
for i in $(seq 1 100); do
  if [ -S "$ACCELERATOR_SOCKET" ]; then break; fi
  kill -0 "$engine" || exit 1
  sleep .05
done
test -S "$ACCELERATOR_SOCKET"
.venv/bin/python services/fetchd/src/fetchd.py "$@" &
worker=$!
wait "$worker"
