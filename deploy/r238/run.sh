#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
name=$1
seconds=$2
case "$name" in *[!a-z0-9]*|'') exit 2;; esac
test ! -e "runs/$name"
test ! -e "runs/$name.log"
export PYTHONPATH=../ipfs-accelerator/runs/r200/lib:fetchd/src:deploy/field
status=0
.venv/bin/python -u deploy/r238/switch.py "$name" "$seconds" >"runs/$name.log" 2>&1 || status=$?
python3 deploy/r238/summary.py "$name" >"runs/$name/summary.json"
exit "$status"
