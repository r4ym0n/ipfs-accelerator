#!/bin/sh
# Native unprivileged run. A fresh directory keeps caches independent across trials.
set -eu
umask 077
root=$PWD
duration=${1:-90}
case "$duration" in ''|*[!0-9]*) exit 2;; esac
[ "$duration" -ge 1 ] && [ "$duration" -le 7200 ] || exit 2
export PYTHONPATH="$root/.lab-kubo/lib" PYTHONDONTWRITEBYTECODE=1
sha256sum -c SHA256SUMS
mkdir -p runs
run=$(mktemp -d "$root/runs/$(date -u +%Y%m%dT%H%M%SZ).XXXXXXXX")
echo "$run"
cd "$run"
ln -s "$root/.lab-kubo" .lab-kubo
ln -s "$root/platform_ws.py" platform_ws.py
timeout --kill-after=15 "$((duration+150))" python3 "$root/gateway_ab.py" "$duration" --external --native > events.jsonl 2> stderr.log
python3 "$root/ab_metrics.py" events.jsonl > metrics.txt
python3 "$root/ab_view.py" events.jsonl > comparison.html
cat metrics.txt
