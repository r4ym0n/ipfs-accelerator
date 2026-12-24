#!/bin/bash
# Separate fresh A/B node stores and accelerator state for every window.
set -eu
cd "$(dirname "$0")/../.."
d=$(mktemp -d "$PWD/runs/r152/seriesXXXXXX")
echo "$d"
files=()
for i in $(seq 1 12); do
  test ! -e "$d/STOP" || break
  test "$(df -Pm . | awk 'NR==2 {print $4}')" -ge 8500 || break
  test "$(awk '/MemAvailable:/ {print $2}' /proc/meminfo)" -ge 1700000 || break
  bash research/rounds/r152/pilot.sh 600 >"$d/window-$i.log"
  w=$(head -1 "$d/window-$i.log")
  files+=("$w/events.jsonl")
  .venv/bin/python research/rounds/r152/report.py "$w/events.jsonl" >"$d/window-$i.json"
  .venv/bin/python research/rounds/r152/report.py "${files[@]}" >"$d/next.json"
  mv "$d/next.json" "$d/summary.json"
  n=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["all"]["A"]["n"])' "$d/summary.json")
  echo "window=$i unique=$n"
  if (( n >= 3000 )); then break; fi
  sleep 15
done
