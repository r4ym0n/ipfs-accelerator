#!/bin/bash
set -eu
cd /opt/lab158
if ss -lnt | grep -Eq ':(2950[12]|2988[01]|18080) '; then exit 1; fi
d=$(mktemp -d "$PWD/windowXXXXXX")
echo "$d"
mkdir "$d/A" "$d/B"
export GOMAXPROCS=2 GOMEMLIMIT=370MiB
(cd "$d/A" && exec ../../seeded control) >"$d/a.log" 2>&1 &
a=$!
(cd "$d/B" && exec ../../seeded) >"$d/b.log" 2>&1 &
b=$!
./acceleratord -socket "$d/acc.sock" -kubo http://127.0.0.1:29501 -gateway http://127.0.0.1:29880 -gateway-port 18080 >"$d/engine.log" 2>&1 &
e=$!
cleanup(){
 kill "$a" "$b" "$e" 2>/dev/null || true
 wait || true
 grep gateway_read "$d/engine.log" >"$d/reads.jsonl" || true
}
trap cleanup EXIT
trap 'exit 143' TERM INT
sleep 12
kill -0 "$a" "$b" "$e"
curl -fsS --max-time 3 --unix-socket "$d/acc.sock" http://localhost/v1/peers >"$d/start.json"
export PYTHONPATH=/opt/ipfs-preheat70:/opt/lab128
/opt/ipfs-preheat70/venv/bin/python -B flap.py "$1" >"$d/bsc.jsonl" &
fp=$!
/opt/ipfs-preheat70/venv/bin/python -B pair.py "$1" >"$d/solana.jsonl" &
sp=$!
wait "$fp" || echo 'flap incomplete'
wait "$sp" || echo 'solana incomplete'
cat "$d/solana.jsonl" "$d/bsc.jsonl" >"$d/events.jsonl"
curl -fsS --max-time 3 --unix-socket "$d/acc.sock" http://localhost/v1/peers >"$d/peers.json"
