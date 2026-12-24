#!/bin/bash
set -eu
cd "$(dirname "$0")/../.."
if ss -lnt | grep -Eq ':(2950[12]|2988[01]|29711|18080) '; then exit 1; fi
d=$(mktemp -d "$PWD/runs/r156/abXXXXXX")
echo "$d"
mkdir "$d/A" "$d/B"
printf '%s\n' IPFS_API=http://127.0.0.1:29501 IPFS_GATEWAY=http://127.0.0.1:29880 API_PORT=29711 ENABLE_GATEWAY=1 GATEWAY_PORT=18080 ENABLE_FEED="${2:-0}" >"$d/test.env"
dc(){ sudo -n docker compose -f dist/ipfs-accelerator-0.2.0-linux-amd64/compose.yaml -p "r156-$(basename "$d" | tr A-Z a-z)" --env-file "$d/test.env" "$@"; }
export GOMEMLIMIT=600MiB GOMAXPROCS=2
(cd "$d/A" && exec ../../../r152/control) >"$d/a.log" 2>&1 &
a=$!
(cd "$d/B" && exec ../../../r152/external) >"$d/b.log" 2>&1 &
b=$!
cleanup(){
 dc logs --no-log-prefix accelerator | grep gateway_read >"$d/reads.jsonl" || true
 dc down || true
 kill "$a" "$b" || true
 wait || true
}
trap cleanup EXIT
trap 'exit 143' TERM INT
sleep 4
kill -0 "$a" "$b"
dc up -d --wait --wait-timeout 65
sleep 8
dc exec -T accelerator python -c 'import http.client,socket; c=http.client.HTTPConnection("localhost",timeout=3); c.sock=socket.socket(socket.AF_UNIX); c.sock.settimeout(3); c.sock.connect("/run/acc/engine.sock"); c.request("GET","/v1/peers"); print(c.getresponse().read().decode())' >"$d/start.json"
.venv/bin/python research/rounds/r156/pair.py "$1" >"$d/events.jsonl"
dc exec -T accelerator python -c 'import http.client,socket; c=http.client.HTTPConnection("localhost",timeout=3); c.sock=socket.socket(socket.AF_UNIX); c.sock.settimeout(3); c.sock.connect("/run/acc/engine.sock"); c.request("GET","/v1/peers"); print(c.getresponse().read().decode())' >"$d/peers.json"
curl -fsS --max-time 5 http://127.0.0.1:29711/health | python3 -c 'import json,sys;print(json.dumps(json.load(sys.stdin)["counters"]))' >"$d/counters.json"
