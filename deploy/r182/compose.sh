#!/bin/bash
set -eu
root=$PWD
mkdir -p runs/r182
work=$(mktemp -d "$root/runs/r182/smoke-XXXXXXXX")
name="lab182-$(basename "$work" | tr '[:upper:]' '[:lower:]')"
python3 - <<'PY'
import socket
for p in [29501,29880,28491,28492]:
    with socket.socket() as s:s.bind(('127.0.0.1',p))
PY
cat >"$work/flags" <<'ENV'
IPFS_API=http://127.0.0.1:29501
IPFS_GATEWAY=http://127.0.0.1:29880
ENABLE_FEED=0
ENABLE_ADS=0
ENABLE_GATEWAY=1
ENABLE_FILEBASE_FALLBACK=1
API_PORT=28491
GATEWAY_PORT=28492
ENV
labcompose(){ sudo -n docker compose --env-file "$work/flags" -p "$name" "$@"; }
(cd "$work" && exec "$root/runs/r160/seeded") >"$work/node.log" 2>&1 &
pid=$!
cleanup(){
 labcompose logs --no-color >"$work/service.log" || true
 labcompose down --volumes || true
 kill -TERM "$pid" || true
 wait "$pid" || true
}
trap cleanup EXIT
sleep 6
kill -0 "$pid"
labcompose up -d --no-build --wait --wait-timeout 60
labcompose ps
python3 - <<'PY'
import hashlib,json,http.client
refs={x[0]:x[5] for x in map(json.loads,open('runs/r177/hk.jsonl'))}
refs.update({x['i']:x['sha'] for x in map(json.loads,open('runs/r178/fallback.jsonl'))})
ids=open('runs/r177/ids').read().splitlines()
for i in (29,29,2,2,35,35):
 h=http.client.HTTPConnection('127.0.0.1',28492,timeout=6)
 h.request('GET','/ipfs/'+ids[i-1])
 r=h.getresponse()
 b=r.read()
 ok=hashlib.sha256(b).hexdigest()==refs[i]
 print(i,r.status,r.getheader('X-Accelerator-Winner'),ok)
 if r.status==200:assert ok
 h.close()
PY
