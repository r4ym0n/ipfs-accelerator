"""Run inside an isolated accelerator container with a disposable Kubo."""
import concurrent.futures
import hashlib
import http.client
import json
import os
import sys
import time
import fetchd

def get(port, path):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=9)
    try:
        conn.request("GET", path)
        r = conn.getresponse()
        return r.status, r.read(), r.headers
    finally:
        conn.close()

def task(cid, source="ipni", priority="speculative"):
    payload = dict(cid=cid, kind="image", source=source, priority=priority)
    data = fetchd.unix_post("/run/acc/engine.sock", "/v1/tasks",
                            json.dumps(payload).encode(), {"Content-Type":"application/json"}, 8, 4096)
    return json.loads(data)

api, gate = int(os.environ['API_PORT']), int(os.environ['GATEWAY_PORT'])
def metrics():
    code, body, _ = get(api, "/metrics/prometheus")
    assert code == 200, code
    return body.decode()

assert get(gate, "/metrics/prometheus")[0] == 404
assert get(gate, "/v1/tasks")[0] == 404
assert json.loads(get(api, "/metrics")[1])['ok']
initial = metrics()
assert "ipfs_accelerator_gateway_duration_seconds_count" in initial
assert "ipfs_accelerator_gateway_deliveries_total" in initial
with concurrent.futures.ThreadPoolExecutor(2) as worker:
    for cid in sys.argv[1:]:
        start = time.monotonic()
        job = worker.submit(task, cid)
        while not job.done() and time.monotonic()-start < .25:
            if 'ipfs_accelerator_active{priority="speculative"} 1' in metrics():
                break
            time.sleep(.005)
        second = None
        if os.getenv("LAB_STAGED") == "1":
            time.sleep(max(0, start + .15 - time.monotonic()))
            second = worker.submit(task, cid, "bsc", "confirmed")
            time.sleep(max(0, start + .50 - time.monotonic()))
        t = time.monotonic()
        code, data, headers = get(gate, "/ipfs/"+cid)
        elapsed = round(1000*(time.monotonic()-t), 2)
        receipt = {}
        try:
            receipt = job.result()
        except OSError as exc:
            receipt = {"error": str(exc)}
        confirmed = {}
        if second:
            try:
                confirmed = second.result()
            except OSError as exc:
                confirmed = {"error": str(exc)}
        valid = code == 200 and hashlib.sha256(data).digest() == fetchd.decode_cid(cid)[2]
        print(json.dumps(dict(cid=cid,valid=valid,code=code,flight=headers.get("X-Accelerator-Flight"),
                              winner=headers.get("X-Accelerator-Winner"),ms=elapsed,task=receipt,confirmed=confirmed,lead_ms=round((t-start)*1000,2))),flush=True)
text = metrics()
assert not any(cid in text for cid in sys.argv[1:])
for line in text.splitlines():
    if line.startswith("ipfs_accelerator_") and "_bucket" not in line:
        print(line)
