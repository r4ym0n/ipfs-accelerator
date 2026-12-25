"""One-shot isolated A/B. No production endpoints, mounts or published ports."""
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

from telemetry import emit

HERE = Path(__file__).resolve().parent
BIN = Path(os.getenv("AB_BIN_DIR", HERE)).resolve()


def rpc(port, method, data=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        conn.request("POST", "/api/v0/"+method, data, headers or {})
        res = conn.getresponse()
        return res.status, res.read(65536)
    finally:
        conn.close()


def check_nodes():
    ids = []
    for port in (30502, 30501):
        code, data = rpc(port, "id")
        if code != 200:
            raise RuntimeError("missing Kubo ID")
        ids.append(json.loads(data)["ID"])
    if not all(ids) or ids[0] == ids[1]:
        raise RuntimeError("Kubo identities overlap")
    # A local block/stat never fetches from the network. Probe only lab Kubo B.
    body = (b'--isolated\r\nContent-Disposition: form-data; name="file"; filename="probe"\r\n'
            b'Content-Type: application/octet-stream\r\n\r\nab-isolation-test\r\n--isolated--\r\n')
    code, data = rpc(30501, "block/put?cid-codec=raw&pin=false", body,
                     {"Content-Type":"multipart/form-data; boundary=isolated"})
    if code != 200:
        raise RuntimeError("B write probe failed")
    cid = json.loads(data)["Key"]
    stat = "block/stat?offline=true&arg="+cid
    status_b, _ = rpc(30501, stat)
    status_a, msg = rpc(30502, stat)
    if status_b != 200 or status_a not in (404,500) or b'not found' not in msg.lower():
        raise RuntimeError(f"unconfirmed isolation A={status_a} B={status_b}")
    emit("ab_isolation", distinct_ids=True, b_probe_in_a=False, b_probe_in_b=True)


def main():
    for port in (30880,30881,30501,30502,28080):
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            sock.bind(("127.0.0.1",port))
    os.environ.update(IPFS_GATEWAY="http://127.0.0.1:30880", AB_BASELINE="http://127.0.0.1:30881",
                      GATEWAY_PORT="28080", ENABLE_FILEBASE_FALLBACK="0", ENABLE_LEAF_FALLBACK="0")
    os.environ.setdefault("INTAKE_BSC_FLAP_WSS_ENDPOINT","wss://bsc-rpc.publicnode.com")
    procs = []
    with tempfile.TemporaryDirectory(prefix="isolated-") as tmp:
        try:
            for role, args in (("A",["control"]),("B",[])):
                wd = Path(tmp)/role
                wd.mkdir()
                procs.append(subprocess.Popen([BIN/"ab-kubo",*args],cwd=wd))
            for _ in range(100):
                if any(p.poll() is not None for p in procs):
                    raise RuntimeError("lab Kubo exited")
                try:
                    for port in (30501,30502):
                        with socket.create_connection(("127.0.0.1",port),timeout=1):
                            pass
                    break
                except OSError:
                    time.sleep(.1)
            check_nodes()
            procs.append(subprocess.Popen([BIN/"acceleratord","-socket",tmp+"/engine.sock",
                          "-kubo","http://127.0.0.1:30501","-gateway",os.environ["IPFS_GATEWAY"],
                          "-gateway-port","28080"],cwd=tmp))
            time.sleep(10)
            if any(p.poll() is not None for p in procs):
                raise RuntimeError("lab startup failed")
            client = subprocess.Popen([sys.executable,HERE/"ab.py"])
            procs.append(client)
            while client.poll() is None:
                if any(p.poll() is not None for p in procs[:-1]):
                    raise RuntimeError("lab process exited during trial")
                time.sleep(.2)
            time.sleep(2)
            return client.returncode
        finally:
            for p in reversed(procs):
                if p.poll() is None:
                    p.terminate()
            for p in procs:
                try:
                    p.wait(6)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()


if __name__ == "__main__":
    raise SystemExit(main())
