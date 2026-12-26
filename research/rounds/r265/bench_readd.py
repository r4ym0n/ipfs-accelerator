"""Isolated warm-HTTP readd benchmark for R265.

Runs old/new acceleratord binaries against a fresh embedded Kubo for every
sample. Bitswap is intentionally pointed at an unreachable loopback peer so the
pump upstream readd lane is the measured winner. Uses only loopback/private
sockets and never touches production services.
"""
import argparse
import http.client
import json
import os
import pathlib
import socket
import statistics
import subprocess
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = pathlib.Path(__file__).resolve().parents[3]
DUMMY_PEER = "/ip4/127.0.0.1/tcp/1/p2p/12D3KooWPtauf8hWtRRkKqQkwN36BVu7LEvdG8vVLJUPXxyKPUNx"


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path, timeout=12):
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self):
        import socket
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def unix_json(path, method, target, payload=None, timeout=12):
    conn = UnixHTTP(str(path), timeout)
    body = None if payload is None else json.dumps(payload)
    conn.request(method, target, body, {"Content-Type": "application/json"})
    res = conn.getresponse()
    data = res.read()
    conn.close()
    try:
        row = json.loads(data or b"{}")
    except json.JSONDecodeError:
        row = {"body": data.decode("utf-8", "replace")}
    row.setdefault("http_status", res.status)
    return row


def wait_kubo(port, peer_path, proc, timeout=10):
    end = time.monotonic() + timeout
    url = f"http://127.0.0.1:{port}/api/v0/id"
    peer_id = None
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError("embedded Kubo exited")
        if peer_id is None and peer_path.exists():
            peer_id = peer_path.read_text().strip()
        try:
            req = urllib.request.Request(url, method="POST")
            with urllib.request.urlopen(req, timeout=1) as res:
                if peer_id and res.status == 200 and json.loads(res.read() or b"{}").get("ID") == peer_id:
                    return
        except Exception:
            pass
        time.sleep(0.1)
    raise RuntimeError("embedded Kubo did not start")


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_engine(proc, socket, timeout=8):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError("acceleratord exited")
        if socket.exists():
            try:
                row = unix_json(socket, "GET", "/v1/peers", timeout=1)
                if isinstance(row.get("peers"), list):
                    return
            except Exception:
                pass
        time.sleep(0.05)
    raise RuntimeError("acceleratord did not start")


class UpstreamServer:
    def __init__(self, cid, body):
        self.body = body
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):
                return

            def do_GET(self):
                if self.path != "/ipfs/" + cid:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(outer.body)))
                self.end_headers()
                self.wfile.write(outer.body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def sample(binary, cid, gateway, work):
    work = pathlib.Path(work)
    kubo_dir = work / "kubo"
    kubo_dir.mkdir()
    kubo_log = open(work / "kubo.log", "wb")
    env = os.environ.copy()
    env["LAB_PREHEAT_RPC"] = "1"
    rpc_port = free_port()
    gateway_port = free_port()
    env["LAB_RPC_LISTEN"] = f"127.0.0.1:{rpc_port}"
    env["LAB_GATEWAY_LISTEN"] = f"127.0.0.1:{gateway_port}"
    kubo = subprocess.Popen([str(ROOT / "bin/ab-kubo")], cwd=kubo_dir, stdout=kubo_log, stderr=subprocess.STDOUT, env=env)
    engine = None
    engine_log = None
    try:
        wait_kubo(rpc_port, kubo_dir / "peer-id", kubo)
        socket = work / "engine.sock"
        engine_log = open(work / "engine.log", "wb")
        env = os.environ.copy()
        env.update({
            "ENGINE_WARM_HTTP_RACE": "1",
            "IPFS_FALLBACK_GATEWAYS": "",
            "ENABLE_UNIXFS_PATHS": "0",
            "ENABLE_DAG_BATCH": "auto",
            "ENGINE_PUMP_GATEWAY": gateway,
        })
        engine = subprocess.Popen([
            str(binary), "-socket", str(socket), "-kubo", f"http://127.0.0.1:{rpc_port}", "-peers", DUMMY_PEER,
        ], cwd=work, stdout=engine_log, stderr=subprocess.STDOUT, env=env)
        wait_engine(engine, socket)
        started = time.time()
        row = unix_json(socket, "POST", "/v1/tasks", {
            "cid": cid, "kind": "image", "source": "solana", "priority": "confirmed", "upstream": "pump",
        }, timeout=12)
        wall = (time.time() - started) * 1000
        row["wall_ms"] = round(wall, 2)
        return row
    finally:
        if engine is not None and engine.poll() is None:
            engine.terminate()
            try:
                engine.wait(4)
            except subprocess.TimeoutExpired:
                engine.kill(); engine.wait()
        if engine_log is not None:
            engine_log.close()
        if kubo.poll() is None:
            kubo.terminate()
            try:
                kubo.wait(6)
            except subprocess.TimeoutExpired:
                kubo.kill(); kubo.wait()
        kubo_log.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--old", default=str(ROOT / "runs/r265/acceleratord-old"))
    ap.add_argument("--new", default=str(ROOT / "runs/r265/acceleratord-new"))
    ap.add_argument("--cid", default="bafybeigasbo54cubhpnps4cip7mzkmvwvuwsq7eft4xibl2viwwh2xmj4y")
    ap.add_argument("--body-file")
    ap.add_argument("--pairs", type=int, default=6)
    ap.add_argument("--out", default=str(ROOT / "runs/r265/readd-bench.json"))
    args = ap.parse_args()
    if args.body_file:
        body = pathlib.Path(args.body_file).read_bytes()
    else:
        req = urllib.request.Request("https://pump.mypinata.cloud/ipfs/" + args.cid, headers={"User-Agent": "ipfs-accelerator-lab/1"})
        with urllib.request.urlopen(req, timeout=20) as res:
            body = res.read(9 << 20)
    upstream = UpstreamServer(args.cid, body)
    gateway = f"http://127.0.0.1:{upstream.port}"
    rows = []
    try:
        with tempfile.TemporaryDirectory(dir=ROOT / "runs/r265") as tmp:
            for i in range(args.pairs):
                order = ["old", "new"] if i % 2 == 0 else ["new", "old"]
                pair = {"index": i, "order": order}
                for name in order:
                    binary = pathlib.Path(args.old if name == "old" else args.new).resolve()
                    one_dir = pathlib.Path(tmp) / f"{i}-{name}"
                    one_dir.mkdir()
                    try:
                        pair[name] = sample(binary, args.cid, gateway, one_dir)
                    except Exception as exc:
                        pair[name] = {"error": str(exc)}
                    print(json.dumps({"pair": i, "arm": name, "result": pair[name]}, sort_keys=True), flush=True)
                rows.append(pair)
    finally:
        upstream.close()
    valid = []
    for pair in rows:
        old, new = pair.get("old", {}), pair.get("new", {})
        if old.get("http_status") == 200 and new.get("http_status") == 200:
            valid.append((old["wall_ms"], new["wall_ms"], new["wall_ms"] - old["wall_ms"]))
    summary = {
        "cid": args.cid,
        "body_bytes": len(body),
        "pairs": len(rows),
        "valid_pairs": len(valid),
        "old_median_ms": statistics.median(x[0] for x in valid) if valid else None,
        "new_median_ms": statistics.median(x[1] for x in valid) if valid else None,
        "paired_new_minus_old_median_ms": statistics.median(x[2] for x in valid) if valid else None,
        "rows": rows,
    }
    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({k: v for k, v in summary.items() if k != "rows"}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
