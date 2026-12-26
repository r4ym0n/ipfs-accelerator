"""Isolated demand-gateway trustless HTTP race benchmark for R270.

Uses fresh embedded Kubo/accelerator pairs and an unreachable Bitswap peer.
The upstream pump gateway is a throttled loopback raw server. This measures the
cold-demand long tail where neither local Kubo nor Bitswap can help. Loopback
only; production services are never touched.
"""
import argparse
import hashlib
import http.client
import json
import os
import pathlib
import statistics
import subprocess
import tempfile
import threading
import time
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "r265"))
from bench_readd import DUMMY_PEER, free_port, wait_engine, wait_kubo, unix_json

ROOT = pathlib.Path(__file__).resolve().parents[3]


class ThrottledUpstream:
    def __init__(self, cid, body, ttfb_ms, chunk_delay_ms):
        self.body = body
        delay = ttfb_ms / 1000
        chunk_delay = chunk_delay_ms / 1000
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):
                return

            def do_GET(self):
                if self.path != "/ipfs/" + cid:
                    self.send_error(404)
                    return
                if delay:
                    time.sleep(delay)
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(outer.body)))
                self.end_headers()
                for off in range(0, len(outer.body), 65536):
                    if chunk_delay:
                        time.sleep(chunk_delay)
                    try:
                        self.wfile.write(outer.body[off:off + 65536])
                    except (BrokenPipeError, ConnectionResetError):
                        return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def http_get(url, timeout=9):
    started = time.time()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as res:
            body = res.read()
            status = res.status
    except urllib.error.HTTPError as exc:
        body = exc.read()
        status = exc.code
    except Exception as exc:
        return {"error": str(exc), "wall_ms": round((time.time() - started) * 1000, 2)}
    return {
        "status": status,
        "bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
        "wall_ms": round((time.time() - started) * 1000, 2),
    }


def sample(binary, cid, upstream, work):
    work = pathlib.Path(work).resolve()
    kubo_dir = work / "kubo"
    kubo_dir.mkdir(parents=True)
    kubo_log = open(work / "kubo.log", "wb")
    env = os.environ.copy()
    env["LAB_PREHEAT_RPC"] = "1"
    rpc_port = free_port()
    kubo_gateway_port = free_port()
    env["LAB_RPC_LISTEN"] = f"127.0.0.1:{rpc_port}"
    env["LAB_GATEWAY_LISTEN"] = f"127.0.0.1:{kubo_gateway_port}"
    kubo = subprocess.Popen([str(ROOT / "bin/ab-kubo")], cwd=kubo_dir, stdout=kubo_log, stderr=subprocess.STDOUT, env=env)
    engine = None
    engine_log = None
    try:
        wait_kubo(rpc_port, kubo_dir / "peer-id", kubo)
        socket = (work / "engine.sock").resolve()
        public_port = free_port()
        engine_log = open(work / "engine.log", "wb")
        env = os.environ.copy()
        env.update({
            "ENGINE_WARM_HTTP_RACE": "1",
            "IPFS_FALLBACK_GATEWAYS": "",
            "ENGINE_PUMP_GATEWAY": upstream,
            "ENGINE_FLAP_GATEWAY": "",
            "ENABLE_UNIXFS_PATHS": "0",
            "ENABLE_FILEBASE_FALLBACK": "0",
        })
        engine = subprocess.Popen([
            str(binary), "-socket", str(socket), "-kubo", f"http://127.0.0.1:{rpc_port}",
            "-gateway", f"http://127.0.0.1:{kubo_gateway_port}", "-gateway-port", str(public_port),
            "-peers", DUMMY_PEER,
        ], cwd=work, stdout=engine_log, stderr=subprocess.STDOUT, env=env)
        wait_engine(engine, socket)
        row = http_get(f"http://127.0.0.1:{public_port}/ipfs/{cid}")
        row["public_port"] = public_port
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
    ap.add_argument("--old", default=str(ROOT / "runs/r270/acceleratord-old"))
    ap.add_argument("--new", default=str(ROOT / "runs/r270/acceleratord-new"))
    ap.add_argument("--cid", default="bafybeie6ffbvrl7kolr7etumc7dbtb6st7kniy6ktromoe6ugganxnpvzi")
    ap.add_argument("--body-file", default=str(ROOT / "runs/r266/large-body.bin"))
    ap.add_argument("--pairs", type=int, default=4)
    ap.add_argument("--ttfb-ms", type=float, default=100)
    ap.add_argument("--chunk-delay-ms", type=float, default=2)
    ap.add_argument("--out", default=str(ROOT / "runs/r270/demand-race.json"))
    args = ap.parse_args()
    body = pathlib.Path(args.body_file).read_bytes()
    want_sha = hashlib.sha256(body).hexdigest()
    upstream = ThrottledUpstream(args.cid, body, args.ttfb_ms, args.chunk_delay_ms)
    upstream_url = f"http://127.0.0.1:{upstream.port}"
    rows = []
    try:
        with tempfile.TemporaryDirectory(dir=ROOT / "runs/r270") as tmp:
            for i in range(args.pairs):
                order = ["old", "new"] if i % 2 == 0 else ["new", "old"]
                pair = {"index": i, "order": order}
                for name in order:
                    binary = pathlib.Path(args.old if name == "old" else args.new).resolve()
                    one_dir = pathlib.Path(tmp) / f"{i}-{name}"
                    one_dir.mkdir()
                    try:
                        pair[name] = sample(binary, args.cid, upstream_url, one_dir)
                    except Exception as exc:
                        pair[name] = {"error": str(exc)}
                    print(json.dumps({"pair": i, "arm": name, "result": pair[name]}, sort_keys=True), flush=True)
                rows.append(pair)
    finally:
        upstream.close()
    valid = []
    for pair in rows:
        old, new = pair.get("old", {}), pair.get("new", {})
        if old.get("wall_ms") is not None and new.get("status") == 200 and new.get("sha256") == want_sha:
            valid.append((old["wall_ms"], new["wall_ms"], new["wall_ms"] - old["wall_ms"], old.get("status")))
    summary = {
        "cid": args.cid,
        "body_bytes": len(body),
        "ttfb_ms": args.ttfb_ms,
        "chunk_delay_ms": args.chunk_delay_ms,
        "pairs": len(rows),
        "valid_pairs": len(valid),
        "old_statuses": sorted(str(pair.get("old", {}).get("status")) for pair in rows),
        "new_statuses": sorted(str(pair.get("new", {}).get("status")) for pair in rows),
        "old_wall_median": statistics.median(x[0] for x in valid) if valid else None,
        "new_wall_median": statistics.median(x[1] for x in valid) if valid else None,
        "paired_new_minus_old_median": statistics.median(x[2] for x in valid) if valid else None,
        "rows": rows,
    }
    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({k: v for k, v in summary.items() if k != "rows"}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
