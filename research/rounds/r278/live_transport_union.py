#!/usr/bin/env python3
"""R278 live paired test for transport union harvesting.

Two isolated accelerators race the same fresh pumpdev metadata/image CIDs.
The baseline uses the pre-union binary; the union arm uses the candidate.
Fake Kubo instances are memory-only; trustless HTTP remains enabled.
"""
import argparse
import asyncio
import concurrent.futures as cf
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "research/rounds/r253"))
sys.path.insert(0, str(ROOT / "research/rounds/r249"))

import fake_kubo  # noqa: E402
import observe_active_perception as ap  # noqa: E402
import websockets  # noqa: E402

class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=12):
        super().__init__("localhost", timeout=timeout)
        self.unix_path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.unix_path)


def unix_request(path, method, target, payload=None, timeout=12):
    conn = UnixHTTPConnection(path, timeout)
    try:
        body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
        conn.request(method, target, body, {"Content-Type": "application/json"} if body else {})
        res = conn.getresponse()
        data = res.read(1 << 20)
        row = {"http_status": res.status}
        if data:
            try:
                row.update(json.loads(data.decode()))
            except (ValueError, UnicodeDecodeError):
                row["body"] = data[:160].decode("utf-8", "replace")
        return row
    except Exception as exc:
        return {"error": type(exc).__name__, "error_detail": str(exc)[:160]}
    finally:
        conn.close()


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def get_json(port, path, timeout=3):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=timeout) as res:
            return json.loads(res.read().decode())
    except Exception:
        return None


class Arm:
    def __init__(self, name, work, binary):
        self.name = name
        self.work = Path(work)
        self.work.mkdir(parents=True, exist_ok=True)
        self.store = fake_kubo.Store()
        self.server = fake_kubo.ThreadingHTTPServer(("127.0.0.1", 0), fake_kubo.make_handler(self.store)) if hasattr(fake_kubo, "ThreadingHTTPServer") else None
        if self.server is None:
            from http.server import ThreadingHTTPServer
            self.server = ThreadingHTTPServer(("127.0.0.1", 0), fake_kubo.make_handler(self.store))
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.socket = self.work / "engine.sock"
        self.log = open(self.work / "engine.log", "w")
        env = os.environ.copy()
        env.update({
            "INTAKE_WANTFEED_ENABLED": "0",
            "ENGINE_PROVIDER_RACE": "1",
            "ENGINE_PROVIDER_CANCEL": "1",
            "ENGINE_WARM_HTTP_RACE": "1",
            "ENABLE_DAG_BATCH": "auto",
            "ENABLE_UNIXFS_PATHS": "0",
            "IPFS_FALLBACK_GATEWAYS": "https://ipfs.filebase.io",
            "ENGINE_PUMP_GATEWAY": "https://pump.mypinata.cloud",
            "ENGINE_FLAP_GATEWAY": "https://flap.mypinata.cloud",
        })
        env.pop("ACCELERATOR_DYNAMIC_PEERS", None)
        env.pop("ACCELERATOR_OBSERVE_PEERS", None)
        self.gateway_port = free_port()
        self.proc = subprocess.Popen([
            str(binary), "-socket", str(self.socket), "-kubo", f"http://127.0.0.1:{self.port}",
            "-gateway", f"http://127.0.0.1:{self.port}", "-gateway-port", str(self.gateway_port),
        ], cwd=self.work, stdout=self.log, stderr=subprocess.STDOUT, env=env)

    def wait_ready(self, timeout=12):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(self.name + "_engine_exit")
            if self.socket.exists():
                row = unix_request(str(self.socket), "GET", "/v1/peers", timeout=2)
                if isinstance(row.get("peers"), list):
                    return row
            time.sleep(.1)
        raise RuntimeError(self.name + "_engine_ready")

    def post_task(self, c, kind):
        return unix_request(str(self.socket), "POST", "/v1/tasks", {
            "cid": c, "kind": kind, "source": "solana", "priority": "confirmed", "upstream": "pump",
        }, timeout=14)

    def block_get(self, c, limit=1 << 20):
        try:
            url = f"http://127.0.0.1:{self.port}/api/v0/block/get?arg={c}"
            with urllib.request.urlopen(url, timeout=3) as res:
                data = res.read(limit + 1)
                return data if len(data) <= limit else None
        except Exception:
            return None

    def gateway_get(self, c, limit=1 << 20):
        try:
            url = f"http://127.0.0.1:{self.gateway_port}/ipfs/{c}"
            with urllib.request.urlopen(url, timeout=5) as res:
                data = res.read(limit + 1)
                return data if len(data) <= limit else None
        except Exception:
            return None

    def peers(self):
        return unix_request(str(self.socket), "GET", "/v1/peers", timeout=3)

    def close(self):
        if self.proc.poll() is None:
            self.proc.terminate()
        try:
            self.proc.wait(8)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.log.close()
        self.server.shutdown()
        self.server.server_close()


def race_arm(arm, event):
    started = time.time()
    meta_cid = event["metadata_cid"]
    out = {"arm": arm.name, "metadata_cid": meta_cid, "start_t": started}
    meta = arm.post_task(meta_cid, "metadata")
    meta_done = time.time()
    out["metadata"] = meta
    out["metadata_wall_ms"] = round((meta_done - started) * 1000, 2)
    if meta.get("http_status") != 200:
        out.update(status="metadata_failed", ready_ms=None, end_t=time.time())
        return out
    body = arm.gateway_get(meta_cid)
    out["metadata_read_wall_ms"] = round((time.time() - meta_done) * 1000, 2)
    obj, inline = ap.metadata_json(body or b"") if body else (None, False)
    image_ref = obj.get("image") if isinstance(obj, dict) else ""
    image_cid = ap.ipfs_root(image_ref or "")
    out["metadata_inline_unixfs"] = inline
    out["image_ref_kind"] = ap.cid_category(image_ref or "")
    out["image_cid"] = image_cid
    if not image_cid:
        out.update(status="unsupported_image_ref", ready_ms=None, end_t=time.time())
        return out
    image = arm.post_task(image_cid, "image")
    end = time.time()
    out["image"] = image
    out["image_wall_after_metadata_ms"] = round((end - meta_done) * 1000, 2)
    out["ready_ms"] = round((end - started) * 1000, 2)
    out["end_t"] = end
    out["status"] = "ok" if image.get("http_status") == 200 else "image_failed"
    return out


async def watch_pumpdev(end, callback):
    while time.time() < end:
        try:
            async with websockets.connect("wss://pumpdev.io/ws", open_timeout=8, ping_interval=20, ping_timeout=20, max_size=2 << 20) as ws:
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                callback({"kind": "feed_connected", "t": time.time(), "source": "pumpdev"})
                while time.time() < end:
                    raw = await asyncio.wait_for(ws.recv(), timeout=max(1, end - time.time()))
                    try:
                        event = json.loads(raw)
                    except ValueError:
                        continue
                    data = event.get("data") if isinstance(event.get("data"), dict) else event
                    if not isinstance(data, dict) or data.get("txType") not in (None, "create"):
                        continue
                    mint = data.get("mint") or data.get("token") or ""
                    uri = data.get("uri") or data.get("metadataUri") or data.get("metadata_uri") or ""
                    cid = ap.ipfs_root(uri)
                    if mint and cid:
                        callback({"kind": "event", "t": time.time(), "chain": "solana", "source": "pumpdev", "token": mint, "metadata_cid": cid})
        except Exception as exc:
            callback({"kind": "feed_error", "t": time.time(), "source": "pumpdev", "error": type(exc).__name__, "detail": str(exc)[:120]})
            if time.time() < end:
                await asyncio.sleep(2)


def run(args):
    work = Path(args.out).resolve()
    work.mkdir(parents=True, exist_ok=True)
    arms = [
        Arm("baseline", work / "baseline", args.old_binary),
        Arm("union", work / "union", args.new_binary),
    ]
    out = open(work / "events.jsonl", "w", encoding="utf-8")
    lock = threading.Lock()
    seen = set()
    executor = cf.ThreadPoolExecutor(max_workers=args.workers)
    futures = []

    def emit(row):
        with lock:
            out.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
            out.flush()

    def submit(row):
        emit(row)
        if row.get("kind") != "event":
            return
        c = row.get("metadata_cid") or ""
        with lock:
            if c in seen:
                return
            seen.add(c)
            alternate = len(seen) % 2
        def paired():
            rows = []
            ordered = list(reversed(arms)) if alternate else list(arms)
            with cf.ThreadPoolExecutor(max_workers=2) as pair:
                fs = [pair.submit(race_arm, arm, row) for arm in ordered]
                for fut in cf.as_completed(fs):
                    rows.append(fut.result())
            emit({"kind": "race", "event_t": row["t"], "token": row.get("token"), "metadata_cid": c,
                  "submit_order": [arm.name for arm in ordered], "arms": {r["arm"]: r for r in rows}})
        futures.append(executor.submit(paired))

    try:
        ready = {arm.name: arm.wait_ready() for arm in arms}
        emit({"kind": "start", "t": time.time(), "seconds": args.seconds, "ready": ready})
        asyncio.run(asyncio.wait_for(watch_pumpdev(time.time() + args.seconds, submit), timeout=args.seconds + 5))
    finally:
        executor.shutdown(wait=True, cancel_futures=False)
        final = {}
        for arm in arms:
            final[arm.name] = {"peers": arm.peers(), "fake_kubo": get_json(arm.port, "/lab/stats")}
        emit({"kind": "end", "t": time.time(), "final": final, "submitted": len(seen)})
        out.close()
        for arm in arms:
            arm.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--old-binary", default=str(ROOT / "runs/r278/bin/acceleratord-width8"))
    parser.add_argument("--new-binary", default=str(ROOT / "runs/r278/bin/acceleratord-union"))
    parser.add_argument("--out", default=str(ROOT / "runs/r278/live-transport-union"))
    args = parser.parse_args()
    run(args)


if __name__ == "__main__":
    main()
